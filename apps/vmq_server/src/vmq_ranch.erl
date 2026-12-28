%% Copyright 2018 Erlio GmbH Basel Switzerland (http://erl.io)
%% Copyright 2018-2024 Octavo Labs/VerneMQ (https://vernemq.com/)
%% and Individual Contributors.
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.

-module(vmq_ranch).
-include("vmq_server.hrl").
-behaviour(ranch_protocol).
-include_lib("kernel/include/logger.hrl").

%% API.
-export([start_link/4, start_link/3]).

-export([
    init/4,
    loop/1
]).

-export([system_continue/3]).
-export([system_terminate/4]).
-export([system_code_change/4]).

-define(TO_SESSION, to_session_fsm).

-record(st, {
    socket,
    buffer = <<>>,
    fsm_mod,
    fsm_state,
    proto_tag,
    pending = [],
    throttled = false,
    active_n = 1,
    parent :: pid()
}).

%% API.
start_link(Ref, _Socket, Transport, Opts) ->
    Pid = proc_lib:spawn_link(?MODULE, init, [Ref, self(), Transport, Opts]),
    {ok, Pid}.

start_link(Ref, Transport, Opts) ->
    Pid = proc_lib:spawn_link(?MODULE, init, [Ref, self(), Transport, Opts]),
    {ok, Pid}.

init(Ref, Parent, Transport, Opts) ->
    case maybe_recv_proxy_header(Ref, Opts) of
        {ok, ProxyInfo} ->
            init_after_proxy_header(Ref, Parent, Transport, Opts, ProxyInfo);
        {error, {proxy_protocol_error, Error}} ->
            ?LOG_WARNING("Proxy Protocol Error: ~p~n", [Error]),
            ok;
        {error, Reason} ->
            ?LOG_DEBUG("could not get proxy protocol header: ~p", [Reason]),
            ok
    end.

init_after_proxy_header(Ref, Parent, Transport, Opts, ProxyInfo) ->
    {ok, Socket} = ranch:handshake(Ref),

    case peer_info(Socket, Transport, Opts, ProxyInfo) of
        {ok, {Peer, NewOpts}} ->
            FsmMod = proplists:get_value(fsm_mod, Opts, vmq_mqtt_pre_init),
            FsmState = FsmMod:init(Peer, NewOpts),
            MaskedSocket = mask_socket(Transport, Socket),
            ActiveN = proplists:get_value(active_n, Opts, 1),
            %% tune buffer sizes
            CfgBufSizes = proplists:get_value(buffer_sizes, Opts, undefined),
            case CfgBufSizes of
                undefined ->
                    case getopts(MaskedSocket, [sndbuf, recbuf, buffer]) of
                        {error, Reason} ->
                            %% If the socket already closed we don't want to
                            %% go through teardown, because no session was initialized
                            ?LOG_DEBUG("getopts error, socket already closed: ~p", [Reason]);
                        {ok, BufSizes} ->
                            BufSize = lists:max([Sz || {_, Sz} <- BufSizes]),
                            setopts(MaskedSocket, [{buffer, BufSize}]),
                            start_accepting_messages(
                                MaskedSocket, FsmState, FsmMod, Transport, Parent, ActiveN
                            )
                    end;
                [SndBuf, RecBuf, Buffer] ->
                    setopts(MaskedSocket, [{sndbuf, SndBuf}, {recbuf, RecBuf}, {buffer, Buffer}]),
                    start_accepting_messages(
                        MaskedSocket, FsmState, FsmMod, Transport, Parent, ActiveN
                    )
            end;
        {error, enotconn} ->
            %% If the client already disconnected we don't want to
            %% know about it - it's not an error.
            ok;
        {error, {proxy_protocol_error, Error}} ->
            ?LOG_WARNING("Proxy Protocol Error: ~p~n", [Error]),
            ok;
        {error, Reason} ->
            ?LOG_DEBUG("could not get socket peername: ~p", [Reason]),
            %% It's not really "ok", but there's no reason for the
            %% listener to crash just because this socket had an
            %% error.
            %%
            %% not going through teardown, because no session was initialized
            ok
    end.

-spec maybe_recv_proxy_header(ranch:ref(), list(any())) ->
    {ok, undefined | map()} | {error, any()}.
maybe_recv_proxy_header(Ref, Opts) ->
    case lists:keyfind(proxy_header, 1, Opts) of
        {proxy_header, true} ->
            Timeout = proplists:get_value(proxy_protocol_timeout, Opts, 10000),
            case ranch:recv_proxy_header(Ref, Timeout) of
                {ok, ProxyInfo} ->
                    {ok, ProxyInfo};
                {error, protocol_error, Error} ->
                    {error, {proxy_protocol_error, Error}};
                {error, Error} ->
                    {error, Error}
            end;
        _ ->
            {ok, undefined}
    end.

-spec peer_info(any(), any(), list(any()), undefined | map()) ->
    {ok, {peer(), list(any())}} | {error, any()}.
peer_info(Socket, Transport, Opts, undefined) ->
    peer_info_no_proxy(undefined, Socket, Transport, Opts, undefined);
peer_info(Socket, Transport, Opts, ProxyInfo) ->
    peer_info_proxy(Socket, Transport, Opts, ProxyInfo).

peer_info_proxy(Socket, Transport, Opts, #{command := local, version := _} = ProxyInfo) ->
    peer_info_no_proxy(undefined, Socket, Transport, Opts, ProxyInfo);
peer_info_proxy(
    Socket,
    Transport,
    Opts,
    #{src_address := SrcAddr, src_port := SrcPort} = ProxyInfo
) ->
    Peer = {SrcAddr, SrcPort},
    UseCN = proplists:get_value(proxy_protocol_use_cn_as_username, Opts, true),
    RequireVerified = proplists:get_value(proxy_protocol_require_verified_client_cert, Opts, true),
    case {UseCN, vmq_proxy_protocol:cn_as_username(ProxyInfo, RequireVerified)} of
        {true, {ok, CN}} ->
            {ok, {Peer, [{preauth, CN} | maybe_add_conn_opts(Socket, Transport, Opts, ProxyInfo)]}};
        _ ->
            peer_info_no_proxy(Peer, Socket, Transport, Opts, ProxyInfo)
    end.

peer_info_no_proxy(undefined, Socket, Transport, Opts, ProxyInfo) ->
    case Transport:peername(Socket) of
        {ok, Peer} ->
            peer_info_no_proxy(Peer, Socket, Transport, Opts, ProxyInfo);
        {error, Error} ->
            {error, Error}
    end;
peer_info_no_proxy(Peer, Socket, Transport, Opts, ProxyInfo) ->
    UseCN = proplists:get_value(use_identity_as_username, Opts, false),
    Opts1 = maybe_add_conn_opts(Socket, Transport, Opts, ProxyInfo),
    case {Transport, UseCN} of
        {ranch_ssl, true} ->
            CN = vmq_ssl:socket_to_common_name(Socket),
            {ok, {Peer, [{preauth, CN} | Opts1]}};
        _ ->
            {ok, {Peer, Opts1}}
    end.

maybe_add_conn_opts(Socket, ranch_ssl, Opts, ProxyInfo) ->
    case proplists:get_value(forward_connection_opts, Opts, false) of
        true ->
            ConnOpts0 = #{
                client_cert => vmq_ssl:client_cert(Socket),
                tls_sni => vmq_ssl:socket_to_tls_sni(Socket)
            },
            ConnOpts =
                case ProxyInfo of
                    M when is_map(M) -> ConnOpts0#{proxy_protocol => M};
                    _ -> ConnOpts0
                end,
            [{conn_opts, ConnOpts} | Opts];
        false ->
            Opts
    end;
maybe_add_conn_opts(_, ranch_tcp, Opts, ProxyInfo) ->
    case {proplists:get_value(forward_connection_opts, Opts, false), ProxyInfo} of
        {true, M} when is_map(M) ->
            [{conn_opts, #{proxy_protocol => M}} | Opts];
        _ ->
            Opts
    end;
maybe_add_conn_opts(_, _, Opts, _) ->
    Opts.

start_accepting_messages(MaskedSocket, FsmState, FsmMod, Transport, Parent, ActiveN) ->
    active(MaskedSocket, ActiveN),
    process_flag(trap_exit, true),
    _ = vmq_metrics:incr_socket_open(),
    St = #st{
        socket = MaskedSocket,
        fsm_state = FsmState,
        fsm_mod = FsmMod,
        proto_tag = Transport:messages(),
        active_n = ActiveN,
        parent = Parent
    },
    try
        loop(St)
    catch
        _:_ ->
            _ = vmq_metrics:incr_socket_close(),
            close(MaskedSocket)
    end.

mask_socket(ranch_tcp, Socket) -> Socket;
mask_socket(ranch_ssl, Socket) -> {ssl, Socket}.

loop(State) ->
    loop_(State).

loop_(#st{pending = []} = State) ->
    receive
        M ->
            loop_(handle_message(M, State))
    end;
loop_(#st{} = State) ->
    receive
        M ->
            loop_(handle_message(M, State))
    after 0 ->
        loop_(internal_flush(State))
    end;
loop_({exit, Reason, State}) ->
    %% The session was already told (or stopped by itself): send what is
    %% pending without telling it again.
    _ = send_pending(State),
    teardown(State, Reason).

teardown(#st{socket = Socket, fsm_mod = FsmMod, fsm_state = FsmState}, Reason) ->
    case Reason of
        normal ->
            ?LOG_DEBUG("session normally stopped", []);
        shutdown ->
            ?LOG_DEBUG("session stopped due to shutdown", []);
        keep_alive_timeout ->
            ?LOG_DEBUG("session stopped due to keep_alive_timeout", []);
        _ ->
            SubscriberId = apply(FsmMod, subscriber, [FsmState]),
            ?LOG_WARNING("session for ~p stopped abnormally due to '~p'", [SubscriberId, Reason])
    end,
    _ = vmq_metrics:incr_socket_close(),
    close(Socket),
    ok.

close({ssl, Socket}) ->
    ssl:close(Socket);
close(Socket) ->
    gen_tcp:close(Socket).

active({ssl, Socket}, ActiveN) ->
    ssl:setopts(Socket, [{active, ActiveN}]);
active(Socket, ActiveN) ->
    inet:setopts(Socket, [{active, ActiveN}]).

getopts({ssl, Socket}, Opts) ->
    ssl:getopts(Socket, Opts);
getopts(Socket, Opts) ->
    inet:getopts(Socket, Opts).

setopts({ssl, Socket}, Opts) ->
    ssl:setopts(Socket, Opts);
setopts(Socket, Opts) ->
    inet:setopts(Socket, Opts).

handle_message({Proto, _, Data}, #st{proto_tag = {Proto, _, _, _}, fsm_mod = FsmMod} = State) ->
    #st{
        fsm_state = FsmState0,
        socket = Socket,
        pending = Pending,
        buffer = Buffer,
        throttled = Throttled
    } = State,
    NrOfBytes = byte_size(Data),
    _ = vmq_metrics:incr_bytes_received(NrOfBytes),
    case Throttled of
        true ->
            State#st{buffer = <<Buffer/binary, Data/binary>>};
        false ->
            handle_data(Data, Proto, FsmMod, FsmState0, Socket, Pending, Buffer, State)
    end;
handle_message({ProtoClosed, _}, #st{proto_tag = {_, ProtoClosed, _, _}, fsm_mod = FsmMod} = State) ->
    %% we regard a tcp_closed as 'normal'
    _ = FsmMod:msg_in({disconnect, ?NORMAL_DISCONNECT}, State#st.fsm_state),
    {exit, normal, State};
handle_message({ProtoErr, _, Error}, #st{proto_tag = {_, _, ProtoErr, _}} = State) ->
    _ = vmq_metrics:incr_socket_error(),
    socket_error(Error, State);
handle_message(
    {ProtoPassive, _}, #st{proto_tag = {_, _, _, ProtoPassive}, throttled = true} = State
) ->
    State;
handle_message(
    {ProtoPassive, _},
    #st{proto_tag = {_, _, _, ProtoPassive}, socket = Socket, active_n = ActiveN} = State
) ->
    case active(Socket, ActiveN) of
        ok -> State;
        {error, Reason} -> socket_error(Reason, State)
    end;
handle_message(
    {?TO_SESSION, Msg}, #st{pending = Pending, fsm_state = FsmState0, fsm_mod = FsmMod} = State
) ->
    case FsmMod:msg_in(Msg, FsmState0) of
        {ok, FsmState1, Out} ->
            maybe_flush(State#st{
                fsm_state = FsmState1,
                pending = [Pending | Out]
            });
        {stop, Reason, Out} ->
            {exit, Reason, State#st{pending = [Pending | Out]}}
    end;
handle_message({inet_reply, _, ok}, State) ->
    State;
handle_message({inet_reply, _, Status}, State) ->
    socket_error({send_failed, Status}, State);
handle_message({set_sock_opts, Opts}, #st{socket = S} = State) ->
    setopts(S, Opts),
    State;
handle_message(restart_work, #st{throttled = true, socket = Socket, active_n = ActiveN} = State) ->
    #st{proto_tag = {Proto, _, _, _}, socket = Socket} = State,
    case handle_message({Proto, Socket, <<>>}, State#st{throttled = false}) of
        #st{} = State1 ->
            case active(Socket, ActiveN) of
                ok -> State1;
                {error, Reason} -> socket_error(Reason, State1)
            end;
        Other ->
            Other
    end;
handle_message({'EXIT', _Parent, Reason}, #st{fsm_state = FsmState0, fsm_mod = FsmMod} = State) ->
    %% TODO: this should probably not be a normal disconnect...
    _ = FsmMod:msg_in({disconnect, ?NORMAL_DISCONNECT}, FsmState0),
    {exit, Reason, State};
handle_message({system, From, Request}, #st{parent = Parent} = State) ->
    sys:handle_system_msg(Request, From, Parent, ?MODULE, [], State);
handle_message(OtherMsg, #st{fsm_state = FsmState0, fsm_mod = FsmMod, pending = Pending} = State) ->
    case FsmMod:msg_in(OtherMsg, FsmState0) of
        {ok, FsmState1, Out} ->
            maybe_flush(State#st{
                fsm_state = FsmState1,
                pending = [Pending | Out]
            });
        {stop, Reason, Out} ->
            {exit, Reason, State#st{pending = [Pending | Out]}}
    end.

handle_data(Data, Proto, FsmMod, FsmState0, Socket, Pending, Buffer, State) ->
    DataIn =
        case Buffer of
            <<>> -> Data;
            _ -> <<Buffer/binary, Data/binary>>
        end,
    case FsmMod:data_in(DataIn, FsmState0) of
        {switch_fsm, NewFsmMod, FsmState1, Rest, Out} ->
            %% The bytes in Rest arrived before the CONNECT was acknowledged.
            %% Flush the CONNACK (or MQTT 5 AUTH response) before passing them
            %% to the newly selected FSM. In particular, this prevents a
            %% pipelined packet from changing session state before the
            %% connection response has been handed to the transport.
            State1 = State#st{
                fsm_mod = NewFsmMod,
                fsm_state = FsmState1,
                pending = [Pending | Out],
                buffer = Rest
            },
            case internal_flush(State1) of
                #st{} = State2 ->
                    process_buffer(Proto, State2);
                Other ->
                    Other
            end;
        {ok, FsmState1, Rest, Out} ->
            maybe_flush(State#st{
                fsm_state = FsmState1,
                pending = [Pending | Out],
                buffer = Rest
            });
        {stop, Reason, Out} ->
            {exit, Reason, State#st{pending = [Pending | Out]}};
        {throttle, MilliSecs, FsmState1, Rest, Out} ->
            erlang:send_after(MilliSecs, self(), restart_work),
            setopts(Socket, [{active, false}]),
            maybe_flush(State#st{
                fsm_state = FsmState1,
                pending = [Pending | Out],
                throttled = true,
                buffer = Rest
            });
        {error, Reason, Out} ->
            ?LOG_DEBUG(
                "[~p] parse error '~p' for data: ~p and  parser state: ~p",
                [Proto, Reason, Data, Buffer]
            ),
            parse_error(Reason, State#st{pending = [Pending | Out]});
        {error, Reason} ->
            ?LOG_DEBUG(
                "[~p] parse error '~p' for data: ~p and  parser state: ~p",
                [Proto, Reason, Data, Buffer]
            ),
            parse_error(Reason, State)
    end.

process_buffer(_Proto, #st{buffer = <<>>} = State) ->
    State;
process_buffer(
    Proto,
    #st{
        fsm_mod = FsmMod,
        fsm_state = FsmState,
        socket = Socket,
        pending = Pending,
        buffer = Buffer
    } = State
) ->
    handle_data(
        Buffer,
        Proto,
        FsmMod,
        FsmState,
        Socket,
        Pending,
        <<>>,
        State#st{buffer = <<>>}
    ).

%% This magic number is the tcp-over-ethernet MSS (1460)
%% The idea is that we want to flush just before exceeding the MSS.
-define(FLUSH_THRESHOLD, 1456).
maybe_flush(#st{pending = Pending} = State) ->
    case iolist_size(Pending) >= ?FLUSH_THRESHOLD of
        true ->
            internal_flush(State);
        false ->
            State
    end.

internal_flush(State) ->
    case send_pending(State) of
        {error, Reason} -> socket_error(Reason, State);
        #st{} = State1 -> State1
    end.

send_pending(#st{pending = Pending, socket = Socket} = State) ->
    case iolist_size(Pending) of
        0 ->
            State#st{pending = []};
        NrOfBytes ->
            case tcp_send(Socket, Pending) of
                ok ->
                    _ = vmq_metrics:incr_bytes_sent(NrOfBytes),
                    State#st{pending = []};
                {error, Reason} ->
                    {error, Reason}
            end
    end.

%% The connection failed (socket error or failed write). Tell the session,
%% then drop what is pending: the socket is broken, and the exit clause of
%% loop_/1 must not retry the write that failed.
socket_error(Reason, State) ->
    ok = disconnect_session(State),
    {exit, Reason, State#st{pending = []}}.

%% The client sent data that cannot be parsed (including a packet over the
%% size limit). Tell the session; the socket still works, so what is pending
%% is still sent by the exit clause of loop_/1.
parse_error(Reason, State) ->
    ok = disconnect_session(State),
    {exit, Reason, State}.

%% Tell the session that the connection ends, as the closed-socket clause
%% does, so that it hands its unacknowledged messages back to its queue
%% (vmq_queue:set_last_waiting_acks) and schedules the will before the
%% process exits. ?NORMAL_DISCONNECT is the one reason every FSM module
%% (vmq_mqtt_pre_init included) accepts; the DISCONNECT frame the MQTT 5 FSM
%% returns is dropped, as for a closed socket.
disconnect_session(#st{fsm_mod = FsmMod, fsm_state = FsmState}) ->
    _ = FsmMod:msg_in({disconnect, ?NORMAL_DISCONNECT}, FsmState),
    ok.

%% gen_tcp:send/2 does a selective receive of {inet_reply, Sock,
%% Status} to obtain the result. That is bad when it is called from
%% the writer since it requires scanning of the writers possibly quite
%% large message queue.
%%
%% So instead we lift the code from prim_inet:send/2, which is what
%% gen_tcp:send/2 calls, do the first half here and then just process
%% the result code in handle_message/3 as and when it arrives.
%%
%% This means we may end up happily sending data down a closed/broken
%% socket, but that's ok since a) data in the buffers will be lost in
%% any case (so qualitatively we are no worse off than if we used
%% gen_tcp:send/2), and b) we do detect the changed socket status
%% eventually, i.e. when we get round to handling the result code.
%%
%% Also note that the port has bounded buffers and port_command blocks
%% when these are full. So the fact that we process the result
%% asynchronously does not impact flow control.
tcp_send(Socket, Data) ->
    try
        tcp_send_(Socket, Data),
        ok
    catch
        error:Error ->
            {error, Error}
    end.

tcp_send_({ssl, Socket}, Data) ->
    case ssl:send(Socket, Data) of
        ok ->
            self() ! {inet_reply, Socket, ok},
            true;
        {error, Reason} ->
            erlang:error(Reason)
    end;
tcp_send_(Socket, Data) ->
    do_tcp_send(Socket, Data).

-if(?OTP_RELEASE >= 26).
do_tcp_send(Socket, Data) ->
    gen_tcp:send(Socket, Data).
-else.
do_tcp_send(Socket, Data) ->
    erlang:port_command(Socket, Data).
-endif.

system_continue(_, _, State) ->
    loop(State).

-spec system_terminate(any(), _, _, _) -> no_return().
system_terminate(Reason, _, _, State) ->
    teardown(State, Reason).

system_code_change(Misc, _, _, _) ->
    {ok, Misc}.
