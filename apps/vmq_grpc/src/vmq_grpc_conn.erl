%% Copyright 2026 Octavo Labs/VerneMQ (https://vernemq.com/)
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

%% @doc One HTTP/2 connection to the gRPC provider, carrying unary calls.
%%
%% Calls are multiplexed over the connection. This process owns all streams, so
%% a session process only ever sees the reply to its own `gen_server:call/3',
%% and never a late HTTP/2 message.
%%
%% Every call has a deadline and the number of pending calls is bounded, so a
%% slow or dead provider makes calls fail instead of blocking sessions or
%% growing queues without limit.
%% @end
-module(vmq_grpc_conn).

-include_lib("kernel/include/logger.hrl").

-behaviour(gen_server).

-export([start_link/1, call/4, cast/4]).

-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(CONNECT_TIMEOUT, 5000).
-define(REFUSED_RETRY_INTERVAL, 10).
-define(MIN_BACKOFF, 200).
-define(MAX_BACKOFF, 10000).
%% h2 refuses to buffer more than this per stream in a non-blocking send.
-define(MAX_NON_BLOCKING_SEND, 1000000).
-define(MAX_RESPONSE_SIZE, 16777216).

%% `not_sent' means that the provider hasn't processed the call, and that it can
%% safely be repeated.
-type error_reason() ::
    not_sent
    | unavailable
    | overloaded
    | timeout
    | {http_status, integer()}
    | {grpc_status, integer(), binary()}
    | {malformed_response, term()}
    | {stream_reset, term()}.
-export_type([error_reason/0]).

-record(call, {
    reply_to :: {call, gen_server:from()} | {cast, atom()},
    path :: binary(),
    body :: binary(),
    deadline :: integer(),
    timer :: reference(),
    stream :: undefined | non_neg_integer(),
    status :: undefined | integer(),
    headers = [] :: [{binary(), binary()}],
    data = <<>> :: binary()
}).

-record(state, {
    idx :: pos_integer(),
    endpoint :: vmq_grpc_client:endpoint(),
    max_pending :: pos_integer(),
    request_timeout :: pos_integer(),
    conn :: undefined | pid(),
    monitor :: undefined | reference(),
    draining = false :: boolean(),
    backoff = ?MIN_BACKOFF :: pos_integer(),
    last_rx = 0 :: integer(),
    calls = #{} :: #{reference() => #call{}},
    streams = #{} :: #{non_neg_integer() => reference()},
    %% calls waiting for a free stream
    waiting = queue:new() :: queue:queue(reference())
}).

%%%===================================================================
%%% API
%%%===================================================================
-spec start_link(pos_integer()) -> {ok, pid()} | ignore | {error, term()}.
start_link(Idx) ->
    gen_server:start_link(?MODULE, [Idx], []).

%% @doc Calls `Path' and waits for the response message until `Deadline', given
%% in native `erlang:monotonic_time(millisecond)'.
-spec call(pid(), binary(), binary(), integer()) -> {ok, binary()} | {error, error_reason()}.
call(Pid, Path, Body, Deadline) ->
    %% The connection process replies `{error, timeout}' itself. The margin is
    %% for the case where it can't.
    Timeout = max(0, Deadline - now_ms()) + 100,
    try
        gen_server:call(Pid, {unary, Path, Body, Deadline}, Timeout)
    catch
        exit:{timeout, _} -> {error, timeout};
        exit:_ -> {error, unavailable}
    end.

%% @doc Calls `Path' without waiting for, or reporting, the response.
-spec cast(pid(), atom(), {binary(), binary()}, integer()) -> ok.
cast(Pid, Hook, {Path, Body}, Deadline) ->
    gen_server:cast(Pid, {unary, Hook, Path, Body, Deadline}).

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================
init([Idx]) ->
    process_flag(trap_exit, true),
    State = #state{
        idx = Idx,
        endpoint = vmq_grpc_client:endpoint(),
        max_pending = application:get_env(vmq_grpc, max_pending_requests, 5000),
        request_timeout = application:get_env(vmq_grpc, request_timeout, 5000)
    },
    {ok, State, {continue, connect}}.

handle_continue(connect, State) ->
    {noreply, connect(State)}.

handle_call({unary, Path, Body, Deadline}, From, State) ->
    {noreply, new_call({call, From}, Path, Body, Deadline, State)}.

handle_cast({unary, Hook, Path, Body, Deadline}, State) ->
    {noreply, new_call({cast, Hook}, Path, Body, Deadline, State)}.

handle_info({h2, Conn, Event}, #state{conn = Conn} = State) when Conn =/= undefined ->
    {noreply, handle_h2(Event, State#state{last_rx = now_ms()})};
handle_info({'DOWN', Monitor, process, _Conn, Reason}, #state{monitor = Monitor} = State) ->
    %% It crashed, otherwise we'd have got a `closed' event
    {noreply, handle_h2({closed, Reason}, State)};
handle_info({timeout, _Timer, {deadline, Ref}}, State) ->
    {noreply, handle_deadline(Ref, State)};
handle_info(connect, #state{conn = undefined} = State) ->
    {noreply, connect(State)};
handle_info(send_waiting, #state{conn = Conn} = State) when Conn =/= undefined ->
    {noreply, send_waiting(State)};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #state{idx = Idx, conn = Conn}) ->
    vmq_grpc_client:unregister_conn(Idx),
    close(Conn).

%%%===================================================================
%%% Connection handling
%%%===================================================================
connect(#state{idx = Idx, endpoint = Endpoint} = State) ->
    case open(Endpoint) of
        {ok, Conn} ->
            vmq_grpc_metrics:incr(connects),
            vmq_grpc_client:register_conn(Idx),
            vmq_grpc_provider:connection_up(),
            State#state{
                conn = Conn,
                monitor = erlang:monitor(process, Conn),
                draining = false,
                backoff = ?MIN_BACKOFF,
                last_rx = now_ms()
            };
        {error, Reason} ->
            vmq_grpc_metrics:incr(connect_errors),
            #{host := Host, port := Port} = Endpoint,
            %% one of them is enough to tell
            Level =
                case Idx of
                    1 -> warning;
                    _ -> debug
                end,
            ?LOG(Level, "can't connect to gRPC provider ~s:~p due to ~p", [Host, Port, Reason]),
            schedule_connect(State)
    end.

%% h2:connect/3 doesn't let us set `nodelay'. A request takes two writes, and
%% Nagle's algorithm would hold back the second one until the first one is
%% acknowledged, which adds up to 40ms to every call.
open(#{transport := Transport, host := Host, port := Port} = Endpoint) ->
    TcpOpts = [
        binary,
        {active, false},
        {nodelay, true},
        {keepalive, true},
        {send_timeout, ?CONNECT_TIMEOUT},
        {send_timeout_close, true}
    ],
    maybe
        {ok, Socket} ?= open_socket(Transport, host(Host), Port, TcpOpts, Endpoint),
        start_h2(Transport, Socket)
    end.

open_socket(tcp, Host, Port, TcpOpts, _Endpoint) ->
    gen_tcp:connect(Host, Port, TcpOpts, ?CONNECT_TIMEOUT);
open_socket(ssl, Host, Port, TcpOpts, #{ssl_opts := SslOpts}) ->
    Opts = TcpOpts ++ [{alpn_advertised_protocols, [<<"h2">>]} | SslOpts],
    maybe
        {ok, Socket} ?= ssl:connect(Host, Port, Opts, ?CONNECT_TIMEOUT),
        case ssl:negotiated_protocol(Socket) of
            {ok, <<"h2">>} ->
                {ok, Socket};
            _ ->
                _ = ssl:close(Socket),
                {error, http2_not_supported}
        end
    end.

start_h2(Transport, Socket) ->
    Opts = #{max_body_size => ?MAX_RESPONSE_SIZE, notify_stream_available => true},
    {ok, Conn} = h2_connection:start(client, Socket, self(), Opts),
    try
        ok = controlling_process(Transport, Socket, Conn),
        _ = h2_connection:activate(Conn),
        ok = h2_connection:wait_connected(Conn, ?CONNECT_TIMEOUT),
        {ok, Conn}
    catch
        _:Reason ->
            close(Conn),
            {error, Reason}
    end.

controlling_process(tcp, Socket, Pid) -> gen_tcp:controlling_process(Socket, Pid);
controlling_process(ssl, Socket, Pid) -> ssl:controlling_process(Socket, Pid).

%% As a tuple, IPv6 addresses are supported as well.
host(Host) ->
    case inet:parse_address(Host) of
        {ok, Addr} -> Addr;
        {error, _} -> Host
    end.

schedule_connect(#state{backoff = Backoff} = State) ->
    %% The jitter keeps the connections of all nodes from reconnecting at once.
    _ = erlang:send_after(Backoff div 2 + rand:uniform(Backoff), self(), connect),
    State#state{backoff = min(Backoff * 2, ?MAX_BACKOFF)}.

disconnected(#state{idx = Idx, conn = Conn, monitor = Monitor, calls = Calls} = State) ->
    _ = erlang:demonitor(Monitor, [flush]),
    vmq_grpc_client:unregister_conn(Idx),
    vmq_grpc_provider:connection_down(),
    close(Conn),
    maps:foreach(
        fun
            (_Ref, #call{stream = undefined} = Call) -> reply(Call, {error, not_sent});
            (_Ref, Call) -> reply(Call, {error, unavailable})
        end,
        Calls
    ),
    schedule_connect(State#state{
        conn = undefined,
        monitor = undefined,
        calls = #{},
        streams = #{},
        waiting = queue:new()
    }).

close(undefined) ->
    ok;
close(Conn) ->
    %% h2:close/1 would wait for a connection which is stuck in a send. The
    %% socket is closed along with its owner.
    exit(Conn, kill),
    ok.

%%%===================================================================
%%% Calls
%%%===================================================================
new_call(ReplyTo, _Path, _Body, _Deadline, #state{conn = Conn, draining = Draining} = State) when
    Conn =:= undefined; Draining
->
    reply(ReplyTo, {error, not_sent}),
    State;
new_call(ReplyTo, Path, Body, Deadline, #state{calls = Calls} = State) ->
    HasExpired = Deadline =< now_ms(),
    IsOverloaded = map_size(Calls) >= max_pending(ReplyTo, State),
    if
        HasExpired ->
            %% The caller has given up already
            reply(ReplyTo, {error, timeout}),
            State;
        IsOverloaded ->
            reply(ReplyTo, {error, overloaded}),
            State;
        true ->
            accept_call(ReplyTo, Path, Body, Deadline, State)
    end.

%% Notifications, e.g. of many clients which disconnect at once, must not leave
%% those without a chance who wait for a decision.
max_pending({call, _}, #state{max_pending = Max}) -> Max;
max_pending({cast, _}, #state{max_pending = Max}) -> Max div 2.

accept_call(ReplyTo, Path, Body, Deadline, #state{waiting = Waiting} = State) ->
    Ref = make_ref(),
    Timer = erlang:start_timer(Deadline, self(), {deadline, Ref}, [{abs, true}]),
    Call = #call{
        reply_to = ReplyTo, path = Path, body = Body, deadline = Deadline, timer = Timer
    },
    State1 = put_call(Ref, Call, State),
    case queue:is_empty(Waiting) of
        true -> send(Ref, Call, State1);
        false -> State1#state{waiting = queue:in(Ref, Waiting)}
    end.

send(Ref, #call{body = Body} = Call, #state{conn = Conn, waiting = Waiting} = State) ->
    try h2:request(Conn, headers(Call, State), #{end_stream => false}) of
        {ok, Sid} ->
            State1 = put_call(Ref, Call#call{stream = Sid}, State),
            State2 = State1#state{streams = maps:put(Sid, Ref, State1#state.streams)},
            Frame = <<0, (byte_size(Body)):32, Body/binary>>,
            case send_body(Conn, Sid, Frame) of
                ok -> State2;
                {error, Reason} -> finish(Ref, {error, {stream_reset, Reason}}, State2)
            end;
        {error, max_streams_exceeded} ->
            State#state{waiting = queue:in_r(Ref, Waiting)};
        {error, _Reason} ->
            %% the connection is about to go away
            finish(Ref, {error, not_sent}, State)
    catch
        exit:_ ->
            finish(Ref, {error, unavailable}, State)
    end.

send_body(Conn, Sid, Frame) when byte_size(Frame) =< ?MAX_NON_BLOCKING_SEND ->
    h2:send_data(Conn, Sid, Frame, true);
send_body(Conn, Sid, Frame) ->
    %% A blocking send has no limit on the size. We don't want to wait though,
    %% and data which could not be sent in time remains queued.
    case h2:send_data(Conn, Sid, Frame, true, #{block => 1}) of
        {error, timeout} -> ok;
        Ret -> Ret
    end.

headers(#call{path = Path, deadline = Deadline}, #state{endpoint = Endpoint}) ->
    #{scheme := Scheme, authority := Authority} = Endpoint,
    Timeout = max(1, Deadline - now_ms()),
    [
        {<<":method">>, <<"POST">>},
        {<<":scheme">>, Scheme},
        {<<":path">>, Path},
        {<<":authority">>, Authority},
        {<<"te">>, <<"trailers">>},
        {<<"content-type">>, <<"application/grpc">>},
        {<<"grpc-timeout">>, <<(integer_to_binary(Timeout))/binary, "m">>},
        {<<"user-agent">>, <<"vernemq-vmq_grpc">>}
    ].

send_waiting(#state{waiting = Waiting, calls = Calls, streams = Streams} = State) ->
    case queue:out(Waiting) of
        {empty, _} ->
            State;
        {{value, Ref}, Rest} ->
            State1 = State#state{waiting = Rest},
            case Calls of
                #{Ref := Call} ->
                    State2 = send(Ref, Call, State1),
                    %% stop once there's no free stream anymore
                    case map_size(State2#state.streams) > map_size(Streams) of
                        true -> send_waiting(State2);
                        false -> State2
                    end;
                _ ->
                    %% has timed out
                    send_waiting(State1)
            end
    end.

handle_deadline(Ref, #state{conn = Conn, calls = Calls} = State) ->
    case Calls of
        #{Ref := #call{stream = Sid}} ->
            #state{last_rx = LastRx, request_timeout = Timeout} = State,
            case now_ms() - LastRx > 2 * Timeout of
                true ->
                    %% We're waiting, and nothing at all has been received for
                    %% long. The provider's host is likely gone.
                    ?LOG_WARNING("gRPC provider doesn't respond, reconnecting"),
                    disconnected(finish(Ref, {error, timeout}, State));
                false ->
                    _ = [catch h2:cancel(Conn, Sid) || Sid =/= undefined],
                    finish(Ref, {error, timeout}, State)
            end;
        _ ->
            State
    end.

finish(Ref, Result, #state{calls = Calls, streams = Streams} = State) ->
    {Call, Calls1} = maps:take(Ref, Calls),
    _ = erlang:cancel_timer(Call#call.timer),
    reply(Call, Result),
    State#state{calls = Calls1, streams = maps:remove(Call#call.stream, Streams)}.

reply(#call{reply_to = ReplyTo}, Result) ->
    reply(ReplyTo, Result);
reply({call, From}, Result) ->
    gen_server:reply(From, Result);
reply({cast, Hook}, Result) ->
    vmq_grpc_client:report(Hook, Result).

put_call(Ref, Call, #state{calls = Calls} = State) ->
    State#state{calls = Calls#{Ref => Call}}.

%%%===================================================================
%%% HTTP/2 events
%%%===================================================================
handle_h2({response, Sid, Status, Headers}, State) ->
    update_call(Sid, fun(Call) -> Call#call{status = Status, headers = Headers} end, State);
handle_h2({data, Sid, Data, EndStream}, State) ->
    State1 = update_call(
        Sid,
        fun(#call{data = Acc} = Call) -> Call#call{data = <<Acc/binary, Data/binary>>} end,
        State
    ),
    case EndStream of
        true ->
            %% "Trailers-Only": the gRPC status is in the response headers
            complete(Sid, fun(Call) -> result(Call, Call#call.headers) end, State1);
        false ->
            State1
    end;
handle_h2({trailers, Sid, Trailers}, State) ->
    complete(Sid, fun(Call) -> result(Call, Trailers) end, State);
handle_h2({stream_reset, Sid, refused_stream}, #state{streams = Streams} = State) ->
    %% The server hasn't processed it. This happens at its limit of concurrent
    %% streams, as both sides don't agree on their number at all times.
    case maps:take(Sid, Streams) of
        {Ref, Streams1} ->
            #state{calls = Calls, waiting = Waiting} = State,
            _ = erlang:send_after(?REFUSED_RETRY_INTERVAL, self(), send_waiting),
            State#state{
                calls = maps:update_with(Ref, fun(C) -> C#call{stream = undefined} end, Calls),
                streams = Streams1,
                waiting = queue:in_r(Ref, Waiting)
            };
        error ->
            State
    end;
handle_h2({stream_reset, Sid, Reason}, State) ->
    complete(Sid, fun(_Call) -> {error, {stream_reset, Reason}} end, State);
handle_h2(stream_available, State) ->
    send_waiting(State);
handle_h2({goaway, LastSid, _Reason}, #state{idx = Idx, calls = Calls} = State) ->
    %% New calls go elsewhere, as do the ones the server won't process anymore.
    %% The others may complete.
    vmq_grpc_client:unregister_conn(Idx),
    State1 = maps:fold(
        fun
            (Ref, #call{stream = Sid}, Acc) when Sid =:= undefined; Sid > LastSid ->
                finish(Ref, {error, not_sent}, Acc);
            (_Ref, _Call, Acc) ->
                Acc
        end,
        State#state{draining = true, waiting = queue:new()},
        Calls
    ),
    maybe_drained(State1);
handle_h2({closed, Reason}, State) ->
    ?LOG_INFO("connection to gRPC provider closed due to ~p", [Reason]),
    disconnected(State);
handle_h2(_Event, State) ->
    State.

update_call(Sid, Fun, #state{streams = Streams, calls = Calls} = State) ->
    case Streams of
        #{Sid := Ref} -> State#state{calls = maps:update_with(Ref, Fun, Calls)};
        _ -> State
    end.

complete(Sid, ResultFun, #state{streams = Streams, calls = Calls} = State) ->
    case Streams of
        #{Sid := Ref} ->
            Result = ResultFun(maps:get(Ref, Calls)),
            maybe_drained(send_waiting(finish(Ref, Result, State)));
        _ ->
            State
    end.

maybe_drained(#state{draining = true, calls = Calls} = State) when map_size(Calls) =:= 0 ->
    disconnected(State);
maybe_drained(State) ->
    State.

result(#call{status = 200, data = Data}, Headers) ->
    case proplists:get_value(<<"grpc-status">>, Headers) of
        <<"0">> ->
            case Data of
                <<0, Len:32, Msg:Len/binary>> -> {ok, Msg};
                _ -> {error, {malformed_response, invalid_frame}}
            end;
        undefined ->
            {error, {malformed_response, no_grpc_status}};
        Status ->
            Msg = proplists:get_value(<<"grpc-message">>, Headers, <<>>),
            try
                {error, {grpc_status, binary_to_integer(Status), Msg}}
            catch
                error:badarg -> {error, {malformed_response, invalid_grpc_status}}
            end
    end;
result(#call{status = Status}, _Headers) when is_integer(Status) ->
    {error, {http_status, Status}};
result(_Call, _Headers) ->
    {error, {malformed_response, no_response_headers}}.

now_ms() ->
    erlang:monotonic_time(millisecond).
