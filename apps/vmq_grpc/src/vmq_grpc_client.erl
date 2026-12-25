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

%% @doc Calls the hooks of the gRPC provider over the connection pool.
-module(vmq_grpc_client).

-include_lib("kernel/include/logger.hrl").

-export([
    init/0,
    endpoint/0,
    call/3,
    call/4,
    cast/3,
    report/2,
    register_conn/1,
    unregister_conn/1,
    connections/0
]).

-define(POOL, vmq_grpc_pool).
-define(PB, vmq_grpc_exhook_pb).
-define(MAX_ATTEMPTS, 3).

-type endpoint() :: #{
    host := string(),
    port := inet:port_number(),
    scheme := binary(),
    authority := binary(),
    transport := tcp | ssl,
    ssl_opts => [ssl:tls_client_option()]
}.
-type error_reason() :: vmq_grpc_conn:error_reason() | {encode, term()} | {decode, term()}.
-export_type([endpoint/0, error_reason/0]).

-spec init() -> ok.
init() ->
    ?POOL = ets:new(?POOL, [public, named_table, {read_concurrency, true}]),
    ok.

%%%===================================================================
%%% Pool
%%%===================================================================
%% Only established connections are registered.
-spec register_conn(pos_integer()) -> ok.
register_conn(Idx) ->
    true = ets:insert(?POOL, {Idx, self()}),
    ok.

-spec unregister_conn(pos_integer()) -> ok.
unregister_conn(Idx) ->
    true = ets:delete(?POOL, Idx),
    ok.

-spec connections() -> non_neg_integer().
connections() ->
    case ets:info(?POOL, size) of
        undefined -> 0;
        Size -> Size
    end.

%% The calls for a client always use the same connection, as long as it's up.
pick_conn(Key) ->
    Size = application:get_env(vmq_grpc, pool_size, 8),
    pick_conn(erlang:phash2(Key, Size), Size, Size).

pick_conn(_Idx, _Size, 0) ->
    {error, unavailable};
pick_conn(Idx, Size, N) ->
    try ets:lookup(?POOL, Idx + 1) of
        [{_, Pid}] -> {ok, Pid};
        [] -> pick_conn((Idx + 1) rem Size, Size, N - 1)
    catch
        %% the plugin is being stopped
        error:badarg -> {error, unavailable}
    end.

%%%===================================================================
%%% Calls
%%%===================================================================
-spec call(atom(), term(), map()) -> {ok, map()} | {error, error_reason()}.
call(Hook, Key, Req) ->
    call(Hook, Key, Req, deadline()).

-spec call(atom(), term(), map(), integer()) -> {ok, map()} | {error, error_reason()}.
call(Hook, Key, Req, Deadline) ->
    Result =
        maybe
            {ok, {Path, Body}} ?= encode(Hook, Req),
            {ok, Resp} ?= call_conn(Key, Path, Body, Deadline, ?MAX_ATTEMPTS),
            decode(Hook, Resp)
        end,
    report(Hook, Result),
    Result.

%% A connection which is gone, or is about to, was unregistered, thus the next
%% attempt uses another one.
call_conn(_Key, _Path, _Body, _Deadline, 0) ->
    {error, unavailable};
call_conn(Key, Path, Body, Deadline, Attempts) ->
    maybe
        {ok, Pid} ?= pick_conn(Key),
        {error, not_sent} ?= vmq_grpc_conn:call(Pid, Path, Body, Deadline),
        call_conn(Key, Path, Body, Deadline, Attempts - 1)
    end.

-spec cast(atom(), term(), map()) -> ok.
cast(Hook, Key, Req) ->
    maybe
        {ok, Pid} ?= pick_conn(Key),
        {ok, PathAndBody} ?= encode(Hook, Req),
        vmq_grpc_conn:cast(Pid, Hook, PathAndBody, deadline())
    else
        {error, _} = Error -> report(Hook, Error)
    end.

%% @doc Accounts for the result of a call.
-spec report(atom(), {ok, term()} | {error, error_reason()}) -> ok.
report(Hook, Result) ->
    vmq_grpc_metrics:incr(Hook, requests),
    case Result of
        {ok, _} ->
            ok;
        {error, Reason} ->
            vmq_grpc_metrics:incr(Hook, errors),
            %% These can happen for every message while the provider is down or
            %% slow. This is what the metrics are for.
            Level =
                case lists:member(Reason, [not_sent, unavailable, overloaded, timeout]) of
                    true -> debug;
                    false -> warning
                end,
            ?LOG(Level, "gRPC hook ~p failed due to ~p", [Hook, Reason])
    end.

deadline() ->
    erlang:monotonic_time(millisecond) + application:get_env(vmq_grpc, request_timeout, 5000).

encode(Hook, Req) ->
    {Method, ReqMsg, _RespMsg} = rpc(Hook),
    try ?PB:encode_msg(Req#{meta => meta()}, ReqMsg) of
        Body -> {ok, {<<"/emqx.exhook.v2.HookProvider/", Method/binary>>, Body}}
    catch
        %% Protobuf strings must be valid UTF-8, which e.g. an MQTT password
        %% doesn't have to be. Leave the value out, it might be a secret.
        error:_ -> {error, {encode, ReqMsg}}
    end.

decode(Hook, Bin) ->
    {_Method, _ReqMsg, RespMsg} = rpc(Hook),
    try
        {ok, ?PB:decode_msg(Bin, RespMsg)}
    catch
        error:_ -> {error, {decode, RespMsg}}
    end.

meta() ->
    #{
        node => atom_to_binary(node()),
        version => vmq_grpc_provider:version(),
        sysdescr => <<"VerneMQ">>,
        cluster_name => <<"vernemq">>
    }.

rpc('provider.loaded') ->
    {<<"OnProviderLoaded">>, 'ProviderLoadedRequest', 'LoadedResponse'};
rpc('provider.unloaded') ->
    {<<"OnProviderUnloaded">>, 'ProviderUnloadedRequest', 'EmptySuccess'};
rpc('client.connect') ->
    {<<"OnClientConnect">>, 'ClientConnectRequest', 'EmptySuccess'};
rpc('client.connected') ->
    {<<"OnClientConnected">>, 'ClientConnectedRequest', 'EmptySuccess'};
rpc('client.disconnected') ->
    {<<"OnClientDisconnected">>, 'ClientDisconnectedRequest', 'EmptySuccess'};
rpc('client.authenticate') ->
    {<<"OnClientAuthenticate">>, 'ClientAuthenticateRequest', 'ValuedResponse'};
rpc('client.authorize') ->
    {<<"OnClientAuthorize">>, 'ClientAuthorizeRequest', 'ValuedResponse'};
rpc('client.subscribe') ->
    {<<"OnClientSubscribe">>, 'ClientSubscribeRequest', 'EmptySuccess'};
rpc('client.unsubscribe') ->
    {<<"OnClientUnsubscribe">>, 'ClientUnsubscribeRequest', 'EmptySuccess'};
rpc('session.subscribed') ->
    {<<"OnSessionSubscribed">>, 'SessionSubscribedRequest', 'EmptySuccess'};
rpc('session.unsubscribed') ->
    {<<"OnSessionUnsubscribed">>, 'SessionUnsubscribedRequest', 'EmptySuccess'};
rpc('session.terminated') ->
    {<<"OnSessionTerminated">>, 'SessionTerminatedRequest', 'EmptySuccess'};
rpc('message.publish') ->
    {<<"OnMessagePublish">>, 'MessagePublishRequest', 'ValuedResponse'};
rpc('message.delivered') ->
    {<<"OnMessageDelivered">>, 'MessageDeliveredRequest', 'EmptySuccess'};
rpc('message.dropped') ->
    {<<"OnMessageDropped">>, 'MessageDroppedRequest', 'EmptySuccess'}.

%%%===================================================================
%%% Endpoint
%%%===================================================================
-spec endpoint() -> endpoint().
endpoint() ->
    {ok, Url} = application:get_env(vmq_grpc, endpoint),
    #{scheme := Scheme, host := Host} = Parsed = uri_string:parse(Url),
    {Transport, DefaultPort} =
        case Scheme of
            "http" -> {tcp, 80};
            "https" -> {ssl, 443}
        end,
    Port = maps:get(port, Parsed, DefaultPort),
    Endpoint = #{
        host => Host,
        port => Port,
        scheme => list_to_binary(Scheme),
        authority => iolist_to_binary([authority_host(Host), $:, integer_to_list(Port)]),
        transport => Transport
    },
    case Transport of
        tcp -> Endpoint;
        ssl -> Endpoint#{ssl_opts => ssl_opts()}
    end.

authority_host(Host) ->
    case inet:parse_ipv6strict_address(Host) of
        {ok, _} -> [$[, Host, $]];
        {error, _} -> Host
    end.

ssl_opts() ->
    Verify =
        case application:get_env(vmq_grpc, verify_peer, true) of
            true ->
                [
                    {verify, verify_peer},
                    {customize_hostname_check, [
                        {match_fun, public_key:pkix_verify_hostname_match_fun(https)}
                    ]}
                    | ca_opts()
                ];
            false ->
                [{verify, verify_none}]
        end,
    Verify ++ file_opt(certfile, certfile) ++ file_opt(keyfile, keyfile) ++
        file_opt(keyfile_password, password).

ca_opts() ->
    case file_opt(cafile, cacertfile) of
        [] -> [{cacerts, public_key:cacerts_get()}];
        Opts -> Opts
    end.

file_opt(Key, SslKey) ->
    case application:get_env(vmq_grpc, Key, "") of
        "" -> [];
        Val -> [{SslKey, Val}]
    end.
