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

%% @doc Unary calls to an endpoint, over its pool of connections.
-module(vmq_grpc_client).

-export([
    init/0,
    pool_size/0,
    call/5,
    call_encoded/5,
    register_conn/1,
    unregister_conn/1,
    connections/0,
    connections/1
]).

-define(POOL, ?MODULE).
-define(PB, vmq_grpc_pb).
-define(MAX_ATTEMPTS, 3).

-type error_reason() :: vmq_grpc_conn:error_reason() | encode | decode.
-export_type([error_reason/0]).

-spec init() -> ok.
init() ->
    ?POOL = ets:new(?POOL, [public, named_table, {read_concurrency, true}]),
    ok.

-spec pool_size() -> pos_integer().
pool_size() ->
    application:get_env(vmq_grpc, pool_size, 8).

%%%===================================================================
%%% Pool
%%%===================================================================
%% @doc Only established connections are registered.
-spec register_conn({vmq_grpc_endpoint:url(), pos_integer()}) -> ok.
register_conn(Id) ->
    true = ets:insert(?POOL, {Id, self()}),
    ok.

-spec unregister_conn({vmq_grpc_endpoint:url(), pos_integer()}) -> ok.
unregister_conn(Id) ->
    true = ets:delete(?POOL, Id),
    ok.

%% @doc The number of established connections.
-spec connections() -> non_neg_integer().
connections() ->
    case ets:info(?POOL, size) of
        undefined -> 0;
        Size -> Size
    end.

-spec connections(vmq_grpc_endpoint:url()) -> non_neg_integer().
connections(Url) ->
    length([Idx || Idx <- lists:seq(1, pool_size()), ets:member(?POOL, {Url, Idx})]).

%% The calls with a key always use the same connection, as long as it's up.
pick_conn(Url, Key) ->
    Size = pool_size(),
    pick_conn(Url, erlang:phash2(Key, Size), Size, Size).

pick_conn(_Url, _Idx, _Size, 0) ->
    {error, not_sent};
pick_conn(Url, Idx, Size, N) ->
    try ets:lookup(?POOL, {Url, Idx + 1}) of
        [{_, Pid}] -> {ok, Pid};
        [] -> pick_conn(Url, (Idx + 1) rem Size, Size, N - 1)
    catch
        %% the plugin is being stopped
        error:badarg -> {error, not_sent}
    end.

%%%===================================================================
%%% Calls
%%%===================================================================
%% @doc `Rpc' is the name of the call, without the `Request' and `Response' of its messages.
-spec call(vmq_grpc_endpoint:url(), atom(), term(), map(), pos_integer()) ->
    {ok, map()} | {error, error_reason()}.
call(Url, Rpc, Key, Req, Timeout) ->
    #{input := Input, output := Output} = ?PB:find_rpc_def('HookService', Rpc),
    maybe
        {ok, Body} ?= encode(Req, Input),
        {ok, Resp} ?= call_encoded(Url, Rpc, Key, Body, Timeout),
        decode(Resp, Output)
    end.

-spec call_encoded(vmq_grpc_endpoint:url(), atom(), term(), binary(), pos_integer()) ->
    {ok, binary()} | {error, vmq_grpc_conn:error_reason()}.
call_encoded(Url, Rpc, Key, Body, Timeout) ->
    Path = <<"/vernemq.hooks.v1.HookService/", (atom_to_binary(Rpc))/binary>>,
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    call_conn(Url, Key, Path, Body, Deadline, ?MAX_ATTEMPTS).

%% A connection which is gone, or is about to, was unregistered, thus the next
%% attempt uses another one.
call_conn(_Url, _Key, _Path, _Body, _Deadline, 0) ->
    {error, not_sent};
call_conn(Url, Key, Path, Body, Deadline, Attempts) ->
    maybe
        {ok, Pid} ?= pick_conn(Url, Key),
        {error, not_sent} ?= vmq_grpc_conn:call(Pid, Path, Body, Deadline),
        call_conn(Url, Key, Path, Body, Deadline, Attempts - 1)
    end.

encode(Msg, Type) ->
    try
        {ok, ?PB:encode_msg(Msg, Type)}
    catch
        %% Protobuf strings must be valid UTF-8, which e.g. an MQTT 3 user name
        %% doesn't have to be. The reason has the value, which might be a secret.
        error:_ -> {error, encode}
    end.

decode(Bin, Type) ->
    try
        {ok, ?PB:decode_msg(Bin, Type)}
    catch
        error:_ -> {error, decode}
    end.
