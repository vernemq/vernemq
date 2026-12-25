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

-module(vmq_grpc_metrics).

-export([init/0, incr/1, incr/2, metrics/0, hooks/0]).

-type global_counter() ::
    connects | connect_errors | authz_cache_hits | authz_cache_misses.
-type hook_counter() :: requests | errors.

-spec init() -> ok.
init() ->
    Size = length(global_counters()) + length(all_hooks()) * length(hook_counters()),
    persistent_term:put(?MODULE, {counters:new(Size, [write_concurrency]), indices()}).

-spec incr(global_counter()) -> ok.
incr(Counter) ->
    incr_key(Counter).

-spec incr(atom(), hook_counter()) -> ok.
incr(Hook, Counter) ->
    incr_key({Hook, Counter}).

incr_key(Key) ->
    {Ref, #{Key := Idx}} = persistent_term:get(?MODULE),
    counters:add(Ref, Idx, 1).

%% @doc The hooks a provider can ask for.
-spec hooks() -> [atom()].
hooks() ->
    [
        'client.connect',
        'client.connected',
        'client.disconnected',
        'client.authenticate',
        'client.authorize',
        'client.subscribe',
        'client.unsubscribe',
        'session.subscribed',
        'session.unsubscribed',
        'session.terminated',
        'message.publish',
        'message.delivered',
        'message.dropped'
    ].

-spec metrics() -> [{atom(), [], atom(), atom(), binary(), non_neg_integer()}].
metrics() ->
    {Ref, Indices} = persistent_term:get(?MODULE),
    Connections = {
        gauge,
        [],
        grpc_connections,
        grpc_connections,
        <<"The number of established connections to the gRPC provider.">>,
        vmq_grpc_client:connections()
    },
    [
        Connections
        | [
            begin
                {Name, Description} = describe(Key),
                {counter, [], Name, Name, Description, counters:get(Ref, Idx)}
            end
         || {Key, Idx} <- lists:keysort(2, maps:to_list(Indices))
        ]
    ].

describe(connects) ->
    {grpc_connects, <<"The number of connections established to the gRPC provider.">>};
describe(connect_errors) ->
    {grpc_connect_errors, <<"The number of failed attempts to connect to the gRPC provider.">>};
describe(authz_cache_hits) ->
    {grpc_authz_cache_hits, <<"The number of gRPC authorization cache hits.">>};
describe(authz_cache_misses) ->
    {grpc_authz_cache_misses, <<"The number of gRPC authorization cache misses.">>};
describe({Hook, Counter}) ->
    HookName = atom_to_binary(Hook),
    Name = iolist_to_binary([
        "grpc_", binary:replace(HookName, <<".">>, <<"_">>), $_, atom_to_binary(Counter)
    ]),
    Description =
        case Counter of
            requests -> [<<"The number of ">>, HookName, <<" gRPC calls.">>];
            errors -> [<<"The number of failed ">>, HookName, <<" gRPC calls.">>]
        end,
    {binary_to_atom(Name), iolist_to_binary(Description)}.

indices() ->
    Keys = global_counters() ++ [{H, C} || H <- all_hooks(), C <- hook_counters()],
    maps:from_list(lists:zip(Keys, lists:seq(1, length(Keys)))).

global_counters() ->
    [connects, connect_errors, authz_cache_hits, authz_cache_misses].

hook_counters() ->
    [requests, errors].

all_hooks() ->
    ['provider.loaded', 'provider.unloaded' | hooks()].
