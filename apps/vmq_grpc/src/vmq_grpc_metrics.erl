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

-export([init/0, incr/1, incr/2, metrics/0]).

-type hook_counter() :: requests | errors.

-spec init() -> ok.
init() ->
    Keys = keys(),
    Indices = maps:from_list(lists:zip(Keys, lists:seq(1, length(Keys)))),
    persistent_term:put(?MODULE, {counters:new(length(Keys), [write_concurrency]), Indices}).

%% @doc Adds one to a general counter.
-spec incr(atom()) -> ok.
incr(Counter) ->
    incr_key(Counter, 1).

%% @doc Adds to a general counter, or one to a counter of a hook.
-spec incr(atom(), non_neg_integer() | hook_counter()) -> ok.
incr(Counter, N) when is_integer(N) ->
    incr_key(Counter, N);
incr(Hook, Counter) ->
    incr_key({Hook, Counter}, 1).

incr_key(Key, N) ->
    {Ref, #{Key := Idx}} = persistent_term:get(?MODULE),
    counters:add(Ref, Idx, N).

-spec metrics() -> [{counter | gauge, [], atom(), atom(), binary(), non_neg_integer()}].
metrics() ->
    {Ref, Indices} = persistent_term:get(?MODULE),
    Connections = {
        gauge,
        [],
        grpc_connections,
        grpc_connections,
        <<"The number of established connections to gRPC endpoints.">>,
        vmq_grpc_client:connections()
    },
    Counters = [
        begin
            {Name, Description} = describe(Key),
            {counter, [], Name, Name, Description, counters:get(Ref, maps:get(Key, Indices))}
        end
     || Key <- keys()
    ],
    [Connections | Counters].

describe(connects) ->
    {grpc_connects, <<"The number of connections established to gRPC endpoints.">>};
describe(connect_errors) ->
    {grpc_connect_errors, <<"The number of failed attempts to connect to a gRPC endpoint.">>};
describe(cache_hits) ->
    {grpc_cache_hits, <<"The number of decisions taken from the cache.">>};
describe(events_sent) ->
    {grpc_events_sent, <<"The number of events sent to gRPC endpoints.">>};
describe(events_dropped) ->
    {grpc_events_dropped, <<"The number of events which gRPC endpoints didn't get.">>};
describe(event_batches) ->
    {grpc_event_batches, <<"The number of event batches sent to gRPC endpoints.">>};
describe(event_batch_errors) ->
    {grpc_event_batch_errors, <<"The number of event batches which failed.">>};
describe({Hook, Counter}) ->
    HookName = atom_to_binary(Hook),
    Name = <<"grpc_", HookName/binary, "_", (atom_to_binary(Counter))/binary>>,
    Description =
        case Counter of
            requests -> <<"The number of ", HookName/binary, " gRPC calls.">>;
            errors -> <<"The number of failed ", HookName/binary, " gRPC calls.">>
        end,
    {binary_to_atom(Name), Description}.

keys() ->
    [
        connects,
        connect_errors,
        cache_hits,
        events_sent,
        events_dropped,
        event_batches,
        event_batch_errors
        | [{Hook, C} || Hook <- vmq_grpc_registry:decisions(), C <- [requests, errors]]
    ].
