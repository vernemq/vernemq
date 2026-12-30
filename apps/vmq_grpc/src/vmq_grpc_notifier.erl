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

%% @doc Sends the events for an endpoint in batches.
%%
%% Whoever has an event encodes it, and doesn't wait for anything. There's one
%% batch on its way at a time, and the events which come in the meantime make up
%% the next one. So single events are sent at once, the batches grow with the
%% load, and the events of a client stay in order.
%%
%% The number and size of the events which wait are bounded. Beyond that they are
%% dropped, and the service is told how many.
%% @end
-module(vmq_grpc_notifier).

-include_lib("kernel/include/logger.hrl").

-behaviour(gen_server).

-export([init/0, start_link/2, forget/1, notify/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(TBL, ?MODULE).
-define(PB, vmq_grpc_pb).
-define(TIMEOUT, 5000).
-define(MIN_BACKOFF, 100).
-define(MAX_BACKOFF, 2000).
%% gRPC services accept messages of up to 4 MB by default.
-define(MAX_BATCH_EVENTS, 1000).
-define(MAX_BATCH_BYTES, 1000000).
%% Indices of the counters
-define(EVENTS, 1).
-define(BYTES, 2).
-define(DROPPED, 3).

-record(state, {
    url :: vmq_grpc_endpoint:url(),
    idx :: pos_integer(),
    counters :: atomics:atomics_ref(),
    backoff = ?MIN_BACKOFF :: pos_integer()
}).

-spec init() -> ok.
init() ->
    ?TBL = ets:new(?TBL, [public, named_table, {read_concurrency, true}]),
    ok.

-spec start_link(vmq_grpc_endpoint:url(), pos_integer()) ->
    {ok, pid()} | ignore | {error, term()}.
start_link(Url, Idx) ->
    gen_server:start_link(?MODULE, [Url, Idx], []).

%% @doc After the notifiers of an endpoint were stopped.
-spec forget(vmq_grpc_endpoint:url()) -> ok.
forget(Url) ->
    true = ets:match_delete(?TBL, {{Url, '_'}, '_', '_'}),
    ok.

%% @doc Never blocks.
-spec notify(vmq_grpc_endpoint:url(), term(), map()) -> ok.
notify(Url, Key, Event) ->
    Idx = erlang:phash2(Key, vmq_grpc_client:pool_size()) + 1,
    try ets:lookup(?TBL, {Url, Idx}) of
        [{_, Pid, Counters}] -> enqueue(Pid, Counters, Event);
        [] -> dropped(1)
    catch
        %% the plugin is being stopped
        error:badarg -> ok
    end.

enqueue(Pid, Counters, Event) ->
    %% The encoded requests of several events, one after the other, are the
    %% encoded request with all of them.
    try ?PB:encode_msg(#{events => [Event]}, 'NotifyRequest') of
        Bin ->
            Size = byte_size(Bin),
            Events = atomics:add_get(Counters, ?EVENTS, 1),
            Bytes = atomics:add_get(Counters, ?BYTES, Size),
            IsFull =
                Events > application:get_env(vmq_grpc, max_queued_events, 10000) orelse
                    (Events > 1 andalso
                        Bytes > application:get_env(vmq_grpc, max_queued_bytes, 33554432)),
            case IsFull of
                true ->
                    remove(Counters, 1, Size),
                    drop(Counters, 1);
                false ->
                    Pid ! {event, Bin},
                    ok
            end
    catch
        %% A string which isn't valid UTF-8, see vmq_grpc_client.
        error:_ -> drop(Counters, 1)
    end.

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================
init([Url, Idx]) ->
    Counters = atomics:new(3, []),
    true = ets:insert(?TBL, {{Url, Idx}, self(), Counters}),
    {ok, #state{url = Url, idx = Idx, counters = Counters}}.

handle_call(_Request, _From, State) ->
    {reply, {error, not_implemented}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({event, Bin}, State) ->
    {Batch, N, Size} = collect([Bin], 1, byte_size(Bin)),
    {noreply, send(Batch, N, Size, State)};
handle_info(_Info, State) ->
    {noreply, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================
collect(Acc, N, Size) when N >= ?MAX_BATCH_EVENTS; Size >= ?MAX_BATCH_BYTES ->
    {lists:reverse(Acc), N, Size};
collect(Acc, N, Size) ->
    receive
        {event, Bin} -> collect([Bin | Acc], N + 1, Size + byte_size(Bin))
    after 0 ->
        {lists:reverse(Acc), N, Size}
    end.

send(Batch, N, Size, #state{url = Url, idx = Idx, counters = Counters} = State) ->
    Dropped = atomics:exchange(Counters, ?DROPPED, 0),
    Head = ?PB:encode_msg(#{node => atom_to_binary(node()), dropped => Dropped}, 'NotifyRequest'),
    Body = iolist_to_binary([Head | Batch]),
    case vmq_grpc_client:call_encoded(Url, 'Notify', Idx, Body, ?TIMEOUT) of
        {ok, _} ->
            vmq_grpc_metrics:incr(event_batches),
            vmq_grpc_metrics:incr(events_sent, N),
            remove(Counters, N, Size),
            State#state{backoff = ?MIN_BACKOFF};
        {error, not_sent} ->
            %% There's no connection. The new events wait, until there are too many.
            atomics:add(Counters, ?DROPPED, Dropped),
            timer:sleep(State#state.backoff),
            Backoff = min(State#state.backoff * 2, ?MAX_BACKOFF),
            send(Batch, N, Size, State#state{backoff = Backoff});
        {error, Reason} ->
            %% The service might have processed them.
            ?LOG_WARNING("can't send ~p events to gRPC endpoint ~s due to ~p", [N, Url, Reason]),
            vmq_grpc_metrics:incr(event_batch_errors),
            remove(Counters, N, Size),
            atomics:add(Counters, ?DROPPED, Dropped),
            drop(Counters, N),
            State
    end.

remove(Counters, N, Size) ->
    atomics:sub(Counters, ?EVENTS, N),
    atomics:sub(Counters, ?BYTES, Size).

drop(Counters, N) ->
    atomics:add(Counters, ?DROPPED, N),
    dropped(N).

dropped(N) ->
    vmq_grpc_metrics:incr(events_dropped, N).
