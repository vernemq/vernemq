%% Copyright 2018 Octavo Labs AG Zurich Switzerland (https://octavolabs.com)
%% Copyright 2018-2025 Octavo Labs/VerneMQ (https://vernemq.com/)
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

-module(vmq_swc_exchange_fsm).
-include_lib("kernel/include/logger.hrl").
-include("vmq_swc.hrl").
-behaviour(gen_statem).

% API
-export([start_link/3]).
% State Functions
-export([
    prepare/3,
    update_local/3,
    local_sync_repair/3,
    initial_sync_new/3
]).

-export([init/1, terminate/3, code_change/4, callback_mode/0]).

-record(state, {
    config,
    group,
    peer,
    timeout,
    local_clock,
    remote_clock,
    remote_watermark,
    obj_cnt = 0,
    batch_size,
    missing_dots,
    start_ts,
    snapshot_kind
}).

start_link(#swc_config{} = Config, Peer, Timeout) ->
    gen_statem:start_link(?MODULE, [Config, Peer, Timeout], []).

% State functions
prepare(
    internal, start, #state{config = Config, timeout = Timeout} = State
) ->
    ExchangePid = self(),
    as_event(fun() ->
        case store_result(fun() -> vmq_swc_store:lock(Config, ExchangePid) end) of
            {ok, ok} ->
                case store_result(fun() -> vmq_swc_store:node_clock(Config) end) of
                    {ok, NodeClock} -> {local_node_clock, NodeClock};
                    {error, timeout} -> {local_store_timeout, node_clock}
                end;
            {ok, Error} ->
                {local_lock, Error};
            {error, timeout} ->
                {local_store_timeout, lock}
        end
    end),
    {next_state, prepare, State, [{state_timeout, Timeout, local_store}]};
prepare(
    cast,
    {local_node_clock, NodeClock},
    #state{group = Group, peer = Peer, config = Config, timeout = Timeout} = State
) ->
    %% get remote lock
    ?LOG_DEBUG("Replica ~p: AE exchange with ~p successfully acquired local lock", [
        Group, Peer
    ]),
    remote_clock_request(Config, Peer),
    {next_state, prepare, State#state{local_clock = NodeClock}, [
        {state_timeout, Timeout, remote_node_clock}
    ]};
prepare(cast, {local_lock, {error, already_locked}}, #state{group = Group, peer = Peer} = State) ->
    ?LOG_DEBUG(
        "Replica ~p: AE exchange with ~p terminated due to local store is locked", [
            Group, Peer
        ]
    ),
    {stop, normal, State};
prepare(cast, {local_lock, Error}, #state{group = Group, peer = Peer} = State) ->
    ?LOG_ERROR("Replica ~p: AE exchange with ~p can't acquire local lock due to ~p", [
        Group, Peer, Error
    ]),
    {stop, normal, State};
prepare(cast, {local_store_timeout, lock}, #state{group = Group, peer = Peer} = State) ->
    ?LOG_WARNING("Replica ~p: AE exchange with ~p can't acquire local lock due to timeout", [
        Group, Peer
    ]),
    {stop, normal, State};
prepare(cast, {local_store_timeout, node_clock}, #state{group = Group, peer = Peer} = State) ->
    ?LOG_WARNING(
        "Replica ~p: AE exchange with ~p couldn't read local node clock due to timeout",
        [Group, Peer]
    ),
    {stop, normal, State};
prepare(state_timeout, PrepStep, #state{group = Group, peer = Peer} = State) ->
    ?LOG_WARNING("Replica ~p: AE exchange with ~p prepare step timed out in ~p", [
        Group, Peer, PrepStep
    ]),
    {stop, normal, State};
prepare(cast, {remote_node_clock, {error, Reason}}, #state{group = Group, peer = Peer} = State) ->
    %% Failed to get remote node clock
    ?LOG_WARNING("Replica ~p: AE exchange with ~p couldn't request remote node clock due to ~p", [
        Group, Peer, Reason
    ]),
    teardown(State);
prepare(
    cast,
    {remote_node_clock, NodeClock},
    #state{group = Group, peer = Peer, config = Config, timeout = Timeout} = State0
) ->
    ?LOG_DEBUG("Replica ~p: AE exchange with ~p successfully requested remote node clock", [
        Group, Peer
    ]),
    remote_watermark_request(Config, Peer),
    {next_state, prepare, State0#state{remote_clock = NodeClock}, [
        {state_timeout, Timeout, remote_watermark}
    ]};
prepare(cast, {remote_watermark, {error, Reason}}, #state{group = Group, peer = Peer} = State) ->
    %% Failed to get remote watermark
    ?LOG_WARNING("Replica ~p: AE exchange with ~p couldn't request remote watermark due to ~p", [
        Group, Peer, Reason
    ]),
    teardown(State);
prepare(cast, {remote_watermark, Watermark}, #state{group = Group, peer = Peer} = State0) ->
    ?LOG_DEBUG("Replica ~p: AE exchange with ~p successfully requested remote watermark", [
        Group, Peer
    ]),
    {next_state, update_local, State0#state{remote_watermark = Watermark}, [
        {next_event, internal, start}
    ]}.

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Initial Synchronisation of Keys/Values
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

initial_sync_new(
    internal,
    init_sync,
    #state{
        config = Config,
        peer = RemotePeer,
        batch_size = BatchSize
    } = State
) ->
    ?LOG_DEBUG("initial_sync new:init_sync from RemotePeer ~p~n", [RemotePeer]),
    as_event(
        fun() ->
            R = vmq_swc_store:remote_sync_missing_init(Config, RemotePeer, BatchSize, first),
            case R of
                {error, timeout} -> {error, remote_sync_missing_init_timeout};
                %% An empty object table can still carry causal history for
                %% deleted and already-GC'd objects. Run the normal final
                %% repair so the remote clock and watermark are imported and
                %% the durable bootstrap markers are cleared.
                {first, []} -> {last, 0, []};
                {last, N, ObjsA} -> {last, N, ObjsA};
                {NextKey, Objs} -> {NextKey, Objs}
            end
        end
    ),
    {next_state, initial_sync_new, State#state{start_ts = erlang:monotonic_time(millisecond)}, [
        {state_timeout, State#state.timeout, init_sync}
    ]};
initial_sync_new(
    cast,
    {sync_finished, Remaining},
    #state{
        obj_cnt = ObjCnt
    } = State
) ->
    teardown_initial(State#state{obj_cnt = ObjCnt + Remaining});
initial_sync_new(
    cast,
    {last, N, RemainingObjs},
    #state{
        config = Config,
        peer = RemotePeer,
        remote_clock = RemoteClock,
        remote_watermark = RemoteWatermark,
        obj_cnt = ObjCount
    } =
        State
) ->
    as_event(fun() ->
        case
            store_result(fun() ->
                vmq_swc_store:sync_repair_init(
                    Config,
                    RemainingObjs,
                    RemotePeer,
                    RemoteClock,
                    {true, RemoteWatermark}
                )
            end)
        of
            {ok, ok} -> {sync_finished, 0};
            {error, timeout} -> {error, sync_repair_init_timeout}
        end
    end),
    {next_state, initial_sync_new, State#state{obj_cnt = ObjCount + N}, [
        {state_timeout, State#state.timeout, init_sync}
    ]};
initial_sync_new(
    cast,
    {continue, NextKey1},

    #state{config = Config, peer = RemotePeer, batch_size = BatchSize} =
        State
) ->
    as_event(
        fun() ->
            R = vmq_swc_store:remote_sync_missing_init(
                Config, RemotePeer, BatchSize, NextKey1
            ),
            case R of
                {error, timeout} -> {error, remote_sync_missing_init_timeout};
                {last, N, ObjsA} -> {last, N, ObjsA};
                {NextKey2, Objs} -> {NextKey2, Objs}
            end
        end
    ),
    {next_state, initial_sync_new, State, [
        {state_timeout, State#state.timeout, init_sync}
    ]};
initial_sync_new(
    cast,
    {NextKey, Objs},
    #state{
        config = Config,
        peer = RemotePeer,
        remote_clock = RemoteClock,
        batch_size = BatchSize,
        obj_cnt = LOCount
    } = State
) ->
    as_event(fun() ->
        case
            store_result(fun() ->
                vmq_swc_store:sync_repair_init(
                    Config, Objs, RemotePeer, RemoteClock, false
                )
            end)
        of
            {ok, ok} -> {continue, NextKey};
            {error, timeout} -> {error, sync_repair_init_timeout}
        end
    end),
    {next_state, initial_sync_new, State#state{obj_cnt = LOCount + BatchSize}, [
        {state_timeout, State#state.timeout, init_sync}
    ]};
initial_sync_new(
    cast, {error, remote_sync_missing_init_timeout}, #state{group = Group, peer = Peer} = State
) ->
    Operation = snapshot_operation(State),
    ?LOG_WARNING(
        "Replica ~p: ~s with ~p couldn't fetch snapshot objects due to timeout after ~p milliseconds",
        [Group, Operation, Peer, snapshot_elapsed(State)]
    ),
    {stop, normal, State};
initial_sync_new(
    cast, {error, sync_repair_init_timeout}, #state{group = Group, peer = Peer} = State
) ->
    Operation = snapshot_operation(State),
    ?LOG_WARNING(
        "Replica ~p: ~s with ~p couldn't repair the local store due to timeout after ~p milliseconds",
        [Group, Operation, Peer, snapshot_elapsed(State)]
    ),
    {stop, normal, State};
initial_sync_new(cast, Msg, #state{group = Group, peer = Peer} = State) ->
    Operation = snapshot_operation(State),
    ?LOG_ERROR(
        "Replica ~p: ~s with ~p failed after ~p milliseconds due to unknown message: ~p",
        [
            Group, Operation, Peer, snapshot_elapsed(State), Msg
        ]
    ),
    {stop, normal, State};
initial_sync_new(state_timeout, init_sync, #state{group = Group, peer = Peer} = State) ->
    Operation = snapshot_operation(State),
    ?LOG_WARNING(
        "Replica ~p: ~s with ~p timed out after ~p milliseconds", [
            Group, Operation, Peer, snapshot_elapsed(State)
        ]
    ),
    % The next exchange FSM will try init sync again.
    {stop, normal, State}.

update_local(
    internal,
    start,
    #state{
        group = Group,
        config = Config,
        peer = Peer,
        local_clock = NodeClock,
        remote_clock = RemoteClock
    } = State
) ->
    % calculate the dots missing on this node but existing on remote node
    {Init, SnapshotKind} = vmq_swc_store:get_init_sync_state(Config),
    GlobalInit = persistent_term:get({vmq_swc_group_coordinator, init_sync}, 0),
    case Init andalso clock_gap_exceeds(NodeClock, RemoteClock) of
        true ->
            case vmq_swc_store:remote_init_sync(Config, Peer) of
                true ->
                    case vmq_swc_store:prepare_snapshot_repair(Config, Peer) of
                        ok ->
                            ?LOG_WARNING(
                                "Replica ~p: exchange with ~p exceeds the safe clock gap; "
                                "starting stale snapshot repair",
                                [Group, Peer]
                            ),
                            {next_state, initial_sync_new,
                                State#state{
                                    start_ts = erlang:monotonic_time(millisecond),
                                    snapshot_kind = stale_repair
                                },
                                [
                                    {next_event, internal, init_sync}
                                ]};
                        {error, Reason} ->
                            ?LOG_WARNING(
                                "Replica ~p: cannot start stale snapshot repair from ~p: ~p",
                                [Group, Peer, Reason]
                            ),
                            teardown(State)
                    end;
                _ ->
                    %% Never take a full snapshot from a peer which is itself
                    %% incomplete. A later exchange can select another member.
                    ?LOG_WARNING(
                        "Replica ~p: refusing stale snapshot repair from unready peer ~p",
                        [Group, Peer]
                    ),
                    teardown(State)
            end;
        false ->
            continue_update_local(
                Init, SnapshotKind, GlobalInit, Group, NodeClock, RemoteClock, State
            )
    end.

continue_update_local(Init, SnapshotKind0, GlobalInit, Group, NodeClock, RemoteClock, State) ->
    case Init of
        false when GlobalInit == 0 ->
            SnapshotKind =
                case SnapshotKind0 of
                    stale_repair -> stale_repair;
                    _ -> initial_sync
                end,
            {next_state, initial_sync_new,
                State#state{
                    start_ts = erlang:monotonic_time(millisecond),
                    snapshot_kind = SnapshotKind
                },
                [
                    {next_event, internal, init_sync}
                ]};
        true when GlobalInit == 0 ->
            vmq_swc_group_coordinator:group_initialized(Group, true),
            MissingDots = swc_node:missing_dots(RemoteClock, NodeClock, swc_node:ids(RemoteClock)),
            {next_state, local_sync_repair,
                State#state{
                    missing_dots = MissingDots, start_ts = erlang:monotonic_time(millisecond)
                },
                [
                    {next_event, internal, start}
                ]};
        true when GlobalInit == 1 ->
            MissingDots = swc_node:missing_dots(RemoteClock, NodeClock, swc_node:ids(RemoteClock)),
            {next_state, local_sync_repair,
                State#state{
                    missing_dots = MissingDots, start_ts = erlang:monotonic_time(millisecond)
                },
                [
                    {next_event, internal, start}
                ]};
        _ ->
            % not yet allowed to AE sync
            {stop, normal, State}
    end.

local_sync_repair(
    internal,
    start,
    #state{config = Config, peer = RemotePeer, missing_dots = MissingDots, batch_size = BatchSize} =
        State
) ->
    {Rest, BatchOfDots} = sync_repair_batch(MissingDots, BatchSize),
    as_event(
        fun() ->
            case vmq_swc_store:remote_sync_missing(Config, RemotePeer, BatchOfDots) of
                {error, timeout} -> {error, remote_sync_missing_timeout};
                MissingObjects -> {ok, MissingObjects}
            end
        end
    ),
    {next_state, local_sync_repair, State#state{missing_dots = Rest}, [
        {state_timeout, State#state.timeout, sync_repair}
    ]};
local_sync_repair(
    cast, {error, remote_sync_missing_timeout}, #state{group = Group, peer = Peer} = State
) ->
    ?LOG_WARNING(
        "Replica ~p: AE exchange with ~p couldn't fetch missing objects due to timeout",
        [Group, Peer]
    ),
    teardown(State);
local_sync_repair(
    cast,
    {ok, MissingObjects},
    #state{
        config = Config,
        peer = RemotePeer,
        remote_clock = RemoteClock,
        remote_watermark = RemoteWatermark
    } = State
) ->
    case State#state.missing_dots of
        [] ->
            as_event(fun() ->
                case
                    store_result(fun() ->
                        vmq_swc_store:sync_repair(
                            Config,
                            MissingObjects,
                            RemotePeer,
                            swc_node:base(RemoteClock),
                            {true, RemoteWatermark}
                        )
                    end)
                of
                    {ok, ok} -> {sync_repair_done, length(MissingObjects)};
                    {error, timeout} -> {error, sync_repair_timeout}
                end
            end),
            {next_state, local_sync_repair, State, [
                {state_timeout, State#state.timeout, sync_repair}
            ]};
        _ ->
            as_event(fun() ->
                case
                    store_result(fun() ->
                        vmq_swc_store:sync_repair(
                            Config, MissingObjects, RemotePeer, swc_node:base(RemoteClock), false
                        )
                    end)
                of
                    {ok, ok} -> {sync_repair_continue, length(MissingObjects)};
                    {error, timeout} -> {error, sync_repair_timeout}
                end
            end),
            {next_state, local_sync_repair, State, [
                {state_timeout, State#state.timeout, sync_repair}
            ]}
    end;
local_sync_repair(cast, {sync_repair_done, ObjCntDelta}, #state{obj_cnt = ObjCnt} = State) ->
    teardown(State#state{obj_cnt = ObjCnt + ObjCntDelta});
local_sync_repair(cast, {sync_repair_continue, ObjCntDelta}, #state{obj_cnt = ObjCnt} = State) ->
    {next_state, local_sync_repair, State#state{obj_cnt = ObjCnt + ObjCntDelta}, [
        {next_event, internal, start}
    ]};
local_sync_repair(cast, {error, sync_repair_timeout}, #state{group = Group, peer = Peer} = State) ->
    ?LOG_WARNING(
        "Replica ~p: AE exchange with ~p couldn't sync repair local store due to timeout",
        [Group, Peer]
    ),
    teardown(State);
local_sync_repair(cast, Msg, #state{group = Group, peer = Peer} = State) ->
    ?LOG_ERROR(
        "Replica ~p: AE exchange with ~p received unknown message during local sync repair: ~p", [
            Group, Peer, Msg
        ]
    ),
    teardown(State);
local_sync_repair(state_timeout, sync_repair, #state{group = Group, peer = Peer} = State) ->
    ?LOG_WARNING(
        "Replica ~p: AE exchange with ~p couldn't sync repair local store due to timeout", [
            Group, Peer
        ]
    ),
    teardown(State).

teardown(#state{group = Group, peer = Peer, obj_cnt = ObjCnt, start_ts = Start} = State) ->
    case State#state.obj_cnt > 0 of
        true ->
            End = erlang:monotonic_time(millisecond),
            SyncTime = End - Start,
            ?LOG_INFO("Replica ~p: AE exchange with ~p synced ~p objects in ~p milliseconds", [
                Group, Peer, ObjCnt, SyncTime
            ]);
        false ->
            ?LOG_DEBUG("Replica ~p: AE exchange with ~p, nothing to synchronize", [Group, Peer])
    end,
    {stop, normal, State}.

teardown_initial(
    #state{
        config = Config,
        group = Group,
        peer = Peer,
        obj_cnt = ObjCnt,
        start_ts = Start
    } = State
) ->
    case State#state.obj_cnt > 0 of
        true ->
            SyncTime = erlang:monotonic_time(millisecond) - Start,
            ?LOG_INFO(
                "Replica ~p: finished ~s with ~p, synced ~p objects in ~p milliseconds", [
                    Group, snapshot_operation(State), Peer, ObjCnt, SyncTime
                ]
            ),
            ok;
        false ->
            ?LOG_DEBUG("Replica ~p: ~s with ~p, nothing to synchronize", [
                Group, snapshot_operation(State), Peer
            ])
    end,
    set_init_sync(Config, true),
    ok = vmq_swc_store:reset_iterator_by_groupname(Group),
    {stop, normal, State}.

%% Mandatory gen_statem callbacks
callback_mode() -> state_functions.

init([Config, Peer, Timeout]) ->
    BatchSize = application:get_env(vmq_swc, exchange_batch_size, 100),
    {ok, prepare,
        #state{
            config = Config,
            group = Config#swc_config.group,
            batch_size = BatchSize,
            peer = Peer,
            timeout = Timeout
        },
        [{next_event, internal, start}]}.

terminate(Reason, StateName, #state{group = Group, peer = Peer}) ->
    ?LOG_DEBUG(
        "Replica ~p: AE exchange with ~p terminates with reason ~p in state ~p",
        [Group, Peer, Reason, StateName]
    ),
    ok.

code_change(_Vsn, State, Data, _Extra) ->
    {ok, State, Data}.

%% internal
sync_repair_batch(MissingDots, BatchSize) ->
    sync_repair_batch(MissingDots, [], 0, BatchSize).

sync_repair_batch(Rest, Batch, BatchSize, BatchSize) ->
    {Rest, Batch};
sync_repair_batch([], Batch, _, _) ->
    {[], Batch};
sync_repair_batch([{_Id, []} | RestMissingDots], Batch, N, BatchSize) ->
    sync_repair_batch(RestMissingDots, Batch, N, BatchSize);
sync_repair_batch([{Id, [Dot | Dots]} | RestMissingDots], Batch, N, BatchSize) ->
    sync_repair_batch([{Id, Dots} | RestMissingDots], [{Id, Dot} | Batch], N + 1, BatchSize).

clock_gap_exceeds(LocalClock, RemoteClock) ->
    MaxGap = application:get_env(vmq_swc, max_clock_gap, 1_000_000),
    maps:fold(
        fun(Id, {RemoteBase, RemoteBitmap}, Exceeds) ->
            {LocalBase, LocalBitmap} = swc_node:get(Id, LocalClock),
            RemoteMax = RemoteBase + bitmap_width(RemoteBitmap),
            Exceeds orelse
                (RemoteMax - LocalBase > MaxGap andalso
                    entry_adds_knowledge(
                        {LocalBase, LocalBitmap}, {RemoteBase, RemoteBitmap}
                    ))
        end,
        false,
        RemoteClock
    ).

entry_adds_knowledge({LocalBase, _LocalBitmap}, {RemoteBase, _RemoteBitmap}) when
    RemoteBase > LocalBase
->
    %% Normalized bitmaps never contain the dot immediately above their base,
    %% while the higher remote base does contain that dot.
    true;
entry_adds_knowledge({LocalBase, LocalBitmap}, {RemoteBase, RemoteBitmap}) ->
    RemoteAboveLocal = RemoteBitmap bsr (LocalBase - RemoteBase),
    (RemoteAboveLocal bor LocalBitmap) =/= LocalBitmap.

bitmap_width(0) ->
    0;
bitmap_width(Bitmap) ->
    Encoded = binary:encode_unsigned(Bitmap),
    <<MostSignificantByte, _/binary>> = Encoded,
    byte_size(Encoded) * 8 - leading_zero_bits(MostSignificantByte).

leading_zero_bits(Byte) when Byte >= 16#80 -> 0;
leading_zero_bits(Byte) when Byte >= 16#40 -> 1;
leading_zero_bits(Byte) when Byte >= 16#20 -> 2;
leading_zero_bits(Byte) when Byte >= 16#10 -> 3;
leading_zero_bits(Byte) when Byte >= 16#08 -> 4;
leading_zero_bits(Byte) when Byte >= 16#04 -> 5;
leading_zero_bits(Byte) when Byte >= 16#02 -> 6;
leading_zero_bits(_Byte) -> 7.

remote_clock_request(Config, Peer) ->
    as_event(fun() ->
        Res = vmq_swc_store:remote_node_clock(Config, Peer),
        {remote_node_clock, Res}
    end).

remote_watermark_request(Config, Peer) ->
    as_event(fun() ->
        Res = vmq_swc_store:remote_watermark(Config, Peer),
        {remote_watermark, Res}
    end).

as_event(F) ->
    Self = self(),
    spawn_link(fun() ->
        Result = F(),
        gen_statem:cast(Self, Result)
    end),
    ok.

set_init_sync(#swc_config{group = Group} = Config, Bool) ->
    ok = vmq_swc_store:set_init_sync_by_groupname(Group, Bool),
    ok = vmq_swc_db:put(Config, default, <<"ISY">>, term_to_binary(Bool)),
    vmq_swc_group_coordinator:group_initialized(Group, Bool).

snapshot_operation(#state{snapshot_kind = stale_repair}) ->
    "stale snapshot repair";
snapshot_operation(_State) ->
    "initial sync".

snapshot_elapsed(#state{start_ts = Start}) ->
    erlang:monotonic_time(millisecond) - Start.

store_result(Fun) ->
    try
        {ok, Fun()}
    catch
        exit:{timeout, {gen_server, call, _}} ->
            {error, timeout}
    end.
