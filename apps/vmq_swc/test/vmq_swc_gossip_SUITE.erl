-module(vmq_swc_gossip_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(GOSSIP, vmq_swc_peer_service_gossip).
-define(EVENTS, vmq_swc_peer_service_events).

suite() ->
    [{timetrap, {minutes, 2}}].

all() ->
    [older_view_test, stop_test, membership_change_test, missed_broadcast_test].

init_per_suite(Config) ->
    vmq_swc_test_utils:init_distribution(Config).

end_per_suite(_) ->
    ok.

init_per_testcase(Case, Config) ->
    application:load(vmq_swc),
    Keys = [gossip_interval, fast_gossip_interval, fast_gossip_duration, data_dir],
    Old = [{Key, application:get_env(vmq_swc, Key)} || Key <- Keys],
    application:set_env(vmq_swc, data_dir, undefined),
    application:set_env(vmq_swc, gossip_interval, 15000),
    application:set_env(vmq_swc, fast_gossip_interval, 50),
    Duration = case Case of
        missed_broadcast_test -> 5000;
        _ -> 500
    end,
    application:set_env(vmq_swc, fast_gossip_duration, Duration),
    ets:new(swc_cluster_state, [named_table, public, set]),
    {ok, Initial} = riak_dt_orswot:update({add, node()}, a, riak_dt_orswot:new()),
    true = vmq_swc_peer_service_manager:update_state(Initial),
    {ok, Events} = ?EVENTS:start_link(),
    {ok, _} = ?GOSSIP:start_link(),
    [{initial, Initial}, {events, Events}, {old, Old} | Config].

end_per_testcase(_, Config) ->
    case whereis(?GOSSIP) of
        undefined -> ok;
        Pid -> gen_server:stop(Pid)
    end,
    gen_event:stop(proplists:get_value(events, Config)),
    ets:delete(swc_cluster_state),
    lists:foreach(fun
        ({Key, undefined}) -> application:unset_env(vmq_swc, Key);
        ({Key, {ok, Val}}) -> application:set_env(vmq_swc, Key, Val)
    end, proplists:get_value(old, Config)).

older_view_test(Config) ->
    Initial = proplists:get_value(initial, Config),
    {ok, Joined} = riak_dt_orswot:update({add, 'peer@127.0.0.1'}, b, Initial),
    Self = self(),
    ok = ?EVENTS:add_callback(fun(View) -> Self ! {membership, View} end),
    ?assertMatch([_], notifications()),
    {ok, Merged} = gen_server:call(?GOSSIP, {receive_state, Joined}),
    ?assert(riak_dt_orswot:equal(Joined, Merged)),
    ?assertEqual([Merged], notifications()),
    %% Merging a view we already cover changes nothing.
    ?assertEqual({ok, Merged}, gen_server:call(?GOSSIP, {receive_state, Initial})),
    ?assertEqual([], notifications()),
    ?assertEqual({ok, Merged}, vmq_swc_peer_service_manager:get_local_state()).

stop_test(_) ->
    Ref = monitor(process, ?GOSSIP),
    ?assertEqual(ok, ?GOSSIP:stop()),
    receive
        {'DOWN', Ref, process, _, Reason} -> ?assertEqual(normal, Reason)
    after 5000 ->
        ct:fail(gossip_still_running)
    end.

%% A synchronous call to the event manager returns after it has handled every
%% notification sent before it.
notifications() ->
    _ = gen_event:which_handlers(?EVENTS),
    collect().

collect() ->
    receive
        {membership, View} -> [View | collect()]
    after 0 -> []
    end.

membership_change_test(Config) ->
    Initial = proplists:get_value(initial, Config),
    {ok, Empty} = riak_dt_orswot:update({remove, node()}, a, Initial),
    {ok, Empty} = gen_server:call(?GOSSIP, {receive_state, Empty}),
    {state, fast, Ref, Deadline} = sys:get_state(?GOSSIP),
    %% Replaying the old view cannot postpone the return to normal.
    ?GOSSIP:receive_state(Initial),
    {state, fast, _, Deadline} = sys:get_state(?GOSSIP),
    {ok, Joined} = riak_dt_orswot:update({add, node()}, b, Empty),
    ?GOSSIP:receive_state(Joined),
    {state, fast, NewRef, Extended} = sys:get_state(?GOSSIP),
    ?assert(Extended >= Deadline),
    ?assertNotEqual(Ref, NewRef),
    ?GOSSIP ! {timeout, Ref, gossip},
    {state, fast, _, Extended} = sys:get_state(?GOSSIP),
    ok = vmq_swc_test_utils:wait_until(fun() ->
        element(2, sys:get_state(?GOSSIP)) =:= normal
    end, 100, 20),
    {ok, Stored} = gen_server:call(?GOSSIP, send_state),
    ?assert(riak_dt_orswot:equal(Joined, Stored)).

missed_broadcast_test(Config) ->
    Initial = proplists:get_value(initial, Config),
    Paths = lists:filter(fun filelib:is_dir/1, code:get_path()),
    {ok, Peer, Node} = vmq_swc_test_utils:start_peer(peer:random_name(), Paths),
    try
        {ok, View} = riak_dt_orswot:update({add, Node}, a, Initial),
        {ok, View} = gen_server:call(?GOSSIP, {receive_state, View}),
        %% The peer's gossip process starts after the join broadcast.
        %% It only understands the existing receive_state protocol.
        Observer = spawn(Node, ?MODULE, observe_gossip, [self()]),
        receive
            {Observer, Message} -> ?assertEqual({'$gen_cast', {receive_state, View}}, Message)
        after 3000 ->
            ct:fail(missed_fast_gossip)
        end
    after
        vmq_swc_test_utils:stop_peer(Peer, Node)
    end.

observe_gossip(Parent) ->
    register(?GOSSIP, self()),
    receive Message -> Parent ! {self(), Message} end.
