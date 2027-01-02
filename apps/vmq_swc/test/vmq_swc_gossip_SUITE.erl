-module(vmq_swc_gossip_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(GOSSIP, vmq_swc_peer_service_gossip).
-define(EVENTS, vmq_swc_peer_service_events).

suite() ->
    [{timetrap, {minutes, 2}}].

all() ->
    [older_view_test, stop_test].

init_per_testcase(_, Config) ->
    application:load(vmq_swc),
    OldDataDir = application:get_env(vmq_swc, data_dir),
    application:set_env(vmq_swc, data_dir, undefined),
    ets:new(swc_cluster_state, [named_table, public, set]),
    {ok, Initial} = riak_dt_orswot:update({add, node()}, a, riak_dt_orswot:new()),
    true = vmq_swc_peer_service_manager:update_state(Initial),
    {ok, Events} = ?EVENTS:start_link(),
    {ok, _} = ?GOSSIP:start_link(),
    [{initial, Initial}, {events, Events}, {old_data_dir, OldDataDir} | Config].

end_per_testcase(_, Config) ->
    case whereis(?GOSSIP) of
        undefined -> ok;
        Pid -> gen_server:stop(Pid)
    end,
    gen_event:stop(proplists:get_value(events, Config)),
    ets:delete(swc_cluster_state),
    case proplists:get_value(old_data_dir, Config) of
        undefined -> application:unset_env(vmq_swc, data_dir);
        {ok, Dir} -> application:set_env(vmq_swc, data_dir, Dir)
    end.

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
