-module(vmq_swc_store_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(SWC_GROUP, test).
-define(STORE_NAME, list_to_atom("vmq_swc_store_" ++ atom_to_list(?SWC_GROUP))).

%% ===================================================================
%% common_test callbacks
%% ===================================================================

suite() ->
    [
      %% If a test hangs, no need to wait for 30 minutes.
      {timetrap, {minutes, 15}}
    ].

init_per_suite(Config) ->
    Config0 = vmq_swc_test_utils:init_distribution(Config),
    [{swc_group, ?SWC_GROUP}|Config0].

end_per_suite(_Config) ->
    _Config.

init_per_group(rocksdb, Config) ->
    [{db_backend, rocksdb}|Config];
init_per_group(leveled, Config) ->
    [{db_backend, leveled}|Config];
init_per_group(leveldb, Config) ->
    [{db_backend, leveldb},{dkm_backend, vmq_swc_dkm_leveldb}, {dkm_dir, "swc_dkm"} | Config].

end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(basic_store_test, Config) ->
    application:load(vmq_swc),
    application:set_env(vmq_swc, init_sync_procedure, false),
    application:set_env(vmq_swc, db_backend, proplists:get_value(db_backend, Config)),
    application:set_env(vmq_swc, dkm_backend, proplists:get_value(dkm_backend, Config)),
    application:set_env(vmq_swc, dkm_dir, proplists:get_value(dkm_dir, Config)),
    ok = vmq_swc_plugin:plugin_start([basic]),
    Config;
init_per_testcase(init_sync_procedure_on_test, Config) ->
    application:load(vmq_swc),
    application:set_env(vmq_swc, init_sync_procedure, true),
    application:set_env(vmq_swc, db_backend, proplists:get_value(db_backend, Config)),
    application:set_env(vmq_swc, dkm_backend, proplists:get_value(dkm_backend, Config)),
    application:set_env(vmq_swc, dkm_dir, proplists:get_value(dkm_dir, Config)),
    ok = vmq_swc_plugin:plugin_start([basic]),
    Config;
init_per_testcase(store_restart_test, Config) ->
    init_per_testcase(basic_store_test, Config);
init_per_testcase(standalone_dkm_gc_test, Config) ->
    init_per_testcase(basic_store_test, Config);
init_per_testcase(bad_convertfun_test, Config) ->
    init_per_testcase(basic_store_test, Config);
init_per_testcase(crashing_fold_fun_test, Config) ->
    init_per_testcase(basic_store_test, Config);
init_per_testcase(init_sync_procedure_off_test, Config) ->
    init_per_testcase(basic_store_test, Config);
init_per_testcase(init_sync_persistent_update_test, Config) ->
    init_per_testcase(basic_store_test, Config);
init_per_testcase(partitioned_delete_test = Case, Config0) ->
    Config1 = [{sync_interval, 0}, {auto_gc, true} | Config0],
    init_per_testcase_(Case, Config1, [electra, flail]);
init_per_testcase(full_sync_test = Case, Config0) ->
    Config1 = [{exchange_batch_size, 1}|Config0],
    init_per_testcase_(Case, Config1, [electra, katana, flail, gargoyle]);
init_per_testcase(Case, Config) ->
    init_per_testcase_(Case, Config, [electra, katana, flail, gargoyle]).

init_per_testcase_(Case, Config, Nodenames) ->
    PeerNodes = vmq_swc_test_utils:pmap(fun(N) ->
                    {ok, Peer, Node} = vmq_swc_test_utils:start_node(N, Config, Case),
                    {Peer, Node}
            end, Nodenames),
    {_Peers, Nodes} = lists:unzip(PeerNodes),
    {ok, _} = ct_cover:add_nodes(Nodes),
    [{nodes, Nodes}, {peer_nodes, PeerNodes}|Config].

end_per_testcase(basic_store_test, _Config) ->
    application:stop(vmq_swc);
end_per_testcase(store_restart_test, _Config) ->
    application:stop(vmq_swc);
end_per_testcase(standalone_dkm_gc_test, _Config) ->
    application:stop(vmq_swc);
end_per_testcase(bad_convertfun_test, _Config) ->
    application:stop(vmq_swc);
end_per_testcase(crashing_fold_fun_test, _Config) ->
    application:stop(vmq_swc);
end_per_testcase(init_sync_procedure_off_test, _Config) ->
    application:stop(vmq_swc),
    application:unset_env(vmq_swc, init_sync_procedure);
end_per_testcase(init_sync_procedure_on_test, _Config) ->
    application:stop(vmq_swc),
    application:unset_env(vmq_swc, init_sync_procedure);
end_per_testcase(init_sync_persistent_update_test, _Config) ->
    application:stop(vmq_swc);
end_per_testcase(_, Config) ->
    PeerNodes = proplists:get_value(peer_nodes, Config),
    vmq_swc_test_utils:pmap(fun({Peer, Node}) -> vmq_swc_test_utils:stop_peer(Peer, Node) end,
                            PeerNodes),
    ok.

all() ->
    [
     %{group, rocksdb},
     %{group, leveled},
     {group, leveldb}
    ].

groups() ->
    AllTests = [basic_store_test,
                standalone_dkm_gc_test,
                init_sync_procedure_off_test,
                init_sync_procedure_on_test,
                init_sync_persistent_update_test,
                store_restart_test,
                bad_convertfun_test,
                crashing_fold_fun_test,
                read_write_delete_test,
                partitioned_cluster_test,
                partitioned_delete_test,
                siblings_test,
                cluster_leave_test,
                cluster_join_test,
                events_test,
                full_sync_test],
    [{rocksdb, [shuffle], AllTests},
     {leveled, [shuffle], AllTests},
     {leveldb, [shuffle], AllTests}].



basic_store_test(_Config) ->
    Prefixes = [{a,a},{a,b},{a,c},{a,d}],
    KVPairsByPrefix =
    lists:foldl(
      fun(I, Acc) ->
              lists:foldl(
                fun(P, AccAcc) ->
                        undefined = vmq_swc:get(basic, P, I, []),
                        ok = vmq_swc:put(basic, P, I, I, []),
                        I = vmq_swc:get(basic, P, I, []),
                        maps:put(P, [{I, I} | maps:get(P, AccAcc, [])], AccAcc)
                end, Acc, Prefixes)
      end, #{}, lists:seq(1, 100)),

    lists:foreach(
      fun(P) ->
              KVsForPrefix = vmq_swc:fold(basic, fun(K,V, Acc) -> [{K, V}|Acc] end, [], P, []),
              ?assertEqual(KVsForPrefix, maps:get(P, KVPairsByPrefix))
        end, Prefixes).

standalone_dkm_gc_test(_Config) ->
    Group = basic,
    StoreName = list_to_atom("vmq_swc_store_" ++ atom_to_list(Group)),
    Prefix = {standalone, dkm_gc},
    Key = key1,
    SKey = sext:encode({Prefix, Key}),

    NodeClock = vmq_swc_store:node_clock_by_storename(StoreName),
    [Id] = swc_node:ids(NodeClock),
    Watermark = vmq_swc_store:watermark_by_storename(StoreName),
    ?assert(lists:member(Id, swc_watermark:peers(Watermark))),

    ok = vmq_swc:put(Group, Prefix, Key, value1, []),
    DKM0 = vmq_swc_store:get_dkm_by_storename(StoreName),
    ?assert(lists:keymember(SKey, 1, maps:get(latest, vmq_swc_dkm:dump(DKM0)))),

    ok = vmq_swc:delete(Group, Prefix, Key),
    ok = vmq_swc_store:do_gc(StoreName, node()),
    DKM1 = vmq_swc_store:get_dkm_by_storename(StoreName),
    ?assertNot(lists:keymember(SKey, 1, maps:get(latest, vmq_swc_dkm:dump(DKM1)))).

init_sync_procedure_off_test(_Config) ->
    Config = vmq_swc:config(basic),
    ?assertEqual(true, vmq_swc_store:get_init_sync(Config)).

init_sync_procedure_on_test(_Config) ->
    Config = vmq_swc:config(basic),
    ?assertEqual(false, vmq_swc_store:get_init_sync(Config)).

init_sync_persistent_update_test(_Config) ->
    Config = vmq_swc:config(basic),
    ?assertEqual(true, vmq_swc_store:get_init_sync(Config)),
    ?assertEqual(ok, vmq_swc_store:set_init_sync_by_groupname(basic, false)),
    ?assertEqual(false, vmq_swc_store:get_init_sync(Config)),
    ?assertEqual(ok, vmq_swc_store:set_init_sync_by_groupname(basic, true)),
    ?assertEqual(true, vmq_swc_store:get_init_sync(Config)).

store_restart_test(_Config) ->
    Group = basic,
    Config = vmq_swc:config(Group),
    StoreName = list_to_atom("vmq_swc_store_" ++ atom_to_list(Group)),
    Prefix = {test, subs},
    Key = key1,
    Value = val1,
    ConvertFun = fun(Evt) -> {swc_evt, Evt} end,
    ok = vmq_swc_store:subscribe(Config, Prefix, ConvertFun),
    StorePid0 = whereis(StoreName),
    ?assert(is_pid(StorePid0)),
    exit(StorePid0, kill),
    _StorePid1 = wait_until_pid(StoreName, StorePid0, 50),
    %% trigger an event, should still be delivered after restart
    ok = vmq_swc:put(Group, Prefix, Key, Value, []),
    receive
        {swc_evt, {updated, Prefix, Key, _OldVals, _NewVals}} -> ok
    after 5000 ->
        ct:fail(timeout)
    end.

bad_convertfun_test(_Config) ->
    Group = basic,
    Config = vmq_swc:config(Group),
    StoreName = list_to_atom("vmq_swc_store_" ++ atom_to_list(Group)),
    Prefix = {test, subs_crash},
    Key = key2,
    Value = val2,
    BadFun = fun(_Evt) -> erlang:error(bad_convertfun) end,
    GoodFun = fun(Evt) -> {good_evt, Evt} end,
    ok = vmq_swc_store:subscribe(Config, Prefix, BadFun),
    ok = vmq_swc_store:subscribe(Config, Prefix, GoodFun),
    StorePid0 = whereis(StoreName),
    MRef = monitor(process, StorePid0),
    ok = vmq_swc:put(Group, Prefix, Key, Value, []),
    receive
        {good_evt, {updated, Prefix, Key, _OldVals, _NewVals}} -> ok
    after 5000 ->
        ct:fail(timeout)
    end,
    receive
        {'DOWN', MRef, process, _, Reason} ->
            ct:fail({store_crashed, Reason})
    after 500 ->
        demonitor(MRef, [flush]),
        ok
    end.

crashing_fold_fun_test(_Config) ->
    Group = basic,
    Prefix = {test, fold_crash},
    ok = vmq_swc:put(Group, Prefix, key1, val1, []),
    CollectFun = fun(K, V, Acc) -> [{K, V} | Acc] end,
    %% put replies before the store has written to the db, so wait until a fold sees it
    ok = vmq_swc_test_utils:wait_until(
        fun() -> vmq_swc:fold(Group, CollectFun, [], Prefix, []) == [{key1, val1}] end, 50, 100
    ),
    CrashingFun = fun(_K, _V, _Acc) -> erlang:error(fold_crash) end,
    assert_fold_failure(
        fun() -> vmq_swc:fold(Group, CrashingFun, [], Prefix, []) end,
        fold_crash
    ),
    %% Exercise both LevelDB stores directly. In addition to ordinary
    %% exceptions, verify that an uncatchable worker exit cannot strand the
    %% caller in its infinite gen_server call.
    Config = vmq_swc:config(Group),
    lists:foreach(
        fun({Module, Type}) ->
            CountFun = fun(_Key, _Value, Acc) -> Acc + 1 end,
            ok = vmq_swc_test_utils:wait_until(
                fun() -> Module:fold(Config, Type, CountFun, 0, first) > 0 end, 50, 100
            ),
            FoldResult = {'$vmq_swc_fold_exception', error, valid_fold_result, []},
            ?assertEqual(
                FoldResult,
                Module:fold(Config, Type, fun(_, _, _) -> FoldResult end, [], first)
            ),
            assert_fold_failure(
                fun() -> Module:fold(Config, Type, CrashingFun, [], first) end,
                fold_crash
            ),
            KillingFun = fun(_Key, _Value, _Acc) -> exit(self(), kill) end,
            assert_fold_failure(
                fun() -> Module:fold(Config, Type, KillingFun, [], first) end,
                fold_worker_killed
            ),
            ?assert(Module:fold(Config, Type, CountFun, 0, first) > 0)
        end,
        [{vmq_swc_db_leveldb, obj}, {vmq_swc_dkm_leveldb, dkm}]
    ),
    %% The public API remains usable after worker failures.
    ?assertEqual([{key1, val1}], vmq_swc:fold(Group, CollectFun, [], Prefix, [])).

assert_fold_failure(Fold, ExpectedFailure) ->
    Self = self(),
    {Pid, MRef} = spawn_monitor(
        fun() ->
            Self ! {fold_result, self(), catch Fold()}
        end
    ),
    receive
        {fold_result, Pid, Result} ->
            assert_fold_failure_result(ExpectedFailure, Result)
    after 5000 ->
        exit(Pid, kill),
        ct:fail(fold_caller_blocked)
    end,
    receive
        {'DOWN', MRef, process, Pid, normal} ->
            ok;
        {'DOWN', MRef, process, Pid, Reason} ->
            ct:fail({fold_caller_crashed, Reason})
    after 5000 ->
        ct:fail(fold_caller_did_not_exit)
    end.

assert_fold_failure_result(fold_crash, {'EXIT', {fold_crash, _Stacktrace}}) ->
    ok;
assert_fold_failure_result(fold_worker_killed, {'EXIT', {fold_worker_died, killed}}) ->
    ok;
assert_fold_failure_result(ExpectedFailure, Result) ->
    ct:fail({unexpected_fold_result, ExpectedFailure, Result}).

wait_until_pid(Name, OldPid, 0) ->
    Pid = whereis(Name),
    case is_pid(Pid) andalso (Pid =/= OldPid) of
        true -> Pid;
        false -> ct:fail(store_not_restarted)
    end;
wait_until_pid(Name, OldPid, N) ->
    Pid = whereis(Name),
    case is_pid(Pid) andalso (Pid =/= OldPid) of
        true -> Pid;
        false -> ct:sleep(100), wait_until_pid(Name, OldPid, N - 1)
    end.

read_write_delete_test(Config) ->
    [Node1|OtherNodes] = Nodes = proplists:get_value(nodes, Config),    
    % We only have 1 SWC partition, so empty history is {1,0,true} before joining
    ?assertEqual({1,0,true}, rpc:call(Node1, vmq_swc_plugin, history, [[test]])),
    [?assertEqual({1,0,true}, rpc:call(Node, vmq_swc_plugin, history, [[test]]))
    || Node <- OtherNodes],
    [?assertEqual(ok, rpc:call(Node, vmq_swc_peer_service, join, [Node1]))
     || Node <- OtherNodes],
    Expected = lists:sort(Nodes),
    ok = vmq_swc_test_utils:wait_until_joined(Nodes, Expected),
    [?assertEqual({Node, Expected}, {Node,
                                     lists:sort(vmq_swc_test_utils:get_cluster_members(Node))})
     || Node <- Nodes],
    ?assertEqual(undefined, get_metadata(Node1, {foo, bar}, baz, [])),
    ok = put_metadata(Node1, {foo, bar}, baz, quux, []),
    ?assertEqual(quux, get_metadata(Node1, {foo, bar}, baz, [])),
    ok = wait_until_converged(Nodes, {foo, bar}, baz, quux),
    ok = put_metadata(Node1, {foo, bar}, baz, norf, []),
    ok = wait_until_converged(Nodes, {foo, bar}, baz, norf),
    ok = delete_metadata(Node1, {foo, bar}, baz),
    ok = wait_until_converged(Nodes, {foo, bar}, baz, undefined),
    ok.

partitioned_cluster_test(Config) ->
    [Node1|OtherNodes] = Nodes = proplists:get_value(nodes, Config),
    [?assertEqual(ok, rpc:call(Node, vmq_swc_peer_service, join, [Node1]))
     || Node <- OtherNodes],
    Expected = lists:sort(Nodes),
    ok = vmq_swc_test_utils:wait_until_joined(Nodes, Expected),
    [?assertEqual({Node, Expected}, {Node,
                                     lists:sort(vmq_swc_test_utils:get_cluster_members(Node))})
     || Node <- Nodes],
    ok = wait_until_converged(Nodes, {foo, bar}, baz, undefined),
    ok = put_metadata(Node1, {foo, bar}, baz, quux, []),
    ok = wait_until_converged(Nodes, {foo, bar}, baz, quux),
    {ANodes, BNodes} = lists:split(2, Nodes),
    vmq_swc_test_utils:partition_cluster(ANodes, BNodes),
    %% write to one side
    ok = put_metadata(Node1, {foo, bar}, baz, norf, []),
    %% check that whole side has the new value
    ok = wait_until_converged(ANodes, {foo, bar}, baz, norf),
    %% the far side should have the old value
    ok = wait_until_converged(BNodes, {foo, bar}, baz, quux),
    vmq_swc_test_utils:heal_cluster(ANodes, BNodes),
    %% all the nodes should see the new value
    ok = wait_until_converged(Nodes, {foo, bar}, baz, norf),
    ok.

partitioned_delete_test(Config) ->
    [Node1, Node2] = Nodes = proplists:get_value(nodes, Config),
    ?assertEqual(ok, rpc:call(Node1, vmq_swc_peer_service, join, [Node2])),
    Expected = lists:sort(Nodes),
    ok = vmq_swc_test_utils:wait_until_joined(Nodes, Expected),
    [?assertEqual({Node, Expected}, {Node,
                                     lists:sort(vmq_swc_test_utils:get_cluster_members(Node))})
     || Node <- Nodes],
    ok = wait_until_converged(Nodes, {foo, bar}, baz, undefined),
    ok = write(Node1, {foo, bar}, baz, quux),
    ok = wait_until_converged(Nodes, {foo, bar}, baz, quux),

    %% disable broadcasts
    disable_broadcast(Nodes),

    %% delete on one side
    {_, Context} = read(Node1, {foo, bar}, baz),
    ok = write(Node1, {foo, bar}, baz, '$deleted', Context),
    NoValuePred =
        fun(_, {[], _}) -> true;
           (_Node, {_, _} = _CC) ->
                %% io:format(user, "XXX ~p NoValuePred: ~p~n", [Node, CC]),
                false
        end,
    QuuxValuePred =
        fun(_, {[quux], _}) -> true;
           (_Node, _Val) ->
                false
        end,
    NoCCPred =
        fun(_Node, {[], _} = _Val) ->
                %% io:format(user, "XXX ~p NoCCPred: ~p~n", [Node, Val]),
                true;
           (_Node, _Val) ->
                %% io:format(user, "XXX ~p NoCCPred: ~p~n", [Node, Val]),
                false
        end,
    %% check that writer side has seen the delete
    ok = wait_until_causal_context([Node1], {foo, bar}, baz, NoValuePred),

    %% the far side should have the old value
    ok = wait_until_causal_context([Node2], {foo, bar}, baz, QuuxValuePred),

    %% replicate the delete using manual sync.
    rpc:call(Node1, erlang, send, [?STORE_NAME, {sync_with, Node2}]),
    rpc:call(Node2, erlang, send, [?STORE_NAME, {sync_with, Node1}]),

    %% all the nodes should see the delete and no value should be
    %% present.
    ok = wait_until_causal_context(Nodes, {foo, bar}, baz, NoCCPred),
    %% [dump(N) || N <- Nodes],
    %% io:format(user, "Nodes: ~p~n", [Nodes]),
    ok.

siblings_test(Config) ->
    [Node1|OtherNodes] = Nodes = proplists:get_value(nodes, Config),
    [?assertEqual(ok, rpc:call(Node, vmq_swc_peer_service, join, [Node1]))
     || Node <- OtherNodes],
    Expected = lists:sort(Nodes),
    ok = vmq_swc_test_utils:wait_until_joined(Nodes, Expected),
    [?assertEqual({Node, Expected}, {Node,
                                     lists:sort(vmq_swc_test_utils:get_cluster_members(Node))})
     || Node <- Nodes],
    ok = wait_until_converged(Nodes, {foo, bar}, baz, undefined),
    ok = put_metadata(Node1, {foo, bar}, baz, quux, []),
    ok = put_metadata(Node1, {foo, bar}, canary, 1, []),
    ok = wait_until_converged(Nodes, {foo, bar}, baz, quux),
    ok = wait_until_converged(Nodes, {foo, bar}, canary, 1),
    {ANodes, BNodes} = lists:split(2, Nodes),
    vmq_swc_test_utils:partition_cluster(ANodes, BNodes),
    %% write to one side
    ok = put_metadata(Node1, {foo, bar}, baz, norf, []),
    ok = put_metadata(Node1, {foo, bar}, canary, 2, []),
    %% check that whole side has the new value
    ok = wait_until_converged(ANodes, {foo, bar}, baz, norf),
    ok = wait_until_converged(ANodes, {foo, bar}, canary, 2),
    %% the far side should have the old value
    ok = wait_until_converged(BNodes, {foo, bar}, baz, quux),
    ok = wait_until_converged(BNodes, {foo, bar}, canary, 1),
    %% write a competing value to the other side
    [Node3|_] = BNodes,
    ok = put_metadata(Node3, {foo, bar}, baz, mork, []),
    ok = wait_until_converged(BNodes, {foo, bar}, baz, mork),
    vmq_swc_test_utils:heal_cluster(ANodes, BNodes),
    %% block until the canary key converges
    ok = wait_until_converged(Nodes, {foo, bar}, canary, 2),
    %% make sure we have siblings, but don't resolve them yet
    ok = wait_until_sibling(Nodes, {foo, bar}, baz),
    %% resolve the sibling
    ResolverFun = fun ?MODULE:resolver/1,
    spork = get_metadata(Node1, {foo, bar}, baz, [{resolver, ResolverFun}, {allow_put, false}]),
    %% without allow_put set, all the siblings are still there...
    ok = wait_until_sibling(Nodes, {foo, bar}, baz),
    %% resolve the sibling and write it back
    spork = get_metadata(Node1, {foo, bar}, baz, [{resolver, ResolverFun}, {allow_put, true}]),
    %% check all the nodes see the resolution
    ok = wait_until_converged(Nodes, {foo, bar}, baz, spork),
    ok.

cluster_join_test(Config) ->
    % we form two clusters, fill them with data, let the log GC cleanup
    % all history and let them join, as a result all nodes should have all the data.
    [OtherNode, Node1 | OtherNodes] = AllNodes = proplists:get_value(nodes, Config),
    [?assertEqual(ok, rpc:call(Node, vmq_swc_peer_service, join, [Node1]))
     || Node <- OtherNodes],
    Nodes0 = [Node1 | OtherNodes],
    Expected0 = lists:sort(Nodes0),
    ok = vmq_swc_test_utils:wait_until_joined(Nodes0, Expected0),
    [?assertEqual({Node, Expected0}, {Node,
                                     lists:sort(vmq_swc_test_utils:get_cluster_members(Node))})
     || Node <- Nodes0],
    % Fill Cluster 1
    ok = wait_until_converged(Nodes0, {foo, bar}, baz, undefined),
    ok = put_metadata(Node1, {foo, bar}, baz, quux, []),
    ok = put_metadata(Node1, {foo, bar}, canary, 1, []),
    ok = wait_until_converged(Nodes0, {foo, bar}, baz, quux),
    ok = wait_until_converged(Nodes0, {foo, bar}, canary, 1),

    % join the two clusters
    ?assertEqual(ok, rpc:call(OtherNode, vmq_swc_peer_service, join, [Node1])),
    Expected1 = lists:sort(AllNodes),
    ok = vmq_swc_test_utils:wait_until_joined(AllNodes, Expected1),
    ok = wait_until_converged(AllNodes, {foo, bar}, baz, quux),
    ok = wait_until_converged(AllNodes, {foo, bar}, canary, 1).

cluster_leave_test(Config) ->
    [Node1|OtherNodes] = Nodes = proplists:get_value(nodes, Config),
    [?assertEqual(ok, rpc:call(Node, vmq_swc_peer_service, join, [Node1]))
     || Node <- OtherNodes],
    Expected = lists:sort(Nodes),
    ok = vmq_swc_test_utils:wait_until_joined(Nodes, Expected),
    [?assertEqual({Node, Expected}, {Node,
                                     lists:sort(vmq_swc_test_utils:get_cluster_members(Node))})
     || Node <- Nodes],
    ok = wait_until_converged(Nodes, {foo, bar}, baz, undefined),
    ok = put_metadata(Node1, {foo, bar}, baz, quux, []),
    ok = put_metadata(Node1, {foo, bar}, canary, 1, []),
    ok = wait_until_converged(Nodes, {foo, bar}, baz, quux),
    ok = wait_until_converged(Nodes, {foo, bar}, canary, 1),

    % remove Node1
    ok = rpc:call(Node1, vmq_swc_peer_service, leave, [[]]),
    [Node2|_] = Nodes1 = Nodes -- [Node1],

    % put some new data
    ok = put_metadata(Node2, {foo, bar}, hello, world, []),
    ok = wait_until_converged(Nodes1, {foo, bar}, hello, world).

events_test(Config) ->
    [Node1|OtherNodes] = Nodes = proplists:get_value(nodes, Config),
    [?assertEqual(ok, rpc:call(Node, vmq_swc_peer_service, join, [Node1]))
     || Node <- OtherNodes],
    Expected = lists:sort(Nodes),
    ok = vmq_swc_test_utils:wait_until_joined(Nodes, Expected),
    [?assertEqual({Node, Expected}, {Node,
                                     lists:sort(vmq_swc_test_utils:get_cluster_members(Node))})
     || Node <- Nodes],

    T = ets:new(test_swc_events, [named_table, public, {write_concurrency, true}]),

    Myself = node(),
    Fun = fun ?MODULE:event_subscribe/1,
    [begin
         SwcGroupConfig = config(Node),
         rpc:call(Node, persistent_term, put, [main_test_node, Myself]),
         rpc:call(Node, vmq_swc_store, subscribe, [SwcGroupConfig, rand, Fun])
     end || Node <- Nodes],

    lists:foreach(fun(I) ->
                          RandNode = lists:nth(rand:uniform(length(Nodes)), Nodes),
                          ok = put_metadata(RandNode, rand, I, I, [])
                  end, lists:seq(1, 1000)),

    ok =
        vmq_swc_test_utils:wait_until(fun() ->
                      ets:info(test_swc_events, size) == length(Nodes) * 1000
                   end, 60*2, 500),
    ct:pal("ETS table size after Put: ~p~n", [ets:info(test_swc_events, size)]),

    lists:foreach(fun(I) ->
                          RandNode = lists:nth(rand:uniform(length(Nodes)), Nodes),
                          ok = delete_metadata(RandNode, rand, I)
                  end, lists:seq(1, 1000)),
    ok = vmq_swc_test_utils:wait_until(fun() -> ets:info(T, size) == 0 end, 60*2, 500),
    ct:pal("ETS table size after Delete 2: ~p~n", [ets:info(T, size)]),
    ok.

full_sync_test(Config) ->
    [LastNode|Nodes] = proplists:get_value(nodes, Config),
    [Node1|OtherNodes] = Nodes,
    [?assertEqual(ok, rpc:call(Node, vmq_swc_peer_service, join, [Node1]))
     || Node <- OtherNodes],

    Expected = lists:sort(Nodes),
    ok = vmq_swc_test_utils:wait_until_joined(Nodes, Expected),
    [?assertEqual({Node, Expected}, {Node,
                                     lists:sort(vmq_swc_test_utils:get_cluster_members(Node))})
     || Node <- Nodes],
    % at this point the cluster is fully clustered with the exception of LastNode
    Objects = [{crypto:strong_rand_bytes(100), I} || I <- lists:seq(1,1000)], % use something where insertion order doesn't reflect key ordering.
    lists:foreach(fun({Key, Val}) ->
                          RandNode = lists:nth(rand:uniform(length(Nodes)), Nodes),
                          ok = put_metadata(RandNode, rand, Key, Val, [])
                  end, Objects),

    lists:foreach(fun({Key, Val}) ->
                           ok = wait_until_converged(Nodes, rand, Key, Val)
                   end, Objects),

    % let's join the LastNode,
    ?assertEqual(ok, rpc:call(LastNode, vmq_swc_peer_service, join, [Node1])),

    % insert some more entries while joining the cluster
    Objects1 = [{crypto:strong_rand_bytes(100), I + 100} || I <- lists:seq(1,100)], % use something where insertion order doesn't reflect key ordering.
    lists:foreach(fun({Key, Val}) ->
                          RandNode = lists:nth(rand:uniform(length(Nodes)), Nodes),
                          ok = put_metadata(RandNode, rand, Key, Val, [])
                  end, Objects1),

    lists:foreach(fun({Key, Val}) ->
                          ok = wait_until_converged([LastNode|Nodes], rand, Key, Val)
                  end, Objects ++ Objects1).

disable_broadcast(Nodes) ->
    [ok = rpc:call(N, vmq_swc_store, set_broadcast, [config(N), false])
     || N <- Nodes].

broadcast(_Objects, _Peers) ->
    %% drop!
    ok.

config(Node) ->
    rpc:call(Node, vmq_swc, config, [?SWC_GROUP]).


%% ===================================================================
%% utility functions
%% ===================================================================

%% Raw api (no sibling merges)
write(Node, Prefix, Key, Val) ->
    rpc:call(Node, vmq_swc, raw_put, [?SWC_GROUP, Prefix, Key, Val, swc_vv:new()]).

write(Node, Prefix, Key, Val, Context) ->
    rpc:call(Node, vmq_swc, raw_put, [?SWC_GROUP, Prefix, Key, Val, Context]).

delete(Node, Prefix, Key) ->
    %% Metadata delete doesn't do any merges
    delete_metadata(Node, Prefix, Key).

read(Node, Prefix, Key) ->
    rpc:call(Node, vmq_swc, raw_get, [?SWC_GROUP, Prefix, Key]).

%% Metadata API
get_metadata(Node, Prefix, Key, Opts) ->
    rpc:call(Node, vmq_swc, get, [?SWC_GROUP, Prefix, Key, Opts]).

put_metadata(Node, Prefix, Key, ValueOrFun, Opts) ->
    rpc:call(Node, vmq_swc, put, [?SWC_GROUP, Prefix, Key, ValueOrFun, Opts]).

delete_metadata(Node, Prefix, Key) ->
    rpc:call(Node, vmq_swc, delete, [?SWC_GROUP, Prefix, Key]).

wait_until_converged(Nodes, Prefix, Key, ExpectedValue) ->
    vmq_swc_test_utils:wait_until(
      fun() ->
              lists:all(
                fun(X) -> X == true end,
                vmq_swc_test_utils:pmap(
                  fun(Node) ->
                          Tmp = get_metadata(Node, Prefix,
                                                        Key,
                                                        [{allow_put,
                                                          false}]),
                          case ExpectedValue == Tmp of
                              true -> true;
                              false ->
                                  false
                          end
                  end, Nodes))
      end, 60*3, 500).

wait_until_causal_context(Nodes, Prefix, Key, PredicateFun) ->
    vmq_swc_test_utils:wait_until(
      fun() ->
              lists:all(fun(X) -> X == true end,
                        vmq_swc_test_utils:pmap(
                          fun(Node) ->
                                  Val = read(Node, Prefix, Key),
                                  PredicateFun(Node, Val)
                          end, Nodes))
      end, 60*2, 500).

wait_until_sibling(Nodes, Prefix, Key) ->
    vmq_swc_test_utils:wait_until(fun() ->
                lists:all(fun(X) -> X == true end,
                          vmq_swc_test_utils:pmap(fun(Node) ->
                                case read(Node, Prefix, Key) of
                                    undefined -> false;
                                    {Values, _Context} ->
                                        length(Values) > 1
                                end
                        end, Nodes))
end, 60*2, 500).

wait_until_log_gc(Nodes) ->
    vmq_swc_test_utils:wait_until(
      fun() ->
              lists:all(fun(X) -> X == true end,
                        vmq_swc_test_utils:pmap(
                          fun(Node) ->
                                  case rpc:call(Node, vmq_swc_store, dump, [?STORE_NAME]) of
                                      #{log := #{n := 0, key_memory := 0, data_memory := 0, data := []}} -> true;
                                      _ ->
                                          false
                                  end
                          end, Nodes))
      end, 60*2, 500).

dump(Node) ->
    Dump =  rpc:call(Node, vmq_swc_store, dump, [?STORE_NAME]),
    State = rpc:call(Node, sys, get_state, [vmq_swc_store]),
    io:format(user, "~p NC: ~p~nstate: ~p~n", [Node, Dump, State]).

event_subscribe({updated, rand, Key, _OldValues, NewValues}) ->
    MainNode = persistent_term:get(main_test_node),
    rpc:call(MainNode, ets, insert, [test_swc_events, {{node(), Key}, NewValues}]);
event_subscribe({deleted, rand, Key, _OldValues}) ->
    MainNode = persistent_term:get(main_test_node),
    rpc:call(MainNode, ets, delete, [test_swc_events, {node(), Key}]).

resolver(_Object) ->
    spork.
