%% Copyright 2024 Octavo Labs/VerneMQ (https://vernemq.com/)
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

-module(vmq_balance_cluster_SUITE).
-include_lib("kernel/include/logger.hrl").

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

%% ===================================================================
%% common_test callbacks
%% ===================================================================

init_per_suite(Config) ->
    S = vmq_test_utils:get_suite_rand_seed(),
    Config0 = vmq_cluster_test_utils:init_distribution(Config),
    [S | Config0].

end_per_suite(_Config) ->
    _Config.

init_per_testcase(Case, Config) ->
    vmq_test_utils:seed_rand(Config),
    NodeWithPorts =
        [vmq_cluster_test_utils:random_node_with_port(Case) || _I <- lists:seq(1, 3)],
    Nodes =
        vmq_cluster_test_utils:pmap(
            fun({N, Port}) ->
                {ok, Peer, Node} =
                    vmq_cluster_test_utils:start_node(N, Config, Case),
                {ok, _} =
                    rpc:call(Node, vmq_server_cmd, listener_start, [Port, []]),
                ok = rpc:call(Node, vmq_auth, register_hooks, []),
                {Peer, Node, Port}
            end,
            NodeWithPorts),
    {_, CoverNodes, _} = lists:unzip3(Nodes),
    {ok, _} = ct_cover:add_nodes(CoverNodes),
    ok = vmq_cluster_test_utils:refresh_plugin_hooks(Nodes),
    [{nodes, Nodes} | Config].

end_per_testcase(_, Config) ->
    {_, NodeList} = lists:keyfind(nodes, 1, Config),
    {Peers, Nodes, _} = lists:unzip3(NodeList),
    vmq_cluster_test_utils:pmap(
        fun({Peer, Node}) ->
            vmq_cluster_test_utils:stop_peer(Peer, Node)
        end,
        lists:zip(Peers, Nodes)),
    ok.

all() ->
    [
     balance_srv_running_on_all_nodes_test,
     balance_disabled_all_nodes_accept_test,
     balance_enabled_cluster_stats_test,
     balance_enabled_even_distribution_accepts_test,
     balance_http_endpoint_on_cluster_test,
     balance_metrics_on_cluster_test,
     balance_skewed_node_rejects_test
    ].

%% ===================================================================
%% Tests
%% ===================================================================

balance_srv_running_on_all_nodes_test(Config) ->
    %% Verify vmq_balance_srv is running on every node in the cluster
    ok = vmq_cluster_test_utils:ensure_cluster(Config),
    Nodes = proplists:get_value(nodes, Config),
    {_, NodeNames, _} = lists:unzip3(Nodes),
    lists:foreach(fun(Node) ->
        Pid = rpc:call(Node, erlang, whereis, [vmq_balance_srv]),
        ?assert(is_pid(Pid)),
        ct:pal("vmq_balance_srv running on ~p: ~p", [Node, Pid])
    end, NodeNames).

balance_disabled_all_nodes_accept_test(Config) ->
    %% When balance is disabled (default), all nodes should accept
    ok = vmq_cluster_test_utils:ensure_cluster(Config),
    Nodes = proplists:get_value(nodes, Config),
    {_, NodeNames, _} = lists:unzip3(Nodes),
    lists:foreach(fun(Node) ->
        Result = rpc:call(Node, vmq_balance_srv, is_accepting, []),
        ?assert(Result),
        ct:pal("Node ~p is_accepting=~p (disabled)", [Node, Result])
    end, NodeNames).

balance_enabled_cluster_stats_test(Config) ->
    %% Enable balance on all nodes, verify they can see each other's counts
    ok = vmq_cluster_test_utils:ensure_cluster(Config),
    Nodes = proplists:get_value(nodes, Config),
    {_, NodeNames, _} = lists:unzip3(Nodes),
    %% Enable balance on all nodes
    lists:foreach(fun(Node) ->
        ok = rpc:call(Node, vmq_config, set_env, [balance_enabled, true, false]),
        ok = rpc:call(Node, vmq_config, set_env, [balance_check_interval, 500, false]),
        restart_remote_balance_srv(Node)
    end, NodeNames),
    ok = wait_for_counts(NodeNames, maps:from_keys(NodeNames, 0)),
    %% All nodes should report stats with 3 nodes
    lists:foreach(fun(Node) ->
        {IsAccepting, LocalConns, ClusterAvg, IsEnabled} =
            rpc:call(Node, vmq_balance_srv, balance_stats, []),
        ct:pal("Node ~p: accepting=~p local=~p avg=~p enabled=~p",
               [Node, IsAccepting, LocalConns, ClusterAvg, IsEnabled]),
        ?assertEqual(1, IsEnabled),
        ?assertEqual(1, IsAccepting),  %% 0 connections, should accept
        ?assertEqual(0, LocalConns),
        ?assertEqual(0.0, ClusterAvg)
    end, NodeNames).

balance_enabled_even_distribution_accepts_test(Config) ->
    %% With balance enabled and connections evenly distributed,
    %% all nodes should accept
    ok = vmq_cluster_test_utils:ensure_cluster(Config),
    Nodes = proplists:get_value(nodes, Config),
    {_, NodeNames, Ports} = lists:unzip3(Nodes),
    %% Enable balance on all nodes with low min_connections
    lists:foreach(fun(Node) ->
        ok = rpc:call(Node, vmq_config, set_env, [balance_enabled, true, false]),
        ok = rpc:call(Node, vmq_config, set_env, [balance_min_connections, 0, false]),
        ok = rpc:call(Node, vmq_config, set_env, [balance_check_interval, 500, false]),
        restart_remote_balance_srv(Node)
    end, NodeNames),
    %% Connect same number of clients to each node
    ClientsPerNode = 5,
    Sockets = lists:flatmap(fun({_Node, Port, Idx}) ->
        [begin
            ClientId = "bal-even-" ++ integer_to_list(Idx) ++ "-" ++ integer_to_list(I),
            Connect = packet:gen_connect(ClientId, [{keepalive, 60}]),
            Connack = packet:gen_connack(0),
            {ok, Socket} = packet:do_client_connect(Connect, Connack,
                                                     [{port, Port}]),
            Socket
        end || I <- lists:seq(1, ClientsPerNode)]
    end, lists:zip3(NodeNames, Ports, lists:seq(1, length(NodeNames)))),
    ok = wait_for_counts(NodeNames, maps:from_keys(NodeNames, ClientsPerNode)),
    %% All nodes should still be accepting (even distribution)
    lists:foreach(fun(Node) ->
        Result = rpc:call(Node, vmq_balance_srv, is_accepting, []),
        ct:pal("Node ~p is_accepting=~p (even distribution)", [Node, Result]),
        ?assert(Result)
    end, NodeNames),
    %% Cleanup
    lists:foreach(fun(S) -> gen_tcp:close(S) end, Sockets).

balance_http_endpoint_on_cluster_test(Config) ->
    %% Verify the HTTP endpoint works on cluster nodes
    ok = vmq_cluster_test_utils:ensure_cluster(Config),
    Nodes = proplists:get_value(nodes, Config),
    {_, NodeNames, _} = lists:unzip3(Nodes),
    application:ensure_all_started(inets),
    %% Start HTTP listeners on each node
    HttpPorts = lists:map(fun(Node) ->
        HttpPort = vmq_test_utils:get_free_port(),
        ok = rpc:call(Node, vmq_config, set_env,
                      [http_modules_auth,
                       #{vmq_balance_http => "noauth"}, false]),
        {ok, _} = rpc:call(Node, vmq_server_cmd, listener_start,
                           [HttpPort, [{http, true},
                                       {config_mod, vmq_balance_http},
                                       {config_fun, routes}]]),
        {Node, HttpPort}
    end, NodeNames),
    %% Query each node's balance-health endpoint
    lists:foreach(fun({Node, HttpPort}) ->
        Url = "http://127.0.0.1:" ++ integer_to_list(HttpPort) ++ "/api/balance-health",
        {ok, {{_, 200, _}, _Headers, Body}} = httpc:request(Url),
        Json = vmq_json:decode(list_to_binary(Body), [return_maps, {labels, binary}]),
        ?assertEqual(<<"accepting">>, maps:get(<<"status">>, Json)),
        ct:pal("Node ~p HTTP balance-health: ~p", [Node, Json])
    end, HttpPorts),
    %% Cleanup
    lists:foreach(fun({_Node, HttpPort}) ->
        %% Stop is best-effort in cluster tests
        catch vmq_server_cmd:listener_stop(HttpPort, "127.0.0.1", false)
    end, HttpPorts).

balance_metrics_on_cluster_test(Config) ->
    %% Verify balance metrics report correct default values on cluster nodes
    ok = vmq_cluster_test_utils:ensure_cluster(Config),
    Nodes = proplists:get_value(nodes, Config),
    {_, NodeNames, _} = lists:unzip3(Nodes),
    lists:foreach(fun(Node) ->
        {IsAccepting, LocalConns, ClusterAvg, IsEnabled} =
            rpc:call(Node, vmq_balance_srv, balance_stats, []),
        ct:pal("Node ~p metrics: accepting=~p conns=~p avg=~p enabled=~p",
               [Node, IsAccepting, LocalConns, ClusterAvg, IsEnabled]),
        %% Disabled by default: accepting=1, enabled=0, no connections
        ?assertEqual(1, IsAccepting),
        ?assertEqual(0, LocalConns),
        ?assertEqual(0.0, ClusterAvg),
        ?assertEqual(0, IsEnabled)
    end, NodeNames).

balance_skewed_node_rejects_test(Config) ->
    %% Create an imbalanced cluster: load one node heavily, leave others empty.
    %% The overloaded node should eventually reject.
    ok = vmq_cluster_test_utils:ensure_cluster(Config),
    Nodes = proplists:get_value(nodes, Config),
    [{_, _Node1, Port1}, {_, _Node2, _Port2}, {_, _Node3, _Port3}] = Nodes,
    {_, NodeNames, _} = lists:unzip3(Nodes),
    %% Enable balance on all nodes with aggressive settings
    lists:foreach(fun(Node) ->
        ok = rpc:call(Node, vmq_config, set_env, [balance_enabled, true, false]),
        ok = rpc:call(Node, vmq_config, set_env, [balance_threshold, "1.1", false]),
        ok = rpc:call(Node, vmq_config, set_env, [balance_hysteresis, "0.05", false]),
        ok = rpc:call(Node, vmq_config, set_env, [balance_min_connections, 0, false]),
        ok = rpc:call(Node, vmq_config, set_env, [balance_check_interval, 300, false]),
        restart_remote_balance_srv(Node)
    end, NodeNames),
    %% Connect many clients to node1 only, leave others at 0
    NumClients = 30,
    Sockets = [begin
        ClientId = "bal-skew-" ++ integer_to_list(I),
        Connect = packet:gen_connect(ClientId, [{keepalive, 60}]),
        Connack = packet:gen_connack(0),
        {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, Port1}]),
        Socket
    end || I <- lists:seq(1, NumClients)],
    [OverloadedNode | OtherNodes] = NodeNames,
    ExpectedCounts = maps:put(OverloadedNode, NumClients, maps:from_keys(OtherNodes, 0)),
    ok = wait_for_counts(NodeNames, ExpectedCounts),
    {OvAccepting, OvLocalConns, OvClusterAvg, OvEnabled} =
        rpc:call(OverloadedNode, vmq_balance_srv, balance_stats, []),
    ct:pal("Overloaded node ~p: accepting=~p local=~p avg=~p enabled=~p",
           [OverloadedNode, OvAccepting, OvLocalConns, OvClusterAvg, OvEnabled]),
    ?assertEqual(0, OvAccepting),  %% rejecting
    ?assertEqual(1, OvEnabled),
    ?assertEqual(NumClients, OvLocalConns),
    %% Avg should be NumClients / 3 nodes = 10.0
    ?assert(abs(OvClusterAvg - (NumClients / 3)) < 0.01),
    %% Other nodes (empty) should be accepting
    lists:foreach(fun(Node) ->
        Result = rpc:call(Node, vmq_balance_srv, is_accepting, []),
        ct:pal("Empty node ~p is_accepting=~p", [Node, Result]),
        ?assert(Result)
    end, OtherNodes),
    %% Verify HTTP endpoint reflects the rejection
    application:ensure_all_started(inets),
    HttpPort = vmq_test_utils:get_free_port(),
    ok = rpc:call(OverloadedNode, vmq_config, set_env,
                  [http_modules_auth,
                   #{vmq_balance_http => "noauth"}, false]),
    {ok, _} = rpc:call(OverloadedNode, vmq_server_cmd, listener_start,
                       [HttpPort, [{http, true},
                                   {config_mod, vmq_balance_http},
                                   {config_fun, routes}]]),
    Url = "http://127.0.0.1:" ++ integer_to_list(HttpPort) ++ "/api/balance-health",
    %% A slow collection round must not flip a rejecting probe to 200.
    ok = rpc:call(OverloadedNode, sys, suspend, [vmq_balance_srv]),
    try
        {ok, {{_, StatusCode, _}, _Headers, Body}} = httpc:request(Url),
        ?assertEqual(503, StatusCode),
        Json = vmq_json:decode(list_to_binary(Body), [return_maps, {labels, binary}]),
        ?assertEqual(<<"rejecting">>, maps:get(<<"status">>, Json))
    after
        ok = rpc:call(OverloadedNode, sys, resume, [vmq_balance_srv])
    end,
    %% A runtime change must not make the recovery threshold non-positive.
    ok = rpc:call(OverloadedNode, vmq_config, set_env, [balance_hysteresis, "1.1", false]),
    GetInfo = fun() -> rpc:call(OverloadedNode, vmq_balance_srv, info, []) end,
    #{last_tick_ms := Before} = GetInfo(),
    ok = vmq_cluster_test_utils:wait_until(fun() ->
        maps:get(last_tick_ms, GetInfo()) > Before
    end, 50, 100),
    #{threshold := 1.1, hysteresis := 0.05} =
        rpc:call(OverloadedNode, vmq_balance_srv, info, []),
    %% Cleanup
    lists:foreach(fun(S) -> gen_tcp:close(S) end, Sockets).

%% ===================================================================
%% Helpers
%% ===================================================================

wait_for_counts(Nodes, Expected) ->
    vmq_cluster_test_utils:wait_until(fun() ->
        lists:all(fun(Node) ->
            case rpc:call(Node, vmq_balance_srv, info, []) of
                #{enabled := true, node_counts := Expected} -> true;
                _ -> false
            end
        end, Nodes)
    end, 150, 100).

restart_remote_balance_srv(Node) ->
    OldPid = rpc:call(Node, erlang, whereis, [vmq_balance_srv]),
    rpc:call(Node, supervisor, terminate_child, [vmq_server_sup, vmq_balance_srv]),
    rpc:call(Node, supervisor, restart_child, [vmq_server_sup, vmq_balance_srv]),
    vmq_cluster_test_utils:wait_until(fun() ->
        case rpc:call(Node, erlang, whereis, [vmq_balance_srv]) of
            Pid when is_pid(Pid), Pid =/= OldPid -> true;
            _ -> false
        end
    end, 50, 100).
