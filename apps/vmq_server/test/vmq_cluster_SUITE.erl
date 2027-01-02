-module(vmq_cluster_SUITE).
-include_lib("kernel/include/logger.hrl").

-compile(export_all).
-compile(nowarn_export_all).

-compile(nowarn_deprecated_function).

-include_lib("eunit/include/eunit.hrl").
-include_lib("vmq_commons/include/vmq_types.hrl").

-include("src/vmq_server.hrl").

-define(stacktrace,
        try
            throw(foo)
        catch
            _:foo:Stacktrace ->
                Stacktrace
        end).

%% ===================================================================
%% common_test callbacks
%% ===================================================================
init_per_suite(Config) ->
    S = vmq_test_utils:get_suite_rand_seed(),
    Config0 = vmq_cluster_test_utils:init_distribution(Config),
    ?LOG_INFO("node name ~p", [node()]),
    [S | Config0].

end_per_suite(_Config) ->
    _Config.

init_per_testcase(convert_new_msgs_to_old_format, Config) ->
    %% no setup necessary,
    Config;
init_per_testcase(Case, Config) ->
    vmq_test_utils:seed_rand(Config),
    Config1 =
        case Case of
            multiple_connect_unclean_test ->
                [{max_inflight_messages, 1} | Config];
            _ ->
                Config
        end,
    NodeWithPorts =
        [vmq_cluster_test_utils:random_node_with_port(Case) || _I <- lists:seq(1, 3)],
    Nodes =
        vmq_cluster_test_utils:pmap(fun({N, Port}) ->
                                       {ok, Peer, Node} =
                                           vmq_cluster_test_utils:start_node(N, Config1, Case),
                                       {ok, _} =
                                           rpc:call(Node,
                                                    vmq_server_cmd,
                                                    listener_start,
                                                    [Port, []]),
                                       %% allow all
                                       ok = rpc:call(Node, vmq_auth, register_hooks, []),
                                       {Peer, Node, Port}
                                     end,
                                     NodeWithPorts),
    {_, CoverNodes, _} = lists:unzip3(Nodes),
    {ok, _} = ct_cover:add_nodes(CoverNodes),
    ok = vmq_cluster_test_utils:refresh_plugin_hooks(Nodes),
    [{nodes, Nodes}| Config1].

end_per_testcase(convert_new_msgs_to_old_format, Config) ->
    %% no teardown necessary,
    Config;
end_per_testcase(_, Config) ->
    {_, NodeList} = lists:keyfind(nodes, 1, Config),
    {Peers, Nodes, _} = lists:unzip3(NodeList),
   vmq_cluster_test_utils:pmap(fun({Peer, Node}) ->
                                   %{ok, _} = rpc:call(Node, application, stop, [vmq_server]),
                                   vmq_cluster_test_utils:stop_peer(Peer, Node)
                                end,
                                lists:zip(Peers, Nodes)),
    ok.

all() ->
    [multiple_connect_test,
     multiple_connect_unclean_test,
     distributed_subscribe_test,
     racing_connect_test,
     % ,racing_subscriber_test
     aborted_queue_migration_test,
     cluster_join_with_wait_reaches_readiness_test,
     cluster_leave_test,
     cluster_leave_myself_test,
     cluster_leave_dead_node_test,
     register_after_old_node_died_test,
     register_while_old_node_hangs_test,
     refuse_register_while_old_node_hangs_test,
     shared_subs_random_policy_test,
     shared_subs_prefer_local_policy_test,
     shared_subs_prefer_local_ignores_stale_local_subscribers,
     shared_subs_local_only_policy_test,
      cross_node_publish_subscribe,
      vmqs_cross_node_publish_subscribe_tlsv12,
      vmqs_cross_node_publish_subscribe_tlsv13,
      vmqs_cross_node_publish_subscribe_verify_peer,
      vmqs_cross_node_publish_subscribe_mutual_tls,
     qos2_resume_after_cross_node_queue_migration,
     late_join_node_syncs_subscriptions,
     late_join_node_syncs_retained_messages,
     concurrent_retained_put_delete_metadata_test,
     concurrent_retained_put_put_metadata_test,
     concurrent_subscriber_metadata_lww_test,
     concurrent_subscriber_unsubscribe_test,
     unsubscribe_before_partitioned_reconnect_test,
     concurrent_durable_config_lww_test,
     restarted_node_has_no_stale_sessions,
     routing_table_survives_node_restart,
     convert_new_msgs_to_old_format].

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Actual Tests
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
cluster_join_with_wait_reaches_readiness_test(Config) ->
    [{_, DiscoveryNode, _}|JoiningNodes] = proplists:get_value(nodes, Config),
    true = lists:all(
        fun(Result) -> Result =:= ok end,
        vmq_cluster_test_utils:pmap(
            fun({_Peer, JoiningNode, _}) ->
                {ok, _} = rpc:call(
                    JoiningNode,
                    vmq_server_cli,
                    command,
                    [
                        [
                            "vmq-admin",
                            "cluster",
                            "join",
                            "discovery-node=" ++ atom_to_list(DiscoveryNode),
                            "--wait",
                            "--timeout=300"
                        ],
                        false
                    ]
                ),
                ok
            end,
            JoiningNodes
        )
    ),
    [?assertEqual(up, rpc:call(JoiningNode, vmq_cluster_node_sup, node_status,
                               [DiscoveryNode]))
     || {_, JoiningNode, _} <- JoiningNodes],
    [?assertEqual(up, rpc:call(DiscoveryNode, vmq_cluster_node_sup, node_status,
                               [JoiningNode]))
     || {_, JoiningNode, _} <- JoiningNodes],
    ok.

multiple_connect_test(Config) ->
    ok = ensure_cluster(Config),
    {_, Nodes} = lists:keyfind(nodes, 1, Config),
    NrOfConnects = 250,
    NrOfProcesses = NrOfConnects div 50, %rand:uniform(NrOfConnects),
    NrOfMsgsPerProcess = NrOfConnects div NrOfProcesses,
    publish(Nodes, NrOfProcesses, NrOfMsgsPerProcess),
    done = receive_times(done, NrOfProcesses),
    true = check_unique_client("connect-multiple", Nodes),
    Config.

wait_until_converged_fold(Fun, Init, ExpectedResult, Nodes) ->
    {_, NodeNames, _} = lists:unzip3(Nodes),
    vmq_cluster_test_utils:wait_until(fun() ->
                                         ExpectedResult =:= lists:foldl(Fun, Init, NodeNames)
                                      end,
                                      60 * 2,
                                      5000).

wait_until_converged(Nodes, Fun, ExpectedReturn) ->
    ct:pal("wait until converged~n"),
    {_, NodeNames, _} = lists:unzip3(Nodes),
    ct:pal("NodeNames ~p~n", [NodeNames]),
    vmq_cluster_test_utils:wait_until(fun() ->
                                         lists:all(fun(X) -> X == true end,
                                                   vmq_cluster_test_utils:pmap(fun(Node) ->
                                                                                  ExpectedReturn
                                                                                  == Fun(Node)
                                                                               end,
                                                                               NodeNames))
                                      end,
                                      100 * 2,
                                      500).

multiple_connect_unclean_test(Config) ->
    %% This test makes sure that a cs false subscriber can receive QoS
    %% 1 messages, one message at a time only acknowledging one message
    %% per connection.
    % ok = vmq_plugin_mgr:enable_module_plugin(
    %     auth_on_register, ?MODULE, hook_uname_password_success, 5), % to set max_inflight_window to 1
    ok = ensure_cluster(Config),
    {_, Nodes} = lists:keyfind(nodes, 1, Config),
    ct:sleep(15000),
    Topic = "qos1/multiple/test",
    Connect =
        packet:gen_connect("connect-unclean", [{clean_session, false}, {keepalive, 10}]),
    Connack = packet:gen_connack(0),
    Subscribe = packet:gen_subscribe(123, Topic, 1),
    Suback = packet:gen_suback(123, 1),
    Disconnect = packet:gen_disconnect(),
    {_RandomPeer, RandomNode, RandomPort} = random_node(Nodes),
    ct:pal("RandomNode : ~p Random Port: ~p ", [RandomNode, RandomPort]),
    Cookie = erlang:get_cookie(),
    ct:pal("Cookie: ~p~n", [Cookie]),
    Sum1 = rpc:call(RandomNode, vmq_queue_sup_sup, summary, []),
    ct:pal("subs in beginning ~p~n", [Sum1]),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, RandomPort}]),
    ok = gen_tcp:send(Socket, Subscribe),
    ok = packet:expect_packet(Socket, "suback", Suback),
    ok = gen_tcp:send(Socket, Disconnect),
    gen_tcp:close(Socket),
    ok =
        wait_until_converged(Nodes,
                             fun(N) ->
                                S = rpc:call(N, vmq_reg, total_subscriptions, []),
                                % ct:pal("Subscription Total ~p at Node ~p~n", [S, N]),
                                S
                             end,
                             [{total, 1}]),
    [PublishNode | _] = Nodes,
    % ct:pal("Publish Node ~p Nodes: ~p~n", [PublishNode, Nodes]),
    Payloads = publish_random([PublishNode], 20, Topic),
    % ct:pal("subs after first disconnect ~p~n", [vmq_queue_sup_sup:summary()]),
    ok =
        vmq_cluster_test_utils:wait_until(fun() ->
                                             20
                                             == rpc:call(RandomNode,
                                                         vmq_reg,
                                                         stored,
                                                         [{"", <<"connect-unclean">>}])
                                          end,
                                          120,
                                          500),
    ct:pal("Number of stored messages ~p~n",
           [rpc:call(RandomNode, vmq_reg, stored, [{"", <<"connect-unclean">>}])]),
    ct:sleep(15000),
    ConsumerNode = random_node(Nodes),
    ok = receive_publishes(ConsumerNode, Topic, Payloads).

distributed_subscribe_test(Config) ->
    ok = ensure_cluster(Config),
    {_, Nodes} = lists:keyfind(nodes, 1, Config),
    ct:sleep(10000),
    Topic = "qos1/distributed/test",
    Sockets =
        [begin
             Connect =
                 packet:gen_connect("connect-" ++ integer_to_list(Port),
                                    [{clean_session, true}, {keepalive, 60}]),
             Connack = packet:gen_connack(0),
             Subscribe = packet:gen_subscribe(123, Topic, 1),
             Suback = packet:gen_suback(123, 1),
             {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, Port}]),
             ok = gen_tcp:send(Socket, Subscribe),
             ok = packet:expect_packet(Socket, "suback", Suback),
             Socket
         end
         || {_, _, Port} <- Nodes],
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, length(Sockets)}]),
    [PubSocket | Rest] = Sockets,
    Publish = packet:gen_publish(Topic, 1, <<"test-message">>, [{mid, 1}]),
    Puback = packet:gen_puback(1),
    ok = gen_tcp:send(PubSocket, Publish),
    ok = packet:expect_packet(PubSocket, "puback", Puback),
    _ = [begin
             ok = packet:expect_packet(Socket, "publish", Publish),
             ok = gen_tcp:send(Socket, Puback),
             gen_tcp:close(Socket)
         end
         || Socket <- Rest],
    Config.

racing_connect_test(Config) ->
    ok = ensure_cluster(Config),
    {_, Nodes} = lists:keyfind(nodes, 1, Config),
    timer:sleep(20000),
    Connect = packet:gen_connect("connect-racer", [{clean_session, false}, {keepalive, 60}]),
    Pids =
        [begin
             Connack =
                 case I of
                     1 ->
                         %% no session present
                         packet:gen_connack(false, 0);
                     2 ->
                         %% second iteration, wait for all nodes to catch up
                         %% this is required to create proper connack
                         ok =
                             wait_until_converged(Nodes,
                                                  fun(N) ->
                                                     case rpc:call(N,
                                                                   vmq_subscriber_db,
                                                                   read,
                                                                   [{"", <<"connect-racer">>},
                                                                    undefined])
                                                     of
                                                         undefined -> false;
                                                         [{_,
                                                           false,
                                                           []}] -> %ct:pal("Waiting to converge ~p ~p ~n", [N, B]),
                                                             true
                                                     end
                                                  end,
                                                  true),

                         packet:gen_connack(true, 0);
                     _ ->
                         % ok = wait_until_converged(Nodes,
                         %     fun(N) ->
                         %             case rpc:call(N, vmq_subscriber_db, read, [{"", <<"connect-racer">>}, undefined]) of
                         %                 undefined -> false;
                         %                 [{_, false, []}] -> %ct:pal("Waiting to converge ~p ~p ~n", [N, B]),
                         %                 true
                         %             end
                         %     end, true),
                         %ct:sleep(5000),
                         packet:gen_connack(true, 0)
                 end,
             spawn_link(fun() ->
                            {_RandomPeer, _RandomNode, RandomPort} = random_node(Nodes),
                            case
                                connect_racer(Connect,
                                              Connack,
                                              [{port, RandomPort},
                                               {mqtt_connect_timeout, 15000},
                                               {reconnect_timeout, 15}],
                                              8)
                            of
                                {ok, Socket} ->
                                    inet:setopts(Socket, [{active, true}]),
                                    receive
                                        {tcp_closed, Socket} ->
                                            %% we should be kicked out by the subsequent client
                                            ok;
                                        {lastman, test_over} -> ok;
                                        M -> exit({unknown_message, M})
                                    end;
                                {error, _} ->
                                    ok
                            end
                         end)
         end
         || I <- lists:seq(1, 5)],

    LastManStanding =
        fun(F) ->
           case [Pid || Pid <- Pids, is_process_alive(Pid)] of
               [LastMan] -> LastMan;
               [] -> exit({no_session_left});
               _ ->
                   timer:sleep(10),
                   F(F)
           end
        end,
    LastMan = LastManStanding(LastManStanding),
    %% Tell the last process the test is over and wait for it to
    %% terminate before ending the test and tearing down the test
    %% nodes.
    LastManRef = monitor(process, LastMan),
    LastMan ! {lastman, test_over},
    receive
        {'DOWN', LastManRef, process, _, normal} ->
            ok
    after 9000 ->
        throw("no DOWN msg received from LastMan")
    end,
    Config.

aborted_queue_migration_test(Config) ->
    ok = ensure_cluster(Config),
    {_, [{_, Node, Port} | RestNodes] = Nodes} = lists:keyfind(nodes, 1, Config),
    ct:sleep(15000),
    Connect =
        packet:gen_connect("connect-aborter", [{clean_session, false}, {keepalive, 60}]),
    Topic = "migration/abort/test",
    Subscribe = packet:gen_subscribe(123, Topic, 1),
    Suback = packet:gen_suback(123, 1),

    %% no session present
    Connack1 = packet:gen_connack(false, 0),
    {ok, Socket1} = packet:do_client_connect(Connect, Connack1, [{port, Port}]),
    ok = gen_tcp:send(Socket1, Subscribe),
    ok = packet:expect_packet(Socket1, "suback", Suback),
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 1}]),
    gen_tcp:close(Socket1),
    %% publish 10 messages
    [PublishNode | _] = RestNodes,
    _Payloads = publish_random([PublishNode], 10, Topic),

    %% wait until the queue has all 10 messages stored
    ok =
        vmq_cluster_test_utils:wait_until(fun() ->
                                             {0, 0, 0, 1, 10}
                                             == rpc:call(Node, vmq_queue_sup_sup, summary, [])
                                          end,
                                          60 * 2,
                                          500),

    %% connect and disconnect/exit right away
    {_, RandomNode, RandomPort} = random_node(RestNodes),
    {ok, Socket2} =
        gen_tcp:connect("localhost",
                        RandomPort,
                        [binary, {reuseaddr, true}, {active, false}, {packet, raw}]),
    gen_tcp:send(Socket2, Connect),
    gen_tcp:close(Socket2),

    %% although the connect flow didn't finish properly (because we closed the
    %% connection right away) the messages MUST be migrated to the 'RandomNode'
    ok =
        vmq_cluster_test_utils:wait_until(fun() ->
                                             {0, 0, 0, 1, 10}
                                             == rpc:call(RandomNode, vmq_queue_sup_sup, summary, [])
                                          end,
                                          60 * 2,
                                          500).

% racing_subscriber_test(Config) ->
%     ok = ensure_cluster(Config),
%     {_, Nodes} = lists:keyfind(nodes, 1, Config),
%     ct:sleep(15000),

%   %% Create a new persistent subscription
%     Connect = packet:gen_connect("connect-racer",
%                                  [{clean_session, false},
%                                   {keepalive, 60}]),

%     ConnackNoSP = packet:gen_connack(false, 0),
%     Topic = "racing/subscriber/test",
%     Subscribe = packet:gen_subscribe(123, Topic, 1),
%     Suback = packet:gen_suback(123, 1),

%     {_RandomFirstNode, RandomFirstPort} = random_node(Nodes),
%     ct:sleep(random:uniform(10000)),
%     {ok, Socket} = packet:do_client_connect(Connect, ConnackNoSP, [{port,
%                                                                 RandomFirstPort}]),

%     Pids =
%     [begin
%          Connack =
%          case I of
%              1 ->
%                  %% no session present
%                  packet:gen_connack(false, 0);
%              2 ->
%                  %% second iteration, wait for all nodes to catch up
%                  %% this is required to create proper connack
%                  ok = wait_until_converged(Nodes,
%                                            fun(N) ->
%                                                    rpc:call(N, vmq_reg, total_subscriptions, [])
%                                            end, [{total, 1}]),
%                 % ct:sleep(1000),
%                  packet:gen_connack(true, 0);
%              _ ->
%                  packet:gen_connack(true, 0)
%          end,
%          spawn_link(
%            fun() ->
%                    {_RandomNode, RandomPort} = random_node(Nodes),
%                    ct:sleep(random:uniform(10000)),
%                    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port,
%                                                                                RandomPort}]),
%                    case gen_tcp:send(Socket, Subscribe) of
%                        ok ->
%                            case packet:expect_packet(Socket, "suback", Suback) of
%                                ok ->
%                                    inet:setopts(Socket, [{active, true}]),
%                                    receive
%                                        {tcp_closed, Socket} ->
%                                            %% we should be kicked out by the subsequent client
%                                            ok;
%                                        {lastman, test_over} ->
%                                            ok;
%                                        M ->
%                                            exit({unknown_message, M})
%                                    end;
%                                {error, closed} ->
%                                    ok
%                            end;
%                        {error, closed} ->
%                            %% it's possible that we can't even subscribe due to
%                            %% a racing subscriber
%                            ok
%                    end
%            end)
%      end || I <- lists:seq(1, 9)],

%     LastManStanding = fun(F) ->
%                               case [Pid || Pid <- Pids, is_process_alive(Pid)] of
%                                   [LastMan] -> LastMan;
%                                   [] ->
%                                       exit({no_session_left});
%                                   _ ->
%                                       timer:sleep(10),
%                                       F(F)
%                               end
%                       end,
%     LastMan = LastManStanding(LastManStanding),
%     %% Tell the last process the test is over and wait for it to
%     %% terminate before ending the test and tearing down the test
%     %% nodes.
%     LastManRef = monitor(process, LastMan),
%     LastMan ! {lastman, test_over},
%     receive
%         {'DOWN', LastManRef, process, _, normal} ->
%             ok
%     after
%         7000 ->
%             throw("no DOWN msg received from LastMan")
%     end,
%     Config.

cluster_leave_test(Config) ->
    ok = ensure_cluster(Config),
    ct:sleep(10000), % the old story of making the cluster older. (to allow setup of message-carrying TCP connections between nodes)
    {_, [{_, Node, Port} | RestNodes] = Nodes} = lists:keyfind(nodes, 1, Config),

    {_Peers, NodeNames, _} = lists:unzip3(Nodes),
    [rpc:call(N, vmq_log, set_loglevel, [consolefile, debug]) || N <- NodeNames],
    [rpc:call(N, vmq_log, set_loglevel, [test_logger_file, debug]) || N <- NodeNames],

    Topic = "cluster/leave/topic",
    ToMigrate = 100,
    %% create ToMigrate sessions
    [PubSocket | _] =
        Sockets =
            [begin
                 Connect =
                     packet:gen_connect("connect-leave-" ++ integer_to_list(I),
                                        [{clean_session, false}, {keepalive, 100}]),
                 Connack = packet:gen_connack(0),
                 Subscribe = packet:gen_subscribe(123, Topic, 1),
                 Suback = packet:gen_suback(123, 1),
                 {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, Port}]),
                 ok = gen_tcp:send(Socket, Subscribe),
                 ok = packet:expect_packet(Socket, "suback", Suback),
                 Socket
             end
             || I <- lists:seq(1, ToMigrate)],
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, length(Sockets)}]),
    %% publish a message for every session
    Publish = packet:gen_publish(Topic, 1, <<"test-message">>, [{mid, 1}]),
    Puback = packet:gen_puback(1),
    ok = gen_tcp:send(PubSocket, Publish),
    ok = packet:expect_packet(PubSocket, "puback", Puback),
    ok =
        vmq_cluster_test_utils:wait_until(fun() ->
                                             {ToMigrate, 0, 0, 0, 0}
                                             == rpc:call(Node, vmq_queue_sup_sup, summary, [])
                                          end,
                                          60,
                                          500),
    %% Pick a control node for initiating the cluster leave
    [{_, CtrlNode, _} | _] = RestNodes,
    {ok, _} = rpc:call(CtrlNode, vmq_server_cmd, node_leave, [Node, 1, 1]),
    %% Leaving Node will disconnect all sessions and give away all messages
    %% The disconnected queues are equally migrated to the rest of the nodes
    %% As the clients don't reconnect (in this test), their queues are offline
    ok =
        wait_until_converged_fold(fun(N, {AccQ, AccM}) ->
                                     {_, _, _, Queues, Messages} = rpc:call(N, vmq_queue_sup_sup, summary, []),
                                     {AccQ + Queues, AccM + Messages}
                                  end,
                                  {0, 0},
                                  {ToMigrate, ToMigrate},
                                  RestNodes).

cluster_leave_myself_test(Config) ->
    ok = ensure_cluster(Config),
    {_, [{_Peers ,Node, _Port} | RestNodesWithPorts]} = lists:keyfind(nodes, 1, Config),
    {_, RestNodes, _} = lists:unzip3(RestNodesWithPorts),
    {ok, _} = rpc:call(Node, vmq_server_cmd, node_leave, [Node]),

    %% check that the leave was propagated to the rest
    ok =
        wait_until_converged(RestNodesWithPorts,
                             fun(N) ->
                                NSStats = rpc:call(N, vmq_cluster, netsplit_statistics, []),
                                Nodes =
                                    lists:usort(
                                        rpc:call(N, vmq_cluster, nodes, [])),
                                {NSStats, Nodes}
                             end,
                             {{0, 0}, lists:usort(RestNodes)}).

cluster_leave_dead_node_test(Config) ->
    ok = ensure_cluster(Config),
    {_, [{Peer, Node, Port} | RestNodes] = Nodes} = lists:keyfind(nodes, 1, Config),
    [Nodename | _] = nodenames(Config),

    {_Peers, NodeNames, _} = lists:unzip3(Nodes),
    [rpc:call(N, vmq_log, set_loglevel, [consolefile, debug]) || N <- NodeNames],
    [rpc:call(N, vmq_log, set_loglevel, [test_logger_file, debug]) || N <- NodeNames],
            Topic = "cluster/leave/dead/topic",
    %% create 10 sessions on first Node
    _ = [begin
             Connect =
                 packet:gen_connect("connect-d-" ++ integer_to_list(I),
                                    [{clean_session, false}, {keepalive, 60}]),
             Connack = packet:gen_connack(0),
             Subscribe = packet:gen_subscribe(123, Topic, 1),
             Suback = packet:gen_suback(123, 1),
             {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, Port}]),
             ok = gen_tcp:send(Socket, Subscribe),
             ok = packet:expect_packet(Socket, "suback", Suback),
             gen_tcp:send(Socket, packet:gen_disconnect()),
             gen_tcp:close(Socket)
         end
         || I <- lists:seq(1, 10)],
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 10}]),
    %% stop first node
    ok = vmq_cluster_test_utils:stop_peer(Peer, Nodename),

    %% Pick a control node for initiating the cluster leave
    %% let first node leave the cluster, this should migrate the sessions,
    %% but not the messages
    [{_, CtrlNode, _} | _] = RestNodes,
    %% Node_leave might return before migration has finished
    {ok, _} = rpc:call(CtrlNode, vmq_server_cmd, node_leave, [Node]),
    %% The disconnected sessions are equally migrated to the rest of the nodes
    ok =
        wait_until_converged(RestNodes,
                             fun(N) -> rpc:call(N, vmq_queue_sup_sup, summary, []) end,
                             {0, 0, 0, 5, 0}).

%% A client with a persistent session on a node that died can register on
%% another node at its first attempt (the old node can't be asked about its
%% queue any more).
register_after_old_node_died_test(Config) ->
    ok = ensure_cluster(Config),
    {_, [{_, DeadNode, DeadPort}, {_, OtherNode, OtherPort} | _] = Nodes} =
        lists:keyfind(nodes, 1, Config),
    allow_metadata_writes_during_netsplit(Nodes),
    ClientId = "dead-node-client",
    _ = connect(DeadPort, ClientId, [{clean_session, false}]),
    ok = vmq_cluster_test_utils:wait_until(
        fun() ->
            rpc:call(OtherNode, vmq_subscriber_db, read, [{"", list_to_binary(ClientId)}]) =/=
                undefined
        end,
        20,
        200
    ),
    rpc:cast(DeadNode, erlang, halt, []),
    ok = vmq_cluster_test_utils:wait_until_offline(DeadNode),
    Connect = packet:gen_connect(ClientId, [{clean_session, false}]),
    {ok, _} = packet:do_client_connect(Connect, packet:gen_connack(1, 0), [{port, OtherPort}]).

%% When registrations are allowed during a netsplit, a node that remains
%% connected but does not answer is treated as unavailable after the bounded
%% preflight. The same CONNECT succeeds, and SWC reconciles the old queue when
%% its node recovers.
register_while_old_node_hangs_test(Config) ->
    ok = ensure_cluster(Config),
    {_, [{_, HungNode, HungPort}, {_, Node2, Port2}, {_, Node3, _Port3}] = Nodes} =
        lists:keyfind(nodes, 1, Config),
    allow_metadata_writes_during_netsplit(Nodes),
    set_config(Nodes, cluster_ready_rpc_timeout, 1000),
    set_config(Nodes, subscriber_migration_timeout, 1000),
    ClientId = "hung-node-client",
    _HungSocket = connect(HungPort, ClientId, [{clean_session, false}, {keepalive, 60}]),
    ok = vmq_cluster_test_utils:wait_until(
        fun() -> registered_on(Node2, ClientId) == [HungNode] end, 20, 200
    ),
    OsPid = rpc:call(HungNode, os, getpid, []),
    _ = os:cmd("kill -STOP " ++ OsPid),
    try
        ok = vmq_cluster_test_utils:wait_until(
            fun() ->
                not rpc:call(Node2, vmq_cluster, is_ready, []) andalso
                    not rpc:call(Node3, vmq_cluster, is_ready, [])
            end,
            30,
            500
        ),
        Connect = packet:gen_connect(ClientId, [{clean_session, false}]),
        %% Availability mode proceeds once the bounded preflight times out.
        {ok, NewSocket} =
            packet:do_client_connect(Connect, packet:gen_connack(1, 0), [{port, Port2}]),
        ok = vmq_cluster_test_utils:wait_until(
            fun() ->
                registered_on(Node2, ClientId) == [Node2] andalso
                    registered_on(Node3, ClientId) == [Node2]
            end,
            20,
            200
        ),
        _ = os:cmd("kill -CONT " ++ OsPid),
        ok = vmq_cluster_test_utils:wait_until(
            fun() ->
                rpc:call(Node2, vmq_cluster, is_ready, []) andalso
                    rpc:call(Node3, vmq_cluster, is_ready, [])
            end,
            30,
            500
        ),
        ok = vmq_cluster_test_utils:wait_until(
            fun() ->
                registered_on(HungNode, ClientId) == [Node2] andalso
                    registered_on(Node2, ClientId) == [Node2] andalso
                    registered_on(Node3, ClientId) == [Node2]
            end,
            50,
            200
        ),
        PingReq = packet:gen_pingreq(),
        ok = gen_tcp:send(NewSocket, PingReq),
        ok = packet:expect_packet(NewSocket, "pingresp", packet:gen_pingresp())
    after
        os:cmd("kill -CONT " ++ OsPid)
    end.

%% With registrations disabled during a netsplit, the same failure is refused
%% without changing ownership. The original session remains connected after
%% the old node recovers.
refuse_register_while_old_node_hangs_test(Config) ->
    ok = ensure_cluster(Config),
    {_, [{_, HungNode, HungPort}, {_, Node2, Port2}, {_, Node3, _Port3}] = Nodes} =
        lists:keyfind(nodes, 1, Config),
    set_config(Nodes, allow_register_during_netsplit, false),
    set_local_config(Nodes, allow_register_during_netsplit, false),
    set_config(Nodes, cluster_ready_rpc_timeout, 1000),
    set_config(Nodes, subscriber_migration_timeout, 1000),
    ClientId = "strict-hung-node-client",
    HungSocket = connect(HungPort, ClientId, [{clean_session, false}, {keepalive, 60}]),
    ok = vmq_cluster_test_utils:wait_until(
        fun() -> registered_on(Node2, ClientId) == [HungNode] end, 20, 200
    ),
    OsPid = rpc:call(HungNode, os, getpid, []),
    _ = os:cmd("kill -STOP " ++ OsPid),
    try
        ok = vmq_cluster_test_utils:wait_until(
            fun() ->
                not rpc:call(Node2, vmq_cluster, is_ready, []) andalso
                    not rpc:call(Node3, vmq_cluster, is_ready, [])
            end,
            30,
            500
        ),
        Connect = packet:gen_connect(ClientId, [{clean_session, false}]),
        {ok, _} = packet:do_client_connect(Connect, packet:gen_connack(3), [{port, Port2}]),
        [HungNode] = registered_on(Node2, ClientId),
        [HungNode] = registered_on(Node3, ClientId),
        not_found =
            rpc:call(Node2, vmq_reg, get_queue_pid, [{"", list_to_binary(ClientId)}]),
        _ = os:cmd("kill -CONT " ++ OsPid),
        ok = vmq_cluster_test_utils:wait_until(
            fun() ->
                rpc:call(Node2, vmq_cluster, is_ready, []) andalso
                    rpc:call(Node3, vmq_cluster, is_ready, [])
            end,
            30,
            500
        ),
        ok = vmq_cluster_test_utils:wait_until(
            fun() ->
                registered_on(Node2, ClientId) == [HungNode] andalso
                    registered_on(Node3, ClientId) == [HungNode]
            end,
            20,
            200
        ),
        PingReq = packet:gen_pingreq(),
        ok = gen_tcp:send(HungSocket, PingReq),
        ok = packet:expect_packet(HungSocket, "pingresp", packet:gen_pingresp())
    after
        os:cmd("kill -CONT " ++ OsPid)
    end.

registered_on(Node, ClientId) ->
    case rpc:call(Node, vmq_subscriber_db, read, [{"", list_to_binary(ClientId)}]) of
        undefined -> [];
        Subs -> vmq_subscriber:get_nodes(Subs)
    end.

shared_subs_prefer_local_policy_test(Config) ->
    ensure_cluster(Config),
    [LocalNode | OtherNodes] = Nodes = nodes_(Config),
    set_shared_subs_policy(prefer_local, nodenames(Config)),

    LocalSubscriberSockets =
        connect_subscribers(<<"$share/share/sharedtopic">>, 5, [LocalNode]),
    RemoteSubscriberSockets =
        connect_subscribers(<<"$share/share/sharedtopic">>, 5, OtherNodes),

    %% Make sure subscriptions have propagated to all nodes
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 10}]),

    %% publish to shared topic on local node
    {_, _, LocalPort} = LocalNode,
    Connect = packet:gen_connect("ss-publisher", [{keepalive, 60}, {clean_session, true}]),
    Connack = packet:gen_connack(0),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, LocalPort}]),
    Payloads = publish_to_topic(Socket, <<"sharedtopic">>, 10),
    Disconnect = packet:gen_disconnect(),
    ok = gen_tcp:send(Socket, Disconnect),
    ok = gen_tcp:close(Socket),

    %% receive on subscriber sockets.
    spawn_receivers(LocalSubscriberSockets),
    receive_msgs(Payloads),
    receive_nothing(200),
    spawn_receivers(RemoteSubscriberSockets),
    receive_nothing(200),

    %% cleanup
    [ok = gen_tcp:close(S) || S <- LocalSubscriberSockets ++ RemoteSubscriberSockets],
    ok.

shared_subs_prefer_local_ignores_stale_local_subscribers(Config) ->
    ensure_cluster(Config),
    [{RestartPeer, RestartNodeName, RestartNodePort}, {_, _, OtherNodePort} | _] = Nodes =
        nodes_(Config),
    set_shared_subs_policy(prefer_local, nodenames(Config)),

    SharedTopic = <<"$share/share/sharedtopic">>,
    LocalSubSocket = connect(RestartNodePort,
                             <<"stale-local-shared-subscriber">>,
                             [{keepalive, 60}, {clean_session, true}]),
    subscribe(LocalSubSocket, SharedTopic, 1),
    RemoteSubSocket = connect(OtherNodePort,
                              <<"remote-shared-subscriber">>,
                              [{keepalive, 60}, {clean_session, true}]),
    subscribe(RemoteSubSocket, SharedTopic, 1),

    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 2}]),

    ok = vmq_cluster_test_utils:stop_peer(RestartPeer, RestartNodeName),
    {ok, _, _RestartNodeName} =
        vmq_cluster_test_utils:start_node(RestartNodeName,
                                          Config,
                                          ?FUNCTION_NAME),
    {ok, _} =
        rpc:call(RestartNodeName, vmq_server_cmd, listener_start, [RestartNodePort, []]),
    ok = rpc:call(RestartNodeName, vmq_auth, register_hooks, []),

    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 2}]),

    PublisherSocket = connect(RestartNodePort,
                              <<"stale-local-shared-publisher">>,
                              [{keepalive, 60}, {clean_session, true}]),
    Payloads = publish_to_topic(PublisherSocket, <<"sharedtopic">>, 1, 2),
    ok = gen_tcp:send(PublisherSocket, packet:gen_disconnect()),
    ok = gen_tcp:close(PublisherSocket),

    spawn_receivers([RemoteSubSocket]),
    receive_msgs(Payloads),
    receive_nothing(200),

    ok = gen_tcp:send(RemoteSubSocket, packet:gen_disconnect()),
    ok = gen_tcp:close(RemoteSubSocket),
    ok.

shared_subs_local_only_policy_test(Config) ->
    ensure_cluster(Config),
    [LocalNode | OtherNodes] = Nodes = nodes_(Config),
    set_shared_subs_policy(local_only, nodenames(Config)),

    LocalSubscriberSockets =
        connect_subscribers(<<"$share/share/sharedtopic">>, 5, [LocalNode]),
    RemoteSubscriberSockets =
        connect_subscribers(<<"$share/share/sharedtopic">>, 5, OtherNodes),

    %% Make sure subscriptions have propagated to all nodes
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 10}]),

    %% publish to shared topic on local node
    {_, _, LocalPort} = LocalNode,
    Connect = packet:gen_connect("ss-publisher", [{keepalive, 60}, {clean_session, true}]),
    Connack = packet:gen_connack(0),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, LocalPort}]),
    Payloads = publish_to_topic(Socket, <<"sharedtopic">>, 10),

    %% receive on subscriber sockets.
    spawn_receivers(LocalSubscriberSockets),
    receive_msgs(Payloads),
    receive_nothing(200),
    spawn_receivers(RemoteSubscriberSockets),
    receive_nothing(200),

    %% disconnect all locals
    Disconnect = packet:gen_disconnect(),
    [begin
         ok = gen_tcp:send(S, Disconnect),
         ok = gen_tcp:close(S)
     end
     || S <- LocalSubscriberSockets],

    _ = publish_to_topic(Socket, <<"sharedtopic">>, 11, 20),
    ok = gen_tcp:send(Socket, Disconnect),
    ok = gen_tcp:close(Socket),

    %% receive nothing as policy was local_only
    receive_nothing(200),

    %% cleanup
    [ok = gen_tcp:close(S) || S <- RemoteSubscriberSockets],
    ok.

shared_subs_random_policy_test(Config) ->
    ensure_cluster(Config),
    Nodes = nodes_(Config),
    set_shared_subs_policy(random, nodenames(Config)),

    SubscriberSockets = connect_subscribers(<<"$share/share/sharedtopic">>, 10, Nodes),

    %% Make sure subscriptions have propagated to all nodes
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 10}]),

    %% publish to shared topic on random node
    {_, _, Port} = random_node(Nodes),
    Connect = packet:gen_connect("ss-publisher", [{keepalive, 60}, {clean_session, true}]),
    Connack = packet:gen_connack(0),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, Port}]),
    Payloads = publish_to_topic(Socket, <<"sharedtopic">>, 10),
    Disconnect = packet:gen_disconnect(),
    ok = gen_tcp:send(Socket, Disconnect),
    ok = gen_tcp:close(Socket),

    %% receive on subscriber sockets.
    spawn_receivers(SubscriberSockets),
    receive_msgs(Payloads),
    receive_nothing(200),

    %% cleanup
    [ok = gen_tcp:close(S) || S <- SubscriberSockets],
    ok.

restarted_node_has_no_stale_sessions(Config) ->
    ok = ensure_cluster(Config),
    {_, Nodes} = lists:keyfind(nodes, 1, Config),
    [{RestartPeer, RestartNodeName, RestartNodePort}, {_, _, OtherNodePort} | _] = Nodes,

    %% Connect and subscribe on a node with cs true
    Topic = <<"topic/sub">>,
    ClientId = "cs-true-client-id",
    ClientConn = connect(RestartNodePort, ClientId, [{keepalive, 60}, {clean_session, true}]),
    subscribe(ClientConn, Topic, 1),

    ClientIds =
        fun(L) -> lists:map(fun(#{client_id := C, topic := Topics}) -> {C, Topics} end, L) end,

    ToRemain =
        [#{client_id => <<"restart-node-cs-false-client-id">>,
           port => RestartNodePort,
           clean_session => false,
           topic => Topic},
         #{client_id => <<"other-node-cs-false-client-id">>,
           port => OtherNodePort,
           clean_session => false,
           topic => Topic}],
    [begin
         Conn = connect(P, C, [{keepalive, 60}, {clean_session, CS}]),
         subscribe(Conn, Topic, 1)
     end
     || #{client_id := C,
          port := P,
          clean_session := CS}
            <- ToRemain],

    %% Make sure subscriptions have propagated to all nodes
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 3}]),

    %% Restart the node.
    ok = vmq_cluster_test_utils:stop_peer(RestartPeer, RestartNodeName),
    {ok, _Peer, _RestartNodeName} =
        vmq_cluster_test_utils:start_node(RestartNodeName,
                                          Config,
                                          ?FUNCTION_NAME),
    {ok, _} =
        rpc:call(RestartNodeName, vmq_server_cmd, listener_start, [RestartNodePort, []]),

    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 3}]),
    ct:sleep(6000),

    FoldSessionFun = fun ?MODULE:fold_sessions/2,

    Sessions =
        rpc:call(RestartNodeName,
                 vmq_ql_query_mgr,
                 fold_query,
                 [FoldSessionFun, [], "SELECT client_id, topic FROM sessions"]),

    %% Make sure only the expected sessions are now present.
    Want = lists:sort(ClientIds(ToRemain)),
    Got = lists:sort(ClientIds(Sessions)),
    ct:pal("restarted_node_has_no_stale_sessions. WANT: ~p~n", [Want]),
    ct:pal("restarted_node_has_no_stale_sessions. GOT: ~p~n", [Got]),
    Want = Got.

routing_table_survives_node_restart(Config) ->
    %% Ensure that we subscribers can still receive publishes from a
    %% node that has been restarted. I.e., this ensures that the
    %% routing table of the restarted node is intact.
    ok = ensure_cluster(Config),
    {_, Nodes} = lists:keyfind(nodes, 1, Config),
    [{RestartPeer, RestartNodeName, RestartNodePort}, {_, _, OtherNodePort} | _] = Nodes,

    %% Connect and subscribe on a node with cs true
    Topic = <<"topic/sub">>,
    SharedTopic = <<"$share/group/sharedtopic">>,
    ClientId = "restart-node-test-subscriber",
    SubSocket = connect(OtherNodePort, ClientId, [{keepalive, 60}, {clean_session, true}]),
    subscribe(SubSocket, Topic, 1),
    subscribe(SubSocket, SharedTopic, 1),

    %% Make sure subscriptions have propagated to all nodes
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 2}]),

    %% Restart the node.
    ok = vmq_cluster_test_utils:stop_peer(RestartPeer, RestartNodeName),
    {ok, _, _RestartNodeName} =
        vmq_cluster_test_utils:start_node(RestartNodeName,
                                          Config,
                                          ?FUNCTION_NAME),
    {ok, _} =
        rpc:call(RestartNodeName, vmq_server_cmd, listener_start, [RestartNodePort, []]),
    ok = rpc:call(RestartNodeName, vmq_auth, register_hooks, []),

    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 2}]),

    %% Publish to the subscribed topics
    Connect =
        packet:gen_connect("restart-node-test-publisher",
                           [{keepalive, 60}, {clean_session, true}]),
    Connack = packet:gen_connack(0),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, RestartNodePort}]),
    Payloads = publish_to_topic(Socket, Topic, 1, 5),
    PayloadsShared = publish_to_topic(Socket, <<"sharedtopic">>, 6, 10),
    Disconnect = packet:gen_disconnect(),
    ok = gen_tcp:send(Socket, Disconnect),
    ok = gen_tcp:close(Socket),

    %% Make sure everything arrives successfully
    spawn_receivers([SubSocket]),
    receive_msgs(Payloads ++ PayloadsShared),
    receive_nothing(200).

vmqs_cross_node_publish_subscribe_tlsv12(Config) ->
    vmqs_cross_node_publish_subscribe(Config, 'tlsv1.2').

vmqs_cross_node_publish_subscribe_tlsv13(Config) ->
    vmqs_cross_node_publish_subscribe(Config, 'tlsv1.3').

vmqs_cross_node_publish_subscribe_verify_peer(Config) ->
    vmqs_cross_node_publish_subscribe(Config, 'tlsv1.2', verify_peer).

vmqs_cross_node_publish_subscribe_mutual_tls(Config) ->
    vmqs_cross_node_publish_subscribe(Config, 'tlsv1.2', mutual_tls).

vmqs_cross_node_publish_subscribe(Config, Version) ->
    vmqs_cross_node_publish_subscribe(Config, Version, verify_none).

vmqs_cross_node_publish_subscribe(Config, Version, Verify) ->
    {ok, _} = application:ensure_all_started(ssl),
    Schema = cuttlefish_schema:files([code:priv_dir(vmq_server) ++ "/vmq_server.schema"]),
    SSLDir = filename:join(filename:dirname(proplists:get_value(source,
                          ?MODULE:module_info(compile))), "ssl"),
    VerifyOpts = case Verify of
        verify_none -> [{verify, verify_none}];
        _ when Verify == verify_peer; Verify == mutual_tls ->
            [{verify, verify_peer},
             {cacertfile, filename:join(SSLDir, "all-ca.crt")},
             {server_name_indication, "localhost"}]
    end,
    ClientCertOpts = case Verify of
        mutual_tls ->
            [{certfile, filename:join(SSLDir, "client.crt")},
             {keyfile, filename:join(SSLDir, "client.key")}];
        _ -> []
    end,
    Nodes = nodes_(Config),
    lists:foreach(
      fun({_, Node, _}) ->
              %% Let Ranch allocate a port; discovery below uses the actual port.
              Settings = [
                  {["metadata_plugin"], "vmq_swc"},
                  {["listener", "max_connections"], "10000"},
                  {["listener", "nr_of_acceptors"], "5"},
                  {["listener", "vmqs", "cafile"], filename:join(SSLDir, "all-ca.crt")},
                  {["listener", "vmqs", "certfile"], filename:join(SSLDir, "server.crt")},
                  {["listener", "vmqs", "keyfile"], filename:join(SSLDir, "server.key")},
                  {["listener", "vmqs", "require_certificate"],
                   case Verify of mutual_tls -> "on"; _ -> "off" end},
                  {["listener", "vmqs", "tls_version"], "tlsv1.2,tlsv1.3"},
                  {["listener", "vmqs", "internal"], "127.0.0.1:0"}
              ],
              %% Exercise protocol inheritance with TLS 1.2 and a named-listener
              %% override with TLS 1.3 (which the global setting then excludes).
              TLSSettings = case Version of
                  'tlsv1.2' -> Settings;
                  'tlsv1.3' ->
                      [{["listener", "vmqs", "internal", "tls_version"], "tlsv1.2,tlsv1.3"}
                       | lists:keyreplace(["listener", "vmqs", "tls_version"], 1,
                             Settings, {["listener", "vmqs", "tls_version"], "tlsv1.2"})]
              end,
              Generated = cuttlefish_generator:map(Schema, TLSSettings),
              ServerConfig = proplists:get_value(vmq_server, Generated),
              [{Address, Opts}] = proplists:get_value(vmqs,
                  proplists:get_value(listeners, ServerConfig)),
              ok = rpc:call(Node, vmq_ranch_config, start_listener,
                            [vmqs, element(1, Address), 0, Opts]),
              Port = rpc:call(Node, ranch, get_port, [Address]),
              true = is_integer(Port) andalso Port > 0,
              case Verify of
                  verify_none -> ok;
                  verify_peer ->
                      %% The real VMQS listener must not be trusted with an unrelated CA.
                      {error, {tls_alert, {unknown_ca, _}}} = ssl:connect(
                          {127,0,0,1}, Port,
                          [{verify, verify_peer}, {versions, [Version]},
                           {server_name_indication, "localhost"},
                           {cacertfile, filename:join(SSLDir, "test-bad-root-ca.crt")}],
                           5000);
                  mutual_tls ->
                      %% A trusted server is insufficient: the client must also
                      %% present a certificate signed by the listener's CA.
                      {error, {tls_alert, {handshake_failure, _}}} = ssl:connect(
                          {127,0,0,1}, Port,
                          [{versions, [Version]} | VerifyOpts], 5000),
                      %% The unrelated self-signed CA fixture is not a valid
                      %% client credential for this listener.
                      {error, {tls_alert, {bad_certificate, _}}} = ssl:connect(
                          {127,0,0,1}, Port,
                          [{versions, [Version]},
                           {certfile, filename:join(SSLDir, "test-bad-root-ca.crt")},
                           {keyfile, filename:join(SSLDir, "test-bad-root-ca.key")}
                           | VerifyOpts], 5000)
              end,
              OldListeners = rpc:call(Node, vmq_config, get_env, [listeners]),
              %% Remove plaintext cluster transport, retaining MQTT client listeners.
              Listeners = [{vmqs, [{{{127,0,0,1}, Port}, Opts}]} |
                           proplists:delete(vmq, OldListeners)],
              lists:foreach(fun({{Addr, OldPort}, _}) ->
                  ok = rpc:call(Node, vmq_ranch_config, stop_listener, [Addr, OldPort, true])
              end, proplists:get_value(vmq, OldListeners, [])),
              ok = rpc:call(Node, vmq_config, set_env, [listeners, Listeners, false]),
              ok = rpc:call(Node, vmq_config, set_env,
                            [outgoing_connect_options,
                              [{versions, [Version]} | VerifyOpts ++ ClientCertOpts], false]),
              {ssl, {127,0,0,1}, Port} = rpc:call(Node, vmq_cluster_node,
                                                connect_params, [node()])
      end, Nodes),
    %% Uses real cluster discovery, handshake, routing and MQTT delivery.
    cross_node_publish_subscribe(Config),
    lists:foreach(fun({_, Node, _}) ->
        lists:foreach(fun({_, OtherNode, _}) when OtherNode =/= Node ->
            up = rpc:call(Node, vmq_cluster_node_sup, node_status, [OtherNode]);
                        (_) -> ok
        end, Nodes)
    end, Nodes).

cross_node_publish_subscribe() ->
    [{doc, "Make sure all subscribers on a cross-node publish receive the published messages."}].

cross_node_publish_subscribe(Config) ->
    ok = ensure_cluster(Config),
    {_, Nodes} = lists:keyfind(nodes, 1, Config),
    ct:sleep(15000),

    Topic = <<"cross-node-topic">>,

    %% 1. Connect two or more subscribers to node1.
    [LocalNode | OtherNodes] = Nodes = nodes_(Config),
    LocalSubscriberSockets = connect_subscribers(Topic, 5, [LocalNode]),

    %% Make sure subscriptions have propagated to all nodes
    ok =
        wait_until_converged(Nodes,
                             fun(N) -> rpc:call(N, vmq_reg, total_subscriptions, []) end,
                             [{total, 5}]),

    %% 2. Connect and publish on another node.
    {_, _, OtherPort} = random_node(OtherNodes),
    Connect = packet:gen_connect("publisher", [{keepalive, 60}, {clean_session, true}]),
    Connack = packet:gen_connack(0),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, OtherPort}]),
    Payloads = publish_to_topic(Socket, Topic, 10),
    Disconnect = packet:gen_disconnect(),
    ok = gen_tcp:send(Socket, Disconnect),
    ok = gen_tcp:close(Socket),

    %% 3. Check our subscribers received all messages.
    %% receive on subscriber sockets.
    spawn_receivers(LocalSubscriberSockets),

    %% the payloads will be received 5 times as all subscribers will
    %% get a copy.
    receive_msgs(Payloads ++ Payloads ++ Payloads ++ Payloads ++ Payloads),
    receive_nothing(200).

qos2_resume_after_cross_node_queue_migration(Config) ->
    ok = ensure_cluster(Config),
    {_, Nodes = [{_, NodeA, PortA}, {_, NodeB, PortB} | _]} = lists:keyfind(nodes, 1, Config),
    ok = set_config(Nodes, max_offline_messages, 2000),
    ok = set_config(Nodes, max_online_messages, 2000),
    ok = set_config(Nodes, max_inflight_messages, 2000),
    Suffix = integer_to_list(erlang:unique_integer([positive])),
    ClientId = "qos2-migrate-" ++ Suffix,
    WatcherId = "qos2-migrate-watcher-" ++ Suffix,
    PubTopic = "qos2/migrate/pub/" ++ Suffix,
    OfflineTopic = "qos2/migrate/offline/" ++ Suffix,
    PublishPayload = <<"qos2-payload">>,
    SubscriberId = {"", list_to_binary(ClientId)},

    WatcherConnect = packet:gen_connect(WatcherId, [{clean_session, true}, {keepalive, 600}]),
    {ok, WatcherSocket} = packet:do_client_connect(
        WatcherConnect, packet:gen_connack(0), [{port, PortA}]
    ),
    ok = subscribe(WatcherSocket, PubTopic, 0),

    Connect = packet:gen_connect(ClientId, [{clean_session, false}, {keepalive, 600}]),
    {ok, SocketA} = packet:do_client_connect(Connect, packet:gen_connack(0), [{port, PortA}]),
    ok = subscribe(SocketA, OfflineTopic, 1),
    ok = wait_until_subscription_count(NodeA, SubscriberId, 1),

    Publish = packet:gen_publish(PubTopic, 2, PublishPayload, [{mid, 1}]),
    ok = gen_tcp:send(SocketA, Publish),
    ok = packet:expect_packet(SocketA, "pubrec", packet:gen_pubrec(1)),
    ok = expect_publish_payload(WatcherSocket, PublishPayload, no_ack),
    {error, timeout} = gen_tcp:recv(WatcherSocket, 0, 1000),

    {ok, SocketB} = packet:do_client_connect(
        Connect, packet:gen_connack(true, 0), [{port, PortB}]
    ),
    PublishDup = packet:gen_publish(PubTopic, 2, PublishPayload, [{mid, 1}, {dup, true}]),
    ok = gen_tcp:send(SocketB, PublishDup),
    ok = packet:expect_packet(SocketB, "pubrec", packet:gen_pubrec(1)),
    ok = gen_tcp:send(SocketB, packet:gen_pubrel(1)),
    ok = packet:expect_packet(SocketB, "pubcomp", packet:gen_pubcomp(1)),
    {error, timeout} = gen_tcp:recv(WatcherSocket, 0, 1000),

    ok = gen_tcp:close(SocketA),
    ok = gen_tcp:close(SocketB),
    ok = gen_tcp:close(WatcherSocket),
    true = (NodeA =/= NodeB),
    Config.

late_join_node_syncs_subscriptions(Config) ->
    ok = ensure_cluster(Config),
    [{LatePeer, LateNode, LatePort}, {_, _Node1, Port1} | _] = Nodes = nodes_(Config),
    ok = allow_metadata_writes_during_netsplit(Nodes),
    OnlineNodes = tl(Nodes),
    ok = vmq_cluster_test_utils:stop_peer(LatePeer, LateNode),
    ok = allow_metadata_writes_during_netsplit(OnlineNodes),

    ClientSubscriptions = [
        begin
            ClientId = "late-join-subscription-client-" ++ integer_to_list(ClientNr),
            Topics = [
                iolist_to_binary([
                    "late/join/subscription/",
                    integer_to_list(ClientNr),
                    "/",
                    integer_to_list(TopicNr)
                ])
             || TopicNr <- lists:seq(1, 10)
            ],
            Socket = connect(Port1, ClientId, [{keepalive, 60}, {clean_session, false}]),
            subscribe_many(Socket, Topics, 1),
            ok = gen_tcp:send(Socket, packet:gen_disconnect()),
            ok = gen_tcp:close(Socket),
            {{"", list_to_binary(ClientId)}, Topics}
        end
     || ClientNr <- lists:seq(1, 10)
    ],

    ok =
        wait_until_converged(
            OnlineNodes,
            fun(N) -> client_subscriptions_synced(N, ClientSubscriptions) end,
            true
        ),

    {ok, _, _LateNode} = vmq_cluster_test_utils:start_node(LateNode, Config, ?FUNCTION_NAME),
    {ok, _} = rpc:call(LateNode, vmq_server_cmd, listener_start, [LatePort, []]),
    ok = rpc:call(LateNode, vmq_auth, register_hooks, []),
    ok =
        wait_until_converged(
            Nodes,
            fun(N) -> client_subscriptions_synced(N, ClientSubscriptions) end,
            true
        ).

late_join_node_syncs_retained_messages(Config) ->
    ok = ensure_cluster(Config),
    [{LatePeer, LateNode, LatePort}, {_, _Node1, Port1} | _] = Nodes = nodes_(Config),
    ok = allow_metadata_writes_during_netsplit(Nodes),
    OnlineNodes = tl(Nodes),
    ok = vmq_cluster_test_utils:stop_peer(LatePeer, LateNode),
    ok = allow_metadata_writes_during_netsplit(OnlineNodes),

    Topic = "late/join/retain",
    Payload = <<"retained message from existing cluster">>,
    Publisher = connect(Port1, "late-join-retain-publisher", [{keepalive, 60}]),
    Publish = packet:gen_publish(Topic, 0, Payload, [{retain, true}]),
    ok = gen_tcp:send(Publisher, Publish),
    ok = gen_tcp:send(Publisher, packet:gen_disconnect()),
    ok = gen_tcp:close(Publisher),

    ok =
        wait_until_converged(
            OnlineNodes,
            fun(N) -> retained_count(N) end,
            1
        ),

    {ok, _, _LateNode} = vmq_cluster_test_utils:start_node(LateNode, Config, ?FUNCTION_NAME),
    {ok, _} = rpc:call(LateNode, vmq_server_cmd, listener_start, [LatePort, []]),
    ok = rpc:call(LateNode, vmq_auth, register_hooks, []),
    ok =
        wait_until_converged(
            Nodes,
            fun(N) -> retained_count(N) end,
            1
        ),

    Subscriber = connect(LatePort, "late-join-retain-subscriber", [{keepalive, 60}]),
    Subscribe = packet:gen_subscribe(1, Topic, 0),
    Suback = packet:gen_suback(1, 0),
    RetainedPublish = packet:gen_publish(Topic, 0, Payload, [{retain, true}]),
    ok = gen_tcp:send(Subscriber, Subscribe),
    ok = packet:expect_packet(Subscriber, "suback", Suback),
    ok = packet:expect_packet(Subscriber, "retained publish", RetainedPublish),
    ok = gen_tcp:send(Subscriber, packet:gen_disconnect()),
    ok = gen_tcp:close(Subscriber).

concurrent_retained_put_delete_metadata_test(Config) ->
    ok = ensure_cluster(Config),
    [{_, DeleteNode, _}, {_, PutNode, _} | _] = nodes_(Config),
    NodeNames = nodenames(Config),
    OtherNodes = NodeNames -- [DeleteNode],
    Mountpoint = "",
    Topic = topic_words("metadata/retain/concurrent-put-delete"),
    Key = {Mountpoint, Topic},
    Initial = #retain_msg{payload = <<"initial">>, properties = #{}, expiry_ts = undefined},
    ConcurrentPut =
        #retain_msg{payload = <<"concurrent-put">>, properties = #{}, expiry_ts = undefined},

    _ = rpc:call(DeleteNode, vmq_retain_srv, insert, [Mountpoint, Topic, Initial]),
    ok = force_retain_persist(DeleteNode),
    ok = wait_until_retained_value(NodeNames, Key, Initial),

    ok = vmq_cluster_test_utils:partition_cluster([DeleteNode], OtherNodes),
    _ = rpc:call(DeleteNode, vmq_retain_srv, delete, [Mountpoint, Topic]),
    _ = rpc:call(PutNode, vmq_retain_srv, insert, [Mountpoint, Topic, ConcurrentPut]),
    ok = force_retain_persist(DeleteNode),
    ok = force_retain_persist(PutNode),
    ok = wait_until_metadata_value(DeleteNode, {vmq, retain}, Key, undefined),
    ok = wait_until_metadata_value(PutNode, {vmq, retain}, Key, ConcurrentPut),

    ok = vmq_cluster_test_utils:heal_cluster([DeleteNode], OtherNodes),
    ok = wait_until_retained_value(NodeNames, Key, ConcurrentPut),
    [?assertEqual([{Key, ConcurrentPut}], retained_cache_entry(Node, Key)) || Node <- NodeNames].

concurrent_retained_put_put_metadata_test(Config) ->
    ok = ensure_cluster(Config),
    [{_, NodeA, _}, {_, NodeB, _} | _] = nodes_(Config),
    NodeNames = nodenames(Config),
    OtherNodes = NodeNames -- [NodeA],
    Mountpoint = "",
    Topic = topic_words("metadata/retain/concurrent-put-put"),
    Key = {Mountpoint, Topic},
    ValueA = #retain_msg{payload = <<"put-a">>, properties = #{}, expiry_ts = undefined},
    ValueB = #retain_msg{payload = <<"put-b">>, properties = #{}, expiry_ts = undefined},

    ok = vmq_cluster_test_utils:partition_cluster([NodeA], OtherNodes),
    _ = rpc:call(NodeA, vmq_retain_srv, insert, [Mountpoint, Topic, ValueA]),
    _ = rpc:call(NodeB, vmq_retain_srv, insert, [Mountpoint, Topic, ValueB]),
    ok = force_retain_persist(NodeA),
    ok = force_retain_persist(NodeB),
    ok = wait_until_metadata_value(NodeA, {vmq, retain}, Key, ValueA),
    ok = wait_until_metadata_value(NodeB, {vmq, retain}, Key, ValueB),
    ?assertEqual([{Key, ValueA}], retained_cache_entry(NodeA, Key)),
    ?assertEqual([{Key, ValueB}], retained_cache_entry(NodeB, Key)),

    ok = vmq_cluster_test_utils:heal_cluster([NodeA], OtherNodes),
    {ok, Winner} = wait_until_retained_lww_value(NodeNames, Key, [ValueA, ValueB]),
    ?assert(lists:member(Winner, [ValueA, ValueB])).

concurrent_subscriber_unsubscribe_test(Config) ->
    ok = ensure_cluster(Config),
    [NodeA, NodeB | _] = Nodes = nodenames(Config),
    OtherNodes = Nodes -- [NodeA],
    Id = {"", <<"concurrent-unsubscribe">>},
    Old = topic_words("metadata/old"),
    Keep = topic_words("metadata/keep"),
    NewA = topic_words("metadata/new/a"),
    NewB = topic_words("metadata/new/b"),
    Initial = vmq_subscriber:new(false, [{Keep, 1}, {Old, 1}], NodeA),
    Read = fun(Node) -> rpc:call(Node, vmq_subscriber_db, read, [Id]) end,
    ok = rpc:call(NodeA, vmq_subscriber_db, store, [Id, Initial]),
    {ok, Initial} = wait_until_consumer_value(Nodes, Read, [Initial]),

    ok = vmq_cluster_test_utils:partition_cluster([NodeA], OtherNodes),
    {Removed, true} = vmq_subscriber:remove(Initial, [Old], NodeA),
    {ValueA, true} = vmq_subscriber:add(Removed, [{NewA, 1}], NodeA),
    {ValueB, true} = vmq_subscriber:add(Initial, [{NewB, 2}], NodeA),
    ok = rpc:call(NodeA, vmq_subscriber_db, store, [Id, ValueA]),
    ok = rpc:call(NodeB, vmq_subscriber_db, store, [Id, ValueB]),
    ?assertEqual(ValueA, Read(NodeA)),
    ?assertEqual(ValueB, Read(NodeB)),

    ok = vmq_cluster_test_utils:heal_cluster([NodeA], OtherNodes),
    {Expected, true} = vmq_subscriber:add(ValueA, [{NewB, 2}], NodeA),
    ok = vmq_cluster_test_utils:wait_until(fun() ->
        lists:all(fun(Node) ->
            Subs = Read(Node),
            vmq_subscriber:exists(NewA, Subs) andalso vmq_subscriber:exists(NewB, Subs)
        end, Nodes)
    end, 180, 100),
    [?assertEqual(Expected, Read(Node)) || Node <- Nodes],
    ok.

unsubscribe_before_partitioned_reconnect_test(Config) ->
    ok = ensure_cluster(Config),
    [{_, NodeA, PortA}, {_, NodeB, PortB} | _] = Nodes = nodes_(Config),
    NodeNames = nodenames(Config),
    OtherNodes = NodeNames -- [NodeA],
    ok = allow_metadata_writes_during_netsplit(Nodes),
    ok = set_config(Nodes, allow_unsubscribe_during_netsplit, true),
    ok = set_local_config(Nodes, allow_unsubscribe_during_netsplit, true),

    ClientId = "concurrent-unsubscribe",
    Id = {"", list_to_binary(ClientId)},
    Read = fun(Node) -> rpc:call(Node, vmq_subscriber_db, read, [Id]) end,
    Opts = [{clean_session, false}, {keepalive, 60}],
    Keep = <<"metadata/keep">>,
    Old = <<"metadata/old">>,
    NewA = <<"metadata/new/a">>,
    NewB = <<"metadata/new/b">>,
    Connect = packet:gen_connect(ClientId, Opts),
    Resume = packet:gen_connack(1, 0),
    SocketA = connect(PortA, ClientId, Opts),
    ok = subscribe_many(SocketA, [Keep, Old], 1),
    Initial = [{NodeA, false, [{topic_words(Keep), 1}, {topic_words(Old), 1}]}],
    {ok, Initial} = wait_until_consumer_value(NodeNames, Read, [Initial]),

    ok = vmq_cluster_test_utils:partition_cluster([NodeA], OtherNodes),
    try
        ok = gen_tcp:send(SocketA, packet:gen_unsubscribe(2, Old)),
        ok = packet:expect_packet(SocketA, "unsuback", packet:gen_unsuback(2)),
        ok = subscribe(SocketA, NewA, 1),
        ok = gen_tcp:send(SocketA, packet:gen_disconnect()),
        ok = gen_tcp:close(SocketA),

        %% The same client reconnects on the side that missed the unsubscribe.
        ?assertEqual(Initial, Read(NodeB)),
        {ok, SocketB} = packet:do_client_connect(Connect, Resume, [{port, PortB}]),
        ok = subscribe(SocketB, NewB, 2),
        ok = gen_tcp:send(SocketB, packet:gen_disconnect()),
        ok = gen_tcp:close(SocketB)
    after
        ok = vmq_cluster_test_utils:heal_cluster([NodeA], OtherNodes)
    end,
    Topics = [{topic_words(Keep), 1}, {topic_words(NewA), 1}, {topic_words(NewB), 2}],
    Expected = [{NodeB, false, Topics}],
    {ok, Expected} = wait_until_consumer_value(NodeNames, Read, [Expected]),

    {ok, Socket} = packet:do_client_connect(Connect, Resume, [{port, PortB}]),
    %% Publish the removed topic first so a stale delivery fails the next read.
    ok = gen_tcp:send(Socket, packet:gen_publish(Old, 0, Old, [])),
    lists:foreach(
        fun(Topic) ->
            Publish = packet:gen_publish(Topic, 0, Topic, []),
            ok = gen_tcp:send(Socket, Publish),
            ok = packet:expect_packet(Socket, "publish", Publish)
        end,
        [Keep, NewA, NewB]
    ),
    gen_tcp:close(Socket).

concurrent_subscriber_metadata_lww_test(Config) ->
    ok = ensure_cluster(Config),
    [{_, NodeA, _}, {_, NodeB, _} | _] = nodes_(Config),
    NodeNames = nodenames(Config),
    [ok = rpc:call(Node, application, set_env, [vmq_swc, subscription_resolver, lww])
     || Node <- NodeNames],
    OtherNodes = NodeNames -- [NodeA],
    SubscriberId = {"", <<"concurrent-metadata-subscriber">>},
    ValueA = vmq_subscriber:new(false, [{topic_words("metadata/subscriber/a"), 1}], NodeA),
    ValueB = vmq_subscriber:new(false, [{topic_words("metadata/subscriber/b"), 2}], NodeB),

    ok = vmq_cluster_test_utils:partition_cluster([NodeA], OtherNodes),
    ok = rpc:call(NodeA, vmq_subscriber_db, store, [SubscriberId, ValueA]),
    ok = rpc:call(NodeB, vmq_subscriber_db, store, [SubscriberId, ValueB]),
    ?assertEqual(ValueA, rpc:call(NodeA, vmq_subscriber_db, read, [SubscriberId])),
    ?assertEqual(ValueB, rpc:call(NodeB, vmq_subscriber_db, read, [SubscriberId])),

    ok = vmq_cluster_test_utils:heal_cluster([NodeA], OtherNodes),
    {ok, Winner} = wait_until_consumer_value(
        NodeNames,
        fun(Node) -> rpc:call(Node, vmq_subscriber_db, read, [SubscriberId]) end,
        [ValueA, ValueB]
    ),
    ?assert(lists:member(Winner, [ValueA, ValueB])),
    ?assertNotEqual(lists:sort(ValueA ++ ValueB), Winner).

concurrent_durable_config_lww_test(Config) ->
    ok = ensure_cluster(Config),
    [{_, NodeA, _}, {_, NodeB, _} | _] = nodes_(Config),
    NodeNames = nodenames(Config),
    OtherNodes = NodeNames -- [NodeA],
    App = vmq_server,
    Key = concurrent_metadata_lww_value,
    ValueA = #{source => NodeA, settings => [a, b]},
    ValueB = #{source => NodeB, settings => [c, d]},

    ok = vmq_cluster_test_utils:partition_cluster([NodeA], OtherNodes),
    ok = rpc:call(NodeA, vmq_config, set_global_env, [App, Key, ValueA, true]),
    ok = rpc:call(NodeB, vmq_config, set_global_env, [App, Key, ValueB, true]),
    ?assertEqual(ValueA, uncached_config_value(NodeA, App, Key)),
    ?assertEqual(ValueB, uncached_config_value(NodeB, App, Key)),

    ok = vmq_cluster_test_utils:heal_cluster([NodeA], OtherNodes),
    {ok, Winner} = wait_until_consumer_value(
        NodeNames,
        fun(Node) -> uncached_config_value(Node, App, Key) end,
        [ValueA, ValueB]
    ),
    ?assert(lists:member(Winner, [ValueA, ValueB])).

convert_new_msgs_to_old_format(_Config) ->
    %% create a #vmq_msg{} as a raw tuple.
    Orig =
        {%% record name,
         vmq_msg,
         %% field values
         "msg_ref",
         "routing_key",
         "payload",
         "retain",
         "dup",
         "qos",
         "mountpoint",
         "persisted",
         "sg_policy",
         "properties",
         "expiry_ts"},

    %% fail if new items were added to the #vmq_msg{} record:
    #vmq_msg{} = Orig,

    %% test identity
    Orig = vmq_cluster_com:to_vmq_msg(Orig),

    %% test we can strip away extra tuple elements an the result is
    %% the original record.
    Extended = list_to_tuple(tuple_to_list(Orig) ++ [a, b, c]),
    Orig = vmq_cluster_com:to_vmq_msg(Extended).

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Internal
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

connect_subscribers(Topic, Number, Nodes) ->
    [begin
         {_, _, Port} = random_node(Nodes),
         Connect =
             packet:gen_connect("subscriber-"
                                ++ integer_to_list(I)
                                ++ "-node-"
                                ++ integer_to_list(Port),
                                [{keepalive, 60}, {clean_session, true}]),
         Connack = packet:gen_connack(0),
         Subscribe = packet:gen_subscribe(1, [Topic], 1),
         Suback = packet:gen_suback(1, 1),
         %% TODO: make it connect to random node instead
         {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, Port}]),
         ok = gen_tcp:send(Socket, Subscribe),
         ok = packet:expect_packet(Socket, "suback", Suback),
         Socket
     end
     || I <- lists:seq(1, Number)].

publish_to_topic(Socket, Topic, Number) when Number > 1 ->
    publish_to_topic(Socket, Topic, 1, Number).

publish_to_topic(Socket, Topic, Begin, End) when Begin < End ->
    [begin
         Payload = vmq_test_utils:rand_bytes(5),
         Publish = packet:gen_publish(Topic, 1, Payload, [{mid, I}]),
         Puback = packet:gen_puback(I),
         ok = gen_tcp:send(Socket, Publish),
         ok = packet:expect_packet(Socket, "puback", Puback),
         Payload
     end
     || I <- lists:seq(Begin, End)].

set_shared_subs_policy(Policy, Nodes) ->
    lists:foreach(fun(N) ->
                     {ok, _} =
                         rpc:call(N,
                                  vmq_server_cmd,
                                  set_config,
                                  [shared_subscription_policy, Policy])
                  end,
                  Nodes).

nodenames(Config) ->
    {_Peers, NodeNames, _} = lists:unzip3(nodes_(Config)),
    NodeNames.

nodes_(Config) ->
    {_, Nodes} = lists:keyfind(nodes, 1, Config),
    Nodes.

spawn_receivers(ReceiverSockets) ->
    Main = self(),
    lists:map(fun(S) -> spawn_link(fun() -> recv_and_forward_msg(S, Main, <<>>) end) end,
              ReceiverSockets).

receive_msgs(Payloads) ->
    receive_msgs(Payloads, timer:minutes(2)).

receive_msgs([], _Wait) ->
    ok;
receive_msgs(Payloads, Wait) ->
    receive
        #mqtt_publish{payload = Payload} ->
            true = lists:member(Payload, Payloads),
            receive_msgs(Payloads -- [Payload])
    after Wait ->
        ST = ?stacktrace,
        throw({wait_for_messages_timeout, Payloads, ST})
    end.

receive_nothing(Wait) ->
    receive
        X ->
            ST = ?stacktrace,
            throw({received_unexpected_msgs, X, ST})
    after Wait ->
        ok
    end.

recv_and_forward_msg(Socket, Dest, Rest) ->
    case recv_all(Socket, Rest) of
        {ok, Frames, Rest} ->
            lists:foreach(fun(#mqtt_publish{message_id = MsgId} = Msg) ->
                             ok = gen_tcp:send(Socket, packet:gen_puback(MsgId)),
                             Dest ! Msg
                          end,
                          Frames),
            recv_and_forward_msg(Socket, Dest, Rest);
        {error, _Reason} ->
            ok
    end.

publish(Nodes, NrOfProcesses, NrOfMsgsPerProcess) ->
    publish(self(), Nodes, NrOfProcesses, NrOfMsgsPerProcess, []).

publish(_, _, 0, _, Pids) ->
    Pids;
publish(Self, [Node | Rest] = Nodes, NrOfProcesses, NrOfMsgsPerProcess, Pids) ->
    Pid = spawn_link(fun() -> publish_(Self, {Node, Nodes}, NrOfMsgsPerProcess) end),
    publish(Self, Rest ++ [Node], NrOfProcesses - 1, NrOfMsgsPerProcess, [Pid | Pids]).

publish_(Self, Node, NrOfMsgsPerProcess) ->
    publish__(Self, Node, NrOfMsgsPerProcess).

publish__(Self, _, 0) ->
    Self ! done;
publish__(Self, {{_, _, Port}, Nodes} = Conf, NrOfMsgsPerProcess) ->
    Connect = packet:gen_connect("connect-multiple", [{keepalive, 10}]),
    Connack = packet:gen_connack(0),
    case packet:do_client_connect(Connect, Connack, [{port, Port}]) of
        {ok, Socket} ->
            check_unique_client("connect-multiple", Nodes),
            gen_tcp:close(Socket),
            timer:sleep(
                rand:uniform(100)),
            publish__(Self, Conf, NrOfMsgsPerProcess - 1);
        {error, closed} ->
            %% this happens if at the same time the same client id
            %% connects to the cluster
            timer:sleep(
                rand:uniform(100)),
            publish__(Self, Conf, NrOfMsgsPerProcess)
    end.

publish_random(Nodes, N, Topic) ->
    publish_random(Nodes, N, Topic, []).

publish_random(_, 0, _, Acc) ->
    Acc;
publish_random(Nodes, N, Topic, Acc) ->
    Connect =
        packet:gen_connect("connect-unclean-pub", [{clean_session, true}, {keepalive, 10}]),
    Connack = packet:gen_connack(0),
    Payload =
        vmq_test_utils:rand_bytes(
            rand:uniform(50)),
    Publish = packet:gen_publish(Topic, 1, Payload, [{mid, N}]),
    Puback = packet:gen_puback(N),
    Disconnect = packet:gen_disconnect(),

    {ok, Socket} = packet:do_client_connect(Connect, Connack, opts(Nodes)),
    ok = gen_tcp:send(Socket, Publish),
    ok = packet:expect_packet(Socket, "puback", Puback),
    ok = gen_tcp:send(Socket, Disconnect),
    gen_tcp:close(Socket),
    publish_random(Nodes, N - 1, Topic, [Payload | Acc]).

receive_publishes(_, _, []) ->
    ok;
receive_publishes({Peer, Node, Port}, Topic, Payloads) ->
    %{ok, []} = rpc:call(Node, vmq_server_cmd, set_config, [max_inflight_messages, 1]),
    %  Connect0 = packet:gen_connect("connect-unclean1", [{clean_session, false},
    %                                                   {keepalive, 60}]),
    % Connack0 = packet:gen_connack(0),
    % {ok, Socket0} = packet:do_client_connect(Connect0, Connack0, [{port, Port}]),
    %ct:pal("Socket0 ~p~n", [Socket0]),
    Connect =
        packet:gen_connect("connect-unclean", [{clean_session, false}, {keepalive, 10}]),
    Connack = packet:gen_connack(true, 0),

    Opts =
        [{port, Port},
         {mqtt_connect_timeout, 10000}], %, {max_drain_time,10000}, {mqtt_connect_timeout, 27000}],
    %ct:sleep(10000),
    % ct:pal("Port ~p~n", [Port]),
    %Sum1 = rpc:call(Node, vmq_queue_sup_sup, summary,
    %[]),
    %ct:pal("summary before second connect ~p~n", [Sum1]),
    %ct:pal("Receive Publish Connect: ~p, Connack ~p, Opts: ~p~n", [Connect, Connack, Opts]),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, Opts),
    %ct:sleep(5000),
    case recv(Socket, <<>>) of
        {ok, #mqtt_publish{message_id = MsgId, payload = Payload}} ->
            ok = gen_tcp:send(Socket, packet:gen_puback(MsgId)),
            receive_publishes({Peer, Node, Port}, Topic, Payloads -- [Payload]);
        {error, _} ->
            receive_publishes({Peer, Node, Port}, Topic, Payloads)
    end.

recv(Socket, Buf) ->
    case recv_all(Socket, Buf) of
        {ok, [], Rest} ->
            recv_all(Socket, Rest);
        {ok, [Frame | _], _Rest} ->
            {ok, Frame};
        E ->
            E
    end.

recv_all(Socket, Buf) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, Data} ->
            NewData = <<Buf/binary, Data/binary>>,
            parse_all(NewData);
        {error, Reason} ->
            {error, Reason}
    end.

parse_all(Data) ->
    parse_all(Data, []).

parse_all(Data, Frames) ->
    case vmq_parser:parse(Data) of
        {error, cant_parse_variable_header} ->
            {ok, lists:reverse(Frames), Data};
        more ->
            {ok, lists:reverse(Frames), Data};
        {error, _Rest} ->
            {error, parse_error};
        error ->
            {error, parse_error};
        {Frame, Rest} ->
            parse_all(Rest, [Frame | Frames])
    end.

connect(Port, ClientId, Opts) ->
    Connect = packet:gen_connect(ClientId, Opts),
    Connack = packet:gen_connack(0),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{port, Port}]),
    Socket.

subscribe(Socket, Topic, QoS) ->
    Subscribe = packet:gen_subscribe(1, [Topic], QoS),
    Suback = packet:gen_suback(1, QoS),
    ok = gen_tcp:send(Socket, Subscribe),
    ok = packet:expect_packet(Socket, "suback", Suback).

subscribe_many(Socket, Topics, QoS) ->
    subscribe_many(Socket, Topics, QoS, 1).

subscribe_many(_Socket, [], _QoS, _MsgId) ->
    ok;
subscribe_many(Socket, Topics, QoS, MsgId) ->
    {Batch, Rest} = lists:split(min(100, length(Topics)), Topics),
    Subscribe = packet:gen_subscribe(MsgId, [{Topic, QoS} || Topic <- Batch]),
    Suback = packet:gen_suback(MsgId, [QoS || _ <- Batch]),
    ok = gen_tcp:send(Socket, Subscribe),
    ok = packet:expect_packet(Socket, "suback", Suback),
    subscribe_many(Socket, Rest, QoS, MsgId + 1).

expect_publish_payload(Socket, Payload, AckMode) ->
    case recv(Socket, <<>>) of
        {ok, #mqtt_publish{message_id = MsgId, payload = Payload}} when AckMode =:= puback ->
            ok = gen_tcp:send(Socket, packet:gen_puback(MsgId));
        {ok, #mqtt_publish{payload = Payload}} when AckMode =:= no_ack ->
            ok;
        Other ->
            {error, {unexpected_publish, Other, Payload, AckMode}}
    end.

wait_until_subscription_count(Node, SubscriberId, Expected) ->
    vmq_cluster_test_utils:wait_until(
        fun() -> subscription_count(Node, SubscriberId) =:= Expected end,
        120,
        500
    ).

ensure_cluster(Config) ->
    vmq_cluster_test_utils:ensure_cluster(Config).

allow_metadata_writes_during_netsplit(Nodes) ->
    set_config(Nodes, allow_register_during_netsplit, true),
    set_config(Nodes, allow_subscribe_during_netsplit, true),
    set_config(Nodes, allow_publish_during_netsplit, true),
    set_local_config(Nodes, allow_register_during_netsplit, true),
    set_local_config(Nodes, allow_subscribe_during_netsplit, true),
    set_local_config(Nodes, allow_publish_during_netsplit, true),
    ok.

set_config(Nodes, Key, Val) ->
    lists:foreach(
        fun({_Peer, Node, _Port}) ->
            {ok, _} = rpc:call(Node, vmq_server_cmd, set_config, [Key, Val])
        end,
        Nodes
    ).

set_local_config(Nodes, Key, Val) ->
    lists:foreach(
        fun({_Peer, Node, _Port}) ->
            ok = rpc:call(Node, application, set_env, [vmq_server, Key, Val])
        end,
        Nodes
    ).

client_subscriptions_synced(Node, ClientSubscriptions) ->
    lists:all(
        fun({SubscriberId, Topics}) ->
            subscription_count(Node, SubscriberId) =:= length(Topics) andalso
                subscriptions_exist(Node, SubscriberId, Topics)
        end,
        ClientSubscriptions
    ).

subscription_count(Node, SubscriberId) ->
    case rpc:call(Node, vmq_subscriber_db, read, [SubscriberId]) of
        undefined ->
            0;
        Subs ->
            vmq_subscriber:fold(fun(_, Acc) -> Acc + 1 end, 0, Subs)
    end.

subscriptions_exist(Node, SubscriberId, Topics) ->
    ExpectedTopics = sets:from_list([topic_words(Topic) || Topic <- Topics], [{version, 2}]),
    case rpc:call(Node, vmq_subscriber_db, read, [SubscriberId]) of
        undefined ->
            false;
        Subs ->
            ExistingTopics =
                vmq_subscriber:fold(
                    fun({SubTopic, _SubInfo, _SubNode}, Acc) -> sets:add_element(SubTopic, Acc) end,
                    sets:new([{version, 2}]),
                    Subs
                ),
            sets:is_subset(ExpectedTopics, ExistingTopics)
    end.

topic_words(Topic) ->
    binary:split(iolist_to_binary(Topic), <<"/">>, [global]).

retained_count(Node) ->
    {Count, _Memory} = rpc:call(Node, vmq_retain_srv, stats, []),
    Count.

force_retain_persist(Node) ->
    persist = rpc:call(Node, erlang, send, [vmq_retain_srv, persist]),
    ok.

wait_until_metadata_value(Node, Prefix, Key, Expected) ->
    vmq_cluster_test_utils:wait_until(
        fun() -> rpc:call(Node, vmq_metadata, get, [Prefix, Key]) =:= Expected end,
        180,
        100
    ).

wait_until_retained_value(Nodes, Key, Expected) ->
    vmq_cluster_test_utils:wait_until(
        fun() ->
            lists:all(
                fun(Node) ->
                    rpc:call(Node, vmq_metadata, get, [{vmq, retain}, Key]) =:= Expected andalso
                        retained_cache_entry(Node, Key) =:= [{Key, Expected}]
                end,
                Nodes
            )
        end,
        180,
        100
    ).

retained_cache_entry(Node, Key) ->
    rpc:call(Node, ets, lookup, [vmq_retain_srv, Key]).

wait_until_retained_lww_value(Nodes, Key, AllowedValues) ->
    ReadFun = fun(Node) -> rpc:call(Node, vmq_metadata, get, [{vmq, retain}, Key]) end,
    {ok, Winner} = wait_until_consumer_value(Nodes, ReadFun, AllowedValues),
    ok =
        vmq_cluster_test_utils:wait_until(
            fun() ->
                lists:all(
                    fun(Node) -> retained_cache_entry(Node, Key) =:= [{Key, Winner}] end,
                    Nodes
                )
            end,
            180,
            100
        ),
    {ok, Winner}.

wait_until_consumer_value(Nodes, ReadFun, AllowedValues) ->
    ok =
        vmq_cluster_test_utils:wait_until(
            fun() ->
                case lists:usort([ReadFun(Node) || Node <- Nodes]) of
                    [Value] -> lists:member(Value, AllowedValues);
                    _ -> false
                end
            end,
            180,
            100
        ),
    [Winner] = lists:usort([ReadFun(Node) || Node <- Nodes]),
    {ok, Winner}.

uncached_config_value(Node, App, Key) ->
    true = rpc:call(Node, ets, delete, [vmq_config_cache, {App, Key}]),
    rpc:call(Node, vmq_config, get_env, [App, Key, undefined]).

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Hooks
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
hook_uname_password_success(_, _, _, _, _) ->
    {ok, [{max_inflight_messages, 1}]}.

hook_auth_on_publish(_, _, _, _, _, _) ->
    ok.

hook_auth_on_subscribe(_, _, _) ->
    ok.

random_node(Nodes) ->
    lists:nth(
        rand:uniform(length(Nodes)), Nodes).

opts(Nodes) ->
    {_, _, Port} =
        lists:nth(
            rand:uniform(length(Nodes)), Nodes),
    [{port, Port}].

check_unique_client(ClientId, Nodes) ->
    Res = lists:foldl(fun({_Peer, Node, _Port}, Acc) ->
                         case rpc:call(Node, vmq_reg, get_session_pids, [ClientId]) of
                             {ok, [Pid]} -> [{Node, Pid} | Acc];
                             {error, not_found} -> Acc
                         end
                      end,
                      [],
                      Nodes),
    L = length(Res),
    case L > 1 of
        true ->
            io:format(user, "multiple registered ~p~n", [Res]);
        false ->
            ok
    end,
    length(Res) =< 1.

receive_times(Msg, 0) ->
    Msg;
receive_times(Msg, N) ->
    receive
        Msg ->
            receive_times(Msg, N - 1)
    end.

fold_sessions(V, Acc) ->
    [V | Acc].

connect_racer(Connect, Connack, Opts, Retries) ->
    case packet:do_client_connect(Connect, Connack, Opts) of
        {ok, _Socket} = Ok ->
            Ok;
        {error, [{return_code, 0, 3} | _]} when Retries > 0 ->
            timer:sleep(100),
            connect_racer(Connect, Connack, Opts, Retries - 1);
        {error, timeout} when Retries > 0 ->
            timer:sleep(100),
            connect_racer(Connect, Connack, Opts, Retries - 1);
        {error, closed} when Retries > 0 ->
            timer:sleep(100),
            connect_racer(Connect, Connack, Opts, Retries - 1);
        Error ->
            Error
    end.
