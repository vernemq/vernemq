-module(vmq_clean_session_SUITE).

-include_lib("vmq_commons/include/vmq_types.hrl").

-compile(export_all).
-compile(nowarn_export_all).

%% ===================================================================
%% common_test callbacks
%% ===================================================================
init_per_suite(Config) ->
    cover:start(),
    [{ct_hooks, vmq_cth} | Config].


end_per_suite(_Config) ->
    _Config.

init_per_testcase(clean_start_with_expiry_is_persistent_test = Case, Config) ->
    %% This one restarts the broker, so it runs on a fresh peer node instead
    %% of the shared test node, where state left behind by earlier suites
    %% gets in the way of a clean restart.
    Config0 = vmq_cluster_test_utils:init_distribution(Config),
    {Name, Port} = vmq_cluster_test_utils:random_node_with_port(Case),
    {_Peer, Node} = start_restore_node(Name, Port, Case, Config0),
    [{restore_node, {Node, Port}} | Config0];
init_per_testcase(_Case, Config) ->
    persistent_term:erase({?MODULE, revoked_client}),
    ct:pal("Clean sessions tests. Config: ~p~n", [Config]),
    vmq_test_utils:setup(),
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_server_cmd:set_config(retry_interval, 10),
    vmq_server_cmd:set_config(max_client_id_size, 1000),
    vmq_server_cmd:set_config(reauthorize_persistent_subscriptions_on_reconnect, true),
    vmq_server_cmd:set_config(metadata_plugin, vmq_swc), %doesn't work?
    vmq_server_cmd:listener_start(1888, [{allowed_protocol_versions, "3,4,5"}]),
    enable_on_publish(),
    enable_on_subscribe(),
    Config.

end_per_testcase(clean_start_with_expiry_is_persistent_test, Config) ->
    stop_restore_node(),
    Config;
end_per_testcase(_, Config) ->
    persistent_term:erase({?MODULE, revoked_client}),
    disable_on_publish(),
    disable_on_subscribe(),
    vmq_test_utils:teardown(),
    Config.

all() ->
    [
     {group, mqttv4},
     {group, mqttv5}
    ].

groups() ->
    Tests =
    [clean_session_qos1_test,
     qos0_after_queue_restart_test,
     session_cleanup_test,
     session_present_test,
     reauthorize_resumed_shared_subscription_test,
     disabled_reauthorization_preserves_subscription_test,
     reauthorize_uses_listener_authz_chain_test],
    [
     {mqttv4, [], Tests},
     {mqttv5, [shuffle],
      [session_expiration_connect_test,
       session_expiry_zero_takeover_test,
       reauthorize_resumed_shared_subscription_m5_test,
       clean_start_with_expiry_is_persistent_test,
       session_expiration_disconnect_test,
       session_expiration_reset_at_disconnect,
       session_exp_only_at_disconnect_is_illegal]}
    ].

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Actual Tests
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
qos0_after_queue_restart_test(_Config) ->
    ClientId = <<"queue-restart">>,
    SubscriberId = {"", ClientId},
    Topic = "queue/restart",
    Connect = packet:gen_connect(ClientId, [{proto_ver, 4}, {clean_session, false}]),
    {ok, Socket} = packet:do_client_connect(Connect, packet:gen_connack(0), []),
    ok = gen_tcp:send(Socket, packet:gen_subscribe(1, Topic, 0)),
    ok = packet:expect_packet(Socket, "suback", packet:gen_suback(1, 0)),
    ok = gen_tcp:send(Socket, packet:gen_disconnect()),
    {error, closed} = gen_tcp:recv(Socket, 0, 5000),

    %% The subscription survives a queue restart without a new SUBSCRIBE.
    OldQueue = vmq_queue_sup_sup:get_queue_pid(SubscriberId),
    true = exit(OldQueue, kill),
    ok = vmq_cluster_test_utils:wait_until(
        fun() ->
            Queue = vmq_queue_sup_sup:get_queue_pid(SubscriberId),
            is_pid(Queue) andalso Queue =/= OldQueue andalso is_process_alive(Queue)
        end, 100, 50
    ),

    {ok, Resumed} = packet:do_client_connect(Connect, packet:gen_connack(true, 0), []),
    Publish = packet:gen_publish(Topic, 0, <<"after restart">>, []),
    ok = gen_tcp:send(Resumed, Publish),
    ok = packet:expect_packet(gen_tcp, Resumed, "publish", Publish, 5000),
    ok = gen_tcp:close(Resumed).

clean_session_qos1_test(Cfg) ->
    ct:pal("Starting Summary in 'clean_session_qos1_test1' ~p~n", [vmq_queue_sup_sup:summary()]),

    Connect = packet:gen_connect(vmq_cth:ustr(Cfg) ++ "clean-qos1-test", [{keepalive,180}, {clean_session, false}]),
    Connack1 = packet:gen_connack(0),
    Connack2 = packet:gen_connack(true, 0),
    Disconnect = packet:gen_disconnect(),
    Subscribe = packet:gen_subscribe(109, "qos1/clean_session/test", 1),
    Suback = packet:gen_suback(109, 1),
    Publish = packet:gen_publish("qos1/clean_session/test", 1, <<"clean-session-message">>, [{mid, 1}]),
    Puback = packet:gen_puback(1),
    {ok, Socket} = packet:do_client_connect(Connect, Connack1, []),
    enable_on_publish(),
    enable_on_subscribe(),
    ok = gen_tcp:send(Socket, Subscribe),
    ok = packet:expect_packet(Socket, "suback", Suback),
    ok = gen_tcp:send(Socket, Disconnect),
    ok = gen_tcp:close(Socket),
    %% we should be sure that this session is down,
    %% otherwise we'll get a dup=1 badmatch error
    timer:sleep(5000),

    clean_session_qos1_helper(),
    %% Now reconnect and expect a publish message.
    {ok, Socket1} = packet:do_client_connect(Connect, Connack2, []),
    ok = packet:expect_packet(Socket1, "publish", Publish),
    ok = gen_tcp:send(Socket1, Puback),
    disable_on_publish(),
    disable_on_subscribe(),
    ok = gen_tcp:close(Socket1).

session_cleanup_test(Cfg) ->
    ct:pal("Starting Summary ~p~n", [vmq_queue_sup_sup:summary()]),
    ClientId = vmq_cth:ustr(Cfg) ++ "clean-qos1-test",
    Connect1 = packet:gen_connect(ClientId, [{keepalive,60}, {clean_session, false}]),
    Connect2 = packet:gen_connect(ClientId, [{keepalive,60}, {clean_session, true}]),
    Connack = packet:gen_connack(0),
    Disconnect = packet:gen_disconnect(),
    Subscribe = packet:gen_subscribe(109, "qos1/clean_session/test", 1),
    Suback = packet:gen_suback(109, 1),
    {ok, Socket} = packet:do_client_connect(Connect1, Connack, []),
    ct:pal("Opening Socket ~p~n, We have Summary : ~p ~n", [Socket, vmq_queue_sup_sup:summary()]),
    ok = gen_tcp:send(Socket, Subscribe),
    ok = packet:expect_packet(Socket, "suback", Suback),
    ok = gen_tcp:send(Socket, Disconnect),
    ct:pal("Closing Socket ~p~n with Summary ~p~n", [Socket, vmq_queue_sup_sup:summary()]),
    ok = gen_tcp:close(Socket),

    clean_session_qos1_helper(),
    timer:sleep(100),
    {0,0,0,1,1} = vmq_queue_sup_sup:summary(), % there should be 1 offline queue, and 1 stored message
    {ok, Socket1} = packet:do_client_connect(Connect2, Connack, []),
    ct:pal("Opening Socket1 ~p~n", [Socket1]),
    ok = gen_tcp:close(Socket1),
    timer:sleep(100),
    %% if queue cleanup woudln't have happen, we'd see a remaining offline message
    {0,0,0,0,0} = vmq_queue_sup_sup:summary().

session_present_test(Cfg) ->
    Connect = packet:gen_connect(vmq_cth:ustr(Cfg) ++ "clean-sesspres-test", [{keepalive,10}, {clean_session, false}]),
    ConnackSessionPresentFalse = packet:gen_connack(false, 0),
    ConnackSessionPresentTrue = packet:gen_connack(true, 0),

    {ok, Socket1} = packet:do_client_connect(Connect, ConnackSessionPresentFalse, []),
    ok = gen_tcp:close(Socket1),

    {ok, Socket2} = packet:do_client_connect(Connect, ConnackSessionPresentTrue, []),
    ok = gen_tcp:close(Socket2).

reauthorize_resumed_shared_subscription_test(_Cfg) ->
    ClientId = <<"resumed-shared-sub-reauth-v4">>,
    WireTopic = <<"$share/group/reauthorize/v4">>,
    Topic = [<<"$share">>, <<"group">>, <<"reauthorize">>, <<"v4">>],
    Connect = packet:gen_connect(ClientId, [{keepalive, 10}, {clean_session, false}]),
    {ok, Socket} = packet:do_client_connect(Connect, packet:gen_connack(false, 0), []),
    ok = gen_tcp:send(Socket, packet:gen_subscribe(1, [{WireTopic, 1}])),
    ok = packet:expect_packet(Socket, "suback", packet:gen_suback(1, 1)),
    ok = gen_tcp:send(Socket, packet:gen_disconnect()),
    ok = gen_tcp:close(Socket),

    persistent_term:put({?MODULE, revoked_client}, ClientId),
    {ok, Socket1} = packet:do_client_connect(Connect, packet:gen_connack(true, 0), []),
    false = subscription_exists({"", ClientId}, Topic),
    ok = gen_tcp:close(Socket1).

disabled_reauthorization_preserves_subscription_test(_Cfg) ->
    ClientId = <<"resumed-sub-reauth-disabled">>,
    WireTopic = <<"$share/group/reauthorize/disabled">>,
    Topic = [<<"$share">>, <<"group">>, <<"reauthorize">>, <<"disabled">>],
    Connect = packet:gen_connect(ClientId, [{keepalive, 10}, {clean_session, false}]),
    {ok, Socket} = packet:do_client_connect(Connect, packet:gen_connack(false, 0), []),
    ok = gen_tcp:send(Socket, packet:gen_subscribe(1, [{WireTopic, 1}])),
    ok = packet:expect_packet(Socket, "suback", packet:gen_suback(1, 1)),
    ok = gen_tcp:send(Socket, packet:gen_disconnect()),
    ok = gen_tcp:close(Socket),

    persistent_term:put({?MODULE, revoked_client}, ClientId),
    vmq_server_cmd:set_config(reauthorize_persistent_subscriptions_on_reconnect, false),
    {ok, Socket1} = packet:do_client_connect(Connect, packet:gen_connack(true, 0), []),
    true = subscription_exists({"", ClientId}, Topic),
    ok = gen_tcp:close(Socket1).

reauthorize_uses_listener_authz_chain_test(_Cfg) ->
    Port = 1889,
    ClientId = <<"resumed-sub-listener-authz-chain">>,
    WireTopic = <<"$share/group/reauthorize/listener-chain">>,
    Topic = [<<"$share">>, <<"group">>, <<"reauthorize">>, <<"listener-chain">>],
    ok = vmq_plugin_mgr:enable_plugin(vmq_acl),
    ok = vmq_acl:load_from_list([<<"topic read $share/group/reauthorize/listener-chain">>]),
    {ok, _} = vmq_server_cmd:listener_start(Port, [
        {allowed_protocol_versions, "3,4,5"}, {authz_plugins, "[vmq_acl]"}
    ]),
    Connect = packet:gen_connect(ClientId, [{keepalive, 10}, {clean_session, false}]),
    {ok, Socket} = packet:do_client_connect(
        Connect, packet:gen_connack(false, 0), [{port, Port}]
    ),
    ok = gen_tcp:send(Socket, packet:gen_subscribe(1, [{WireTopic, 1}])),
    ok = packet:expect_packet(Socket, "suback", packet:gen_suback(1, 1)),
    ok = gen_tcp:send(Socket, packet:gen_disconnect()),
    ok = gen_tcp:close(Socket),

    ok = vmq_acl:load_from_list([]),
    {ok, Socket1} = packet:do_client_connect(
        Connect, packet:gen_connack(true, 0), [{port, Port}]
    ),
    false = subscription_exists({"", ClientId}, Topic),
    ok = gen_tcp:close(Socket1),
    {ok, _} = vmq_server_cmd:listener_stop(Port, "127.0.0.1", false),
    ok = vmq_plugin_mgr:disable_plugin(vmq_acl).

reauthorize_resumed_shared_subscription_m5_test(_Cfg) ->
    ClientId = <<"resumed-shared-sub-reauth-v5">>,
    WireTopic = <<"$share/group/reauthorize/v5">>,
    Topic = [<<"$share">>, <<"group">>, <<"reauthorize">>, <<"v5">>],
    Props = #{p_session_expiry_interval => 60},
    Connect = packetv5:gen_connect(ClientId, [
        {keepalive, 10}, {clean_start, false}, {properties, Props}
    ]),
    {ok, Socket} = packetv5:do_client_connect(
        Connect, packetv5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{}), []
    ),
    Subscribe = packetv5:gen_subscribe(1, [packetv5:gen_subtopic(WireTopic, 1)], #{}),
    ok = gen_tcp:send(Socket, Subscribe),
    ok = packetv5:expect_frame(Socket, packetv5:gen_suback(1, [1], #{})),
    ok = gen_tcp:send(Socket, packetv5:gen_disconnect()),
    ok = gen_tcp:close(Socket),

    persistent_term:put({?MODULE, revoked_client}, ClientId),
    {ok, Socket1} = packetv5:do_client_connect(
        Connect, packetv5:gen_connack(1, ?M5_CONNACK_ACCEPT, #{}), []
    ),
    false = subscription_exists({"", ClientId}, Topic),
    ok = gen_tcp:close(Socket1).

session_expiration_connect_test(Cfg) ->
    %% connect with clean_start false 1 sec expiration
    ClientId = vmq_cth:ustr(Cfg),
    Connect = packetv5:gen_connect(ClientId, [{keepalive, 60},
                                              {clean_start, false},
                                              {properties,
                                               #{p_session_expiry_interval => 1}}]),
    %% TODOv5: Should the session expiration interval be in here?
    Connack = packetv5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{}),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    ok = gen_tcp:close(Socket),

    ConnackSP = packetv5:gen_connack(1, ?M5_CONNACK_ACCEPT, #{}),
    {ok, Socket1} = packetv5:do_client_connect(Connect, ConnackSP, []),
    ok = gen_tcp:close(Socket1),

    %% make sure the client has disappeared.
    timer:sleep(1100),
    {ok, Socket2} = packetv5:do_client_connect(Connect, Connack, []),
    ok = gen_tcp:close(Socket2).

session_expiry_zero_takeover_test(Cfg) ->
    disable_on_publish(),
    disable_on_subscribe(),
    ok = enable_m5_hooks(),
    ClientId = vmq_cth:ustr(Cfg) ++ "-takeover",
    Topic = vmq_cth:ustr(Cfg) ++ "/takeover",
    Connect1 = packetv5:gen_connect(ClientId, [{keepalive, 60},
                                                {clean_start, true},
                                                {properties,
                                                 #{p_session_expiry_interval => 0}}]),
    Connect2 = packetv5:gen_connect(ClientId, [{keepalive, 60},
                                                {clean_start, false},
                                                {properties,
                                                 #{p_session_expiry_interval => 60}}]),
    Connack = packetv5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{}),
    Subscribe = packetv5:gen_subscribe(77, [packetv5:gen_subtopic(Topic, 1)], #{}),
    Suback = packetv5:gen_suback(77, [1], #{}),

    {ok, Socket1} = packetv5:do_client_connect(Connect1, Connack, []),
    ok = gen_tcp:send(Socket1, Subscribe),
    ok = packetv5:expect_frame(Socket1, Suback),

    %% The first session ends when takeover closes its connection because its
    %% Session Expiry Interval is zero. The replacement therefore starts with
    %% no session state even though it used Clean Start 0.
    {ok, Socket2} = packetv5:do_client_connect(Connect2, Connack, []),
    ok = packetv5:expect_frame(
        Socket1, packetv5:gen_disconnect(?M5_SESSION_TAKEN_OVER, #{})
    ),
    {error, closed} = gen_tcp:recv(Socket1, 0, 1000),

    publish_v5(1888, Topic, <<"after-takeover">>, 1),
    {error, timeout} = gen_tcp:recv(Socket2, 0, 1000),
    ok = gen_tcp:close(Socket2),

    %% A nonzero expiry is the control case: the existing session survives
    %% takeover and its subscription is resumed by the replacement.
    PersistentClientId = ClientId ++ "-persistent",
    PersistentTopic = Topic ++ "/persistent",
    PersistentProps = #{p_session_expiry_interval => 60},
    PersistentConnect1 = packetv5:gen_connect(PersistentClientId, [{keepalive, 60},
                                                                   {clean_start, true},
                                                                   {properties, PersistentProps}]),
    PersistentConnect2 = packetv5:gen_connect(PersistentClientId, [{keepalive, 60},
                                                                   {clean_start, false},
                                                                   {properties, PersistentProps}]),
    PersistentSubscribe = packetv5:gen_subscribe(
        78, [packetv5:gen_subtopic(PersistentTopic, 1)], #{}
    ),
    PersistentSuback = packetv5:gen_suback(78, [1], #{}),
    ConnackSP = packetv5:gen_connack(1, ?M5_CONNACK_ACCEPT, #{}),
    {ok, PersistentSocket1} = packetv5:do_client_connect(PersistentConnect1, Connack, []),
    ok = gen_tcp:send(PersistentSocket1, PersistentSubscribe),
    ok = packetv5:expect_frame(PersistentSocket1, PersistentSuback),
    {ok, PersistentSocket2} = packetv5:do_client_connect(PersistentConnect2, ConnackSP, []),
    ok = packetv5:expect_frame(
        PersistentSocket1, packetv5:gen_disconnect(?M5_SESSION_TAKEN_OVER, #{})
    ),
    publish_v5(1888, PersistentTopic, <<"resumed">>, 2),
    {ok, #mqtt5_publish{message_id = Mid, payload = <<"resumed">>}, _} =
        packetv5:receive_frame(PersistentSocket2),
    ok = gen_tcp:send(PersistentSocket2, packetv5:gen_puback(Mid)),
    ok = gen_tcp:close(PersistentSocket2).

clean_start_with_expiry_is_persistent_test(Cfg) ->
    %% A Clean Start session with a Session Expiry Interval outlives the
    %% connection, so its subscriptions and offline messages have to survive
    %% a broker restart like a clean_start=false session does.
    {Node, Port} = proplists:get_value(restore_node, Cfg),
    ClientId = vmq_cth:ustr(Cfg) ++ "-sub",
    Topic = "clean_start/expiry/restart",
    Props = #{p_session_expiry_interval => 600},
    Connect = packetv5:gen_connect(ClientId, [{keepalive, 60},
                                              {clean_start, true},
                                              {properties, Props}]),
    Connack = packetv5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{}),
    Subscribe = packetv5:gen_subscribe(77, [packetv5:gen_subtopic(Topic, 1)], #{}),
    Suback = packetv5:gen_suback(77, [1], #{}),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, [{port, Port}]),
    ok = gen_tcp:send(Socket, Subscribe),
    ok = packetv5:expect_frame(Socket, Suback),
    ok = gen_tcp:send(Socket, packetv5:gen_disconnect()),
    ok = gen_tcp:close(Socket),
    %% the session is offline now, so this one ends up in the message store
    publish_v5(Port, Topic, <<"before-restart">>, 1),
    ok = wait_until_offline_messages(Node, 1),

    %% stop the node and start it again on the same data dirs, so queues
    %% and subscriptions are restored from the stores at boot
    {Peer, Node} = persistent_term:get({?MODULE, restore_node}),
    ok = vmq_cluster_test_utils:stop_peer(Peer, Node),
    ok = vmq_cluster_test_utils:wait_until_offline(Node),
    _ = start_restore_node(Node, Port, ?FUNCTION_NAME, Cfg),
    ok = wait_until_offline_messages(Node, 1),

    %% the subscription has to be back in the routing table as well
    publish_v5(Port, Topic, <<"after-restart">>, 2),
    ok = wait_until_offline_messages(Node, 2),

    Reconnect = packetv5:gen_connect(ClientId, [{keepalive, 60},
                                                {clean_start, false},
                                                {properties, Props}]),
    ConnackSP = packetv5:gen_connack(1, ?M5_CONNACK_ACCEPT, #{}),
    {ok, Socket1} = packetv5:do_client_connect(Reconnect, ConnackSP, [{port, Port}]),
    {ok, Pub1, Rest} = packetv5:receive_frame(Socket1),
    #mqtt5_publish{message_id = Mid1, payload = <<"before-restart">>} = Pub1,
    ok = gen_tcp:send(Socket1, packetv5:gen_puback(Mid1)),
    {ok, Pub2, _} = packetv5:receive_frame(gen_tcp, Socket1, 5000, Rest),
    #mqtt5_publish{message_id = Mid2, payload = <<"after-restart">>} = Pub2,
    ok = gen_tcp:send(Socket1, packetv5:gen_puback(Mid2)),
    ok = gen_tcp:close(Socket1).

session_expiration_disconnect_test(Cfg) ->
    %% connect with clean_start false 0 sec expiration
    ClientId = vmq_cth:ustr(Cfg),
    Connect = packetv5:gen_connect(ClientId, [{keepalive, 60},
                                              {clean_start, false},
                                              {properties,
                                               #{p_session_expiry_interval => 1}}]),
    Connack = packetv5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{}),
    ConnackSP = packetv5:gen_connack(1, ?M5_CONNACK_ACCEPT, #{}),
    Disconnect1 = packetv5:gen_disconnect(0, #{p_session_expiry_interval => 1}),

    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    ok = gen_tcp:send(Socket, Disconnect1),
    ok = gen_tcp:close(Socket),

    {ok, Socket1} = packetv5:do_client_connect(Connect, ConnackSP, []),
    ok = gen_tcp:send(Socket1, Disconnect1),
    ok = gen_tcp:close(Socket1),

    %% make sure the client has disappeared.
    timer:sleep(1100),
    {ok, Socket2} = packetv5:do_client_connect(Connect, Connack, []),
    ok = gen_tcp:close(Socket2).

session_expiration_reset_at_disconnect(Cfg) ->
    ClientId = vmq_cth:ustr(Cfg),
    Connect = packetv5:gen_connect(ClientId, [{keepalive, 60},
                                              {clean_start, true},
                                              {properties,
                                               #{p_session_expiry_interval => 5}}]),
    Connack = packetv5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{}),
    Disconnect = packetv5:gen_disconnect(0, #{p_session_expiry_interval => 0}),

    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    ok = gen_tcp:send(Socket, Disconnect),
    ok = gen_tcp:close(Socket),

    {ok, Socket1} = packetv5:do_client_connect(Connect, Connack, []),
    ok = gen_tcp:close(Socket1).

session_exp_only_at_disconnect_is_illegal(Cfg) ->
    %% it's a protocol error to set session expiration only at
    %% disconnect time.

    %% When a Server detects a Malformed Packet or Protocol Error, and
    %% a Reason Code is given in the specification, it MUST close the
    %% Network Connection [MQTT-4.13.1-1]

    ClientId = vmq_cth:ustr(Cfg),
    Connect = packetv5:gen_connect(ClientId, [{keepalive, 60},
                                              {clean_start, false}]),
    Connack = packetv5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{}),
    Disconnect = packetv5:gen_disconnect(0, #{p_session_expiry_interval => 100}),

    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    ok = gen_tcp:send(Socket, Disconnect),
    DisconnectProtoErr = packetv5:gen_disconnect(?M5_PROTOCOL_ERROR, #{}),
    ok = packetv5:expect_frame(Socket, DisconnectProtoErr),
    {error, closed} = gen_tcp:recv(Socket, 0, 100).

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Hooks
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
hook_auth_on_subscribe(_, {_, ClientId}, _) ->
    case persistent_term:get({?MODULE, revoked_client}, undefined) of
        ClientId -> {error, not_allowed};
        _ -> ok
    end.
hook_auth_on_publish(_, _, _, _, _, _) -> ok.

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Helper
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
enable_on_subscribe() ->
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_subscribe, ?MODULE, hook_auth_on_subscribe, 3),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_subscribe, ?MODULE, hook_auth_on_subscribe, 3,
      [{compat, {auth_on_subscribe_m5, vmq_plugin_compat_m5, convert, 4}}]).
enable_on_publish() ->
    vmq_plugin_mgr:enable_module_plugin(
      auth_on_publish, ?MODULE, hook_auth_on_publish, 6).
enable_m5_hooks() ->
    _ = vmq_plugin_mgr:enable_module_plugin(
          auth_on_subscribe, ?MODULE, hook_auth_on_subscribe, 3,
          [{compat, {auth_on_subscribe_m5, vmq_plugin_compat_m5, convert, 4}}]),
    _ = vmq_plugin_mgr:enable_module_plugin(
          auth_on_publish, ?MODULE, hook_auth_on_publish, 6,
          [{compat, {auth_on_publish_m5, vmq_plugin_compat_m5, convert, 7}}]),
    ok.
disable_on_subscribe() ->
    _ = vmq_plugin_mgr:disable_module_plugin(
      auth_on_subscribe, ?MODULE, hook_auth_on_subscribe, 3),
    _ = vmq_plugin_mgr:disable_module_plugin(
      auth_on_subscribe, ?MODULE, hook_auth_on_subscribe, 3,
      [{compat, {auth_on_subscribe_m5, vmq_plugin_compat_m5, convert, 4}}]),
    ok.
disable_on_publish() ->
    vmq_plugin_mgr:disable_module_plugin(
      auth_on_publish, ?MODULE, hook_auth_on_publish, 6).

publish_v5(Port, Topic, Payload, Mid) ->
    Connect = packetv5:gen_connect("clean-start-publisher", [{keepalive, 60}]),
    Connack = packetv5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{}),
    Publish = packetv5:gen_publish(Topic, 1, Payload, [{mid, Mid}]),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, [{port, Port}]),
    ok = gen_tcp:send(Socket, Publish),
    ok = packetv5:expect_frame(Socket, packetv5:gen_puback(Mid)),
    ok = gen_tcp:send(Socket, packetv5:gen_disconnect()),
    ok = gen_tcp:close(Socket).

wait_until_offline_messages(Node, N) ->
    vmq_cluster_test_utils:wait_until(
      fun() ->
              {_, _, _, _, Msgs} = rpc:call(Node, vmq_queue_sup_sup, summary, []),
              Msgs =:= N
      end, 300, 100).

subscription_exists(SubscriberId, Topic) ->
    lists:any(
        fun({_Node, _CleanSession, Subscriptions}) ->
            lists:keymember(Topic, 1, Subscriptions)
        end,
        vmq_reg:subscriptions_for_subscriber_id(SubscriberId)
    ).

%% Start (or restart) a single broker node for the restore test. The data
%% dirs only depend on the node name and the case, so a restart with the
%% same arguments picks up what the previous run stored.
start_restore_node(Name, Port, Case, Config) ->
    {ok, Peer, Node} = vmq_cluster_test_utils:start_node(Name, Config, Case),
    persistent_term:put({?MODULE, restore_node}, {Peer, Node}),
    ok = vmq_cluster_test_utils:wait_until_ready([Node]),
    _ = rpc:call(Node, vmq_server_cmd, set_config, [allow_anonymous, true]),
    _ = rpc:call(Node, vmq_server_cmd, set_config, [max_client_id_size, 1000]),
    {ok, _} = rpc:call(Node, vmq_server_cmd, listener_start,
                       [Port, [{allowed_protocol_versions, "3,4,5"}]]),
    ok = rpc:call(Node, ?MODULE, enable_m5_hooks, []),
    {Peer, Node}.

stop_restore_node() ->
    case persistent_term:get({?MODULE, restore_node}, undefined) of
        undefined ->
            ok;
        {Peer, Node} ->
            _ = persistent_term:erase({?MODULE, restore_node}),
            vmq_cluster_test_utils:stop_peer(Peer, Node)
    end.

clean_session_qos1_helper() ->
    Connect = packet:gen_connect("test-helper", [{keepalive,60}]),
    Connack = packet:gen_connack(0),
    Publish = packet:gen_publish("qos1/clean_session/test", 1, <<"clean-session-message">>, [{mid, 128}]),
    Puback = packet:gen_puback(128),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, []),
    ct:pal("Socket in the Publisher Helper: ~p~n with Summary ~p~n", [Socket, vmq_queue_sup_sup:summary()]),
    ok = gen_tcp:send(Socket, Publish),
    ok = packet:expect_packet(Socket, "puback", Puback),
    gen_tcp:close(Socket).
