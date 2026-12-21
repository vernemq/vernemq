-module(vmq_connect_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

%% ===================================================================
%% common_test callbacks
%% ===================================================================
init_per_suite(Config) ->
    cover:start(),
    application:ensure_started(credentials_obfuscation),
    credentials_obfuscation:set_secret(<<"Testing">>),
    vmq_test_utils:setup(),
    [{ct_hooks, vmq_cth}|Config].

end_per_suite(_Config) ->
    vmq_test_utils:teardown(),
    _Config.

init_per_group(mqtts, Config) ->
    Config1 = [{type, tcp},{port, 1889}, {address, "127.0.0.1"}|Config],
    start_listener(Config1);
init_per_group(mqttws, Config) ->
    Config1 = [{type, ws},{port, 1890}, {address, "127.0.0.1"}|Config],
    start_listener(Config1);
init_per_group(mqttws_allow_anonymous_override, Config) ->
    Config1 = [{type, ws},{port, 1893}, {address, "127.0.0.1"}, {allow_anonymous_override, true}|Config],
    start_listener(Config1);
init_per_group(mqttwss_allow_anonymous_override, Config) ->
    Config1 = [{type, wss},{port, 1894}, {address, "127.0.0.1"}, {allow_anonymous_override, true}|Config],
    start_listener(Config1);
init_per_group(mqttwsp, Config) ->
    Config1 = [{type, ws},{port, 1891}, {address, "127.0.0.1"}, {proxy_protocol, true}|Config],
    start_listener(Config1);
init_per_group(mqttwsx, Config) ->
    Config1 = [{type, wsx},{port, 1892}, {address, "127.0.0.1"}, {xff, true}|Config],
    start_listener(Config1);
init_per_group(mqttv4, Config) ->
    Config1 = [{type, tcp},{port, 1888}, {address, "127.0.0.1"}|Config],
    [{protover, 4}|start_listener(Config1)];
init_per_group(mqttv5, Config) ->
    Config1 = [{type, tcp},{port, 1887}, {address, "127.0.0.1"}|Config],
    [{protover, 5}|start_listener(Config1)];
init_per_group(mqttv4_forward_connection_opts, Config) ->
    Config1 = [{type, tcp}, {port, 1886}, {address, "127.0.0.1"},
               {forward_connection_opts, true}|Config],
    [{protover, 4}|start_listener(Config1)];
init_per_group(mqttv5_forward_connection_opts, Config) ->
    Config1 = [{type, tcp}, {port, 1885}, {address, "127.0.0.1"},
               {forward_connection_opts, true}|Config],
    [{protover, 5}|start_listener(Config1)];
init_per_group(mqttws_forward_connection_opts, Config) ->
    Config1 = [{type, ws}, {port, 1884}, {address, "127.0.0.1"},
               {forward_connection_opts, true}|Config],
    start_listener(Config1);
init_per_group(mqttwss_forward_connection_opts, Config) ->
    Config1 = [{type, wss}, {port, 1895}, {address, "127.0.0.1"},
               {forward_connection_opts, true}|Config],
    start_listener(Config1).


end_per_group(_Group, Config) ->
    stop_listener(Config),
    ok.

init_per_testcase(_Case, Config) ->
    %% reset config before each test
    vmq_server_cmd:set_config(allow_anonymous, false),
    vmq_server_cmd:set_config(max_client_id_size, 23),
    vmq_config:configure_node(),
    Config.

end_per_testcase(_, Config) ->
    Config.

all() ->
    [
     {group, mqtts},
     {group, mqttws},
     {group, mqttws_allow_anonymous_override},
     {group, mqttwss_allow_anonymous_override},
     {group, mqttwsp}, % ws with proxy protocol
     {group, mqttwsx}, % ws with xff headers
     {group, mqttv4},
     {group, mqttv5},
     {group, mqttv4_forward_connection_opts},
     {group, mqttv5_forward_connection_opts},
     {group, mqttws_forward_connection_opts},
     {group, mqttwss_forward_connection_opts}
    ].

groups() ->
    Tests =
        [anon_denied_test,
         anon_success_test,
         invalid_id_0_test,
         invalid_id_0_311_test,
         invalid_id_missing_test,
         invalid_id_24_test,
         invalid_protonum_test,
         uname_no_password_denied_test,
         uname_password_denied_test,
         uname_password_success_test,
         pipelined_connect_test,
         pipelined_rejected_connect_test,
         change_subscriber_id_test
        ],
    [
     {mqttv4, [shuffle,sequence],
      [auth_on_register_change_username_test, auth_on_register_default_off_test | Tests]},
     {mqtts, [], Tests},
     {mqttws, [], [ws_protocols_list_test, ws_no_known_protocols_test,
                   ws_oversized_connect_test, ws_oversized_publish_test] ++ Tests},
     {mqttws_allow_anonymous_override, [], [anon_success_test]},
     {mqttwss_allow_anonymous_override, [], [anon_success_test]},
     {mqttwsp, [], [ws_proxy_protocol_v1_test, ws_proxy_protocol_v2_test,
                    ws_proxy_protocol_localcommand_v1_test, ws_proxy_protocol_localcommand_v2_test]},
     {mqttwsx, [], [
          ws_xff_peer_test,
          ws_xff_peer_reject_no_user_test,
          ws_xff_cn_as_username_test,
          ws_xff_cn_missing_rejected_test
      ]},
     {mqttv5, [
      auth_on_register_change_username_test,
      uname_anon_username_test_m5
     ]},
     {mqttv4_forward_connection_opts, [], [auth_on_register_listener_info_test]},
     {mqttv5_forward_connection_opts, [], [auth_on_register_listener_info_m5_test]},
     {mqttws_forward_connection_opts, [], [auth_on_register_listener_info_ws_test]},
     {mqttwss_forward_connection_opts, [], [auth_on_register_listener_info_wss_test]}
    ].

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Actual Tests
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
anon_denied_test(Config) ->
    Connect = packet:gen_connect("connect-anon-test", [{keepalive,10}]),
    Connack = packet:gen_connack(5),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = close(Socket, Config).

anon_success_test(Config) ->
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    %% allow_anonymous is proxied through vmq_config.erl
    Connect = packet:gen_connect("connect-success-test", [{keepalive,10}]),
    Connack = packet:gen_connack(0),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = close(Socket, Config).

pipelined_connect_test(Config) ->
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    with_subscription_hook(fun() -> pipelined_connect_test0(Config) end).

pipelined_rejected_connect_test(Config) ->
    with_subscription_hook(fun() -> pipelined_rejected_connect_test0(Config) end).

with_subscription_hook(Fun) ->
    true = register(vmq_connect_pipelined_test, self()),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_subscribe, ?MODULE, hook_auth_on_subscribe, 3),
    try
        Fun()
    after
        vmq_plugin_mgr:disable_module_plugin(
          auth_on_subscribe, ?MODULE, hook_auth_on_subscribe, 3),
        unregister(vmq_connect_pipelined_test)
    end.

pipelined_connect_test0(Config) ->
    ClientId = "pipelined-connect",
    Topic = vmq_cth:utopic(Config) ++ "/pipelined-connect",
    Connect = packet:gen_connect(ClientId, [{keepalive, 10}]),
    Subscribe = packet:gen_subscribe(1, Topic, 0),
    Connack = packet:gen_connack(0),
    Suback = packet:gen_suback(1, [0]),
    ConnOpts = conn_opts(Config),
    Transport = proplists:get_value(transport, ConnOpts),
    {ok, Socket} = connect(ConnOpts),
    ok = Transport:send(Socket, iolist_to_binary([Connect, Subscribe])),
    ok = packet:expect_packet(Transport, Socket, "connack", Connack),
    ok = packet:expect_packet(Transport, Socket, "suback", Suback),
    receive
        subscription_processed -> ok
    after 1000 ->
        ct:fail(subscription_not_processed)
    end,
    ok = close(Socket, Config).

pipelined_rejected_connect_test0(Config) ->
    Connect = packet:gen_connect("pipeline-rejected", [{keepalive, 10}]),
    Subscribe = packet:gen_subscribe(1, "pipelined/rejected", 0),
    Connack = packet:gen_connack(5),
    ConnOpts = conn_opts(Config),
    Transport = proplists:get_value(transport, ConnOpts),
    {ok, Socket} = connect(ConnOpts),
    ok = Transport:send(Socket, iolist_to_binary([Connect, Subscribe])),
    ok = packet:expect_packet(Transport, Socket, "connack", Connack),
    {error, closed} = Transport:recv(Socket, 1, 1000),
    receive
        subscription_processed -> ct:fail(subscription_processed_after_rejected_connect)
    after 0 ->
        ok
    end.

uname_anon_username_test_m5(Config) ->
    %% we test that the given v5 username is taken, even for anonymous access
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    Connect = mqtt5_v4compat:gen_connect("set-username-test",
    [{keepalive,10}, {username, "user"},
     {password, "whatever"}], Config),
    Connack = mqtt5_v4compat:gen_connack(success, Config),
    ok = vmq_plugin_mgr:enable_module_plugin(on_register_m5, ?MODULE, 
                hook_on_register_uname_anon_username_m5, 4),
    {ok, Socket} = mqtt5_v4compat:do_client_connect(Connect, Connack, conn_opts(Config), Config),
    ok = vmq_plugin_mgr:disable_module_plugin(on_register_m5, ?MODULE, hook_on_register_uname_anon_username_m5, 4),
    ok = close(Socket, Config).

invalid_id_0_test(Config) ->
    Connect = packet:gen_connect(empty, [{keepalive,10}]),
    Connack = packet:gen_connack(2),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = close(Socket, Config).

invalid_id_0_311_test(Config) ->
    Connect = packet:gen_connect(empty, [{keepalive,10},{proto_ver,4}]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register, ?MODULE, hook_empty_client_id_proto_4, 5),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register, ?MODULE, hook_empty_client_id_proto_4, 5),
    ok = close(Socket, Config).

invalid_id_missing_test(Config) ->
    Connect = packet:gen_connect(undefined, [{keepalive,10}]),
    {error, closed} = packet:do_client_connect(Connect, <<>>, conn_opts(Config)).

invalid_id_24_test(Config) ->
    Connect = packet:gen_connect("connect-invalid-id-test-", [{keepalive,10}]),
    Connack = packet:gen_connack(2), %% client id longer than 23 Characters
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = close(Socket, Config).

invalid_protonum_test(Config) ->
    %% mosq_test.gen_connect("test", keepalive=10, proto_ver=0)
    Connect = <<16#10,16#12,16#00,16#06,16#4d,16#51,16#49,16#73,
                16#64,16#70,16#00,16#02,16#00,16#0a,16#00,16#04,
                16#74,16#65,16#73,16#74>>,
    Connack = packet:gen_connack(1),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = close(Socket, Config).

uname_no_password_denied_test(Config) ->
    Connect = packet:gen_connect("connect-uname-test-", [{keepalive,10}, {username, "user"}]),
    Connack = packet:gen_connack(4),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register, ?MODULE, hook_uname_no_password_denied, 5),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register, ?MODULE, hook_uname_no_password_denied, 5),
    ok = close(Socket, Config).

uname_password_denied_test(Config) ->
    Connect = packet:gen_connect("connect-uname-pwd-test", [{keepalive,10}, {username, "user"},
                                                            {password, "password9"}]),
    Connack = packet:gen_connack(4),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register, ?MODULE, hook_uname_password_denied, 5),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register, ?MODULE, hook_uname_password_denied, 5),
    ok = close(Socket, Config).

uname_password_success_test(Config) ->
    Connect = packet:gen_connect("connect-uname-pwd-test", [{keepalive,10}, {username, "user"},
                                                            {password, "password9"}]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register, ?MODULE, hook_uname_password_success, 5),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register, ?MODULE, hook_uname_password_success, 5),
    ok = close(Socket, Config).

change_subscriber_id_test(Config) ->
    Connect = packet:gen_connect("change-sub-id-test",
                                 [{keepalive,10}, {username, "whatever"},
                                  {password, "whatever"}]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register, ?MODULE, hook_change_subscriber_id, 5),
    ok = vmq_plugin_mgr:enable_module_plugin(
      on_register, ?MODULE, hook_on_register_changed_subscriber_id, 3),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = vmq_plugin_mgr:disable_module_plugin(
      on_register, ?MODULE, hook_on_register_changed_subscriber_id, 3),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register, ?MODULE, hook_change_subscriber_id, 5),
    ok = close(Socket, Config).

auth_on_register_change_username_test(Config) ->
    Connect = mqtt5_v4compat:gen_connect("change-username-test",
                                         [{keepalive,10}, {username, "old_username"},
                                          {password, "whatever"}], Config),
    Connack = mqtt5_v4compat:gen_connack(success, Config),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register, ?MODULE, hook_change_username, 5),
    ok = vmq_plugin_mgr:enable_module_plugin(
      on_register, ?MODULE, hook_on_register_changed_username, 3),

    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register_m5, ?MODULE, hook_change_username_m5, 6),
    ok = vmq_plugin_mgr:enable_module_plugin(
      on_register_m5, ?MODULE, hook_on_register_changed_username_m5, 4),

    {ok, Socket} = mqtt5_v4compat:do_client_connect(Connect, Connack, conn_opts(Config), Config),

    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register_m5, ?MODULE, hook_change_username_m5, 6),
    ok = vmq_plugin_mgr:disable_module_plugin(
      on_register_m5, ?MODULE, hook_on_register_changed_username_m5, 4),

    ok = vmq_plugin_mgr:disable_module_plugin(
      on_register, ?MODULE, hook_on_register_changed_username, 3),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register, ?MODULE, hook_change_username, 5),
    ok = close(Socket, Config).

auth_on_register_default_off_test(Config) ->
    Connect = packet:gen_connect("listener-off", [{keepalive, 10}]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register, ?MODULE, hook_listener_info_default_off, 5
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register, ?MODULE, hook_listener_info_default_off_extended, 6
    ),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register, ?MODULE, hook_listener_info_default_off, 5
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register, ?MODULE, hook_listener_info_default_off_extended, 6
    ),
    ok = close(Socket, Config).

auth_on_register_listener_info_test(Config) ->
    Connect = packet:gen_connect("listener-info-test", [{keepalive, 10}]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register, ?MODULE, hook_listener_info, 6),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register, ?MODULE, hook_listener_info, 6),
    ok = close(Socket, Config).

auth_on_register_listener_info_m5_test(Config) ->
    Connect = mqtt5_v4compat:gen_connect("listener-info-m5-test", [{keepalive, 10}], Config),
    Connack = mqtt5_v4compat:gen_connack(success, Config),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register_m5, ?MODULE, hook_listener_info_m5, 7),
    {ok, Socket} = mqtt5_v4compat:do_client_connect(Connect, Connack, conn_opts(Config), Config),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register_m5, ?MODULE, hook_listener_info_m5, 7),
    ok = close(Socket, Config).

auth_on_register_listener_info_ws_test(Config) ->
    Connect = packet:gen_connect("listener-info-ws-test", [{keepalive, 10}]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
      auth_on_register, ?MODULE, hook_listener_info_ws, 6),
    {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
    ok = vmq_plugin_mgr:disable_module_plugin(
      auth_on_register, ?MODULE, hook_listener_info_ws, 6),
    ok = close(Socket, Config).

auth_on_register_listener_info_wss_test(Config) ->
    Connect = packet:gen_connect("listener-info-wss-test", [{keepalive, 10}]),
    ConnectNoSNI = packet:gen_connect("wss-no-sni-test", [{keepalive, 10}]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register, ?MODULE, hook_listener_info_wss, 6
    ),
    {ok, Socket} = packet:do_client_connect(
        Connect,
        Connack,
        add_socket_conn_opt({server_name_indication, "localhost"}, conn_opts(Config))
    ),
    ok = close(Socket, Config),
    {ok, SocketNoSNI} = packet:do_client_connect(
        ConnectNoSNI,
        Connack,
        add_socket_conn_opt({server_name_indication, disable}, conn_opts(Config))
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register, ?MODULE, hook_listener_info_wss, 6
    ),
    ok = close(SocketNoSNI, Config).

ws_protocols_list_test(Config) ->
    Connect = packet:gen_connect("ws_protocols_list_test", [{keepalive,10}]),
    Connack = packet:gen_connack(5),
    WSOpt  = {conn_opts, [{ws_protocols, ["foo", "mqtt", "bar"]}]},
    ConnOpts = [WSOpt | conn_opts(Config)],
    {ok, Socket} = packet:do_client_connect(Connect, Connack, ConnOpts),
    ok = close(Socket, Config).

ws_no_known_protocols_test(Config) ->
    Connect = packet:gen_connect("ws_no_known_protocols_test", [{keepalive,10}]),
    Connack = packet:gen_connack(5),
    WSOpt  = {conn_opts, [{ws_protocols, ["foo", "bar", "baz"]}]},
    ConnOpts = [WSOpt | conn_opts(Config)],
    {error, unknown_websocket_protocol} = packet:do_client_connect(Connect, Connack, ConnOpts),
    ok.

ws_oversized_connect_test(Config) ->
    %% A CONNECT with a Remaining Length over max_message_size, before any
    %% session exists.
    with_max_message_size(
      1024,
      fun() ->
              {port, Port} = lists:keyfind(port, 1, Config),
              {ok, Socket} = vmq_ws_transport:connect(
                               "127.0.0.1", Port, [binary, {active, false}, {packet, raw}], 5000),
              ok = vmq_ws_transport:send(Socket, <<16#10, 16#80, 16#10, 0, 4, "MQTT", 5>>),
              expect_ws_normal_close(Socket)
      end).

ws_oversized_publish_test(Config) ->
    %% A PUBLISH with a Remaining Length over max_message_size on an
    %% established session.
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    with_max_message_size(
      1024,
      fun() ->
              Connect = packet:gen_connect("ws-oversized-pub", [{keepalive, 10}]),
              Connack = packet:gen_connack(0),
              {ok, Socket} = packet:do_client_connect(Connect, Connack, conn_opts(Config)),
              ok = vmq_ws_transport:send(Socket, <<16#30, 16#80, 16#10, 0, 1, "a">>),
              expect_ws_normal_close(Socket)
      end).

with_max_message_size(Size, Fun) ->
    OldLimit = vmq_config:get_env(max_message_size),
    vmq_config:set_env(max_message_size, Size, false),
    try
        Fun()
    after
        vmq_config:set_env(max_message_size, OldLimit, false)
    end.

%% The broker closes the WebSocket with 1000 (Normal Closure), not with 1011
%% (Internal Error) from a crashed connection process.
expect_ws_normal_close(Socket) ->
    {ok, <<16#88, 2, 1000:16>>} = gen_tcp:recv(Socket, 4, 5000),
    ok = gen_tcp:close(Socket).

ws_proxy_protocol_v1_test(Config) ->
    ProxyInfo = 
        #{version => 1, command => proxy,
		transport_family => ipv4,
		transport_protocol => stream,
		src_address => {127, 0, 0, 1}, src_port => 80,
		dest_address => {127, 0, 0, 1}, dest_port => 81},
    Connect = packet:gen_connect("ws_proxy_protocol_test", [{keepalive,10}]),
    Connack = packet:gen_connack(5),
    WSOpt  = {conn_opts, [{ws_protocols, ["mqtt"]}]},
    ConnOpts = [WSOpt | conn_opts(Config)],
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{proxy_info, ProxyInfo}|ConnOpts]),
    ok = close(Socket, Config).

ws_proxy_protocol_v2_test(Config) ->
    ProxyInfo = 
        #{version => 2, command => proxy,
		transport_family => ipv4,
		transport_protocol => stream,
		src_address => {127, 0, 0, 1}, src_port => 80,
		dest_address => {127, 0, 0, 1}, dest_port => 81},
    Connect = packet:gen_connect("ws_proxy_protocol_test", [{keepalive,10}]),
    Connack = packet:gen_connack(5),
    WSOpt  = {conn_opts, [{ws_protocols, ["mqtt"]}]},
    ConnOpts = [WSOpt | conn_opts(Config)],
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{proxy_info, ProxyInfo}|ConnOpts]),
    ok = close(Socket, Config).

ws_proxy_protocol_localcommand_v1_test(Config) ->
    ProxyInfo = 
        #{version => 1, command => local,
		transport_family => ipv4,
		transport_protocol => stream,
		src_address => {127, 0, 0, 1}, src_port => 80,
		dest_address => {127, 0, 0, 1}, dest_port => 81},
    Connect = packet:gen_connect("ws_proxy_protocol_test", [{keepalive,10}]),
    Connack = packet:gen_connack(5),
    WSOpt  = {conn_opts, [{ws_protocols, ["mqtt"]}]},
    ConnOpts = [WSOpt | conn_opts(Config)],
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{proxy_info, ProxyInfo}|ConnOpts]),
    ok = close(Socket, Config).

ws_proxy_protocol_localcommand_v2_test(Config) ->
    ProxyInfo = 
        #{version => 2, command => local,
		transport_family => ipv4,
		transport_protocol => stream,
		src_address => {127, 0, 0, 1}, src_port => 80,
		dest_address => {127, 0, 0, 1}, dest_port => 81},
    Connect = packet:gen_connect("ws_proxy_protocol_test", [{keepalive,10}]),
    Connack = packet:gen_connack(5),
    WSOpt  = {conn_opts, [{ws_protocols, ["mqtt"]}]},
    ConnOpts = [WSOpt | conn_opts(Config)],
    {ok, Socket} = packet:do_client_connect(Connect, Connack, [{proxy_info, ProxyInfo}|ConnOpts]),
    ok = close(Socket, Config).

ws_xff_peer_test(Config) ->
       % ct:pal("Config ~p~n", [Config]),
        Connect = packet:gen_connect("ws_xff_peer_test", [{keepalive,10}]),
        Connack = packet:gen_connack(5),
        WSOpt  = {conn_opts, [{ws_protocols, ["mqtt"]}, {xff_username, "xff_user"}]},
        ConnOpts = [WSOpt | conn_opts(Config)],
        {ok, Socket} = packet:do_client_connect(Connect, Connack, ConnOpts),
        ok = close(Socket, Config).

ws_xff_peer_reject_no_user_test(Config) ->
        Connect = packet:gen_connect("ws_xff_peer_test", [{keepalive,10}]),
        Connack = packet:gen_connack(5),
        WSOpt  = {conn_opts, [{ws_protocols, ["mqtt"]}]},
        ConnOpts = [WSOpt | conn_opts(Config)],
        {error, closed} = packet:do_client_connect(Connect, Connack, ConnOpts).

ws_xff_cn_as_username_test(Config) ->
    Connect = packet:gen_connect("ws_xff_cn", [
        {keepalive, 10},
        {username, <<"mqtt_user">>},
        {password, <<"password">>}
    ]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register, ?MODULE, hook_xff_cn_as_username, 5
    ),
    WSOpt = {conn_opts, [{ws_protocols, ["mqtt"]}, {xff_username, "xff_user"}]},
    ConnOpts = [WSOpt | conn_opts(Config)],
    {ok, Socket} = packet:do_client_connect(Connect, Connack, ConnOpts),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register, ?MODULE, hook_xff_cn_as_username, 5
    ),
    ok = close(Socket, Config).

ws_xff_cn_missing_rejected_test(Config) ->
    Connect = packet:gen_connect("ws_xff_missing", [{keepalive, 10}]),
    Connack = packet:gen_connack(0),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register, ?MODULE, hook_empty_client_id_proto_4, 5
    ),
    WSOpt = {conn_opts, [{ws_protocols, ["mqtt"]}]},
    ConnOpts = [WSOpt | conn_opts(Config)],
    {error, closed} = packet:do_client_connect(Connect, Connack, ConnOpts),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register, ?MODULE, hook_empty_client_id_proto_4, 5
    ).

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Hooks
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
hook_empty_client_id_proto_4(_, _RandomId, _, _, _) -> ok.
hook_xff_cn_as_username(_, {_, <<"ws_xff_cn">>}, <<"xff_user">>, _, _) -> ok.
hook_uname_no_password_denied(_, {"", <<"connect-uname-test-">>}, <<"user">>, undefined, _) -> {error, invalid_credentials}.
hook_uname_password_denied(_, {"", <<"connect-uname-pwd-test">>}, <<"user">>, Password, _) -> 
    case credentials_obfuscation:decrypt(Password) of
        <<"password9">> -> {error, invalid_credentials};
                     _   -> next
    end.
hook_uname_password_success(_, {"", <<"connect-uname-pwd-test">>}, <<"user">>, Password, _) ->
case credentials_obfuscation:decrypt(Password) of
    <<"password9">> -> ok;
                 _   -> next
end.
hook_change_subscriber_id(_, {"", <<"change-sub-id-test">>}, _, _, _) ->
    {ok, [{subscriber_id, {"newmp", <<"changed-client-id">>}}]}.
hook_on_register_changed_subscriber_id(_, {"newmp", <<"changed-client-id">>}, _) ->
    ok.

hook_change_username(_, _, <<"old_username">>, _, _) ->
    {ok, [{username, <<"new_username">>}]}.
hook_on_register_changed_username(_, _, <<"new_username">>) ->
    ok.

hook_listener_info(
    _,
    {"", <<"listener-info-test">>},
    _,
    _,
    _,
    #{
        listener_addr := {127, 0, 0, 1},
        listener_port := 1886,
        listener_type := mqtt
    }
) ->
    ok.

hook_listener_info_m5(
    _,
    {"", <<"listener-info-m5-test">>},
    _,
    _,
    _,
    _,
    #{
        listener_addr := {127, 0, 0, 1},
        listener_port := 1885,
        listener_type := mqtt
    }
) ->
    ok.

hook_listener_info_ws(
    _, {"", <<"listener-info-ws-test">>}, _, _, _,
    #{listener_addr := {127, 0, 0, 1}, listener_port := 1884, listener_type := mqttws}
) ->
    ok.

hook_listener_info_wss(
    _, {"", <<"listener-info-wss-test">>}, _, _, _,
    #{
        listener_addr := {127, 0, 0, 1},
        listener_port := 1895,
        listener_type := mqttwss,
        tls_sni := <<"localhost">>
    }
) ->
    ok;
hook_listener_info_wss(
    _, {"", <<"wss-no-sni-test">>}, _, _, _,
    #{
        listener_addr := {127, 0, 0, 1},
        listener_port := 1895,
        listener_type := mqttwss,
        tls_sni := undefined
    }
) ->
    ok.

hook_listener_info_default_off(_, {"", <<"listener-off">>}, _, _, _) ->
    ok.

hook_listener_info_default_off_extended(
    _, {"", <<"listener-off">>}, _, _, _, _
) ->
    {error, forward_connection_opts_should_be_off};
hook_listener_info_default_off_extended(_, _, _, _, _, _) ->
    next.

hook_change_username_m5(_, _, <<"old_username">>, _, _, _) ->
    {ok, #{username => <<"new_username">>}}.

hook_on_register_changed_username_m5(_,_, <<"new_username">>, _) ->
    ok.

hook_on_register_uname_anon_username_m5(_,_,<<"user">>, _) ->
    ok.

hook_auth_on_subscribe(_, _, _) ->
    case whereis(vmq_connect_pipelined_test) of
        undefined -> ok;
        Pid -> Pid ! subscription_processed
    end,
    ok.

%% Helpers
connect(Opts) ->
    Host = proplists:get_value(hostname, Opts, "localhost"),
    Port = proplists:get_value(port, Opts, 1888),
    Transport = proplists:get_value(transport, Opts, gen_tcp),
    SocketOpts = [binary,
                  {reuseaddr, true},
                  {active, false},
                  {packet, raw}
                  | proplists:get_value(conn_opts, Opts, [])],
    Transport:connect(Host, Port, SocketOpts, 60000).

stop_listener(Config) ->
    Port = proplists:get_value(port, Config),
    Address = proplists:get_value(address, Config),
    vmq_server_cmd:listener_stop(Port, Address, false).


close(Socket, Config) ->
    (transport(Config)):close(Socket).

add_socket_conn_opt(SocketOpt, ConnOpts) ->
    {value, {conn_opts, SocketOpts}, ConnOpts1} = lists:keytake(conn_opts, 1, ConnOpts),
    [{conn_opts, [SocketOpt | SocketOpts]} | ConnOpts1].

transport(Config) ->
    case lists:keyfind(type, 1, Config) of
        {type, tcp} ->
            gen_tcp;
        {type, ssl} ->
            ssl;
        {type, ws} ->
            gen_tcp;
        {type, wss} ->
            vmq_ws_transport;
        {type, wsx} ->
            gen_tcp
    end.

conn_opts(Config) ->
    {port, Port} = lists:keyfind(port, 1, Config),
    {address, Address} = lists:keyfind(address, 1, Config),
    {type, Type} = lists:keyfind(type, 1, Config),
    TransportOpts =
        case Type of
            tcp ->
                [{transport, gen_tcp}, {conn_opts, []}];
            ssl ->
                [{transport, ssl},
                 {conn_opts,
                  [
                   {cacerts, load_cacerts()}
                  ]}];
            ws ->
                [{transport, vmq_ws_transport}, {conn_opts, []}];
            wss ->
                [{transport, vmq_ws_transport},
                 {conn_opts,
                  [
                   {ssl, true},
                   {verify, verify_none},
                   {cacerts, load_cacerts()}
                  ]}];
            wsx ->
                [{transport, vmq_ws_transport}, {conn_opts, []}]
        end,
    [{port, Port},{hostname, Address},
     lists:keyfind(propver, 1, Config)|TransportOpts].

load_cacerts() ->
    IntermediateCA = ssl_path("test-signing-ca.crt"),
    RootCA = ssl_path("test-root-ca.crt"),
    load_cert(RootCA) ++ load_cert(IntermediateCA).

load_cert(Cert) ->
    {ok, Bin} = file:read_file(Cert),
    case filename:extension(Cert) of
        ".der" ->
            %% no decoding necessary
            [Bin];
        _ ->
            %% assume PEM otherwise
            Contents = public_key:pem_decode(Bin),
            [DER || {Type, DER, Cipher} <-
                    Contents, Type == 'Certificate',
                    Cipher == 'not_encrypted']
    end.

start_listener(Config) ->
    {port, Port} = lists:keyfind(port, 1, Config),
    {address, Address} = lists:keyfind(address, 1, Config),
    {type, Type} = lists:keyfind(type, 1, Config),
    ProtVers = {allowed_protocol_versions, "3,4,5"},

    Opts1 =
        case Type of
            ssl ->
                [{ssl, true},
                 {nr_of_acceptors, 5},
                 {cafile, ssl_path("all-ca.crt")},
                 {certfile, ssl_path("server.crt")},
                 {keyfile, ssl_path("server.key")},
                 {tls_version, "tlsv1.2"}];
            tcp ->
                [];
            ws ->
                [{websocket,true}];
            wsx -> [{websocket, true},
                    {proxy_protocol_use_cn_as_username, true},
                    {proxy_xff_support, "true"},
                    {proxy_xff_trusted_intermediate, "127.0.0.1"},
                    {proxy_xff_use_cn_as_username, "true"},
                    {proxy_xff_cn_header, "x-ssl-client-cn"}];
            wss -> [{ssl, true},
                  {nr_of_acceptors, 5},
                  {cafile, ssl_path("all-ca.crt")},
                 {certfile, ssl_path("server.crt")},
                 {keyfile, ssl_path("server.key")},
                 {tls_version, "tlsv1.2"},
                  {websocket, true}]
        end,
    AllowAnonymousOverride = proplists:get_value(allow_anonymous_override, Config, false),
    ForwardConnectionOpts = proplists:get_value(forward_connection_opts, Config, false),
    {ok, _} = vmq_server_cmd:listener_start(
        Port,
        Address,
        [{allow_anonymous_override, AllowAnonymousOverride},
         {forward_connection_opts, ForwardConnectionOpts}, ProtVers | Opts1]
    ),
    [{address, Address},{port, Port},{opts, Opts1}|Config].

ssl_path(File) ->
    Path = filename:dirname(
             proplists:get_value(source, ?MODULE:module_info(compile))),
    filename:join([Path, "ssl", File]).
