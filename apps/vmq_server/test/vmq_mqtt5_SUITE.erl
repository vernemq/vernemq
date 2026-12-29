-module(vmq_mqtt5_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("vmq_commons/include/vmq_types.hrl").
-include_lib("vernemq_dev/include/vernemq_dev.hrl").

init_per_suite(Config) ->
    vmq_test_utils:setup(),
    vmq_server_cmd:listener_start(1888, [{allowed_protocol_versions, "3,4,5"}]),
    cover:start(),
    Config.

end_per_suite(_Config) ->
    vmq_test_utils:teardown(),
    ok.

init_per_testcase(_TestCase, Config) ->
    vmq_server_cmd:set_config(allow_anonymous, false),
    vmq_server_cmd:set_config(max_client_id_size, 50),
    vmq_config:configure_node(),
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok.

all() ->
    [
        {group, mqtt}
    ].

groups() ->
    ConnectTests =
        [
            anon_success,
            empty_client_id,
            invalid_id,
            session_take_over,
            session_migration,
            uname_no_password_success,
            password_no_uname_success,
            uname_password_denied,
            uname_password_success,
            change_subscriber_id,
            auth_data_no_method,
            enhanced_authentication,
            enhanced_auth_plugin_pinning,
            enhanced_auth_pinned_plugin_disappears,
            enhanced_auth_identity,
            enhanced_auth_without_data,
            enhanced_auth_no_other_packets,
            enhanced_auth_invalid_reason_code,
            enhanced_auth_invalid_plugin_result,
            enhanced_auth_error_reason_codes,
            enhanced_auth_method_not_supported,
            enhanced_auth_server_rejects,
            enhanced_auth_new_auth_method_fails,
            reauthenticate,
            reauthenticate_rejects_registration,
            reauthenticate_server_rejects,
            reauthenticate_error_reason_codes,
            unsubscribe_hook,
            subscribe_invalid_wildcard,
            publish_invalid_response_topic
        ],
    [
        {mqtt, [shuffle], ConnectTests}
    ].

anon_success(_Config) ->
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    Connect = packetv5:gen_connect("connect-success-test", [{keepalive, 10}]),
    {ok, Socket, Connack, <<>>} = packetv5:do_client_connect(Connect, []),
    #mqtt5_connack{
        session_present = 0,
        reason_code = ?M5_CONNACK_ACCEPT,
        properties = #{}
    } =
        Connack,
    ok = gen_tcp:close(Socket).

empty_client_id(_Config) ->
    %% A Server MAY allow a Client to supply a ClientID that has a
    %% length of zero bytes, however if it does so the Server MUST
    %% treat this as a special case and assign a unique ClientID to
    %% that Client [MQTT-3.1.3-6]. It MUST then process the CONNECT
    %% packet as if the Client had provided that unique ClientID, and
    %% MUST return the Assigned Client Identifier in the CONNACK
    %% packet [MQTT-3.1.3-7].
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    CSTrue = packetv5:gen_connect(empty, [{keepalive, 10}, {clean_start, true}]),
    {ok, Socket0, Connack0, <<>>} = packetv5:do_client_connect(CSTrue, []),
    #mqtt5_connack{
        session_present = 0,
        reason_code = ?M5_CONNACK_ACCEPT,
        properties = #{p_assigned_client_id := _}
    } =
        Connack0,
    ok = gen_tcp:close(Socket0),

    CSFalse = packetv5:gen_connect(empty, [{keepalive, 10}, {clean_start, false}]),
    {ok, Socket1, Connack1, <<>>} = packetv5:do_client_connect(CSFalse, []),
    #mqtt5_connack{
        session_present = 0,
        reason_code = ?M5_CONNACK_ACCEPT,
        properties = #{p_assigned_client_id := _}
    } =
        Connack1,
    ok = gen_tcp:close(Socket1).

invalid_id(_Config) ->
    %% If the Server rejects the ClientID it MAY respond to the
    %% CONNECT packet with a CONNACK using Reason Code 0x85 (Client
    %% Identifier not valid) as described in section 4.13 Handling
    %% errors, and then itMUST close the Network Connection
    %% [MQTT-3.1.3-8].
    Id = <<"this client id is longer than the set limit of 23 bytes and thus invalid">>,
    Connect = packetv5:gen_connect(Id, [{keepalive, 10}]),
    Connack = packetv5:gen_connack(0, ?M5_CLIENT_IDENTIFIER_NOT_VALID),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    ok = gen_tcp:close(Socket).

session_take_over(_Config) ->
    %% If the ClientID represents a Client already connected to the
    %% Server, the Server send a DISCONNECT packet to the existing
    %% Client with Reason Code of 0x8E (Session taken over) as
    %% described in section 4.13 and MUST close the Network Connection
    %% of the existing Client [MQTT-3.1.4-3].
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_server_cmd:set_config(max_client_id_size, 50),
    vmq_config:configure_node(),
    Connect = packetv5:gen_connect("connect-session-takeover", [{keepalive, 10}]),
    Connack = packetv5:gen_connack(),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    {ok, NewSocket} = packetv5:do_client_connect(Connect, Connack, []),
    Disconnect = packetv5:gen_disconnect(?M5_SESSION_TAKEN_OVER, #{}),
    ok = packetv5:expect_frame(Socket, Disconnect),
    ok = gen_tcp:close(Socket),
    ok = gen_tcp:close(NewSocket).

session_migration(_Config) ->
    %% Migrating an online queue disconnects its session with the internal
    %% disconnect_migration reason. That isn't an MQTT reason code, so the
    %% session must send Session taken over and close without crashing.
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    Connack = packetv5:gen_connack(),
    {ok, Socket} = packetv5:do_client_connect(
        packetv5:gen_connect("migrate-session-from", [{keepalive, 10}]), Connack, []
    ),
    {ok, OtherSocket} = packetv5:do_client_connect(
        packetv5:gen_connect("migrate-session-to", [{keepalive, 10}]), Connack, []
    ),
    QPid = vmq_queue_sup_sup:get_queue_pid({"", <<"migrate-session-from">>}),
    OtherQPid = vmq_queue_sup_sup:get_queue_pid({"", <<"migrate-session-to">>}),
    [SessionPid] = vmq_queue:get_sessions(QPid),
    MRef = monitor(process, SessionPid),
    ok = vmq_queue:migrate(QPid, OtherQPid),
    ok = packetv5:expect_frame(Socket, packetv5:gen_disconnect(?M5_SESSION_TAKEN_OVER, #{})),
    receive
        {'DOWN', MRef, process, SessionPid, Reason} ->
            normal = Reason
    after 5000 ->
        ct:fail(session_not_stopped)
    end,
    {error, closed} = gen_tcp:recv(Socket, 0, 5000),
    ok = gen_tcp:close(OtherSocket).

uname_no_password_success(_Config) ->
    %% Connect = packet:gen_connect("connect-uname-test-", [{keepalive,10}, {username, "user"}]),
    %% Connack = packet:gen_connack(4),
    %% ok = vmq_plugin_mgr:enable_module_plugin(
    %%   auth_on_register, ?MODULE, hook_uname_no_password_denied, 5),
    %% {ok, Socket} = packet:do_client_connect(Connect, Connack, []),
    %% ok = vmq_plugin_mgr:disable_module_plugin(
    %%   auth_on_register, ?MODULE, hook_uname_no_password_denied, 5),
    %% ok = gen_tcp:close(Socket).
    {skip, not_implemented}.

password_no_uname_success(_Config) ->
    {skip, not_implemented}.

uname_password_denied(_Config) ->
    {skip, not_implemented}.

uname_password_success(_Config) ->
    {skip, not_implemented}.

change_subscriber_id(_Config) ->
    %% TODO: should we be allowed to do this? If we should, should we
    %% then respond with the assigned_client_id property?
    {skip, not_implemented}.

auth_data_no_method(_Config) ->
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    Connect = packetv5:gen_connect(<<"Client12">>, [
        {keepalive, 10},
        {properties, #{p_authentication_data => <<"ThisIsNotValid">>}}
    ]),
    Connack = packetv5:gen_connack(),

    {error, closed} = packetv5:do_client_connect(Connect, Connack, []).

-define(AUTH_METHOD, <<"AuthMethod">>).

enhanced_authentication(_Config) ->
    %% If the Server requires additional information to complete the
    %% authentication, it can send an AUTH packet to the Client. This
    %% packet MUST contain a Reason Code of 0x18 (Continue
    %% authentication) [MQTT-4.12.0- 2].

    %% The Client responds to an AUTH packet from the Server by
    %% sending a further AUTH packet. This packet MUST contain a
    %% Reason Code of 0x18 (Continue authentication) [MQTT-4.12.0-3].

    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),

    ClientId = "client-enhanced-auth",
    Connect = packetv5:gen_connect(ClientId, [
        {keepalive, 10},
        {properties, auth_props(?AUTH_METHOD, <<"Client1">>)}
    ]),
    AuthIn1 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Server1">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn1, []),
    AuthOut1 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Client2">>)
    ),
    ok = gen_tcp:send(Socket, AuthOut1),
    AuthIn2 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Server2">>)
    ),
    ok = packetv5:expect_frame(Socket, AuthIn2),
    AuthOut2 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Client3">>)
    ),
    ok = gen_tcp:send(Socket, AuthOut2),
    Connack = packetv5:gen_connack(0, ?M5_SUCCESS, auth_props(?AUTH_METHOD, <<"ServerFinal">>)),
    ok = packetv5:expect_frame(Socket, Connack),
    ok = gen_tcp:close(Socket),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ).

enhanced_auth_plugin_pinning(_Config) ->
    ets:new(enhanced_auth_pin_test, [named_table, public]),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_pin_candidate_hook, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_pin_owner_hook, 1
    ),

    Connect = packetv5:gen_connect(
        "client-enhanced-auth-pinning",
        [{properties, auth_props(?AUTH_METHOD, <<"PinStart">>)}]
    ),
    AuthIn = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        auth_props(?AUTH_METHOD, <<"PinChallenge">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn, []),
    AuthOut = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        auth_props(?AUTH_METHOD, <<"PinResponse">>)
    ),
    ok = gen_tcp:send(Socket, AuthOut),
    Connack = packetv5:gen_connack(
        0, ?M5_SUCCESS, auth_props(?AUTH_METHOD, <<"PinSuccess">>)
    ),
    ok = packetv5:expect_frame(Socket, Connack),
    [{calls, 1}] = ets:lookup(enhanced_auth_pin_test, calls),
    ok = gen_tcp:close(Socket),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_pin_owner_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_pin_candidate_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ets:delete(enhanced_auth_pin_test).

enhanced_auth_pinned_plugin_disappears(_Config) ->
    ets:new(enhanced_auth_pin_test, [named_table, public]),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_pin_candidate_hook, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_pin_owner_hook, 1
    ),

    Connect = packetv5:gen_connect(
        "client-enhanced-auth-owner-disappears",
        [{properties, auth_props(?AUTH_METHOD, <<"PinStart">>)}]
    ),
    AuthIn = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        auth_props(?AUTH_METHOD, <<"PinChallenge">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn, []),
    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_pin_owner_hook, 1
    ),
    AuthOut = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        auth_props(?AUTH_METHOD, <<"PinResponse">>)
    ),
    ok = gen_tcp:send(Socket, AuthOut),
    FailureConnack = packetv5:gen_connack(0, ?M5_IMPL_SPECIFIC_ERROR, #{}),
    ok = packetv5:expect_frame(Socket, FailureConnack),
    {error, closed} = gen_tcp:recv(Socket, 0, 100),
    [{calls, 1}] = ets:lookup(enhanced_auth_pin_test, calls),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_pin_candidate_hook, 1
    ),
    ets:delete(enhanced_auth_pin_test).

enhanced_auth_identity(_Config) ->
    ets:new(enhanced_auth_identity_test, [named_table, public]),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_must_not_run_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_identity_hook, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_register_m5, ?MODULE, on_register_identity_hook, 4
    ),

    ClientId = <<"client-enhanced-auth-identity">>,
    Connect = packetv5:gen_connect(
        ClientId,
        [
            {username, <<"connect-user">>},
            {properties, auth_props(?AUTH_METHOD, <<"Client1">>)}
        ]
    ),
    Connack = packetv5:gen_connack(
        0,
        ?M5_SUCCESS,
        maps:merge(
            auth_props(?AUTH_METHOD, <<"IdentityOK">>),
            #{?P_SESSION_EXPIRY_INTERVAL => 60}
        )
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    [{registered, {"enhanced-mountpoint", <<"enhanced-client-id">>}, <<"authenticated-user">>}] =
        ets:lookup(enhanced_auth_identity_test, registered),
    [] = ets:lookup(enhanced_auth_identity_test, legacy_auth_calls),
    ok = gen_tcp:close(Socket),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_register_m5, ?MODULE, on_register_identity_hook, 4
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_identity_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_must_not_run_hook, 6
    ),
    ets:delete(enhanced_auth_identity_test).

enhanced_auth_without_data(_Config) ->
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_optional_data_hook, 1
    ),

    ClientId = <<"client-enhanced-auth-no-data">>,
    Connect = packetv5:gen_connect(
        ClientId,
        [{properties, auth_props(?AUTH_METHOD, <<"Client1">>)}]
    ),
    AuthIn = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        auth_props(?AUTH_METHOD, <<"Server1">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn, []),
    AuthOut = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        #{?P_AUTHENTICATION_METHOD => ?AUTH_METHOD}
    ),
    ok = gen_tcp:send(Socket, AuthOut),
    Connack = packetv5:gen_connack(
        0,
        ?M5_SUCCESS,
        auth_props(?AUTH_METHOD, <<"ServerFinal">>)
    ),
    ok = packetv5:expect_frame(Socket, Connack),
    ok = gen_tcp:close(Socket),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_optional_data_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ).

enhanced_auth_no_other_packets(_Config) ->
    %% If a Client sets an Authentication Method in the CONNECT, the
    %% Client MUST NOT send any packets other than AUTH or DISCONNECT
    %% packets until it has received a CONNACK packet [MQTT-3.1.2-30].

    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),

    ClientId = "client-enh-auth-wrong-packet",
    Connect = packetv5:gen_connect(ClientId, [
        {keepalive, 10},
        {properties, auth_props(?AUTH_METHOD, <<"Client1">>)}
    ]),
    AuthIn1 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Server1">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn1, []),
    Ping = packetv5:gen_pingreq(),
    ok = gen_tcp:send(Socket, Ping),
    %% A DISCONNECT cannot be sent before CONNACK. Report the protocol error
    %% in a failure CONNACK and then close the connection.
    Connack = packetv5:gen_connack(0, ?M5_PROTOCOL_ERROR, #{}),
    ok = packetv5:expect_frame(Socket, Connack),
    {error, closed} = gen_tcp:recv(Socket, 0, 1000),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ).

enhanced_auth_invalid_reason_code(_Config) ->
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),

    Connect = packetv5:gen_connect(
        "client-enh-auth-invalid-reason",
        [{properties, auth_props(?AUTH_METHOD, <<"Client1">>)}]
    ),
    AuthIn = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        auth_props(?AUTH_METHOD, <<"Server1">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn, []),
    %% During initial authentication the client must use Continue
    %% Authentication, not Success.
    InvalidAuth = packetv5:gen_auth(
        ?M5_SUCCESS,
        auth_props(?AUTH_METHOD, <<"Client2">>)
    ),
    ok = gen_tcp:send(Socket, InvalidAuth),
    Connack = packetv5:gen_connack(0, ?M5_PROTOCOL_ERROR, #{}),
    ok = packetv5:expect_frame(Socket, Connack),
    {error, closed} = gen_tcp:recv(Socket, 0, 100),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ).

enhanced_auth_invalid_plugin_result(_Config) ->
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_invalid_result_hook, 1
    ),

    BadDataConnect = packetv5:gen_connect(
        "client-enh-auth-invalid-plugin-data",
        [{properties, auth_props(?AUTH_METHOD, <<"BadData">>)}]
    ),
    FailureConnack = packetv5:gen_connack(0, ?M5_IMPL_SPECIFIC_ERROR, #{}),
    {ok, BadDataSocket} = packetv5:do_client_connect(
        BadDataConnect, FailureConnack, []
    ),
    {error, closed} = gen_tcp:recv(BadDataSocket, 0, 100),

    BadErrorConnect = packetv5:gen_connect(
        "client-enh-auth-invalid-plugin-error",
        [{properties, auth_props(?AUTH_METHOD, <<"BadError">>)}]
    ),
    {ok, BadErrorSocket} = packetv5:do_client_connect(
        BadErrorConnect, FailureConnack, []
    ),
    {error, closed} = gen_tcp:recv(BadErrorSocket, 0, 100),

    BadMappedErrorConnect = packetv5:gen_connect(
        "client-enh-auth-invalid-mapped-error",
        [{properties, auth_props(?AUTH_METHOD, <<"BadMappedError">>)}]
    ),
    {ok, BadMappedErrorSocket} = packetv5:do_client_connect(
        BadMappedErrorConnect, FailureConnack, []
    ),
    {error, closed} = gen_tcp:recv(BadMappedErrorSocket, 0, 100),

    BadContinueRegistrationConnect = packetv5:gen_connect(
        "client-enh-auth-registration-on-continue",
        [
            {properties,
                auth_props(
                    ?AUTH_METHOD,
                    <<"BadContinueRegistration">>
                )}
        ]
    ),
    {ok, BadContinueRegistrationSocket} = packetv5:do_client_connect(
        BadContinueRegistrationConnect,
        FailureConnack,
        []
    ),
    {error, closed} = gen_tcp:recv(BadContinueRegistrationSocket, 0, 100),

    BadSuccessStateConnect = packetv5:gen_connect(
        "client-enh-auth-state-on-success",
        [{properties, auth_props(?AUTH_METHOD, <<"BadSuccessState">>)}]
    ),
    {ok, BadSuccessStateSocket} = packetv5:do_client_connect(
        BadSuccessStateConnect, FailureConnack, []
    ),
    {error, closed} = gen_tcp:recv(BadSuccessStateSocket, 0, 100),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_invalid_result_hook, 1
    ).

enhanced_auth_error_reason_codes(_Config) ->
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_error_reason_code_hook, 1
    ),
    try
        assert_auth_error_packets(initial_authentication, [
            {?M5_BAD_USERNAME_OR_PASSWORD, ?M5_BAD_USERNAME_OR_PASSWORD},
            {?M5_NOT_AUTHORIZED, ?M5_NOT_AUTHORIZED},
            {?M5_SESSION_TAKEN_OVER, ?M5_IMPL_SPECIFIC_ERROR},
            {?M5_PACKET_ID_IN_USE, ?M5_IMPL_SPECIFIC_ERROR}
        ])
    after
        vmq_plugin_mgr:disable_module_plugin(
            on_auth_m5, ?MODULE, on_auth_error_reason_code_hook, 1
        )
    end.

enhanced_auth_method_not_supported(_Config) ->
    %% If the Server does not support the Authentication Method
    %% supplied by the Client, it MAY send a CONNACK with a Reason
    %% Code of 0x8C (Bad authentication method) or 0x87 (Not
    %% Authorized) as described in section 4.13 and MUST close the
    %% Network Connection [MQTT-4.12.0-1].

    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_bad_method_hook, 1
    ),

    ClientId = "client-enh-auth-bad-auth",
    Connect = packetv5:gen_connect(ClientId, [
        {keepalive, 10},
        {properties, auth_props(?AUTH_METHOD, <<"Client1">>)}
    ]),
    Connack = packetv5:gen_connack(0, ?M5_BAD_AUTHENTICATION_METHOD, #{}),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    {error, closed} = gen_tcp:recv(Socket, 0, 100),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_bad_method_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ).

enhanced_auth_server_rejects(_Config) ->
    %% The Server can reject the authentication at any point in this
    %% process. It MAY send a CONNACK with a Reason Code of 0x80 or
    %% above as described in section 4.13, and MUST close the Network
    %% Connection [MQTT-4.12.0-4].
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_reject_hook, 1
    ),

    Connect = packetv5:gen_connect(
        "client-enh-auth-rejected",
        [{properties, auth_props(?AUTH_METHOD, <<"Reject">>)}]
    ),
    Connack = packetv5:gen_connack(
        0,
        ?M5_NOT_AUTHORIZED,
        #{?P_REASON_STRING => <<"rejected">>}
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    {error, closed} = gen_tcp:recv(Socket, 0, 100),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_reject_hook, 1
    ).

enhanced_auth_new_auth_method_fails(_Config) ->
    %% If the initial CONNECT packet included an Authentication Method
    %% property then all AUTH packets, and any successful CONNACK
    %% packet MUST include an Authentication Method Property with the
    %% same value as in the CONNECT packet [MQTT-4.12.0-5].

    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),

    ClientId = "client-enhanced-auth-wrong-method",
    Connect = packetv5:gen_connect(ClientId, [
        {keepalive, 10},
        {properties, auth_props(?AUTH_METHOD, <<"Client1">>)}
    ]),
    AuthIn1 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Server1">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn1, []),
    AuthOut1 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(<<"WRONG AUTH METHOD">>, <<"Client2">>)
    ),
    ok = gen_tcp:send(Socket, AuthOut1),
    %% A DISCONNECT cannot be sent before CONNACK. Report the protocol error
    %% in a failure CONNACK and then close the connection.
    Connack = packetv5:gen_connack(0, ?M5_PROTOCOL_ERROR, #{}),
    ok = packetv5:expect_frame(Socket, Connack),
    {error, closed} = gen_tcp:recv(Socket, 0, 100),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ).

reauthenticate(_Config) ->
    %% If the Client supplied an Authentication Method in the CONNECT
    %% packet it can initiate a re-authentication at any time after
    %% receiving a CONNACK. It does this by sending an AUTH packet
    %% with a Reason Code of 0x19 (Re-authentication). The Client MUST
    %% set the Authentication Method to the same value as the
    %% Authentication Method originally used to authenticate the
    %% Network Connection [MQTT-4.12.1-1]

    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_reauth_m5, ?MODULE, on_reauth_hook, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_publish_m5, ?MODULE, auth_on_publish_after_reauth, 7
    ),

    ClientId = "client-enhanced-re-auth",
    Connect = packetv5:gen_connect(ClientId, [
        {keepalive, 10},
        {properties, auth_props(?AUTH_METHOD, <<"Client1">>)}
    ]),
    AuthIn1 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Server1">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn1, []),
    AuthOut1 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Client2">>)
    ),
    ok = gen_tcp:send(Socket, AuthOut1),
    AuthIn2 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Server2">>)
    ),
    ok = packetv5:expect_frame(Socket, AuthIn2),
    AuthOut2 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"Client3">>)
    ),
    ok = gen_tcp:send(Socket, AuthOut2),
    Connack = packetv5:gen_connack(0, ?M5_SUCCESS, auth_props(?AUTH_METHOD, <<"ServerFinal">>)),
    ok = packetv5:expect_frame(Socket, Connack),

    %% Now, let's try to reauthenticate.
    ReAuthOut1 = packetv5:gen_auth(?M5_REAUTHENTICATE, auth_props(?AUTH_METHOD, <<"Reauth">>)),
    ok = gen_tcp:send(Socket, ReAuthOut1),
    ReAuthIn1 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        auth_props(?AUTH_METHOD, <<"ReauthChallenge">>)
    ),
    ok = packetv5:expect_frame(Socket, ReAuthIn1),
    ReAuthOut2 = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION,
        auth_props(?AUTH_METHOD, <<"ReauthResponse">>)
    ),
    ok = gen_tcp:send(Socket, ReAuthOut2),
    ReAuthIn2 = packetv5:gen_auth(?M5_SUCCESS, auth_props(?AUTH_METHOD, <<"ReauthOK">>)),
    ok = packetv5:expect_frame(Socket, ReAuthIn2),

    %% trigger publish hook to check the new username
    Publish = packetv5:gen_publish("some/topic", 1, <<"some payload">>, [{mid, 1}]),
    ok = gen_tcp:send(Socket, Publish),
    Puback = packetv5:gen_puback(1),
    ok = packetv5:expect_frame(Socket, Puback),
    ok = gen_tcp:close(Socket),

    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_publish_m5, ?MODULE, auth_on_publish_after_reauth, 7
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        on_reauth_m5, ?MODULE, on_reauth_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ).

reauthenticate_server_rejects(_Config) ->
    %% If the re-authentication fails, the Client or Server SHOULD
    %% send DISCONNECT with an appropriate Reason Code as described in
    %% section 4.13, and MUST close the Network Connection
    %% [MQTT-4.12.1-2].
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_reauth_reject_hook, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_reauth_m5, ?MODULE, on_reauth_reject_hook, 1
    ),

    Connect = packetv5:gen_connect(
        "client-enhanced-reauth-rejected",
        [{properties, auth_props(?AUTH_METHOD, <<"Client1">>)}]
    ),
    Connack = packetv5:gen_connack(
        0,
        ?M5_SUCCESS,
        auth_props(?AUTH_METHOD, <<"ServerFinal">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    ReAuth = packetv5:gen_auth(
        ?M5_REAUTHENTICATE,
        auth_props(?AUTH_METHOD, <<"RejectReauth">>)
    ),
    ok = gen_tcp:send(Socket, ReAuth),
    Disconnect = packetv5:gen_disconnect(
        ?M5_NOT_AUTHORIZED,
        #{?P_REASON_STRING => <<"reauth rejected">>}
    ),
    ok = packetv5:expect_frame(Socket, Disconnect),
    {error, closed} = gen_tcp:recv(Socket, 0, 100),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_reauth_m5, ?MODULE, on_reauth_reject_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_reauth_reject_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ).

reauthenticate_error_reason_codes(_Config) ->
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_reauth_invalid_hook, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_reauth_m5, ?MODULE, on_auth_error_reason_code_hook, 1
    ),
    try
        assert_auth_error_packets(reauthentication, [
            {?M5_SESSION_TAKEN_OVER, ?M5_SESSION_TAKEN_OVER},
            {?M5_NOT_AUTHORIZED, ?M5_NOT_AUTHORIZED},
            {?M5_BAD_USERNAME_OR_PASSWORD, ?M5_IMPL_SPECIFIC_ERROR},
            {?M5_BAD_AUTHENTICATION_METHOD, ?M5_IMPL_SPECIFIC_ERROR},
            {?M5_PACKET_ID_IN_USE, ?M5_IMPL_SPECIFIC_ERROR}
        ])
    after
        vmq_plugin_mgr:disable_module_plugin(
            on_reauth_m5, ?MODULE, on_auth_error_reason_code_hook, 1
        ),
        vmq_plugin_mgr:disable_module_plugin(
            on_auth_m5, ?MODULE, on_auth_reauth_invalid_hook, 1
        )
    end.

reauthenticate_rejects_registration(_Config) ->
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_reauth_invalid_hook, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        on_reauth_m5, ?MODULE, on_reauth_invalid_result_hook, 1
    ),

    Connect = packetv5:gen_connect(
        "client-enhanced-reauth-registration",
        [{properties, auth_props(?AUTH_METHOD, <<"InitialOK">>)}]
    ),
    Connack = packetv5:gen_connack(
        0, ?M5_SUCCESS, auth_props(?AUTH_METHOD, <<"InitialOK">>)
    ),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    ReAuth = packetv5:gen_auth(
        ?M5_REAUTHENTICATE, auth_props(?AUTH_METHOD, <<"BadRegistration">>)
    ),
    ok = gen_tcp:send(Socket, ReAuth),
    Disconnect = packetv5:gen_disconnect(?M5_IMPL_SPECIFIC_ERROR, #{}),
    ok = packetv5:expect_frame(Socket, Disconnect),
    {error, closed} = gen_tcp:recv(Socket, 0, 100),

    ok = vmq_plugin_mgr:disable_module_plugin(
        on_reauth_m5, ?MODULE, on_reauth_invalid_result_hook, 1
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        on_auth_m5, ?MODULE, on_auth_reauth_invalid_hook, 1
    ).

unsubscribe_hook(_Config) ->
    ets:new(?MODULE, [public, named_table]),

    ok = vmq_plugin_mgr:enable_module_plugin(
        on_topic_unsubscribed, ?MODULE, hook_on_topic_unsubscribed, 2
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        auth_on_subscribe_m5, ?MODULE, auth_on_subscribe_ok_hook, 4
    ),

    Connect = packetv5:gen_connect("unsubscribe-hook-test", []),
    Connack = packetv5:gen_connack(),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),

    Topic = packetv5:gen_subtopic("some/topic", 1),
    Sub = packetv5:gen_subscribe(7, [Topic], #{}),
    ok = gen_tcp:send(Socket, Sub),
    {ok, _, _} = packetv5:receive_frame(Socket),

    Unsub = packetv5:gen_unsubscribe(10, ["some/topic"], #{}),
    ok = gen_tcp:send(Socket, Unsub),
    {ok, _, _} = packetv5:receive_frame(Socket),

    [{_, true}] = ets:lookup(?MODULE, on_topic_unsubscribed),
    ok = gen_tcp:close(Socket),
    ok = vmq_plugin_mgr:disable_module_plugin(
        on_topic_unsubscribed, ?MODULE, hook_on_topic_unsubscribed, 2
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_subscribe_m5, ?MODULE, auth_on_subscribe_ok_hook, 4
    ),
    ok = vmq_plugin_mgr:disable_module_plugin(
        auth_on_register_m5, ?MODULE, auth_on_register_ok_hook, 6
    ),

    ets:delete(?MODULE).

subscribe_invalid_wildcard(_Config) ->
    %% A SUBSCRIBE whose topic filter contains a '+' wildcard in the middle
    %% of a word is invalid [MQTT-4.7.1-3]. The parser rejects it before the
    %% frame reaches the state machine; for MQTT 5.0 the broker informs the
    %% client with a DISCONNECT carrying reason code 0x8F (Topic Filter
    %% invalid) and then closes the connection.
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    Connect = packetv5:gen_connect("subscribe-invalid-wildcard-test", [{keepalive, 10}]),
    Connack = packetv5:gen_connack(),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    Topic = packetv5:gen_subtopic("sport/tennis+", 0),
    Sub = packetv5:gen_subscribe(7, [Topic], #{}),
    ok = gen_tcp:send(Socket, Sub),
    Disconnect = packetv5:gen_disconnect(?M5_TOPIC_FILTER_INVALID, #{}),
    ok = packetv5:expect_frame(Socket, Disconnect),
    {error, closed} = gen_tcp:recv(Socket, 0, 1000).

publish_invalid_response_topic(_Config) ->
    vmq_server_cmd:set_config(allow_anonymous, true),
    vmq_config:configure_node(),
    Connect = packetv5:gen_connect("invalid-response-topic-test", [{keepalive, 10}]),
    Connack = packetv5:gen_connack(),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    %% Issue #2661: malformed UTF-8 in a QoS 1 PUBLISH Response Topic.
    Publish = binary:decode_hex(<<"32130003612F6200070608000361FF62736C696365">>),
    %% A following PINGREQ must not be processed after the malformed packet.
    ok = gen_tcp:send(Socket, [Publish, <<16#C0, 0>>]),
    Disconnect = packetv5:gen_disconnect(?M5_MALFORMED_PACKET, #{}),
    ok = packetv5:expect_frame(Socket, Disconnect),
    {error, closed} = gen_tcp:recv(Socket, 0, 1000).

%%%%% Helpers %%%%%
assert_auth_error_packets(Flow, Cases) ->
    Challenge = packetv5:gen_auth(
        ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<"challenge">>)
    ),
    lists:foreach(
        fun(Stage) ->
            lists:foreach(
                fun({Code, ExpectedCode}) ->
                    ErrorFrame =
                        case Flow of
                            initial_authentication ->
                                packetv5:gen_connack(0, ExpectedCode, #{});
                            reauthentication ->
                                packetv5:gen_disconnect(ExpectedCode, #{})
                        end,
                    {StartData, FirstResponse} =
                        case Stage of
                            first_round -> {<<Code>>, ErrorFrame};
                            continue_authentication -> {<<"Challenge">>, Challenge}
                        end,
                    {ok, Socket} = start_auth_error_exchange(Flow, StartData, FirstResponse),
                    case Stage of
                        first_round ->
                            ok;
                        continue_authentication ->
                            Auth = packetv5:gen_auth(
                                ?M5_CONTINUE_AUTHENTICATION, auth_props(?AUTH_METHOD, <<Code>>)
                            ),
                            ok = gen_tcp:send(Socket, Auth),
                            ok = packetv5:expect_frame(Socket, ErrorFrame)
                    end,
                    {error, closed} = gen_tcp:recv(Socket, 0, 100)
                end,
                Cases
            )
        end,
        [first_round, continue_authentication]
    ).

start_auth_error_exchange(initial_authentication, Data, Response) ->
    Connect = packetv5:gen_connect(
        "client-initial-auth-error-code", [{properties, auth_props(?AUTH_METHOD, Data)}]
    ),
    packetv5:do_client_connect(Connect, Response, []);
start_auth_error_exchange(reauthentication, Data, Response) ->
    Connect = packetv5:gen_connect(
        "client-reauth-error-code", [{properties, auth_props(?AUTH_METHOD, <<"InitialOK">>)}]
    ),
    Connack = packetv5:gen_connack(0, ?M5_SUCCESS, auth_props(?AUTH_METHOD, <<"InitialOK">>)),
    {ok, Socket} = packetv5:do_client_connect(Connect, Connack, []),
    Auth = packetv5:gen_auth(?M5_REAUTHENTICATE, auth_props(?AUTH_METHOD, Data)),
    ok = gen_tcp:send(Socket, Auth),
    ok = packetv5:expect_frame(Socket, Response),
    {ok, Socket}.

auth_props(Method, Data) ->
    #{
        p_authentication_method => Method,
        p_authentication_data => Data
    }.

%%%%%% Hooks implementations %%%%%

auth_on_register_ok_hook(_, _, _, _, _, _) ->
    ok.

auth_on_register_must_not_run_hook(_, _, _, _, _, _) ->
    ets:insert(enhanced_auth_identity_test, {legacy_auth_calls, true}),
    {error, ?NOT_AUTHORIZED}.

on_register_identity_hook(_, SubscriberId, Username, _) ->
    ets:insert(enhanced_auth_identity_test, {registered, SubscriberId, Username}),
    next.

on_auth_error_reason_code_hook(#{
    mqtt := #{properties := #{p_authentication_data := <<"Challenge">>}}
}) ->
    {ok, #{reason_code => ?CONTINUE_AUTHENTICATION, authentication_data => <<"challenge">>}};
on_auth_error_reason_code_hook(#{mqtt := #{properties := #{p_authentication_data := <<Code>>}}}) ->
    {error, #{reason_code => vmq_parser_mqtt5:rc2rcn(Code)}}.

on_auth_bad_method_hook(#{mqtt := #{properties := #{p_authentication_data := _}}}) ->
    {error, #{reason_code => ?BAD_AUTHENTICATION_METHOD}}.

on_auth_invalid_result_hook(#{
    mqtt := #{properties := #{p_authentication_data := <<"BadData">>}}
}) ->
    {ok, #{reason_code => ?SUCCESS, authentication_data => not_binary}};
on_auth_invalid_result_hook(#{
    mqtt := #{properties := #{p_authentication_data := <<"BadError">>}}
}) ->
    {error, #{reason_code => ?SUCCESS}};
on_auth_invalid_result_hook(#{
    mqtt := #{properties := #{p_authentication_data := <<"BadMappedError">>}}
}) ->
    {error, #{reason_code => ?GRANTED_QOS1}};
on_auth_invalid_result_hook(#{
    mqtt := #{properties := #{p_authentication_data := <<"BadContinueRegistration">>}}
}) ->
    {ok, #{
        reason_code => ?CONTINUE_AUTHENTICATION,
        registration => #{max_message_size => 1024}
    }};
on_auth_invalid_result_hook(#{
    mqtt := #{properties := #{p_authentication_data := <<"BadSuccessState">>}}
}) ->
    {ok, #{reason_code => ?SUCCESS, plugin_state => should_be_rejected}}.

on_auth_reauth_invalid_hook(#{
    mqtt := #{properties := #{p_authentication_data := <<"InitialOK">>}}
}) ->
    {ok, #{reason_code => ?SUCCESS, authentication_data => <<"InitialOK">>}}.

on_reauth_invalid_result_hook(#{
    mqtt := #{properties := #{p_authentication_data := <<"BadRegistration">>}}
}) ->
    {ok, #{reason_code => ?SUCCESS, registration => #{max_message_size => 1024}}}.

on_auth_pin_candidate_hook(#{exchange := #{stage := Stage}}) ->
    ets:update_counter(enhanced_auth_pin_test, calls, 1, {calls, 0}),
    case Stage of
        connect -> next;
        continue_authentication -> {error, #{reason_code => ?NOT_AUTHORIZED}}
    end.

on_auth_pin_owner_hook(#{
    exchange := #{id := ExchangeId, stage := connect, round := 0},
    mqtt := #{properties := #{p_authentication_data := <<"PinStart">>}}
}) ->
    {ok, #{
        reason_code => ?CONTINUE_AUTHENTICATION,
        authentication_data => <<"PinChallenge">>,
        plugin_state => ExchangeId
    }};
on_auth_pin_owner_hook(#{
    exchange := #{id := ExchangeId, stage := continue_authentication, round := 1},
    mqtt := #{properties := #{p_authentication_data := <<"PinResponse">>}},
    plugin_state := ExchangeId
}) ->
    {ok, #{
        reason_code => ?SUCCESS,
        authentication_data => <<"PinSuccess">>
    }}.

on_auth_identity_hook(#{
    exchange := #{flow := initial_authentication, stage := connect, round := 0},
    client := #{
        username := <<"connect-user">>,
        subscriber_id := {"", <<"client-enhanced-auth-identity">>}
    },
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"Client1">>}
    }
}) ->
    {ok, #{
        reason_code => ?SUCCESS,
        authentication_data => <<"IdentityOK">>,
        principal => #{username => <<"authenticated-user">>},
        registration => #{
            subscriber_id => [
                {mountpoint, <<"enhanced-mountpoint">>},
                {client_id, <<"enhanced-client-id">>}
            ],
            max_message_size => 1024,
            properties => #{?P_SESSION_EXPIRY_INTERVAL => 60}
        }
    }}.

on_auth_optional_data_hook(#{
    exchange := #{stage := connect, round := 0},
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"Client1">>}
    }
}) ->
    {ok, #{
        reason_code => ?CONTINUE_AUTHENTICATION,
        authentication_data => <<"Server1">>
    }};
on_auth_optional_data_hook(#{
    exchange := #{stage := continue_authentication, round := 1},
    mqtt := #{method := ?AUTH_METHOD, properties := Properties}
}) when not is_map_key(p_authentication_data, Properties) ->
    {ok, #{
        reason_code => ?SUCCESS,
        authentication_data => <<"ServerFinal">>
    }}.

on_auth_reject_hook(#{
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"Reject">>}
    }
}) ->
    {error, #{
        reason_code => ?NOT_AUTHORIZED,
        reason_string => <<"rejected">>
    }}.

on_auth_reauth_reject_hook(#{
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"Client1">>}
    }
}) ->
    {ok, #{
        reason_code => ?SUCCESS,
        authentication_data => <<"ServerFinal">>
    }}.

on_reauth_reject_hook(#{
    exchange := #{flow := reauthentication, stage := reauthenticate, round := 0},
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"RejectReauth">>}
    }
}) ->
    {error, #{
        reason_code => ?NOT_AUTHORIZED,
        reason_string => <<"reauth rejected">>
    }}.

on_auth_hook(#{
    exchange := #{id := ExchangeId, stage := connect, round := 0},
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"Client1">>}
    }
}) ->
    {ok, #{
        reason_code => ?CONTINUE_AUTHENTICATION,
        authentication_data => <<"Server1">>,
        plugin_state => {ExchangeId, 1}
    }};
on_auth_hook(#{
    exchange := #{id := ExchangeId, stage := continue_authentication, round := 1},
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"Client2">>}
    },
    plugin_state := {ExchangeId, 1}
}) ->
    {ok, #{
        reason_code => ?CONTINUE_AUTHENTICATION,
        authentication_data => <<"Server2">>,
        plugin_state => {ExchangeId, 2}
    }};
on_auth_hook(#{
    exchange := #{id := ExchangeId, stage := continue_authentication, round := 2},
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"Client3">>}
    },
    plugin_state := {ExchangeId, 2}
}) ->
    %% return ok which will trigger the connack being sent to the
    %% client
    {ok, #{
        reason_code => ?SUCCESS,
        authentication_data => <<"ServerFinal">>
    }}.

on_reauth_hook(#{
    exchange := #{
        id := ExchangeId,
        flow := reauthentication,
        stage := reauthenticate,
        round := 0
    },
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"Reauth">>}
    }
}) ->
    {ok, #{
        reason_code => ?CONTINUE_AUTHENTICATION,
        authentication_data => <<"ReauthChallenge">>,
        plugin_state => {ExchangeId, reauth}
    }};
on_reauth_hook(#{
    exchange := #{
        id := ExchangeId,
        flow := reauthentication,
        stage := continue_authentication,
        round := 1
    },
    mqtt := #{
        method := ?AUTH_METHOD,
        properties := #{p_authentication_data := <<"ReauthResponse">>}
    },
    plugin_state := {ExchangeId, reauth}
}) ->
    {ok, #{
        reason_code => ?SUCCESS,
        authentication_data => <<"ReauthOK">>
    }}.

auth_on_publish_after_reauth(
    undefined, _, 1, [<<"some">>, <<"topic">>], <<"some payload">>, false, _
) ->
    ok.

hook_on_topic_unsubscribed({"", <<"unsubscribe-hook-test">>}, [[<<"some">>, <<"topic">>]]) ->
    ets:insert(?MODULE, {on_topic_unsubscribed, true});
hook_on_topic_unsubscribed(_, _) ->
    ok.

auth_on_subscribe_ok_hook(_, _, _, _) ->
    ok.
