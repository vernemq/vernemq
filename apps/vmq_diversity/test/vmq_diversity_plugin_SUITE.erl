-module(vmq_diversity_plugin_SUITE).
-include_lib("vmq_commons/include/vmq_types.hrl").
-include_lib("vernemq_dev/include/vernemq_dev.hrl").
-export([
         %% suite/0,
         init_per_suite/1,
         end_per_suite/1,
         init_per_testcase/2,
         end_per_testcase/2,
         all/0
        ]).

-compile(export_all).
-compile(nowarn_export_all).

%% ===================================================================
%% common_test callbacks
%% ===================================================================
init_per_suite(_Config) ->
    application:load(vmq_plugin),
    application:ensure_all_started(vmq_plugin),
    application:ensure_all_started(vmq_server),
    application:ensure_all_started(credentials_obfuscation),
    credentials_obfuscation:set_secret(<<"Testing">>),
    vmq_plugin_mgr:enable_plugin(vmq_diversity),
    {ok, _} = vmq_diversity:load_script(code:lib_dir(vmq_diversity) ++ "/test/plugin_test.lua"),
    cover:start(),
    _Config.

end_per_suite(_Config) ->
    vmq_plugin_mgr:disable_plugin(vmq_diversity),
    application:stop(vmq_server),
    application:stop(vmq_plugin),
    _Config.

init_per_testcase(_Case, Config) ->
    Config.

end_per_testcase(_, Config) ->
    Config.

all() ->
    [auth_on_register_test,
      auth_on_register_opts_test,
      auth_on_register_null_opts_test,
     auth_on_register_obf_test,
     auth_on_publish_test,
     auth_on_subscribe_test,
     on_register_test,
     on_publish_test,
     on_subscribe_test,
     on_unsubscribe_test,
     on_deliver_test,
     on_offline_message_test,
     on_client_wakeup_test,
     on_client_offline_test,
     on_client_gone_test,
     on_session_expired_test,
      auth_hooks_continue_on_script_error_test,
      auth_on_register_undefined_creds_test,
      invalid_modifiers_test,

     auth_on_register_m5_test,
      auth_on_register_m5_opts_test,
     auth_on_register_m5_modify_props_test,
     on_register_m5_test,
     on_publish_m5_test,
     auth_on_subscribe_m5_test,
     on_subscribe_m5_test,
     on_unsubscribe_m5_test,
     auth_on_publish_m5_test,
      auth_on_publish_m5_modify_props_test,
       on_auth_m5_test,
       on_auth_m5_internal_owner_pinning_test,
       on_reauth_m5_test,
       enhanced_auth_mqtt_flow_test
    ].

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Actual Tests
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
auth_on_register_test(_) ->
    ok = vmq_plugin:all_till_ok(auth_on_register,
                      [peer(), allowed_subscriber_id(), username(), password(), true]),
    {error,invalid_credentials} = vmq_plugin:all_till_ok(auth_on_register,
                      [peer(), not_allowed_subscriber_id(), username(), password(), true]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_register,
                      [peer(), ignored_subscriber_id(), username(), password(), true]),
    {ok, [{subscriber_id, {"override-mountpoint", <<"override-client-id">>}}]} = vmq_plugin:all_till_ok(auth_on_register,
                      [peer(), changed_subscriber_id(), username(), password(), true]),
    {ok, [{max_message_size, 1001}, {max_connection_lifetime, 4711}]} = vmq_plugin:all_till_ok(auth_on_register,
        [peer(), change_modifiers_id(), username(), password(), true]),
    {ok, [{username, <<"override-username">>}]} = vmq_plugin:all_till_ok(auth_on_register,
                      [peer(), changed_username(), username(), password(), true]).

auth_on_register_opts_test(_) ->
    ok = vmq_plugin:all_till_ok(auth_on_register, [
        peer(),
        {"", <<"listener-info">>},
        username(),
        password(),
        true,
        #{listener_addr => {127, 0, 0, 1}, listener_port => 1883, listener_type => mqtt,
          tls_sni => <<"mqtt.example.com">>}
    ]).

auth_on_register_null_opts_test(_) ->
    ok = vmq_plugin:all_till_ok(auth_on_register, [
        peer(),
        {"", <<"listener-info-nulls">>},
        username(),
        password(),
        true,
        #{listener_addr => {127, 0, 0, 1}, listener_port => 8883, listener_type => mqtts,
          tls_sni => undefined}
    ]).

auth_on_register_obf_test(_) ->
    {encrypted, Password} = credentials_obfuscation:encrypt(<<"test-password">>),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                      [peer(), allowed_subscriber_id(), username(), Password, true]).


props() ->
    #{p_user_property => [{<<"key1">>, <<"val1">>}]}.

auth_on_publish_test(_) ->
    ok = vmq_plugin:all_till_ok(auth_on_publish,
                      [username(), allowed_subscriber_id(), 1, topic(), payload(), false]),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_publish,
                      [username(), not_allowed_subscriber_id(), 1, topic(), payload(), false]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_publish,
                      [username(), ignored_subscriber_id(), 1, topic(), payload(), false]),
    {ok, [{topic, [<<"hello">>, <<"world">>]}]} = vmq_plugin:all_till_ok(auth_on_publish,
                      [username(), changed_subscriber_id(), 1, topic(), payload(), false]).

invalid_modifiers_test(_) ->
    {error,{invalid_modifiers,#{topic := 5}}} =
        vmq_plugin:all_till_ok(auth_on_publish_m5,
                               [username(), {"", <<"invalid_topic_mod">>}, 1, topic(), payload(), false, props()]),
    {error,{invalid_modifiers,#{unknown := 5}}} =
        vmq_plugin:all_till_ok(auth_on_publish_m5,
                               [username(), {"", <<"unknown_mod">>}, 1, topic(), payload(), false, props()]).

auth_on_subscribe_test(_) ->
    ok = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [username(), allowed_subscriber_id(), [{topic(), 1}]]),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [username(), not_allowed_subscriber_id(), [{topic(), 1}]]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [username(), ignored_subscriber_id(), [{topic(), 1}]]),
    {ok, [{[<<"hello">>, <<"world">>], 2}]} = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [username(), changed_subscriber_id(), [{topic(), 1}]]).

on_register_test(_) ->
    [next] = vmq_plugin:all(on_register,
                            [peer(), allowed_subscriber_id(), username()]).
on_publish_test(_) ->
    [next] = vmq_plugin:all(on_publish,
                            [username(), allowed_subscriber_id(), 1, topic(), payload(), false]).
on_subscribe_test(_) ->
    [next] = vmq_plugin:all(on_subscribe,
                            [username(), allowed_subscriber_id(), [{topic(), 1}]]).

on_unsubscribe_test(_) ->
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(on_unsubscribe,
                                             [username(), allowed_subscriber_id(), [topic()]]),
    {ok, [[<<"hello">>, <<"world">>]]} = vmq_plugin:all_till_ok(on_unsubscribe,
                      [username(), changed_subscriber_id(), [topic()]]).

on_deliver_test(_) ->
    ok = vmq_plugin:all_till_ok(on_deliver,
                                [username(), allowed_subscriber_id(), 1, topic(), payload(), false, #{}]),
    Args = [username(), allowed_subscriber_id(), 1, topic(), payload(), true,
    #{?P_USER_PROPERTY =>
            [{<<"k1">>, <<"v1">>},
            {<<"k2">>, <<"v2">>}],
        ?P_CORRELATION_DATA => <<"correlation_data">>,
        ?P_RESPONSE_TOPIC => [<<"response">>,<<"topic">>],
        ?P_PAYLOAD_FORMAT_INDICATOR => utf8,
        ?P_CONTENT_TYPE => <<"content_type">>}],
    
     ok = vmq_plugin:all_till_ok(on_deliver,
        [username(), allowed_subscriber_id(), 1, topic(), payload(), false, Args]).

    
    
                    
on_offline_message_test(_) ->
    [next] = vmq_plugin:all(on_offline_message, [allowed_subscriber_id(), 2,
                                                 topic(), payload(), false]).
on_client_wakeup_test(_) ->
    [next] = vmq_plugin:all(on_client_wakeup, [allowed_subscriber_id()]).
on_client_offline_test(_) ->
    [next] = vmq_plugin:all(on_client_offline, [allowed_subscriber_id()]).
on_client_gone_test(_) ->
    [next] = vmq_plugin:all(on_client_gone, [allowed_subscriber_id()]).
on_session_expired_test(_) ->
    [next] = vmq_plugin:all(on_session_expired, [allowed_subscriber_id()]).

auth_hooks_continue_on_script_error_test(_) ->
    Script = code:lib_dir(vmq_diversity) ++ "/test/auth_hooks_offline_db_test.lua",
    {ok, _} = vmq_diversity:load_script(Script),
    try
        next = vmq_diversity_plugin:auth_on_register(
            peer(), ignored_subscriber_id(), username(), password(), true
        ),
        next = vmq_diversity_plugin:auth_on_publish(
            username(), ignored_subscriber_id(), 1, topic(), payload(), false
        ),
        next = vmq_diversity_plugin:auth_on_subscribe(
            username(), ignored_subscriber_id(), [{topic(), 1}]
        ),
        next = vmq_diversity_plugin:auth_on_register_m5(
            peer(), ignored_subscriber_id(), username(), password(), true, props()
        ),
        next = vmq_diversity_plugin:auth_on_publish_m5(
            username(), ignored_subscriber_id(), 1, topic(), payload(), false, props()
        ),
        next = vmq_diversity_plugin:auth_on_subscribe_m5(
            username(), ignored_subscriber_id(), [{topic(), {1, subopts()}}], props()
        ),
        {error, lua_script_error} =
            vmq_diversity_plugin:on_auth_m5(auth_context(ignored_subscriber_id()))
    after
        ok = vmq_diversity:unload_script(Script)
    end.

auth_on_register_undefined_creds_test(_) ->
    Username = undefined,
    Password = undefined,
    ok = vmq_plugin:all_till_ok(auth_on_register,
                      [peer(), {"", <<"undefined_creds">>}, Username, Password, true]).

auth_on_publish_m5_test(_) ->
    ok = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [username(), allowed_subscriber_id(), 1, topic(), payload(), false, props()]),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [username(), not_allowed_subscriber_id(), 1, topic(), payload(), false, props()]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [username(), ignored_subscriber_id(), 1, topic(), payload(), false, props()]),
    {ok, #{topic := [<<"hello">>, <<"world">>]}} = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [username(), changed_subscriber_id(), 1, topic(), payload(), false, props()]).

auth_on_register_m5_test(_) ->
    ok = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [peer(), allowed_subscriber_id(), username(), password(), true, props()]),
    {error,invalid_credentials} = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [peer(), not_allowed_subscriber_id(), username(), password(), true, #{}]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [peer(), ignored_subscriber_id(), username(), password(), true, #{}]),
    {ok, #{subscriber_id := {"override-mountpoint", <<"override-client-id">>}}} = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [peer(), changed_subscriber_id(), username(), password(), true, #{}]),
    {ok, #{username := <<"override-username">>}} = vmq_plugin:all_till_ok(auth_on_register_m5,
                       [peer(), changed_username(), username(), password(), true, #{}]).

auth_on_register_m5_opts_test(_) ->
    ok = vmq_plugin:all_till_ok(auth_on_register_m5, [
        peer(),
        {"", <<"listener-info-m5">>},
        username(),
        password(),
        true,
        #{},
        #{listener_addr => {127, 0, 0, 1}, listener_port => 1883, listener_type => mqtt,
          tls_sni => <<"mqtt.example.com">>}
    ]).

auth_on_register_m5_modify_props_test(_) ->
    WantUserProps = [{<<"k1">>, <<"v1">>},
                     {<<"k1">>, <<"v2">>},
                     {<<"k2">>, <<"v2">>}],
    Args = [peer(), {"", <<"modify_props">>}, username(), password(), true,
            #{?P_SESSION_EXPIRY_INTERVAL => 5,
              ?P_RECEIVE_MAX => 10,
              ?P_TOPIC_ALIAS_MAX => 15,
              ?P_REQUEST_RESPONSE_INFO => true,
              ?P_REQUEST_PROBLEM_INFO => true,
              ?P_USER_PROPERTY => WantUserProps}],
    {ok, #{properties :=
               #{?P_USER_PROPERTY :=
                     [{<<"k3">>, <<"v3">>}],
                 ?P_SESSION_EXPIRY_INTERVAL := 10}}}
        = vmq_plugin:all_till_ok(auth_on_register_m5, Args).

on_register_m5_test(_) ->
    UserProps = [{<<"k1">>, <<"v1">>},
                 {<<"k1">>, <<"v2">>},
                 {<<"k2">>, <<"v2">>}],
    Args = [peer(), allowed_subscriber_id(), username(),
            #{?P_SESSION_EXPIRY_INTERVAL => 5,
              ?P_RECEIVE_MAX => 10,
              ?P_TOPIC_ALIAS_MAX => 15,
              ?P_REQUEST_RESPONSE_INFO => true,
              ?P_REQUEST_PROBLEM_INFO => true,
              ?P_USER_PROPERTY => UserProps}],
    [next] = vmq_plugin:all(on_register_m5, Args).

auth_on_publish_m5_modify_props_test(_) ->
    Args = [username(), {"", <<"modify_props">>}, 1, topic(), payload(), false,
            #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>},
                   {<<"k1">>, <<"v2">>},
                   {<<"k2">>, <<"v2">>},
                   {<<"k4">>, <<"v4">>}],
              ?P_CORRELATION_DATA => <<"correlation_data">>,
              ?P_RESPONSE_TOPIC => [<<"response">>,<<"topic">>],
              ?P_PAYLOAD_FORMAT_INDICATOR => utf8,
              ?P_CONTENT_TYPE => <<"content_type">>}],
    ExpProps =
        #{?P_USER_PROPERTY =>
               [{<<"k2">>, <<"v2">>},
                {<<"k4">>, <<"v4">>},
                {<<"k1">>, <<"v3">>},
                {<<"k3">>, <<"v3">>}],
          ?P_CORRELATION_DATA => <<"modified_correlation_data">>,
          ?P_RESPONSE_TOPIC => [<<"modified">>, <<"response">>, <<"topic">>],
          ?P_PAYLOAD_FORMAT_INDICATOR => undefined,
          ?P_CONTENT_TYPE => <<"modified_content_type">>},
    {ok, #{properties := ExpProps}} = vmq_plugin:all_till_ok(auth_on_publish_m5, Args).

on_publish_m5_test(_) ->
    Args = [username(), {"", <<"modify_props">>}, 1, topic(), payload(), false,
            #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>},
                   {<<"k2">>, <<"v2">>}],
              ?P_CORRELATION_DATA => <<"correlation_data">>,
              ?P_RESPONSE_TOPIC => [<<"response">>,<<"topic">>],
              ?P_PAYLOAD_FORMAT_INDICATOR => utf8,
              ?P_CONTENT_TYPE => <<"content_type">>}],
    [next] = vmq_plugin:all(on_publish_m5, Args).

on_deliver_m5_test(_) ->
    Args = [username(), allowed_subscriber_id(), 1, topic(), payload(), false,
            #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>},
                   {<<"k1">>, <<"v2">>},
                   {<<"k2">>, <<"v2">>},
                   {<<"k4">>, <<"v4">>}],
              ?P_CORRELATION_DATA => <<"correlation_data">>,
              ?P_RESPONSE_TOPIC => [<<"response">>,<<"topic">>],
              ?P_PAYLOAD_FORMAT_INDICATOR => utf8,
              ?P_CONTENT_TYPE => <<"content_type">>}],
    {ok, #{properties :=
           #{?P_USER_PROPERTY :=
                 [{<<"k2">>, <<"v2">>},
                  {<<"k4">>, <<"v4">>},
                  {<<"k1">>, <<"v3">>},
                  {<<"k3">>, <<"v3">>}],
             ?P_CORRELATION_DATA := <<"modified_correlation_data">>,
             ?P_RESPONSE_TOPIC := [<<"modified">>, <<"response">>,<<"topic">>],
             ?P_PAYLOAD_FORMAT_INDICATOR := undefined,
            ?P_CONTENT_TYPE := <<"modified_content_type">>}}}
        = vmq_plugin:all_till_ok(on_deliver_m5, Args).

auth_on_subscribe_m5_test(_) ->
    Props = #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>}],
              ?P_SUBSCRIPTION_ID => [1,2,3]},
    ok = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [username(), allowed_subscriber_id(), [{topic(), {1, subopts()}}], Props]),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [username(), not_allowed_subscriber_id(), [{topic(), {1, subopts()}}], props()]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [username(), ignored_subscriber_id(), [{topic(), {1, subopts()}}], props()]),
    {ok, #{topics := [{[<<"hello">>, <<"world">>], {2, #{rap := true}}}]}} = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [username(), changed_subscriber_id(), [{topic(), {1, subopts()}}], props()]).

on_subscribe_m5_test(_) ->
    Props = #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>}],
              ?P_SUBSCRIPTION_ID => [1,2,3]},
    [next] = vmq_plugin:all(on_subscribe_m5,
                          [username(), allowed_subscriber_id(), [{topic(), {1, subopts()}}], Props]).


on_unsubscribe_m5_test(_) ->
    Args = [username(), changed_subscriber_id(), [topic()],
            #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>}]}],
    {ok, #{topics := [[<<"hello">>, <<"world">>]]}}
        = vmq_plugin:all_till_ok(on_unsubscribe_m5, Args).

on_auth_m5_test(_) ->
    {ok, #{reason_code := ?SUCCESS, authentication_data := <<"AUTH_DATA1">>}}
        = vmq_plugin:all_till_ok(on_auth_m5, [auth_context(allowed_subscriber_id())]),
    {ok, #{reason_code := ?SUCCESS,
           authentication_data := <<"AUTH_REGISTERED">>,
           principal := #{username := <<"authenticated-diversity-user">>},
           registration := #{max_message_size := 2048}}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [auth_context(allowed_subscriber_id(), <<"AUTH_REGISTRATION">>)]),
    {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
           authentication_data := <<"AUTH_CHALLENGE">>,
           plugin_state := #{vmq_diversity_owner := Owner,
                             script_plugin_state := [{step, <<"initial">>}]}}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [auth_context(allowed_subscriber_id(), <<"AUTH_CONTINUE">>)]),
    true = is_pid(Owner),
    {ok, #{reason_code := ?SUCCESS, authentication_data := <<"AUTH_FINAL">>}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [continuation_context(
             auth_context(allowed_subscriber_id(), <<"AUTH_DATA2">>),
             #{vmq_diversity_owner => Owner,
               script_plugin_state => [{step, <<"initial">>}]})]).

on_auth_m5_internal_owner_pinning_test(_) ->
    MainScript = code:lib_dir(vmq_diversity) ++ "/test/plugin_test.lua",
    Script = code:lib_dir(vmq_diversity) ++ "/test/enhanced_auth_owner_test.lua",
    ok = vmq_diversity:unload_script(MainScript),
    {ok, SelectorPid} = vmq_diversity:load_script(Script),
    {ok, MainPid} = vmq_diversity:load_script(MainScript),
    try
        {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
               plugin_state := #{vmq_diversity_owner := Owner} = State}} =
            vmq_plugin:all_till_ok(on_auth_m5,
              [auth_context(allowed_subscriber_id(), <<"OWNER_START">>)]),
        MainPid = Owner,
        {ok, #{reason_code := ?SUCCESS,
               authentication_data := <<"AUTH_FINAL">>}} =
            vmq_plugin:all_till_ok(on_auth_m5,
              [continuation_context(
                 auth_context(allowed_subscriber_id(), <<"OWNER_FINISH">>), State)]),

        {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
               plugin_state := #{vmq_diversity_owner := SelectorPid} = NextState}} =
            vmq_plugin:all_till_ok(on_auth_m5,
              [auth_context(allowed_subscriber_id(), <<"PIN_NEXT_START">>)]),
        {error, pinned_diversity_script_returned_next} =
            vmq_plugin:all_till_ok(on_auth_m5,
              [continuation_context(
                 auth_context(allowed_subscriber_id(), <<"PIN_NEXT">>), NextState)]),

        {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
               plugin_state := InvalidState}} =
            vmq_plugin:all_till_ok(on_auth_m5,
              [auth_context(allowed_subscriber_id(), <<"PIN_INVALID_START">>)]),
        {error, {invalid_script_response, true}} =
            vmq_plugin:all_till_ok(on_auth_m5,
              [continuation_context(
                 auth_context(allowed_subscriber_id(), <<"PIN_INVALID">>), InvalidState)]),

        {error, lua_script_returned_false} =
            vmq_plugin:all_till_ok(on_auth_m5,
              [auth_context(allowed_subscriber_id(), <<"SELECT_ERROR">>)]),

        {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
               plugin_state := DisappearedState}} =
            vmq_plugin:all_till_ok(on_auth_m5,
              [auth_context(allowed_subscriber_id(), <<"DISAPPEAR_START">>)]),
        ok = vmq_diversity:unload_script(Script),
        {error, _} = vmq_plugin:all_till_ok(on_auth_m5,
          [continuation_context(
             auth_context(allowed_subscriber_id(), <<"DISAPPEAR_FINISH">>),
             DisappearedState)])
    after
        _ = vmq_diversity:unload_script(Script)
    end.

on_reauth_m5_test(_) ->
    {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
           authentication_data := <<"REAUTH_CHALLENGE">>,
           plugin_state := #{vmq_diversity_owner := Owner,
                             script_plugin_state := [{step, <<"reauth">>}]}}} =
        vmq_plugin:all_till_ok(on_reauth_m5,
          [reauth_context(<<"REAUTH_CONTINUE">>)]),
    true = is_pid(Owner),
    {ok, #{reason_code := ?SUCCESS,
           authentication_data := <<"REAUTH_FINAL">>}} =
        vmq_plugin:all_till_ok(on_reauth_m5,
          [continuation_context(
             reauth_context(<<"REAUTH_DATA2">>),
              #{vmq_diversity_owner => Owner,
                script_plugin_state => [{step, <<"reauth">>}]})]).

enhanced_auth_mqtt_flow_test(_) ->
    Port = 38890,
    vmq_server_cmd:listener_start(Port, [{allowed_protocol_versions, "5"}]),
    try
        Method = <<"AUTH_METHOD">>,
        Connect = packetv5:gen_connect(
                    <<"allowed-subscriber-id">>,
                    [{username, username()},
                     {properties, auth_properties(Method, <<"AUTH_CONTINUE">>)}]),
        InitialChallenge = packetv5:gen_auth(
                             ?M5_CONTINUE_AUTHENTICATION,
                             auth_properties(Method, <<"AUTH_CHALLENGE">>)),
        {ok, Socket} = packetv5:do_client_connect(
                         Connect, InitialChallenge, [{port, Port}]),
        InitialResponse = packetv5:gen_auth(
                            ?M5_CONTINUE_AUTHENTICATION,
                            auth_properties(Method, <<"AUTH_DATA2">>)),
        ok = gen_tcp:send(Socket, InitialResponse),
        Connack = packetv5:gen_connack(
                    0, ?M5_SUCCESS, auth_properties(Method, <<"AUTH_FINAL">>)),
        ok = packetv5:expect_frame(Socket, Connack),

        ReauthStart = packetv5:gen_auth(
                        ?M5_REAUTHENTICATE,
                        auth_properties(Method, <<"REAUTH_CONTINUE">>)),
        ok = gen_tcp:send(Socket, ReauthStart),
        ReauthChallenge = packetv5:gen_auth(
                            ?M5_CONTINUE_AUTHENTICATION,
                            auth_properties(Method, <<"REAUTH_CHALLENGE">>)),
        ok = packetv5:expect_frame(Socket, ReauthChallenge),
        ReauthResponse = packetv5:gen_auth(
                           ?M5_CONTINUE_AUTHENTICATION,
                           auth_properties(Method, <<"REAUTH_DATA2">>)),
        ok = gen_tcp:send(Socket, ReauthResponse),
        ReauthSuccess = packetv5:gen_auth(
                          ?M5_SUCCESS,
                          auth_properties(Method, <<"REAUTH_FINAL">>)),
        ok = packetv5:expect_frame(Socket, ReauthSuccess),
        ok = gen_tcp:close(Socket)
    after
        {ok, _} = vmq_server_cmd:listener_stop(Port, "127.0.0.1", false)
    end.

%%%%%%%%%%%%%%%%%%%%%%%%% helpers %%%%%%%%%%%%%%%%%%%%%%%%%
auth_properties(Method, Data) ->
    #{?P_AUTHENTICATION_METHOD => Method,
      ?P_AUTHENTICATION_DATA => Data}.

peer() -> {{192, 168, 123, 123}, 12345}.

ignored_subscriber_id() ->
    {"", <<"ignored-subscriber-id">>}.

allowed_subscriber_id() ->
    {"", <<"allowed-subscriber-id">>}.

not_allowed_subscriber_id() ->
    {"", <<"not-allowed-subscriber-id">>}.

changed_subscriber_id() ->
    {"", <<"changed-subscriber-id">>}.

auth_context(SubscriberId) ->
    auth_context(SubscriberId, <<"AUTH_DATA0">>).

auth_context(SubscriberId, AuthenticationData) ->
    #{
        version => 1,
        exchange => #{
            id => <<"diversity-auth-exchange">>,
            flow => initial_authentication,
            stage => connect,
            round => 0
        },
        client => #{subscriber_id => SubscriberId, username => username()},
        connection => #{
            peer => peer(),
            listener_addr => {127, 0, 0, 1},
            listener_port => 1883,
            listener_type => mqtt,
            conn_opts => #{}
        },
        mqtt => #{
            method => <<"AUTH_METHOD">>,
            properties => #{
                ?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                ?P_AUTHENTICATION_DATA => AuthenticationData
            }
        }
    }.

reauth_context(AuthenticationData) ->
    Context = auth_context(allowed_subscriber_id(), AuthenticationData),
    Context#{exchange := #{
        id => <<"diversity-reauth-exchange">>,
        flow => reauthentication,
        stage => reauthenticate,
        round => 0
    }}.

continuation_context(Context, PluginState) ->
    Exchange = maps:get(exchange, Context),
    Context#{
        exchange := Exchange#{stage => continue_authentication, round => 1},
        plugin_state => PluginState
    }.

change_modifiers_id() ->
    {"", <<"change-modifiers-id">>}.

changed_username() ->
    {"", <<"changed-username">>}.

username() -> <<"test-user">>.
password() -> credentials_obfuscation:encrypt(<<"test-password">>).
topic() -> [<<"test">>, <<"topic">>].
payload() -> <<"hello world">>.
subopts() ->
    #{rap => true,
      no_local => false}.
