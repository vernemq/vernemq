-module(vmq_webhooks_SUITE).
-include_lib("common_test/include/ct.hrl").
-include_lib("vmq_commons/include/vmq_types.hrl").
-include_lib("vernemq_dev/include/vernemq_dev.hrl").
-include_lib("vmq_server/include/vmq_metrics.hrl").
-include("vmq_webhooks_test.hrl").


-export([
         init_per_suite/1,
         end_per_suite/1,
         init_per_group/2,
         end_per_group/2,
         init_per_testcase/2,
         end_per_testcase/2,
         all/0
        ]).

-compile([export_all]).
-compile([nowarn_export_all]).

-define(HTTP_PORT, 34567).
-define(HTTPS_PORT, 45678).

init_per_suite(Config) ->
    {ok, StartedApps} = application:ensure_all_started(vmq_server),
    ok = vmq_plugin_mgr:enable_plugin(vmq_webhooks),
    {ok, _} = application:ensure_all_started(cowboy),
    cover:start(),
    CertsDir = filename:join([?config(data_dir, Config)]),
    [{started_apps, StartedApps},
     {certs_dir, CertsDir}] ++ Config.

end_per_suite(Config) ->
    vmq_plugin_mgr:disable_plugin(vmq_webhooks),
    application:stop(cowboy),
    application:stop(vmq_server),
    [ application:stop(App) || App <- proplists:get_value(started_apps, Config, []) ],
    Config.

init_per_group(http, Config) ->
    webhooks_handler:start_endpoint_clear(?HTTP_PORT),
    Config;
init_per_group(https, Config) ->
    %% each HTTPS test starts its own webhook handler because they need different options
    Config.

end_per_group(http, Config) ->
    webhooks_handler:stop_endpoint_clear(),
    Config;
end_per_group(https, Config) ->
    Config.

init_per_testcase(_Case, Config) ->
    vmq_webhooks_cache:purge_all(),
    Config.

end_per_testcase(_, Config) ->
    Config.

all() ->
    [
     {group, http},
     {group, https}
    ].

groups() ->
    [
     {http, http()},
     {https, https()}
    ].

http() ->
    [
     auth_on_register_m5_test,
     auth_on_register_m5_cancel_on_close_test,
     auth_on_register_m5_opts_test,
     auth_on_publish_m5_test,
     auth_on_publish_m5_no_payload_test,
     auth_on_publish_m5_modify_props_test,
     auth_on_subscribe_m5_test,
     on_register_m5_test,
     on_publish_m5_test,
     on_subscribe_m5_test,
     on_unsubscribe_m5_test,
     on_deliver_m5_test,
     on_deliver_m5_modify_props_test,
     on_auth_m5_test,
     on_auth_m5_internal_owner_pinning_test,
     on_auth_m5_mqtt_flow_test,


     auth_on_register_test,
     auth_on_register_cancel_on_close_test,
     auth_on_register_opts_test,
     auth_on_register_null_opts_test,
     auth_on_register_unix_socket_opts_test,
     auth_on_publish_test,
     auth_on_publish_no_payload_test,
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
     base64payload_test,
     auth_on_register_undefined_creds_test,
     cache_auth_on_register,
     cache_auth_on_register_m5,
     cache_auth_on_publish,
     cache_auth_on_publish_m5,
     cache_auth_on_subscribe,
     cache_auth_on_subscribe_m5,
     cache_expired_entry,
     cache_no_store_response,
     cache_no_cache_response,
     cache_zero_max_age_response,
     pool_show_test,
     pool_max_connections_concurrency_test,
     cli_allow_query_parameters_test,
     metrics_test,
     auth_register_cancel_metrics_test,
     auth_register_timeout_metrics_test
     ].

https() ->
    [
     https_ca_test,
     https_wrong_ca_test,
     https_client_cert_test,
     https_missing_client_cert_fail_test,
     https_expired_server_cert_test,
     https_fails_with_no_crl_test,
     https_bad_server_cn_test
    ].

start_endpoint_clear() ->
    webhooks_handler:start_endpoint_clear(?HTTP_PORT).

%% Test cases
cache_expired_entry(_) ->
    Endpoint = ?ENDPOINT ++ "/cache1s",
    Self = pid_to_bin(self()),
    register_hook(auth_on_register, Endpoint),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true]),
    exp_response(cache_auth_on_register_ok),
    %% wait until the entry was expired
    timer:sleep(1100),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true]),
    exp_response(cache_auth_on_register_ok),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true]),
    exp_response(cache_auth_on_register_ok),
    ok = exp_nothing(200),
    #{{entries,<<"http://localhost:34567/cache1s">>,
       auth_on_register} := 1,
      {hits,<<"http://localhost:34567/cache1s">>,
       auth_on_register} := 1,
      {misses,<<"http://localhost:34567/cache1s">>,
       auth_on_register} := 2} = vmq_webhooks_cache:stats(),
    deregister_hook(auth_on_register, Endpoint).

cache_no_store_response(_) ->
    cache_non_cacheable_response(?ENDPOINT ++ "/cache_no_store").

cache_no_cache_response(_) ->
    cache_non_cacheable_response(?ENDPOINT ++ "/cache_no_cache").

cache_zero_max_age_response(_) ->
    cache_non_cacheable_response(?ENDPOINT ++ "/cache_zero").

cache_non_cacheable_response(Endpoint) ->
    Self = pid_to_bin(self()),
    register_hook(auth_on_register, Endpoint),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true]),
    ok = exp_response(cache_auth_on_register_ok),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true]),
    ok = exp_response(cache_auth_on_register_ok),
    Stats = vmq_webhooks_cache:stats(),
    EndpointBin = list_to_binary(Endpoint),
    false = maps:is_key({entries, EndpointBin, auth_on_register}, Stats),
    #{{misses, EndpointBin, auth_on_register} := 2} = Stats,
    deregister_hook(auth_on_register, Endpoint).

cache_auth_on_register(_) ->
    Endpoint = ?ENDPOINT ++ "/cache",
    Self = pid_to_bin(self()),
    register_hook(auth_on_register, Endpoint),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true]),
    exp_response(cache_auth_on_register_ok),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true]),
    ok = exp_nothing(200),
    #{{entries,<<"http://localhost:34567/cache">>,
       auth_on_register} := 1,
      {hits,<<"http://localhost:34567/cache">>,
       auth_on_register} := 1,
      {misses,<<"http://localhost:34567/cache">>,
       auth_on_register} := 1} = vmq_webhooks_cache:stats(),
    deregister_hook(auth_on_register, Endpoint).

cache_auth_on_register_m5(_) ->
    Endpoint = ?ENDPOINT ++ "/cache",
    Self = pid_to_bin(self()),
    register_hook(auth_on_register_m5, Endpoint),
    ok = vmq_plugin:all_till_ok(auth_on_register_m5,
                                       [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true, #{} ]),
    exp_response(cache_auth_on_register_m5_ok),
    ok = vmq_plugin:all_till_ok(auth_on_register_m5,
                                       [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self, ?PASSWORD, true, #{} ]),
    ok = exp_nothing(200),
    #{{entries,<<"http://localhost:34567/cache">>,
        auth_on_register_m5} := 1,
    {hits,<<"http://localhost:34567/cache">>,
        auth_on_register_m5} := 1,
    {misses,<<"http://localhost:34567/cache">>,
        auth_on_register_m5} := 1} = vmq_webhooks_cache:stats(),
    deregister_hook(auth_on_register_m5, Endpoint).
    
cache_auth_on_publish(_) ->
    Endpoint = ?ENDPOINT ++ "/cache",
    Self = pid_to_bin(self()),
    register_hook(auth_on_publish, Endpoint),
    ok = vmq_plugin:all_till_ok(auth_on_publish,
                      [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    exp_response(cache_auth_on_publish_ok),
    ok = vmq_plugin:all_till_ok(auth_on_publish,
                      [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    ok = exp_nothing(200),
    #{{entries,<<"http://localhost:34567/cache">>,
       auth_on_publish} := 1,
      {hits,<<"http://localhost:34567/cache">>,
       auth_on_publish} := 1,
      {misses,<<"http://localhost:34567/cache">>,
       auth_on_publish} := 1} = vmq_webhooks_cache:stats(),
    deregister_hook(auth_on_publish, Endpoint).

cache_auth_on_publish_m5(_) ->
    Endpoint = ?ENDPOINT ++ "/cache",
    Self = pid_to_bin(self()),
    register_hook(auth_on_publish_m5, Endpoint),
    ok = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    exp_response(auth_on_publish_m5_ok),
    ok = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    ok = exp_nothing(200),
    #{{entries,<<"http://localhost:34567/cache">>,
        auth_on_publish_m5} := 1,
        {hits,<<"http://localhost:34567/cache">>,
        auth_on_publish_m5} := 1,
        {misses,<<"http://localhost:34567/cache">>,
        auth_on_publish_m5} := 1} = vmq_webhooks_cache:stats(),
    deregister_hook(auth_on_publish_m5, Endpoint).
    
cache_auth_on_subscribe(_) ->
    Endpoint = ?ENDPOINT ++ "/cache",
    Self = pid_to_bin(self()),
    register_hook(auth_on_subscribe, Endpoint),
    ok = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, [{?TOPIC, 1}]]),
    exp_response(cache_auth_on_subscribe_ok),
    ok = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, [{?TOPIC, 1}]]),
    ok = exp_nothing(200),
    #{{entries,<<"http://localhost:34567/cache">>,
       auth_on_subscribe} := 1,
      {hits,<<"http://localhost:34567/cache">>,
       auth_on_subscribe} := 1,
      {misses,<<"http://localhost:34567/cache">>,
       auth_on_subscribe} := 1} = vmq_webhooks_cache:stats(),
    deregister_hook(auth_on_subscribe, Endpoint).

cache_auth_on_subscribe_m5(_) ->
    Endpoint = ?ENDPOINT ++ "/cache",
    Self = pid_to_bin(self()),
    register_hook(auth_on_subscribe_m5, Endpoint),
    ok = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID},
                       [{?TOPIC, {1,#{no_local => false,rap => false,
                                      retain_handling => send_retain}}}],
                       #{?P_USER_PROPERTY =>
                             [{<<"k1">>, <<"v1">>}],
                         ?P_SUBSCRIPTION_ID => [1,2,3]}]),
    exp_response(cache_auth_on_subscribe_m5_ok),
    ok = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID},
                       [{?TOPIC, {1,#{no_local => false,rap => false,
                                      retain_handling => send_retain}}}],
                       #{?P_USER_PROPERTY =>
                             [{<<"k1">>, <<"v1">>}],
                         ?P_SUBSCRIPTION_ID => [1,2,3]}]),
    ok = exp_nothing(200),
    #{{entries,<<"http://localhost:34567/cache">>,
        auth_on_subscribe_m5} := 1,
        {hits,<<"http://localhost:34567/cache">>,
        auth_on_subscribe_m5} := 1,
        {misses,<<"http://localhost:34567/cache">>,
        auth_on_subscribe_m5} := 1} = vmq_webhooks_cache:stats(),
    deregister_hook(auth_on_subscribe_m5, Endpoint).
    
auth_on_register_test(_) ->
    register_hook(auth_on_register, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, ?USERNAME, ?PASSWORD, true]),
    {error, <<"not_allowed">>} = vmq_plugin:all_till_ok(auth_on_register,
                      [?PEER, {?MOUNTPOINT, ?NOT_ALLOWED_CLIENT_ID}, ?USERNAME, ?PASSWORD, true]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_register,
                      [?PEER, {?MOUNTPOINT, ?IGNORED_CLIENT_ID}, ?USERNAME, ?PASSWORD, true]),
    {ok, [{subscriber_id,
           {"mynewmount", <<"changed_client_id">>}}]} = vmq_plugin:all_till_ok(auth_on_register,
                      [?PEER, {?MOUNTPOINT, ?CHANGED_CLIENT_ID}, ?USERNAME, ?PASSWORD, true]),
    {ok, [{username, <<"changed_username">>}]} = vmq_plugin:all_till_ok(auth_on_register,
                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, ?CHANGED_USERNAME, ?PASSWORD, true]),
    deregister_hook(auth_on_register, ?ENDPOINT).

auth_on_register_cancel_on_close_test(_) ->
    register_hook(auth_on_register, ?ENDPOINT),
    Self = self(),
    _ = erlang:send_after(50, Self, {tcp_closed, make_ref()}),
    Start = erlang:monotonic_time(millisecond),
    {error, request_cancelled_client_closed} = vmq_plugin:all_till_ok(
        auth_on_register,
        [?PEER, {?MOUNTPOINT, ?CANCEL_CLIENT_ID}, ?USERNAME, ?PASSWORD, true]
    ),
    Elapsed = erlang:monotonic_time(millisecond) - Start,
    true = Elapsed < 3000,
    receive
        {tcp_closed, _} ->
            ok
    after 100 ->
        ct:fail(close_message_not_preserved)
    end,
    deregister_hook(auth_on_register, ?ENDPOINT).

auth_on_register_opts_test(_) ->
    register_hook(auth_on_register, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                        [?PEER, {?MOUNTPOINT, ?LISTENER_INFO_CLIENT_ID}, ?USERNAME, ?PASSWORD, true, ?OPTS]),
    deregister_hook(auth_on_register, ?ENDPOINT).

auth_on_register_null_opts_test(_) ->
    register_hook(auth_on_register, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                        [?PEER, {?MOUNTPOINT, ?LISTENER_INFO_NULLS_CLIENT_ID}, ?USERNAME, ?PASSWORD, true,
                         ?OPTS_NULLS]),
    deregister_hook(auth_on_register, ?ENDPOINT).

auth_on_register_unix_socket_opts_test(_) ->
    register_hook(auth_on_register, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_register,
                        [?PEER, {?MOUNTPOINT, ?LISTENER_INFO_UNIX_CLIENT_ID}, ?USERNAME, ?PASSWORD, true,
                         ?OPTS_UNIX_SOCKET]),
    deregister_hook(auth_on_register, ?ENDPOINT).

auth_on_publish_test(_) ->
    register_hook(auth_on_publish, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_publish,
                      [?USERNAME, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    {error, <<"not_allowed">>} = vmq_plugin:all_till_ok(auth_on_publish,
                      [?USERNAME, {?MOUNTPOINT, ?NOT_ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_publish,
                      [?USERNAME, {?MOUNTPOINT, ?IGNORED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    {ok, [{topic, [<<"rewritten">>, <<"topic">>]}]} = vmq_plugin:all_till_ok(auth_on_publish,
                      [?USERNAME, {?MOUNTPOINT, ?CHANGED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    deregister_hook(auth_on_publish, ?ENDPOINT).

auth_on_subscribe_test(_) ->
    register_hook(auth_on_subscribe, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [?USERNAME, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, [{?TOPIC, 1}]]),
    {error, <<"not_allowed">>} = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [?USERNAME, {?MOUNTPOINT, ?NOT_ALLOWED_CLIENT_ID}, [{?TOPIC, 1}]]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [?USERNAME, {?MOUNTPOINT, ?IGNORED_CLIENT_ID}, [{?TOPIC, 1}]]),
    {ok, [{[<<"rewritten">>, <<"topic">>], 2},
          {[<<"forbidden">>, <<"topic">>], not_allowed}]} = vmq_plugin:all_till_ok(auth_on_subscribe,
                      [?USERNAME, {?MOUNTPOINT, ?CHANGED_CLIENT_ID}, [{?TOPIC, 1}]]),
    deregister_hook(auth_on_subscribe, ?ENDPOINT).

on_register_test(_) ->
    register_hook(on_register, ?ENDPOINT),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_register,
                            [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self]),
    ok = exp_response(on_register_ok),
    deregister_hook(on_register, ?ENDPOINT).

on_publish_test(_) ->
    register_hook(on_publish, ?ENDPOINT),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_publish,
                           [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    ok = exp_response(on_publish_ok),
    deregister_hook(on_publish, ?ENDPOINT).

on_subscribe_test(_) ->
    register_hook(on_subscribe, ?ENDPOINT),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_subscribe,
                            [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, [{?TOPIC, 1},
                                                                       {?TOPIC, not_allowed}]]),
    ok = exp_response(on_subscribe_ok),
    deregister_hook(on_subscribe, ?ENDPOINT).

on_unsubscribe_test(_) ->
    register_hook(on_unsubscribe, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(on_unsubscribe,
                                [?USERNAME, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, [?TOPIC]]),
    {ok, [[<<"rewritten">>, <<"topic">>],
          [<<"anotherrewrittentopic">>]]} = vmq_plugin:all_till_ok(on_unsubscribe,
                      [?USERNAME, {?MOUNTPOINT, ?CHANGED_CLIENT_ID}, [?TOPIC]]),
    deregister_hook(on_unsubscribe, ?ENDPOINT).

on_deliver_test(_) ->
    register_hook(on_deliver, ?ENDPOINT),
    Self = pid_to_bin(self()),
    ok = vmq_plugin:all_till_ok(on_deliver,
                                [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    ok = exp_response(on_deliver_ok),
    deregister_hook(on_deliver, ?ENDPOINT).

%%%%%%%%%%%%%%%%%%%%%%%%% MQTT 5.0 tests %%%%%%%%%%%%%%%%%%%%%%%%%
auth_on_register_m5_test(_) ->
    register_hook(auth_on_register_m5, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, ?USERNAME, ?PASSWORD, true, #{} ]),
    {error, <<"not_allowed">>} = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [?PEER, {?MOUNTPOINT, ?NOT_ALLOWED_CLIENT_ID}, ?USERNAME, ?PASSWORD, true, #{}]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [?PEER, {?MOUNTPOINT, ?IGNORED_CLIENT_ID}, ?USERNAME, ?PASSWORD, true, #{}]),
    {ok, #{subscriber_id :=
           {"mynewmount", <<"changed_client_id">>}}} = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [?PEER, {?MOUNTPOINT, ?CHANGED_CLIENT_ID}, ?USERNAME, ?PASSWORD, true, #{}]),
    {ok, #{username := <<"changed_username">>}} = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, ?CHANGED_USERNAME, ?PASSWORD, true, #{}]),
    WantUserProps = [{<<"k1">>, <<"v1">>},
                     {<<"k1">>, <<"v2">>},
                     {<<"k2">>, <<"v2">>}],
    {ok, #{properties := #{?P_USER_PROPERTY := GotUserProps}}}
        = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [?PEER, {?MOUNTPOINT, ?WITH_PROPERTIES}, ?USERNAME, ?PASSWORD, true,
                       #{?P_SESSION_EXPIRY_INTERVAL => 5,
                         ?P_RECEIVE_MAX => 10,
                         ?P_TOPIC_ALIAS_MAX => 15,
                         ?P_REQUEST_RESPONSE_INFO => true,
                         ?P_REQUEST_PROBLEM_INFO => true,
                         ?P_USER_PROPERTY => WantUserProps}]),
    [] = WantUserProps -- GotUserProps,
    deregister_hook(auth_on_register_m5, ?ENDPOINT).

auth_on_register_m5_cancel_on_close_test(_) ->
    register_hook(auth_on_register_m5, ?ENDPOINT),
    Self = self(),
    _ = erlang:send_after(50, Self, {tcp_closed, make_ref()}),
    Start = erlang:monotonic_time(millisecond),
    {error, request_cancelled_client_closed} = vmq_plugin:all_till_ok(
        auth_on_register_m5,
        [?PEER, {?MOUNTPOINT, ?CANCEL_CLIENT_ID_M5}, ?USERNAME, ?PASSWORD, true, #{}]
    ),
    Elapsed = erlang:monotonic_time(millisecond) - Start,
    true = Elapsed < 3000,
    receive
        {tcp_closed, _} ->
            ok
    after 100 ->
        ct:fail(close_message_not_preserved)
    end,
    deregister_hook(auth_on_register_m5, ?ENDPOINT).

auth_on_register_m5_opts_test(_) ->
    register_hook(auth_on_register_m5, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_register_m5,
                      [?PEER, {?MOUNTPOINT, ?LISTENER_INFO_CLIENT_ID}, ?USERNAME, ?PASSWORD, true,
                       #{}, ?OPTS]),
    deregister_hook(auth_on_register_m5, ?ENDPOINT).


auth_on_publish_m5_test(_) ->
    register_hook(auth_on_publish_m5, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [?USERNAME, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    {error, <<"not_allowed">>} = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [?USERNAME, {?MOUNTPOINT, ?NOT_ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [?USERNAME, {?MOUNTPOINT, ?IGNORED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    {ok, #{topic := [<<"rewritten">>, <<"topic">>]}} = vmq_plugin:all_till_ok(auth_on_publish_m5,
                      [?USERNAME, {?MOUNTPOINT, ?CHANGED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    deregister_hook(auth_on_publish_m5, ?ENDPOINT).

auth_on_publish_m5_modify_props_test(_) ->
    register_hook(auth_on_publish_m5, ?ENDPOINT),
    Args = [?USERNAME, {?MOUNTPOINT, <<"modify_props">>}, 1, ?TOPIC, ?PAYLOAD, false,
            #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>},
                   {<<"k2">>, <<"v2">>}],
              ?P_CORRELATION_DATA => <<"correlation_data">>,
              ?P_RESPONSE_TOPIC => [<<"response">>,<<"topic">>],
              ?P_PAYLOAD_FORMAT_INDICATOR => utf8,
              ?P_CONTENT_TYPE => <<"content_type">>}],
    {ok, #{properties :=
          #{?P_USER_PROPERTY :=
                [{<<"k1">>, <<"v1">>},
                 {<<"k2">>, <<"v2">>},
                 {<<"k3">>, <<"v3">>}],
            ?P_CORRELATION_DATA := <<"modified_correlation_data">>,
            ?P_RESPONSE_TOPIC := [<<"modified_responsetopic">>],
            ?P_PAYLOAD_FORMAT_INDICATOR := undefined,
            ?P_CONTENT_TYPE := <<"modified_content_type">>}}}
        = vmq_plugin:all_till_ok(auth_on_publish_m5, Args),
    deregister_hook(auth_on_publish_m5, ?ENDPOINT).

auth_on_subscribe_m5_test(_) ->
    register_hook(auth_on_subscribe_m5, ?ENDPOINT),
    ok = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [?USERNAME, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID},
                       [{?TOPIC, {1,#{no_local => false,rap => false,
                                      retain_handling => send_retain}}}],
                       #{?P_USER_PROPERTY =>
                             [{<<"k1">>, <<"v1">>}],
                         ?P_SUBSCRIPTION_ID => [1,2,3]}]),
    {error, <<"not_allowed">>} = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [?USERNAME, {?MOUNTPOINT, ?NOT_ALLOWED_CLIENT_ID}, [{?TOPIC, 1}], #{}]),
    {error, plugin_chain_exhausted} = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [?USERNAME, {?MOUNTPOINT, ?IGNORED_CLIENT_ID}, [{?TOPIC, 1}], #{}]),
    {ok, #{topics := [{[<<"rewritten">>, <<"topic">>], {2, #{no_local := false,
                                                             rap := false,
                                                             retain_handling := send_retain}}},
                      {[<<"forbidden">>, <<"topic">>], 135}]}} = vmq_plugin:all_till_ok(auth_on_subscribe_m5,
                      [?USERNAME, {?MOUNTPOINT, ?CHANGED_CLIENT_ID}, [{?TOPIC, 1}], #{}]),
    deregister_hook(auth_on_subscribe_m5, ?ENDPOINT).

on_register_m5_test(_) ->
    register_hook(on_register_m5, ?ENDPOINT),
    Self = pid_to_bin(self()),
    UserProps = [{<<"k1">>, <<"v1">>}],
    Args = [?PEER, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, Self,
                       #{?P_SESSION_EXPIRY_INTERVAL => 5,
                         ?P_RECEIVE_MAX => 10,
                         ?P_TOPIC_ALIAS_MAX => 15,
                         ?P_REQUEST_RESPONSE_INFO => true,
                         ?P_REQUEST_PROBLEM_INFO => true,
                         ?P_USER_PROPERTY => UserProps}],
    [next] = vmq_plugin:all(on_register_m5, Args),
    ok = exp_response(on_register_m5_ok),
    deregister_hook(on_register_m5, ?ENDPOINT).

on_publish_m5_test(_) ->
    register_hook(on_publish_m5, ?ENDPOINT),
    Self = pid_to_bin(self()),
    Args = [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false,
            #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>},
                   {<<"k2">>, <<"v2">>}],
              ?P_CORRELATION_DATA => <<"correlation_data">>,
              ?P_RESPONSE_TOPIC => [<<"response">>,<<"topic">>],
              ?P_PAYLOAD_FORMAT_INDICATOR => utf8,
              ?P_CONTENT_TYPE => <<"content_type">>}],
    [next] = vmq_plugin:all(on_publish_m5, Args),
    ok = exp_response(on_publish_m5_ok),
    deregister_hook(on_publish_m5, ?ENDPOINT).

on_subscribe_m5_test(_) ->
    register_hook(on_subscribe_m5, ?ENDPOINT),
    Self = pid_to_bin(self()),
    Args =
        [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, [{?TOPIC, {1, #{no_local => false,
                                                                  rap => false,
                                                                  retain_handling => send_retain}}},
                                                   {?TOPIC, not_allowed}],
         #{?P_USER_PROPERTY =>
               [{<<"k1">>, <<"v1">>}],
           ?P_SUBSCRIPTION_ID => [1,2,3]}],
    [next] = vmq_plugin:all(on_subscribe_m5, Args),
    ok = exp_response(on_subscribe_m5_ok),
    deregister_hook(on_subscribe_m5, ?ENDPOINT).

on_unsubscribe_m5_test(_) ->
    register_hook(on_unsubscribe_m5, ?ENDPOINT),
    Args = [?USERNAME, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, [?TOPIC],
            #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>}]}],
    ok = vmq_plugin:all_till_ok(on_unsubscribe_m5, Args),
    {ok, #{topics := [[<<"rewritten">>, <<"topic">>]]}} = vmq_plugin:all_till_ok(on_unsubscribe_m5,
                      [?USERNAME, {?MOUNTPOINT, ?CHANGED_CLIENT_ID}, [?TOPIC], #{}]),
    deregister_hook(on_unsubscribe_m5, ?ENDPOINT).

on_deliver_m5_test(_) ->
    register_hook(on_deliver_m5, ?ENDPOINT),
    Self = pid_to_bin(self()),
    ok = vmq_plugin:all_till_ok(on_deliver_m5,
                                [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    ok = exp_response(on_deliver_m5_ok),
    deregister_hook(on_deliver_m5, ?ENDPOINT).

on_deliver_m5_modify_props_test(_) ->
    register_hook(on_deliver_m5, ?ENDPOINT),
    Self = pid_to_bin(self()),
    Args = [Self, {?MOUNTPOINT, <<"modify_props">>}, 1,  ?TOPIC, ?PAYLOAD, false,
            #{?P_USER_PROPERTY =>
                  [{<<"k1">>, <<"v1">>},
                   {<<"k2">>, <<"v2">>}],
              ?P_CORRELATION_DATA => <<"correlation_data">>,
              ?P_RESPONSE_TOPIC => [<<"response">>,<<"topic">>],
              ?P_PAYLOAD_FORMAT_INDICATOR => utf8,
              ?P_CONTENT_TYPE => <<"content_type">>}],
    {ok, #{properties :=
          #{?P_USER_PROPERTY :=
                [{<<"k1">>, <<"v1">>},
                 {<<"k2">>, <<"v2">>},
                 {<<"k3">>, <<"v3">>}],
            ?P_CORRELATION_DATA := <<"modified_correlation_data">>,
            ?P_RESPONSE_TOPIC := [<<"modified_responsetopic">>],
            ?P_PAYLOAD_FORMAT_INDICATOR := undefined,
            ?P_CONTENT_TYPE := <<"modified_content_type">>}}}
        = vmq_plugin:all_till_ok(on_deliver_m5, Args),

    ok = exp_response(on_deliver_m5_ok),
    deregister_hook(on_deliver_m5, ?ENDPOINT).

on_auth_m5_test(_) ->
    register_hook(on_auth_m5, ?ENDPOINT),
    register_hook(on_reauth_m5, ?ENDPOINT),
    {ok,
     #{reason_code := ?SUCCESS,
       authentication_data := <<"AUTH_DATA1">>}}
        = vmq_plugin:all_till_ok(on_auth_m5,
                                   [enhanced_auth_context(<<"AUTH_DATA0">>)]),
    {ok,
     #{reason_code := ?SUCCESS,
       authentication_data := <<"AUTH_REGISTERED">>,
       principal := #{username := <<"authenticated-webhook-user">>},
       registration := #{max_message_size := 2048}}}
        = vmq_plugin:all_till_ok(on_auth_m5,
                                  [enhanced_auth_context(<<"AUTH_REGISTRATION">>)]),
    {ok,
     #{reason_code := ?CONTINUE_AUTHENTICATION,
       authentication_data := <<"AUTH_CHALLENGE">>,
       plugin_state := #{vmq_webhooks_owner := {Endpoint, _},
                         remote_plugin_state := [{<<"step">>, <<"initial">>}]} = AuthState}}
        = vmq_plugin:all_till_ok(on_auth_m5,
                                  [enhanced_auth_context(<<"AUTH_CONTINUE">>)]),
    true = list_to_binary(?ENDPOINT) =:= Endpoint,
    {ok, #{reason_code := ?SUCCESS, authentication_data := <<"AUTH_FINAL">>}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [continuation_context(enhanced_auth_context(<<"AUTH_DATA2">>), AuthState)]),
    {error,
     #{reason_code := ?NOT_AUTHORIZED,
       reason_string := <<"rejected">>}}
        = vmq_plugin:all_till_ok(on_auth_m5,
                                  [enhanced_auth_context(<<"AUTH_REJECT">>)]),
    {ok, #{reason_code := ?SUCCESS, authentication_data := <<"AUTH_DATA1">>}} =
        vmq_plugin:all_till_ok(on_reauth_m5, [reauth_context(<<"AUTH_DATA0">>)]),
    {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
           authentication_data := <<"REAUTH_CHALLENGE">>,
           plugin_state := #{vmq_webhooks_owner := {Endpoint, _},
                             remote_plugin_state := [{<<"step">>, <<"reauth">>}]} = ReauthState}} =
        vmq_plugin:all_till_ok(on_reauth_m5,
          [reauth_context(<<"REAUTH_CONTINUE">>)]),
    {ok, #{reason_code := ?SUCCESS,
           authentication_data := <<"REAUTH_FINAL">>}} =
        vmq_plugin:all_till_ok(on_reauth_m5,
          [continuation_context(reauth_context(<<"REAUTH_DATA2">>), ReauthState)]),
    ok = clique:run(["vmq-admin", "webhooks", "deregister",
                     "hook=on_reauth_m5", "endpoint=" ++ ?ENDPOINT]),
    deregister_hook(on_auth_m5, ?ENDPOINT).

on_auth_m5_internal_owner_pinning_test(_) ->
    NextEndpoint = ?ENDPOINT ++ "/auth-next",
    OwnerEndpoint = ?ENDPOINT ++ "/auth-owner",
    register_hook(on_auth_m5, NextEndpoint),
    register_hook(on_auth_m5, OwnerEndpoint),

    {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
           plugin_state := #{vmq_webhooks_owner := {Owner, _},
                             remote_plugin_state := [{<<"owner">>, <<"selected">>}]} = State}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [enhanced_auth_context(<<"OWNER_START">>)]),
    true = Owner =:= list_to_binary(OwnerEndpoint),
    {ok, #{reason_code := ?SUCCESS,
           authentication_data := <<"OWNER_FINAL">>}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [continuation_context(enhanced_auth_context(<<"OWNER_FINISH">>), State)]),

    {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
           plugin_state := NextState}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [enhanced_auth_context(<<"PIN_NEXT_START">>)]),
    {error, pinned_webhook_returned_next} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [continuation_context(enhanced_auth_context(<<"PIN_NEXT">>), NextState)]),

    {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
           plugin_state := InvalidState}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [enhanced_auth_context(<<"PIN_INVALID_START">>)]),
    {error, invalid_modifiers} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [continuation_context(enhanced_auth_context(<<"PIN_INVALID">>), InvalidState)]),

    {error, #{reason_code := ?NOT_AUTHORIZED,
              reason_string := <<"selection failed">>}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [enhanced_auth_context(<<"SELECT_ERROR">>)]),

    {ok, #{reason_code := ?CONTINUE_AUTHENTICATION,
           plugin_state := UnavailableState}} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [enhanced_auth_context(<<"OWNER_START">>)]),
    ok = webhooks_handler:stop_endpoint_clear(),
    try
        {error, _} = vmq_plugin:all_till_ok(on_auth_m5,
          [continuation_context(
             enhanced_auth_context(<<"OWNER_FINISH">>), UnavailableState)])
    after
        {ok, _} = webhooks_handler:start_endpoint_clear(?HTTP_PORT)
    end,

    ok = vmq_webhooks_plugin:deregister_endpoint(
           list_to_binary(OwnerEndpoint), on_auth_m5),
    {error, pinned_webhook_disappeared} =
        vmq_plugin:all_till_ok(on_auth_m5,
          [continuation_context(
             enhanced_auth_context(<<"OWNER_FINISH">>), UnavailableState)]),
    ok = vmq_webhooks_plugin:deregister_endpoint(
           list_to_binary(NextEndpoint), on_auth_m5),
    [] = vmq_webhooks_plugin:all_hooks().

on_auth_m5_mqtt_flow_test(_) ->
    Port = 38889,
    vmq_server_cmd:listener_start(Port, [{allowed_protocol_versions, "5"}]),
    register_hook(on_auth_m5, ?ENDPOINT),
    register_hook(on_reauth_m5, ?ENDPOINT),
    register_hook(auth_on_register_m5, ?ENDPOINT),

    Props0 = #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
               ?P_AUTHENTICATION_DATA => <<"Client1">>},
    Connect = packetv5:gen_connect(<<"enhanced-webhook-client">>,
                                  [{username, ?USERNAME}, {properties, Props0}]),
    AuthIn = packetv5:gen_auth(?M5_CONTINUE_AUTHENTICATION,
                               #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                                 ?P_AUTHENTICATION_DATA => <<"Server1">>}),
    {ok, Socket} = packetv5:do_client_connect(Connect, AuthIn, [{port, Port}]),
    AuthOut = packetv5:gen_auth(?M5_CONTINUE_AUTHENTICATION,
                                #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                                  ?P_AUTHENTICATION_DATA => <<"Client2">>}),
    ok = gen_tcp:send(Socket, AuthOut),
    Connack = packetv5:gen_connack(0, ?M5_SUCCESS,
                                   #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                                     ?P_AUTHENTICATION_DATA => <<"ServerFinal">>}),
    ok = packetv5:expect_frame(Socket, Connack),

    ReauthOut1 = packetv5:gen_auth(
                   ?M5_REAUTHENTICATE,
                   #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                     ?P_AUTHENTICATION_DATA => <<"Reauth1">>}),
    ok = gen_tcp:send(Socket, ReauthOut1),
    ReauthIn1 = packetv5:gen_auth(
                  ?M5_CONTINUE_AUTHENTICATION,
                  #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                    ?P_AUTHENTICATION_DATA => <<"ReauthChallenge">>}),
    ok = packetv5:expect_frame(Socket, ReauthIn1),
    ReauthOut2 = packetv5:gen_auth(
                   ?M5_CONTINUE_AUTHENTICATION,
                   #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                     ?P_AUTHENTICATION_DATA => <<"Reauth2">>}),
    ok = gen_tcp:send(Socket, ReauthOut2),
    ReauthIn2 = packetv5:gen_auth(
                  ?M5_SUCCESS,
                  #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                    ?P_AUTHENTICATION_DATA => <<"ReauthFinal">>}),
    ok = packetv5:expect_frame(Socket, ReauthIn2),
    RejectionProperties = #{
        ?P_REASON_STRING => <<"rejected">>,
        ?P_USER_PROPERTY => [{<<"reason">>, <<"denied">>},
                             {<<"reason">>, <<"try later">>}]
    },
    RejectReauth = packetv5:gen_auth(
                     ?M5_REAUTHENTICATE,
                     #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                       ?P_AUTHENTICATION_DATA => <<"Reject">>}),
    ok = gen_tcp:send(Socket, RejectReauth),
    RejectDisconnect = packetv5:gen_disconnect(?M5_NOT_AUTHORIZED, RejectionProperties),
    ok = packetv5:expect_frame(Socket, RejectDisconnect),
    {error, closed} = gen_tcp:recv(Socket, 0, 1000),

    RejectConnect = packetv5:gen_connect(
                      <<"enhanced-webhook-client">>,
                      [{username, ?USERNAME},
                       {properties,
                        #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                          ?P_AUTHENTICATION_DATA => <<"Reject">>}}]),
    RejectConnack = packetv5:gen_connack(
                      0, ?M5_NOT_AUTHORIZED,
                      RejectionProperties),
    {ok, RejectSocket} = packetv5:do_client_connect(
                           RejectConnect, RejectConnack, [{port, Port}]),
    {error, closed} = gen_tcp:recv(RejectSocket, 0, 1000),

    InvalidConnect = packetv5:gen_connect(
                       <<"enhanced-webhook-client">>,
                       [{username, ?USERNAME},
                        {properties,
                         #{?P_AUTHENTICATION_METHOD => <<"AUTH_METHOD">>,
                           ?P_AUTHENTICATION_DATA => <<"InvalidReason">>}}]),
    InvalidConnack = packetv5:gen_connack(0, ?M5_IMPL_SPECIFIC_ERROR, #{}),
    {ok, InvalidSocket} = packetv5:do_client_connect(
                            InvalidConnect, InvalidConnack, [{port, Port}]),
    {error, closed} = gen_tcp:recv(InvalidSocket, 0, 1000),

    ok = vmq_webhooks_plugin:deregister_endpoint(
           list_to_binary(?ENDPOINT), auth_on_register_m5),
    ok = vmq_webhooks_plugin:deregister_endpoint(
           list_to_binary(?ENDPOINT), on_reauth_m5),
    ok = vmq_webhooks_plugin:deregister_endpoint(
           list_to_binary(?ENDPOINT), on_auth_m5),
    [] = vmq_webhooks_plugin:all_hooks(),
    {ok, _} = vmq_server_cmd:listener_stop(Port, "127.0.0.1", false).

enhanced_auth_context(AuthenticationData) ->
    #{
        version => 1,
        exchange => #{
            id => crypto:strong_rand_bytes(16),
            flow => initial_authentication,
            stage => connect,
            round => 0
        },
        client => #{
            subscriber_id => {?MOUNTPOINT, ?ALLOWED_CLIENT_ID},
            username => ?USERNAME
        },
        connection => #{
            peer => ?PEER,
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
    Context = enhanced_auth_context(AuthenticationData),
    Context#{exchange := #{
        id => crypto:strong_rand_bytes(16),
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

on_offline_message_test(_) ->
    register_hook(on_offline_message, ?ENDPOINT),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_offline_message, [{?MOUNTPOINT, Self}, 1, ?TOPIC, ?PAYLOAD, false]),
    ok = exp_response(on_offline_message_ok),
    deregister_hook(on_offline_message, ?ENDPOINT).

on_client_wakeup_test(_) ->
    register_hook(on_client_wakeup, ?ENDPOINT),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_client_wakeup, [{?MOUNTPOINT, Self}]),
    ok = exp_response(on_client_wakeup_ok),
    deregister_hook(on_client_wakeup, ?ENDPOINT).

on_client_offline_test(_) ->
    register_hook(on_client_offline, ?ENDPOINT),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_client_offline, [{?MOUNTPOINT, Self}]),
    ok = exp_response(on_client_offline_ok),
    deregister_hook(on_client_offline, ?ENDPOINT).

on_client_gone_test(_) ->
    register_hook(on_client_gone, ?ENDPOINT),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_client_gone, [{?MOUNTPOINT, Self}]),
    ok = exp_response(on_client_gone_ok),
    deregister_hook(on_client_gone, ?ENDPOINT).

on_session_expired_test(_) ->
    register_hook(on_session_expired, ?ENDPOINT),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_session_expired, [{?MOUNTPOINT, Self}]),
    ok = exp_response(on_session_expired_ok),
    deregister_hook(on_session_expired, ?ENDPOINT).

base64payload_test(_) ->
    ok = clique:run(["vmq-admin", "webhooks", "register",
                     "hook=auth_on_publish", "endpoint=" ++ ?ENDPOINT, "--base64payload=true"]),
    {ok, [{payload, ?PAYLOAD}]} =
        vmq_plugin:all_till_ok(
          auth_on_publish,
          [?USERNAME, {?MOUNTPOINT, ?BASE64_PAYLOAD_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    deregister_hook(auth_on_publish, ?ENDPOINT).


auth_on_publish_no_payload_test(_) ->
    ok = clique:run(["vmq-admin", "webhooks", "register",
                     "hook=auth_on_publish", "endpoint=" ++ ?ENDPOINT, "--no_payload=true", "--base64payload=true"]),
    ok = vmq_plugin:all_till_ok(
          auth_on_publish,
          [?USERNAME, {?MOUNTPOINT, ?NO_PAYLOAD_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false]),
    deregister_hook(auth_on_publish, ?ENDPOINT).

auth_on_publish_m5_no_payload_test(_) ->
    ok = clique:run(["vmq-admin", "webhooks", "register",
                     "hook=auth_on_publish_m5", "endpoint=" ++ ?ENDPOINT, "--no_payload=true"]),
    ok = vmq_plugin:all_till_ok(
          auth_on_publish_m5,
          [?USERNAME, {?MOUNTPOINT, ?NO_PAYLOAD_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    deregister_hook(auth_on_publish_m5, ?ENDPOINT).

auth_on_register_undefined_creds_test(_) ->
    register_hook(auth_on_register, ?ENDPOINT),
    Username = undefined,
    Password = undefined,
    ok = vmq_plugin:all_till_ok(auth_on_register,
                      [?PEER, {?MOUNTPOINT, <<"undefined_creds">>}, Username, Password, true]),
    deregister_hook(auth_on_register, ?ENDPOINT).

%% Test for https://github.com/vernemq/vernemq/issues/740
cli_allow_query_parameters_test(_) ->
    EndpointWithParams = ?ENDPOINT ++ "/hook?key=value",
    ok = register_hook(auth_on_register, EndpointWithParams),
    [] = deregister_hook(auth_on_register, EndpointWithParams).

pool_show_test(_) ->
    register_hook(on_session_expired, ?ENDPOINT),
    {ok, PoolMaxConn} = application:get_env(vmq_webhooks, pool_max_connections),
    [#{endpoint := ?ENDPOINT, in_use := 0, free := 0, max := PoolMaxConn}] =
        execute(["vmq-admin", "webhooks", "pool", "show"]),
    deregister_hook(on_session_expired, ?ENDPOINT).

%% pool_max_connections must cap concurrent requests, not just the idle
%% pool: Hackney otherwise limits a host:port to 50 concurrent requests.
pool_max_connections_concurrency_test(_) ->
    Concurrency = 60,
    {ok, OrigMaxConn} = application:get_env(vmq_webhooks, pool_max_connections),
    Counters = atomics:new(2, []),
    persistent_term:put(?CONCURRENCY_PROBE, {Counters, Concurrency}),
    ok = application:set_env(vmq_webhooks, pool_max_connections, Concurrency),
    Endpoint = ?ENDPOINT ++ "/concurrency",
    register_hook(auth_on_publish, Endpoint),
    try
        Self = self(),
        Args = [?USERNAME, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false],
        Callers = [spawn_link(fun() ->
                                      Self ! {self(), vmq_plugin:all_till_ok(auth_on_publish, Args)}
                              end)
                   || _ <- lists:seq(1, Concurrency)],
        [ok = receive {Caller, Res} -> Res after 10000 -> ct:fail({no_reply, Caller}) end
         || Caller <- Callers],
        1 = atomics:get(Counters, ?CONCURRENCY_REACHED)
    after
        deregister_hook(auth_on_publish, Endpoint),
        ok = application:set_env(vmq_webhooks, pool_max_connections, OrigMaxConn),
        persistent_term:erase(?CONCURRENCY_PROBE)
    end.

metrics_test(_) ->
    register_hook(on_session_expired, ?ENDPOINT),
    StartReqCntr = find_metric_value(webhooks_on_session_expired_requests),
    StartErrCntr = find_metric_value(webhooks_on_session_expired_errors),
    StartSentBytesCntr = find_metric_value(webhooks_on_session_expired_bytes_sent),
    Self = pid_to_bin(self()),
    [next] = vmq_plugin:all(on_session_expired, [{?MOUNTPOINT, Self}]),
    ok = exp_response(on_session_expired_ok),
    EndReqCntr = find_metric_value(webhooks_on_session_expired_requests),
    EndErrCntr = find_metric_value(webhooks_on_session_expired_errors),
    EndSentBytesCntr = find_metric_value(webhooks_on_session_expired_bytes_sent),
    1 = EndReqCntr - StartReqCntr,
    0 = EndErrCntr - StartErrCntr,
    true = (EndSentBytesCntr - StartSentBytesCntr) > 0,
    {ok, [{text, _Text}]} = vmq_server_cmd:metrics(),
    deregister_hook(on_session_expired, ?ENDPOINT).

auth_register_cancel_metrics_test(_) ->
    register_hook(auth_on_register, ?ENDPOINT),
    StartCancelled = find_metric_value(webhooks_auth_on_register_cancelled),
    StartTimeouts = find_metric_value(webhooks_auth_on_register_timeouts),
    StartElapsed = find_metric_value(webhooks_auth_on_register_elapsed_ms),
    Self = self(),
    _ = erlang:send_after(50, Self, {tcp_closed, make_ref()}),
    {error, request_cancelled_client_closed} = vmq_plugin:all_till_ok(
        auth_on_register,
        [?PEER, {?MOUNTPOINT, ?CANCEL_CLIENT_ID}, ?USERNAME, ?PASSWORD, true]
    ),
    EndCancelled = find_metric_value(webhooks_auth_on_register_cancelled),
    EndTimeouts = find_metric_value(webhooks_auth_on_register_timeouts),
    EndElapsed = find_metric_value(webhooks_auth_on_register_elapsed_ms),
    1 = EndCancelled - StartCancelled,
    0 = EndTimeouts - StartTimeouts,
    true = EndElapsed > StartElapsed,
    receive
        {tcp_closed, _} ->
            ok
    after 100 ->
        ct:fail(close_message_not_preserved)
    end,
    deregister_hook(auth_on_register, ?ENDPOINT).

auth_register_timeout_metrics_test(_) ->
    Endpoint = ?ENDPOINT ++ "/slow_chunks",
    register_hook(auth_on_register, Endpoint, ["--response_timeout=100"]),
    StartCancelled = find_metric_value(webhooks_auth_on_register_cancelled),
    StartTimeouts = find_metric_value(webhooks_auth_on_register_timeouts),
    StartElapsed = find_metric_value(webhooks_auth_on_register_elapsed_ms),
    Start = erlang:monotonic_time(millisecond),
    {error, timeout} = vmq_plugin:all_till_ok(
        auth_on_register,
        [?PEER, {?MOUNTPOINT, ?TIMEOUT_CLIENT_ID}, ?USERNAME, ?PASSWORD, true]
    ),
    Elapsed = erlang:monotonic_time(millisecond) - Start,
    true = Elapsed < 700,
    EndCancelled = find_metric_value(webhooks_auth_on_register_cancelled),
    EndTimeouts = find_metric_value(webhooks_auth_on_register_timeouts),
    EndElapsed = find_metric_value(webhooks_auth_on_register_elapsed_ms),
    0 = EndCancelled - StartCancelled,
    1 = EndTimeouts - StartTimeouts,
    true = EndElapsed > StartElapsed,
    deregister_hook(auth_on_register, Endpoint).

find_metric_value(Id) ->
    Metrics = vmq_metrics:metrics(),
    {value, {_MetricDef, Value}} = lists:search(fun({Metric, _V}) ->
        Metric#metric_def.id =:= Id
    end, Metrics),
    Value.

%% HTTPS Tests

%% Given a CA that signed the endpoint's server certificate, the webhook works
https_ca_test(Config) ->
    should_succeed(Config, #{}, #{cafile => cert_path(Config, "all-ca.crt")}).

%% Given a CA that dit not sign the endpoint's server certificate, the webhook fails
https_wrong_ca_test(Config) ->
    should_fail(Config, #{}, #{cafile => cert_path(Config, "test-fake-root-ca.crt")}).

%% Given a server (endpoint) certificate that has expired, the webhook fails
https_expired_server_cert_test(Config) ->
    should_fail(Config,
                #{certfile => cert_path(Config, "server-expired.crt")},
                #{cafile => cert_path(Config, "all-ca.crt")}).

%% Given a valid server (endpoint) certificate with a CN that does not match its hostname, the webhook fails
https_bad_server_cn_test(Config) ->
    should_fail(Config,
                #{certfile => cert_path(Config, "bad-cn-server.crt"),
                  keyfile => cert_path(Config, "bad-cn-server.key")},
                #{cafile => cert_path(Config, "all-ca.crt")}).

%% Authenticating to an endpoint with a client TLS certificate and the webhook works
https_client_cert_test(Config) ->
    ServerOpts = #{verify => verify_peer, fail_if_no_peer_cert => true},
    ClientOpts = #{cafile => cert_path(Config, "all-ca.crt"),
                   keyfile => cert_path(Config, "client.key"),
                   certfile => cert_path(Config, "client.crt")},
    should_succeed(Config, ServerOpts, ClientOpts).

%% Failing to provide a client certificate when required by the endpoint makes the webhook fail
https_missing_client_cert_fail_test(Config) ->
    should_fail(Config, #{verify => verify_peer, fail_if_no_peer_cert => true}, #{}).

%% An endpoint without a CRL available fails when requiring CRL checks
https_fails_with_no_crl_test(Config) ->
    should_fail(Config, #{}, #{use_crls => true}).

should_fail(Config, ServerOpts, ClientOpts) ->
    {didnt_receive_response, on_deliver_ok} = base_https_test(Config, ServerOpts, ClientOpts).

should_succeed(Config, ServerOpts, ClientOpts) ->
    ok = base_https_test(Config, ServerOpts, ClientOpts).

base_https_test(Config, ServerOpts, ClientSSLEnv) ->
    Opts = maps:merge(default_https_server_opts(Config), ServerOpts),
    ok = start_endpoint_tls(Opts),
    set_ssl_app_env(ClientSSLEnv),
    register_hook(on_deliver, ?HTTPS_ENDPOINT),
    Self = pid_to_bin(self()),
    _ = vmq_plugin:all_till_ok(on_deliver,
                                [Self, {?MOUNTPOINT, ?ALLOWED_CLIENT_ID}, 1, ?TOPIC, ?PAYLOAD, false, #{}]),
    ExpResponse = exp_response(on_deliver_ok),
    clear_ssl_app_env(),
    deregister_hook(on_deliver, ?HTTPS_ENDPOINT),
    webhooks_handler:stop_endpoint_tls(),
    ExpResponse.

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% helper functions
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%% If a test fails, we don't want subsequent tests
%% failing because the handler is already started.
start_endpoint_tls(Opts) ->
   % webhooks_handler:stop_endpoint_tls(),
    webhooks_handler:start_endpoint_tls(Opts).

https_port(Config) -> ?config(https_port, Config).

%% takes a default options map and adds those not set
default_https_server_opts(Config) ->
    default_https_server_opts(Config, #{}).

default_https_server_opts(Config, Opts) ->
    Defaults = #{port => ?HTTPS_PORT,
                 keyfile => cert_path(Config, "server.key"),
                 certfile => cert_path(Config, "server.crt"),
                 cacertfile => cert_path(Config, "all-ca.crt")},
    maps:merge(Defaults, Opts).

set_ssl_app_env(Opts) ->
    Defaults = #{use_crls => false,
                 tls_version => 'tlsv1.2',
                 depth => 100},
    SSLEnv = maps:merge(Defaults, Opts),
    maps:map(fun (K,V) -> application:set_env(vmq_webhooks, K, V) end, SSLEnv).

clear_ssl_app_env() ->
    Keys = [cafile, certfile, keyfile, password, depth, tls_version],
    [application:unset_env(vmq_webhooks, Key)|| Key <- Keys].

cert_path(Config, Filename) ->
    CertsDir = ?config(certs_dir, Config),
    FullCertPath = filename:join([CertsDir, "ssl", Filename]),
    true = vmq_schema_util:file_is_pem_content(FullCertPath),
    FullCertPath.

register_hook(Hook, Endpoint) ->
    register_hook(Hook, Endpoint, []).

register_hook(Hook, Endpoint, Opts) ->
    ok = clique:run(["vmq-admin", "webhooks", "register",
                     "hook=" ++ atom_to_list(Hook), "endpoint=" ++ Endpoint, "--base64payload=false"] ++ Opts).

deregister_hook(Hook, Endpoint) ->
    ok = clique:run(["vmq-admin", "webhooks", "deregister",
                     "hook=" ++ atom_to_list(Hook), "endpoint=" ++ Endpoint]),
    [] = vmq_webhooks_plugin:all_hooks().

execute(Cmd) ->
    M0 = clique_command:match(Cmd),
    M1 = clique_parser:parse(M0),
    M2 = clique_parser:extract_global_flags(M1),
    M3 = clique_parser:validate(M2),
    {[{table, Res}], _, _} = clique_command:run(M3),
    [maps:from_list(Res1) || Res1 <- Res].

pid_to_bin(Pid) ->
    list_to_binary(lists:flatten(io_lib:format("~p", [Pid]))).

exp_response(Exp) ->
    receive
        Exp -> ok;
        Got -> {received, Got, expected, Exp}
    after
        1000 ->
            {didnt_receive_response, Exp}
    end.

exp_nothing(Timeout) ->
    receive
        Got ->
            {received, Got, expected, nothing}
    after
        Timeout ->
            ok
    end.
