-module(vmq_grpc_SUITE).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("public_key/include/public_key.hrl").
-include_lib("vernemq_dev/include/vernemq_dev.hrl").
-include_lib("vmq_commons/include/vmq_types.hrl").

-compile([export_all, nowarn_export_all]).

-define(SID, {"", <<"client">>}).
-define(PEER, {{127, 0, 0, 1}, 12345}).
-define(TIMEOUT, 500).
-define(EXHAUSTED, {error, plugin_chain_exhausted}).

%%%===================================================================
%%% Common Test callbacks
%%%===================================================================
init_per_suite(Config) ->
    {ok, StartedApps} = application:ensure_all_started([vmq_server, h2]),
    [{started_apps, StartedApps} | Config].

end_per_suite(Config) ->
    application:unload(vmq_grpc),
    _ = [application:stop(App) || App <- proplists:get_value(started_apps, Config)],
    ok.

init_per_group(mqtt, Config) ->
    {ok, Socket} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Socket),
    ok = gen_tcp:close(Socket),
    ok = vmq_config:set_env(allow_anonymous, false, false),
    {ok, _} = vmq_server_cmd:listener_start(Port, [{allowed_protocol_versions, "3,4,5"}]),
    [{port, Port} | Config];
init_per_group(_Group, Config) ->
    Config.

end_per_group(mqtt, Config) ->
    {ok, _} = vmq_server_cmd:listener_stop(?config(port, Config), "127.0.0.1", false),
    ok;
end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(_Case, Config) ->
    load_app(),
    Defaults = [
        {user_hooks, []},
        {pool_size, 2},
        {max_pending_requests, 1000},
        {max_queued_events, 10000},
        {cache_size, 32},
        {verify_peer, true},
        {cafile, ""},
        {certfile, ""},
        {keyfile, ""}
    ],
    _ = [application:set_env(vmq_grpc, K, V) || {K, V} <- Defaults],
    _ = erase(),
    Config.

end_per_testcase(_Case, _Config) ->
    _ = vmq_plugin_mgr:disable_plugin(vmq_grpc),
    case erase(service) of
        undefined -> ok;
        Server -> vmq_grpc_test_service:stop(Server)
    end,
    ok.

all() ->
    [
        {group, decisions},
        {group, notifications},
        {group, failures},
        {group, connection},
        {group, configuration},
        {group, mqtt}
    ].

groups() ->
    [
        {decisions, [
            only_registered_hooks_are_called,
            register_request,
            register_request_m5,
            register_modifiers,
            register_errors_m5,
            publish_request,
            publish_modifiers,
            publish_modifiers_keep_properties,
            publish_topic_filter,
            publish_without_payload,
            publish_large_payload,
            subscribe_request,
            subscribe_partially,
            subscribe_rewrites_topics,
            several_endpoints,
            cache,
            cache_is_per_client,
            cache_is_not_for_changed_messages,
            cache_size,
            cache_expires
        ]},
        {notifications, [
            events,
            events_m5,
            event_without_payload,
            event_topic_filter,
            events_are_batched_in_order,
            events_wait_for_the_service,
            events_are_dropped_and_counted,
            failed_batch_is_counted,
            large_events
        ]},
        {failures, [
            on_error_deny,
            on_error_next,
            unreachable_service,
            invalid_modifiers,
            timeout_leaves_no_messages,
            overload_fails_fast,
            non_utf8_username
        ]},
        {connection, [
            service_restart,
            goaway,
            silent_service,
            stream_limit,
            latency,
            many_concurrent_calls,
            metrics,
            tls,
            tls_untrusted_server
        ]},
        {configuration, [
            endpoints,
            options,
            registration,
            registration_survives_crash,
            configured_hooks,
            cli,
            schema
        ]},
        {mqtt, [
            mqtt_v4,
            mqtt_v5,
            mqtt_v5_reason_codes,
            mqtt_v5_session_expiry,
            mqtt_events
        ]}
    ].

%%%===================================================================
%%% Decisions
%%%===================================================================
only_registered_hooks_are_called(_) ->
    start([auth_on_publish], fun(_, _) -> ok() end),
    ?assertEqual(?EXHAUSTED, register_client()),
    ?assertEqual(?EXHAUSTED, publish_m5([<<"a">>])),
    ?assertEqual(?EXHAUSTED, subscribe([{[<<"a">>], 0}])),
    _ = vmq_plugin:all(on_client_gone, [?SID]),
    recv_none(),
    ok = publish([<<"a">>]).

register_request(_) ->
    start([auth_on_register], fun(_, #{password := P}) ->
        case P of
            <<"secret">> -> ok();
            _ -> deny()
        end
    end),
    Password = credentials_obfuscation:encrypt(<<"secret">>),
    Args = [?PEER, {"mp", <<"client">>}, <<"user">>, Password, true],
    ok = vmq_plugin:all_till_ok(auth_on_register, Args),
    ?assertEqual(
        #{
            peer => #{address => <<"127.0.0.1">>, port => 12345},
            client =>
                #{mountpoint => <<"mp">>, client_id => <<"client">>, username => <<"user">>},
            password => <<"secret">>,
            clean_session => true
        },
        recv('AuthOnRegister')
    ),
    Opts = #{
        listener_addr => {0, 0, 0, 0},
        listener_port => 8883,
        listener_type => mqtts,
        client_cert => <<1, 2, 255>>,
        tls_sni => undefined
    },
    ok = vmq_plugin:all_till_ok(auth_on_register, Args ++ [Opts]),
    #{connection := Connection} = recv('AuthOnRegister'),
    ?assertEqual(
        #{
            listener_address => <<"0.0.0.0">>,
            listener_port => 8883,
            listener_type => <<"mqtts">>,
            client_cert => <<1, 2, 255>>
        },
        Connection
    ),
    %% "no password" isn't the same as an empty one
    ok = set_handler(fun(_, _) -> deny() end),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_register, [
        ?PEER, ?SID, undefined, undefined, true
    ]),
    #{client := Client} = Req = recv('AuthOnRegister'),
    ?assertNot(is_map_key(username, Client)),
    ?assertNot(is_map_key(password, Req)).

register_request_m5(_) ->
    start([auth_on_register_m5], fun(_, _) -> ok() end),
    Props = #{
        ?P_SESSION_EXPIRY_INTERVAL => 60,
        ?P_RECEIVE_MAX => 10,
        ?P_REQUEST_PROBLEM_INFO => true,
        ?P_USER_PROPERTY => [{<<"k">>, <<"v">>}, {<<"k">>, <<"w">>}]
    },
    Args = [?PEER, ?SID, <<"user">>, <<"secret">>, true, Props],
    ok = vmq_plugin:all_till_ok(auth_on_register_m5, Args),
    #{properties := Properties, clean_start := true} = recv('AuthOnRegisterM5'),
    ?assertEqual(
        #{
            session_expiry_interval => 60,
            receive_max => 10,
            request_problem_info => true,
            user_property => [
                #{name => <<"k">>, value => <<"v">>}, #{name => <<"k">>, value => <<"w">>}
            ]
        },
        Properties
    ),
    ok = vmq_plugin:all_till_ok(auth_on_register_m5, Args ++ [#{listener_port => 1883}]),
    ?assertMatch(#{connection := #{listener_port := 1883}}, recv('AuthOnRegisterM5')).

register_modifiers(_) ->
    Mods = #{
        mountpoint => <<"tenant">>,
        max_message_size => 1000,
        shared_subscription_policy => <<"local_only">>,
        max_offline_messages => 0
    },
    start([auth_on_register, auth_on_register_m5], fun
        ('AuthOnRegister', _) -> ok(Mods#{clean_session => false});
        ('AuthOnRegisterM5', _) -> ok(Mods#{clean_start => false, session_expiry_interval => 60})
    end),
    Common = #{
        subscriber_id => {"tenant", <<"client">>},
        max_message_size => 1000,
        shared_subscription_policy => local_only,
        max_offline_messages => 0
    },
    {ok, Modifiers} = register_client(),
    ?assertEqual(Common#{clean_session => false}, maps:from_list(Modifiers)),
    {ok, ModifiersM5} = register_client_m5(),
    ?assertEqual(
        Common#{
            clean_start => false, session_expiry_interval => 60, cleanup_on_disconnect => false
        },
        ModifiersM5
    ).

register_errors_m5(_) ->
    start([auth_on_register_m5], fun(_, _) -> deny(16#86) end),
    {error, #{reason_code := ?BAD_USERNAME_OR_PASSWORD}} = register_client_m5(),
    _ = [
        begin
            set_handler(fun(_, _) -> deny(Code) end),
            ?assertEqual({error, #{reason_code => ?NOT_AUTHORIZED}}, register_client_m5())
        end
     || %% also what MQTT doesn't have for a CONNACK
        Code <- [0, 16#87, 16#99, 1234]
    ],
    ok.

publish_request(_) ->
    start([auth_on_publish, auth_on_publish_m5], fun
        (_, #{message := #{topic := <<"a/b">>}}) -> ok();
        (_, _) -> deny(16#97)
    end),
    ok = publish([<<"a">>, <<"b">>]),
    ?assertEqual(
        #{
            client => #{mountpoint => <<>>, client_id => <<"client">>, username => <<"user">>},
            message => #{qos => 1, topic => <<"a/b">>, payload => <<"payload">>, retain => true}
        },
        maps:with([client, message], recv('AuthOnPublish'))
    ),
    {error, not_authorized} = publish([<<"c">>]),
    Props = #{
        ?P_PAYLOAD_FORMAT_INDICATOR => utf8,
        ?P_MESSAGE_EXPIRY_INTERVAL => 5,
        ?P_CONTENT_TYPE => <<"text">>,
        ?P_RESPONSE_TOPIC => [<<"r">>, <<"s">>],
        ?P_CORRELATION_DATA => <<255>>,
        ?P_USER_PROPERTY => [{<<"k">>, <<"v">>}],
        ?P_TOPIC_ALIAS => 3
    },
    ok = publish_m5([<<"a">>, <<"b">>], Props),
    ?assertMatch(
        #{
            properties := #{
                payload_is_utf8 := true,
                message_expiry_interval := 5,
                content_type := <<"text">>,
                response_topic := <<"r/s">>,
                correlation_data := <<255>>,
                user_property := [#{name := <<"k">>, value := <<"v">>}],
                topic_alias := 3
            }
        },
        recv('AuthOnPublishM5')
    ),
    {error, #{reason_code := ?QUOTA_EXCEEDED}} = publish_m5([<<"c">>]).

publish_modifiers(_) ->
    Mods = #{
        topic => <<"new/topic">>,
        payload => <<>>,
        qos => 0,
        retain => false,
        mountpoint => <<"mp">>,
        throttle_ms => 100
    },
    start([auth_on_publish, auth_on_publish_m5], fun(_, _) -> ok(Mods) end),
    Expected = #{
        topic => [<<"new">>, <<"topic">>],
        payload => <<>>,
        qos => 0,
        retain => false,
        mountpoint => "mp",
        throttle => 100
    },
    {ok, Modifiers} = publish([<<"a">>]),
    ?assertEqual(Expected, maps:from_list(Modifiers)),
    ?assertEqual({ok, Expected}, publish_m5([<<"a">>])).

publish_modifiers_keep_properties(_) ->
    New = #{content_type => <<"new">>, response_topic => <<"r">>, payload_is_utf8 => false},
    start([auth_on_publish_m5], fun(_, _) -> ok(#{properties => New}) end),
    Old = #{?P_CONTENT_TYPE => <<"old">>, ?P_USER_PROPERTY => [{<<"k">>, <<"v">>}]},
    ?assertEqual(
        {ok, #{
            properties => Old#{
                ?P_CONTENT_TYPE => <<"new">>,
                ?P_RESPONSE_TOPIC => [<<"r">>],
                ?P_PAYLOAD_FORMAT_INDICATOR => unspecified
            }
        }},
        publish_m5([<<"a">>], Old)
    ).

publish_topic_filter(_) ->
    start([{auth_on_publish, #{topics => ["a/#", <<"b/+">>]}}], fun(_, _) -> ok() end),
    ?EXHAUSTED = publish([<<"c">>]),
    ?EXHAUSTED = publish([<<"b">>, <<"1">>, <<"2">>]),
    recv_none(),
    ok = publish([<<"a">>, <<"1">>, <<"2">>]),
    ok = publish([<<"b">>, <<"1">>]).

publish_without_payload(_) ->
    start([{auth_on_publish, #{no_payload => true}}], fun(_, _) -> ok() end),
    ok = publish([<<"a">>]),
    #{message := Message} = recv('AuthOnPublish'),
    ?assertEqual(<<>>, maps:get(payload, Message, <<>>)).

publish_large_payload(_) ->
    start([{auth_on_publish, #{response_timeout => 10000}}], fun(_, #{message := #{payload := P}}) ->
        ok(#{payload => <<P/binary, "!">>})
    end),
    Payload = crypto:strong_rand_bytes(3 * 1024 * 1024),
    {ok, [{payload, New}]} = vmq_plugin:all_till_ok(auth_on_publish, [
        <<"user">>, ?SID, 0, [<<"a">>], Payload, false
    ]),
    ?assert(<<Payload/binary, "!">> =:= New).

subscribe_request(_) ->
    start([auth_on_subscribe, auth_on_subscribe_m5], fun(_, _) -> ok() end),
    ok = subscribe([{[<<"a">>, <<"+">>], 1}, {[<<"$share">>, <<"g">>, <<"b">>], 0}]),
    #{topics := [First, Second]} = recv('AuthOnSubscribe'),
    ?assertMatch(#{topic := <<"a/+">>, qos := 1}, First),
    ?assertMatch(#{topic := <<"$share/g/b">>}, Second),
    SubOpts = #{no_local => true, rap => true, retain_handling => dont_send, sub_id => 7},
    ok = vmq_plugin:all_till_ok(auth_on_subscribe_m5, [
        <<"user">>, ?SID, [{[<<"a">>], {2, SubOpts}}], #{?P_SUBSCRIPTION_ID => [7]}
    ]),
    ?assertMatch(
        #{
            topics := [
                #{
                    topic := <<"a">>,
                    qos := 2,
                    no_local := true,
                    retain_as_published := true,
                    retain_handling := 2
                }
            ],
            properties := #{subscription_id := [7]}
        },
        recv('AuthOnSubscribeM5')
    ),
    set_handler(fun(_, _) -> deny(16#97) end),
    {error, not_authorized} = subscribe([{[<<"a">>], 0}]),
    {error, ?QUOTA_EXCEEDED} = subscribe_m5([{[<<"a">>], {0, #{}}}]).

subscribe_partially(_) ->
    start([auth_on_subscribe, auth_on_subscribe_m5], fun(_, #{topics := Topics}) ->
        ok(#{
            topics => [
                case T of
                    #{topic := <<"no">>} -> #{result => {refused, #{}}};
                    #{topic := <<"quota">>} -> #{result => {refused, #{reason_code => 16#97}}};
                    _ -> #{result => {granted, T}}
                end
             || T <- Topics
            ]
        })
    end),
    ok = subscribe([{[<<"a">>], 1}, {[<<"b">>], 0}]),
    {ok, [{[<<"a">>], 1}, {[<<"no">>], not_allowed}]} =
        subscribe([{[<<"a">>], 1}, {[<<"no">>], 1}]),
    Opts = #{no_local => false, rap => true, retain_handling => send_retain, sub_id => 7},
    {ok, #{
        topics := [
            {[<<"no">>], not_allowed}, {[<<"quota">>], quota_exceeded}, {[<<"a">>], {1, Opts}}
        ]
    }} = subscribe_m5([{[T], {1, Opts}} || T <- [<<"no">>, <<"quota">>, <<"a">>]]).

subscribe_rewrites_topics(_) ->
    start([auth_on_subscribe, auth_on_subscribe_m5], fun(_, _) ->
        ok(#{topics => [#{result => {granted, #{topic => <<"new/#">>, qos => 1}}}]})
    end),
    {ok, [{[<<"new">>, <<"#">>], 1}]} = subscribe([{[<<"a">>], 2}]),
    {ok, #{topics := [{[<<"new">>, <<"#">>], {1, #{sub_id := 7, rap := false}}}]}} =
        subscribe_m5([{[<<"a">>], {2, #{sub_id => 7, rap => true}}}]).

several_endpoints(_) ->
    start([auth_on_register], fun(_, _) -> next() end),
    First = get(service),
    ?EXHAUSTED = register_client(),
    _ = recv('AuthOnRegister'),
    start_service(0, fun(_, _) -> ok() end),
    ok = vmq_grpc_registry:register_endpoint(url("http"), auth_on_register, #{}),
    wait_until(fun() -> vmq_grpc_client:connections() =:= 4 end),
    ok = register_client(),
    %% both were asked
    _ = recv('AuthOnRegister'),
    _ = recv('AuthOnRegister'),
    recv_none(),
    vmq_grpc_test_service:stop(First).

cache(_) ->
    start([auth_on_publish, auth_on_subscribe], fun
        (_, #{message := #{topic := <<"a">>}}) -> (ok())#{max_age => 60};
        (_, #{message := _}) -> (deny())#{max_age => 60};
        (_, _) -> (ok())#{max_age => 60}
    end),
    _ = [ok = publish([<<"a">>]) || _ <- lists:seq(1, 10)],
    _ = recv('AuthOnPublish'),
    recv_none(),
    %% refusals as well
    _ = [{error, not_authorized} = publish([<<"b">>]) || _ <- lists:seq(1, 10)],
    _ = recv('AuthOnPublish'),
    recv_none(),
    %% another QoS is another question
    ok = vmq_plugin:all_till_ok(auth_on_publish, [<<"user">>, ?SID, 2, [<<"a">>], <<>>, true]),
    _ = recv('AuthOnPublish'),
    _ = [ok = subscribe([{[<<"a">>], 0}]) || _ <- lists:seq(1, 10)],
    _ = recv('AuthOnSubscribe'),
    recv_none(),
    ?assertEqual(27, metric(grpc_cache_hits)).

cache_is_per_client(_) ->
    start([auth_on_publish], fun(_, #{client := #{username := U}}) ->
        case U of
            <<"user">> -> (ok())#{max_age => 60};
            _ -> deny()
        end
    end),
    ok = publish([<<"a">>]),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_publish, [
        <<"other">>, ?SID, 1, [<<"a">>], <<"payload">>, true
    ]).

cache_is_not_for_changed_messages(_) ->
    start([auth_on_publish], fun(_, _) -> (ok(#{payload => <<"new">>}))#{max_age => 60} end),
    {ok, _} = publish([<<"a">>]),
    _ = recv('AuthOnPublish'),
    {ok, _} = publish([<<"a">>]),
    _ = recv('AuthOnPublish').

cache_size(_) ->
    application:set_env(vmq_grpc, cache_size, 3),
    start([auth_on_publish], fun(_, _) -> (ok())#{max_age => 60} end),
    _ = [ok = publish([integer_to_binary(I)]) || I <- lists:seq(1, 10)],
    ?assertEqual(3, map_size(get(vmq_grpc_cache))).

cache_expires(_) ->
    start([auth_on_publish], fun(_, _) -> (ok())#{max_age => 1} end),
    ok = publish([<<"a">>]),
    _ = recv('AuthOnPublish'),
    timer:sleep(2000),
    ok = publish([<<"a">>]),
    _ = recv('AuthOnPublish').

%%%===================================================================
%%% Notifications
%%%===================================================================
events(_) ->
    start(notifications(), fun(_, _) -> #{} end),
    Before = erlang:system_time(millisecond),
    _ = vmq_plugin:all(on_register, [?PEER, ?SID, <<"user">>]),
    #{time_ms := Time, client := Client, event := Registered} = recv_event(),
    ?assert(Time >= Before andalso Time =< erlang:system_time(millisecond)),
    ?assertEqual(
        #{mountpoint => <<>>, client_id => <<"client">>, username => <<"user">>}, Client
    ),
    ?assertMatch({on_register, #{peer := #{port := 12345}}}, Registered),
    _ = vmq_plugin:all(on_publish, [<<"user">>, ?SID, 1, [<<"a">>, <<"b">>], <<"p">>, true]),
    ?assertEqual(
        {on_publish, #{qos => 1, topic => <<"a/b">>, payload => <<"p">>, retain => true}},
        event()
    ),
    %% only what was granted
    _ = vmq_plugin:all(on_subscribe, [
        <<"user">>, ?SID, [{[<<"a">>], 1}, {[<<"b">>], not_allowed}]
    ]),
    ?assertMatch({on_subscribe, #{topics := [#{topic := <<"a">>, qos := 1}]}}, event()),
    _ = vmq_plugin:all(on_topic_unsubscribed, [?SID, [[<<"a">>], [<<"b">>, <<"#">>]]]),
    ?assertMatch({on_topic_unsubscribed, #{topics := [<<"a">>, <<"b/#">>]}}, event()),
    _ = vmq_plugin:all(on_topic_unsubscribed, [?SID, all_topics]),
    ?assertMatch({on_topic_unsubscribed, #{all_topics := true}}, event()),
    _ = vmq_plugin:all(on_offline_message, [?SID, 2, [<<"a">>], <<"p">>, false]),
    ?assertMatch({on_offline_message, #{qos := 2, payload := <<"p">>}}, event()),
    _ = vmq_plugin:all(on_message_drop, [
        ?SID, fun() -> {[<<"a">>], 1, <<"p">>, #{?P_CONTENT_TYPE => <<"t">>}} end, queue_full
    ]),
    ?assertMatch(
        {on_message_drop, #{
            reason := 'QUEUE_FULL',
            topic := <<"a">>,
            payload := <<"p">>,
            properties := #{content_type := <<"t">>}
        }},
        event()
    ),
    _ = vmq_plugin:all(on_message_drop, [?SID, fun() -> error end, expired]),
    ?assertMatch({on_message_drop, #{reason := 'EXPIRED'}}, event()),
    _ = [
        begin
            _ = vmq_plugin:all(Hook, [?SID]),
            #{client := C, event := {Name, _}} = recv_event(),
            ?assertEqual(Hook, Name),
            ?assertNot(is_map_key(username, C))
        end
     || Hook <- [on_client_wakeup, on_client_offline, on_client_gone, on_session_expired]
    ],
    ok.

events_m5(_) ->
    start(notifications(), fun(_, _) -> #{} end),
    _ = vmq_plugin:all(on_register_m5, [
        ?PEER, ?SID, undefined, #{?P_SESSION_EXPIRY_INTERVAL => 5}
    ]),
    ?assertMatch(
        {on_register_m5, #{properties := #{session_expiry_interval := 5}}}, event()
    ),
    _ = vmq_plugin:all(on_publish_m5, [
        <<"user">>, ?SID, 1, [<<"a">>], <<"p">>, false, #{?P_CONTENT_TYPE => <<"t">>}
    ]),
    ?assertMatch(
        {on_publish_m5, #{
            message := #{topic := <<"a">>}, properties := #{content_type := <<"t">>}
        }},
        event()
    ),
    _ = vmq_plugin:all(on_subscribe_m5, [
        <<"user">>, ?SID, [{[<<"a">>], {1, #{no_local => true}}}, {[<<"b">>], {135, #{}}}], #{}
    ]),
    ?assertMatch(
        {on_subscribe_m5, #{topics := [#{topic := <<"a">>, no_local := true}]}}, event()
    ).

event_without_payload(_) ->
    start([{on_publish, #{no_payload => true}}], fun(_, _) -> #{} end),
    _ = vmq_plugin:all(on_publish, [<<"user">>, ?SID, 1, [<<"a">>], <<"p">>, false]),
    {on_publish, Message} = event(),
    ?assertEqual(<<>>, maps:get(payload, Message, <<>>)).

event_topic_filter(_) ->
    start([{on_publish, #{topics => ["a/#"]}}, {on_message_drop, #{topics => ["a/#"]}}], fun(_, _) ->
        #{}
    end),
    Publish = fun(T) ->
        vmq_plugin:all(on_publish, [<<"user">>, ?SID, 1, T, <<"p">>, false])
    end,
    _ = Publish([<<"b">>]),
    _ = vmq_plugin:all(on_message_drop, [?SID, fun() -> {[<<"b">>], 1, <<>>, #{}} end, expired]),
    recv_none(),
    _ = Publish([<<"a">>, <<"b">>]),
    ?assertMatch({on_publish, #{topic := <<"a/b">>}}, event()).

events_are_batched_in_order(_) ->
    start([on_publish], fun(_, _) ->
        timer:sleep(50),
        #{}
    end),
    N = 3000,
    _ = [notify_publish(integer_to_binary(I)) || I <- lists:seq(1, N)],
    Batches = recv_batches(N, []),
    Payloads = [
        binary_to_integer(P)
     || #{events := Events} <- Batches, #{event := {_, #{payload := P}}} <- Events
    ],
    ?assertEqual(lists:seq(1, N), Payloads),
    %% the first ones at once, the others with what came in the meantime
    ?assert(length(maps:get(events, hd(Batches))) < 1000),
    ?assert(length(Batches) =< 6, length(Batches)),
    ?assert(lists:all(fun(#{events := E}) -> length(E) =< 1000 end, Batches)),
    ?assertEqual(atom_to_binary(node()), maps:get(node, hd(Batches))),
    wait_until(fun() -> metric(grpc_events_sent) =:= N end),
    ?assertEqual(0, metric(grpc_events_dropped)).

events_wait_for_the_service(_) ->
    start([on_publish], fun(_, _) -> #{} end),
    Port = vmq_grpc_test_service:port(get(service)),
    stop_service(),
    wait_until(fun() -> vmq_grpc_client:connections() =:= 0 end),
    _ = [notify_publish(integer_to_binary(I)) || I <- lists:seq(1, 10)],
    recv_none(),
    start_service(Port, fun(_, _) -> #{} end),
    Batches = recv_batches(10, []),
    ?assertEqual(0, lists:sum([maps:get(dropped, B, 0) || B <- Batches])).

events_are_dropped_and_counted(_) ->
    application:set_env(vmq_grpc, max_queued_events, 10),
    Self = self(),
    start([on_publish], fun(_, _) ->
        Self ! {handler, self()},
        receive
            continue -> #{}
        end
    end),
    notify_publish(<<"p">>),
    Pid =
        receive
            {handler, P} -> P
        after 5000 -> ct:fail(not_called)
        end,
    {Time, _} = timer:tc(fun() -> [notify_publish(<<"p">>) || _ <- lists:seq(1, 99)] end),
    %% nobody waited
    ?assert(Time < 500000, Time),
    %% one is on its way, and 9 wait
    ?assertEqual(90, metric(grpc_events_dropped)),
    set_handler(fun(_, _) -> #{} end),
    Pid ! continue,
    Batches = recv_batches(10, []),
    ?assertEqual(90, lists:sum([maps:get(dropped, B, 0) || B <- Batches])),
    %% there's room again, and they are only reported once
    notify_publish(<<"p">>),
    ?assertMatch([#{dropped := 0}], [maps:merge(#{dropped => 0}, B) || B <- recv_batches(1, [])]).

failed_batch_is_counted(_) ->
    start([on_publish], fun(_, _) -> {grpc_status, 13} end),
    notify_publish(<<"p">>),
    wait_until(fun() -> metric(grpc_event_batch_errors) =:= 1 end),
    ?assertEqual(1, metric(grpc_events_dropped)),
    _ = recv('Notify'),
    set_handler(fun(_, _) -> #{} end),
    notify_publish(<<"q">>),
    ?assertMatch(#{dropped := 1, events := [_]}, recv('Notify')).

large_events(_) ->
    %% The size of the queue doesn't keep out a single one
    application:set_env(vmq_grpc, max_queued_bytes, 1000),
    start([on_publish], fun(_, _) -> #{} end),
    Payload = crypto:strong_rand_bytes(2 * 1024 * 1024),
    notify_publish(Payload),
    {on_publish, #{payload := Received}} = event(),
    ?assert(Payload =:= Received),
    application:unset_env(vmq_grpc, max_queued_bytes).

%%%===================================================================
%%% Failures
%%%===================================================================
on_error_deny(_) ->
    Opts = #{response_timeout => ?TIMEOUT},
    start([{Hook, Opts} || Hook <- vmq_grpc_registry:decisions()], fun(_, _) -> #{} end),
    _ = [
        begin
            set_handler(fun(_, _) -> Response end),
            Denied = {error, not_authorized},
            DeniedM5 = {error, #{reason_code => ?NOT_AUTHORIZED}},
            ?assertEqual({Response, Denied}, {Response, register_client()}),
            ?assertEqual({Response, DeniedM5}, {Response, register_client_m5()}),
            ?assertEqual({Response, Denied}, {Response, publish([<<"a">>])}),
            ?assertEqual({Response, DeniedM5}, {Response, publish_m5([<<"a">>])}),
            ?assertEqual({Response, Denied}, {Response, subscribe([{[<<"a">>], 0}])}),
            ?assertEqual({Response, Denied}, {Response, subscribe_m5([{[<<"a">>], {0, #{}}}])})
        end
     || Response <- failing_responses()
    ],
    ok.

on_error_next(_) ->
    Opts = #{response_timeout => ?TIMEOUT, on_error => next},
    start([{Hook, Opts} || Hook <- vmq_grpc_registry:decisions()], fun(_, _) -> #{} end),
    _ = [
        begin
            set_handler(fun(_, _) -> Response end),
            ?assertEqual(?EXHAUSTED, register_client()),
            ?assertEqual(?EXHAUSTED, register_client_m5()),
            ?assertEqual(?EXHAUSTED, publish([<<"a">>])),
            ?assertEqual(?EXHAUSTED, subscribe([{[<<"a">>], 0}]))
        end
     || Response <- failing_responses()
    ],
    ok.

unreachable_service(_) ->
    {ok, Socket} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Socket),
    ok = gen_tcp:close(Socket),
    Url = "http://127.0.0.1:" ++ integer_to_list(Port),
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc),
    ok = vmq_grpc_registry:register_endpoint(Url, auth_on_register, #{}),
    ok = vmq_grpc_registry:register_endpoint(Url, auth_on_publish, #{on_error => next}),
    ok = vmq_grpc_registry:register_endpoint(Url, on_register, #{}),
    {Time, {error, not_authorized}} = timer:tc(fun register_client/0),
    ?assert(Time < 100000, Time),
    ?EXHAUSTED = publish([<<"a">>]),
    _ = vmq_plugin:all(on_register, [?PEER, ?SID, <<"user">>]),
    ok.

invalid_modifiers(_) ->
    start([auth_on_register, auth_on_publish, auth_on_publish_m5, auth_on_subscribe], fun(_, _) ->
        ok()
    end),
    Denied = fun(Fun, Mods) ->
        set_handler(fun(_, _) -> ok(Mods) end),
        case Fun() of
            {error, _} -> ok;
            Other -> ct:fail({Mods, Other})
        end
    end,
    Denied(fun register_client/0, #{shared_subscription_policy => <<"unknown">>}),
    Denied(fun() -> publish([<<"a">>]) end, #{topic => <<"a/#">>}),
    Denied(fun() -> publish([<<"a">>]) end, #{topic => <<>>}),
    Denied(fun() -> publish([<<"a">>]) end, #{qos => 3}),
    Denied(fun() -> publish_m5([<<"a">>]) end, #{properties => #{response_topic => <<"+">>}}),
    Granted = #{result => {granted, #{topic => <<"a">>}}},
    Subscribe = fun() -> subscribe([{[<<"a">>], 0}]) end,
    Denied(Subscribe, #{topics => [Granted, Granted]}),
    Denied(Subscribe, #{topics => [#{}]}),
    Denied(Subscribe, #{topics => [#{result => {granted, #{topic => <<"a/#/b">>}}}]}),
    Denied(Subscribe, #{topics => [#{result => {granted, #{topic => <<"a">>, qos => 3}}}]}).

timeout_leaves_no_messages(_) ->
    start([{auth_on_register, #{response_timeout => ?TIMEOUT}}], fun(_, _) ->
        timer:sleep(?TIMEOUT + 200),
        ok()
    end),
    {Time, {error, not_authorized}} = timer:tc(fun register_client/0),
    ?assert(Time < (?TIMEOUT + 150) * 1000),
    _ = recv('AuthOnRegister'),
    %% A late response must not end up in the mailbox of the session
    receive
        Msg -> ct:fail({unexpected_message, Msg})
    after 500 -> ok
    end.

overload_fails_fast(_) ->
    application:set_env(vmq_grpc, pool_size, 1),
    application:set_env(vmq_grpc, max_pending_requests, 5),
    start([{auth_on_register, #{response_timeout => ?TIMEOUT}}], fun(_, _) -> noreply end),
    Times = pmap(fun(_) -> element(1, timer:tc(fun register_client/0)) end, lists:seq(1, 20)),
    ?assertEqual(15, length([T || T <- Times, T < ?TIMEOUT * 1000 div 2])).

non_utf8_username(_) ->
    start([auth_on_register, on_register], fun(_, _) -> ok() end),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_register, [
        ?PEER, ?SID, <<255, 254>>, <<"secret">>, true
    ]),
    _ = vmq_plugin:all(on_register, [?PEER, ?SID, <<255, 254>>]),
    ?assertEqual(1, metric(grpc_events_dropped)),
    recv_none(),
    %% while a password can be anything
    ok = vmq_plugin:all_till_ok(auth_on_register, [?PEER, ?SID, <<"user">>, <<255, 254>>, true]).

%%%===================================================================
%%% Connection
%%%===================================================================
service_restart(_) ->
    start([auth_on_register], fun(_, _) -> ok() end),
    ok = register_client(),
    Port = vmq_grpc_test_service:port(get(service)),
    stop_service(),
    wait_until(fun() -> vmq_grpc_client:connections() =:= 0 end),
    {error, not_authorized} = register_client(),
    start_service(Port, fun(_, _) -> ok() end),
    wait_until(fun() -> vmq_grpc_client:connections() =:= 2 end),
    ok = register_client().

goaway(_) ->
    application:set_env(vmq_grpc, pool_size, 1),
    Self = self(),
    start([auth_on_register], fun(_, _) ->
        Self ! {handler, self()},
        receive
            continue -> ok()
        after 5000 -> noreply
        end
    end),
    [Conn] = connections(),
    {_, Ref} = spawn_monitor(fun() -> exit(register_client()) end),
    Handler =
        receive
            {handler, Pid} -> Pid
        end,
    %% as if the server had announced to shut down
    [ConnProc] = conn_procs(),
    ConnProc ! {h2, Conn, {goaway, 16#7fffffff, no_error}},
    Handler ! continue,
    %% the pending call completes, and the connection is replaced
    receive
        {'DOWN', Ref, _, _, Result} -> ?assertEqual(ok, Result)
    end,
    wait_until(fun() -> connections() =/= [Conn] andalso vmq_grpc_client:connections() =:= 1 end).

silent_service(_) ->
    %% The host is gone, and nobody closed the connection
    application:set_env(vmq_grpc, pool_size, 1),
    start([{auth_on_register, #{response_timeout => ?TIMEOUT}}], fun(_, _) -> noreply end),
    [Conn] = connections(),
    {error, not_authorized} = register_client(),
    %% it might just be slow
    timer:sleep(200),
    ?assertEqual([Conn], connections()),
    Until = erlang:monotonic_time(millisecond) + 11000,
    Retry = fun F() ->
        {error, not_authorized} = register_client(),
        erlang:monotonic_time(millisecond) < Until andalso F()
    end,
    _ = Retry(),
    wait_until(fun() -> connections() =/= [Conn] andalso vmq_grpc_client:connections() =:= 1 end).

stream_limit(_) ->
    application:set_env(vmq_grpc, pool_size, 1),
    start(
        [auth_on_register],
        fun(_, _) ->
            timer:sleep(20),
            ok()
        end,
        #{transport => tcp, settings => #{max_concurrent_streams => 3}}
    ),
    Results = pmap(fun(_) -> register_client() end, lists:seq(1, 20)),
    ?assertEqual([ok], lists:usort(Results)).

latency(_) ->
    start([auth_on_register], fun(_, _) ->
        %% a "Trailers-Only" response comes in a single packet
        {grpc_status, 13}
    end),
    N = 50,
    {Time, _} = timer:tc(fun() -> [register_client() || _ <- lists:seq(1, N)] end),
    %% This is far less than the delay caused by Nagle's algorithm
    ?assert(Time div N < 20000, Time div N).

many_concurrent_calls(_) ->
    start([{auth_on_publish, #{response_timeout => 10000}}], fun(_, #{message := #{topic := T}}) ->
        case binary_to_integer(T) rem 2 of
            0 -> ok();
            1 -> deny()
        end
    end),
    %% every caller gets its own response
    Results = pmap(
        fun(I) -> {I, publish([integer_to_binary(I)])} end, lists:seq(1, 1000)
    ),
    _ = [
        ?assertEqual(
            case I rem 2 of
                0 -> ok;
                1 -> {error, not_authorized}
            end,
            Result
        )
     || {I, Result} <- Results
    ],
    ok.

metrics(_) ->
    start([auth_on_register], fun(_, _) -> ok() end),
    ok = register_client(),
    set_handler(fun(_, _) -> {grpc_status, 13} end),
    {error, _} = register_client(),
    ?assertMatch(
        #{
            grpc_connections := 2,
            grpc_connects := 2,
            grpc_auth_on_register_requests := 2,
            grpc_auth_on_register_errors := 1
        },
        #{Id => Value || {_, _, Id, _, _, Value} <- vmq_grpc_metrics:metrics()}
    ),
    %% picked up by VerneMQ
    ?assertMatch([_], [ok || {{metric_def, _, _, grpc_connects, _, _}, 2} <- vmq_metrics:metrics()]).

tls(Config) ->
    {Server, Client} = tls_config("localhost", Config),
    _ = [application:set_env(vmq_grpc, K, V) || {K, V} <- Client],
    start([auth_on_register], fun(_, _) -> ok() end, Server),
    ok = register_client().

tls_untrusted_server(Config) ->
    {Server, ClientCert} = tls_config("localhost", Config),
    {_, Client} = tls_config("other", Config),
    _ = [application:set_env(vmq_grpc, K, V) || {K, V} <- ClientCert ++ Client, K =:= cafile],
    start_service(0, fun(_, _) -> ok() end, Server),
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc),
    ok = vmq_grpc_registry:register_endpoint(url("https"), auth_on_register, #{}),
    wait_until(fun() -> metric(grpc_connect_errors) > 0 end),
    ?assertEqual(0, vmq_grpc_client:connections()),
    {error, not_authorized} = register_client(),
    %% ... unless told otherwise
    _ = [application:set_env(vmq_grpc, K, V) || {K, V} <- [{verify_peer, false} | ClientCert]],
    wait_until(fun() -> vmq_grpc_client:connections() =:= 2 end),
    ok = register_client().

%%%===================================================================
%%% Configuration
%%%===================================================================
endpoints(_) ->
    _ = [
        ?assertEqual({Url, {ok, Expected}}, {Url, vmq_grpc_endpoint:normalize(Url)})
     || {Url, Expected} <- [
            {"http://localhost:9000", <<"http://localhost:9000">>},
            {<<"http://localhost:9000/">>, <<"http://localhost:9000">>},
            {"HTTP://LocalHost:9000", <<"http://localhost:9000">>},
            {"https://example.com", <<"https://example.com:443">>},
            {"http://[::1]:9000", <<"http://[::1]:9000">>}
        ]
    ],
    _ = [
        ?assertEqual({Url, {error, invalid_endpoint}}, {Url, vmq_grpc_endpoint:normalize(Url)})
     || Url <- [
            "",
            "localhost:9000",
            "ftp://localhost:9000",
            "http://",
            "http://localhost:0",
            "http://localhost:70000",
            "http://localhost:9000/path",
            "http://user@localhost:9000",
            "http://localhost:9000?a=b"
        ]
    ],
    ok.

options(_) ->
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc),
    Register = fun(Hook, Opts) ->
        vmq_grpc_registry:register_endpoint("http://127.0.0.1:1", Hook, Opts)
    end,
    _ = [
        ?assertEqual({K, {error, {invalid_option, K}}}, {K, Register(Hook, #{K => V})})
     || {Hook, K, V} <- [
            {auth_on_publish, response_timeout, 0},
            {auth_on_publish, on_error, allow},
            {auth_on_publish, no_payload, 1},
            {auth_on_publish, topics, ["a/#/b"]},
            {auth_on_publish, topics, ["$share/g/a"]},
            {auth_on_publish, unknown, true},
            %% which would have no effect
            {auth_on_subscribe, topics, ["a"]},
            {auth_on_register, no_payload, true},
            {on_publish, on_error, deny},
            {on_client_gone, response_timeout, 1000}
        ]
    ],
    {error, unknown_hook} = Register(on_deliver, #{}),
    {error, unknown_hook} = Register(no_such_hook, #{}),
    ?assertEqual([], vmq_grpc_registry:all_hooks()).

registration(_) ->
    start([auth_on_register, auth_on_publish], fun(_, _) -> ok() end),
    Url = url("http"),
    {error, already_registered} = vmq_grpc_registry:register_endpoint(
        Url ++ "/", auth_on_register, #{}
    ),
    {error, not_found} = vmq_grpc_registry:deregister_endpoint(Url, auth_on_subscribe),
    ok = vmq_grpc_registry:deregister_endpoint(Url, auth_on_register),
    ?EXHAUSTED = register_client(),
    %% the connections are still needed
    ?assertEqual(2, vmq_grpc_client:connections()),
    ok = publish([<<"a">>]),
    ok = vmq_grpc_registry:deregister_endpoint(Url, auth_on_publish),
    ?assertEqual(0, vmq_grpc_client:connections()),
    ?assertEqual([], supervisor:which_children(vmq_grpc_endpoints_sup)),
    ok = vmq_grpc_registry:register_endpoint(Url, auth_on_register, #{}),
    wait_until(fun() -> vmq_grpc_client:connections() =:= 2 end),
    ok = register_client().

registration_survives_crash(_) ->
    start([auth_on_register], fun(_, _) -> ok() end),
    Pid = whereis(vmq_grpc_registry),
    exit(Pid, kill),
    wait_until(fun() -> not lists:member(whereis(vmq_grpc_registry), [Pid, undefined]) end),
    ok = register_client(),
    ok = vmq_grpc_registry:deregister_endpoint(url("http"), auth_on_register).

configured_hooks(_) ->
    start_service(0, fun(_, _) -> ok() end),
    Url = list_to_binary(url("http")),
    application:set_env(vmq_grpc, user_hooks, [
        {"a", #{hook => auth_on_register, endpoint => Url, options => #{on_error => next}}},
        {"b", #{hook => auth_on_publish, endpoint => <<"nonsense">>, options => #{}}},
        {"c", #{hook => on_register, endpoint => Url, options => #{}}}
    ]),
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc),
    %% known at once, the connection might take a moment
    ?assertMatch([{Url, #{on_error := next}}], vmq_grpc_registry:endpoints(auth_on_register)),
    ?assertMatch([{Url, _}], vmq_grpc_registry:endpoints(on_register)),
    ?assertEqual([], vmq_grpc_registry:endpoints(auth_on_publish)).

cli(_) ->
    start([auth_on_register], fun(_, _) -> ok() end),
    Url = url("http"),
    Run = fun(Args) ->
        {ok, Result} = clique_run(["vmq-admin", "grpc" | Args]),
        Result
    end,
    [{text, "Done"}] = Run([
        "register",
        "hook=auth_on_publish",
        "endpoint=" ++ Url,
        "--topics=a/#,b",
        "--no_payload=true",
        "--on_error=next",
        "--response_timeout=100"
    ]),
    ?assertMatch(
        [
            {_, #{
                topics := [[<<"a">>, <<"#">>], [<<"b">>]],
                no_payload := true,
                on_error := next,
                response_timeout := 100
            }}
        ],
        vmq_grpc_registry:endpoints(auth_on_publish)
    ),
    [{table, Rows}] = Run(["show"]),
    ?assertMatch([auth_on_publish, auth_on_register], [proplists:get_value(hook, R) || R <- Rows]),
    ?assertEqual(["a/#,b", ""], [proplists:get_value(topics, R) || R <- Rows]),
    ?assertEqual([2, 2], [proplists:get_value(connections, R) || R <- Rows]),
    [{text, "Done"}] = Run(["deregister", "hook=auth_on_publish", "endpoint=" ++ Url]),
    ?assertEqual([], vmq_grpc_registry:endpoints(auth_on_publish)),
    [{alert, _}] = Run(["deregister", "hook=auth_on_publish", "endpoint=" ++ Url]),
    [{alert, _}] = Run(["register", "hook=auth_on_publish"]),
    _ = [
        ?assertMatch({error, _}, clique_run(["vmq-admin", "grpc", "register" | Args]))
     || Args <- [
            ["hook=unknown", "endpoint=" ++ Url],
            ["hook=auth_on_publish", "endpoint=localhost"],
            ["hook=auth_on_publish", "endpoint=" ++ Url, "--on_error=allow"],
            ["hook=auth_on_publish", "endpoint=" ++ Url, "--response_timeout=soon"]
        ]
    ],
    ok.

schema(_) ->
    Schema = cuttlefish_schema:files([
        filename:join(code:priv_dir(vmq_grpc), "vmq_grpc.schema")
    ]),
    Map = fun(Conf) ->
        case
            cuttlefish_generator:map(
                Schema, [{["vmq_grpc" | string:lexemes(K, ".")], V} || {K, V} <- Conf]
            )
        of
            {error, _, _} -> error;
            Result -> proplists:get_value(vmq_grpc, Result)
        end
    end,
    Defaults = Map([]),
    ?assertEqual([], proplists:get_value(user_hooks, Defaults, [])),
    ?assertEqual(8, proplists:get_value(pool_size, Defaults)),
    ?assertEqual(33554432, proplists:get_value(max_queued_bytes, Defaults)),
    Url = "http://127.0.0.1:9000",
    Hooks = proplists:get_value(
        user_hooks,
        Map([
            {"b.hook", "on_publish"},
            {"b.endpoint", Url},
            {"b.topics", "a/#, b/+"},
            {"b.no_payload", "on"},
            {"a.hook", "auth_on_register_m5"},
            {"a.endpoint", Url},
            {"a.on_error", "next"},
            {"a.response_timeout", "1000"}
        ])
    ),
    ?assertEqual(
        [
            {"a", #{
                hook => auth_on_register_m5,
                endpoint => list_to_binary(Url),
                options => #{on_error => next, response_timeout => 1000}
            }},
            {"b", #{
                hook => on_publish,
                endpoint => list_to_binary(Url),
                options => #{topics => ["a/#", "b/+"], no_payload => true}
            }}
        ],
        Hooks
    ),
    _ = [
        ?assertEqual({Conf, error}, {Conf, Map(Conf)})
     || Conf <- [
            [{"a.hook", "on_publish"}],
            [{"a.endpoint", Url}],
            [{"a.hook", "on_deliver"}, {"a.endpoint", Url}],
            [{"a.hook", "on_publish"}, {"a.endpoint", Url}, {"a.on_error", "allow"}],
            [{"pool_size", "0"}],
            [{"cafile", "/no/such/file"}]
        ]
    ],
    %% every hook of the schema is known, and the other way round
    _ = [
        ?assertMatch([_ | _], Map([{"a.hook", atom_to_list(H)}, {"a.endpoint", Url}]))
     || H <- vmq_grpc_registry:hooks()
    ],
    ok.

%%%===================================================================
%%% With real clients
%%%===================================================================
mqtt_v4(Config) ->
    start([auth_on_register, auth_on_publish, auth_on_subscribe], fun
        ('AuthOnRegister', #{password := <<"secret">>}) ->
            ok(#{mountpoint => <<"tenant">>});
        ('AuthOnSubscribe', #{topics := Topics}) ->
            ok(#{
                topics => [
                    case T of
                        #{topic := <<"no">>} -> #{result => {refused, #{}}};
                        _ -> #{result => {granted, T}}
                    end
                 || T <- Topics
                ]
            });
        ('AuthOnPublish', #{message := #{topic := <<"a">>, payload := P}}) ->
            ok(#{topic => <<"b">>, payload => <<P/binary, "!">>});
        (_, _) ->
            deny()
    end),
    Connect = fun(Password) ->
        mqtt(Config, vmq_parser, #mqtt_connect{
            proto_ver = 4,
            client_id = <<"v4">>,
            username = <<"user">>,
            password = Password,
            clean_session = true,
            keep_alive = 60
        })
    end,
    {_, #mqtt_connack{return_code = 5}} = Connect(<<"wrong">>),
    {C, #mqtt_connack{return_code = 0}} = Connect(<<"secret">>),
    ?assertMatch(
        #mqtt_suback{qos_table = [1, not_allowed]},
        request(C, #mqtt_subscribe{message_id = 1, topics = [{[<<"b">>], 1}, {[<<"no">>], 1}]})
    ),
    #{client := #{mountpoint := <<"tenant">>}} = recv('AuthOnSubscribe'),
    ?assertMatch(
        #mqtt_publish{topic = [<<"b">>], payload = <<"hello!">>},
        request(C, #mqtt_publish{topic = [<<"a">>], qos = 0, payload = <<"hello">>})
    ),
    %% there's no way to tell, VerneMQ closes the connection
    ?assertEqual(
        closed,
        request(C, #mqtt_publish{topic = [<<"c">>], qos = 1, message_id = 2, payload = <<>>})
    ).

mqtt_v5(Config) ->
    start([auth_on_register_m5, auth_on_publish_m5, auth_on_subscribe_m5], fun
        ('AuthOnPublishM5', _) -> ok(#{properties => #{content_type => <<"new">>}});
        (_, _) -> ok()
    end),
    {C, #mqtt5_connack{reason_code = 0}} = mqtt(Config, vmq_parser_mqtt5, connect_m5(#{})),
    #mqtt5_suback{reason_codes = [1]} = request(C, #mqtt5_subscribe{
        message_id = 1,
        topics = [
            #mqtt5_subscribe_topic{
                topic = [<<"a">>],
                qos = 1,
                no_local = false,
                rap = false,
                retain_handling = send_retain
            }
        ],
        properties = #{?P_SUBSCRIPTION_ID => [7]}
    }),
    #mqtt5_publish{payload = <<"hello">>, properties = Props} = request(C, #mqtt5_publish{
        topic = [<<"a">>],
        qos = 0,
        retain = false,
        dup = false,
        payload = <<"hello">>,
        properties = #{?P_USER_PROPERTY => [{<<"k">>, <<"v">>}], ?P_CONTENT_TYPE => <<"old">>}
    }),
    ?assertMatch(
        #{
            ?P_CONTENT_TYPE := <<"new">>,
            ?P_USER_PROPERTY := [{<<"k">>, <<"v">>}],
            ?P_SUBSCRIPTION_ID := [7]
        },
        Props
    ).

mqtt_v5_reason_codes(Config) ->
    start([auth_on_register_m5, auth_on_publish_m5, auth_on_subscribe_m5], fun
        ('AuthOnRegisterM5', _) ->
            deny(16#8A);
        ('AuthOnPublishM5', _) ->
            deny(16#97);
        ('AuthOnSubscribeM5', #{topics := [_]}) ->
            deny();
        ('AuthOnSubscribeM5', #{topics := [First | _]}) ->
            ok(#{
                topics => [
                    #{result => {granted, First}},
                    #{result => {refused, #{reason_code => 16#97}}},
                    #{result => {refused, #{}}}
                ]
            })
    end),
    {_, #mqtt5_connack{reason_code = 16#8A}} = mqtt(Config, vmq_parser_mqtt5, connect_m5(#{})),
    ok = vmq_grpc_registry:deregister_endpoint(url("http"), auth_on_register_m5),
    set_handler(fun('AuthOnRegisterM5', _) -> ok() end, 'AuthOnRegisterM5'),
    ok = vmq_grpc_registry:register_endpoint(url("http"), auth_on_register_m5, #{}),
    {C, #mqtt5_connack{reason_code = 0}} = mqtt(Config, vmq_parser_mqtt5, connect_m5(#{})),
    Subscribe = fun(Topics) ->
        #mqtt5_suback{reason_codes = Codes} = request(C, #mqtt5_subscribe{
            message_id = 1,
            topics = [
                #mqtt5_subscribe_topic{
                    topic = [T],
                    qos = 1,
                    no_local = false,
                    rap = false,
                    retain_handling = send_retain
                }
             || T <- Topics
            ],
            properties = #{}
        }),
        Codes
    end,
    ?assertEqual([16#87], Subscribe([<<"a">>])),
    ?assertEqual([1, 16#97, 16#87], Subscribe([<<"a">>, <<"b">>, <<"c">>])),
    ?assertMatch(
        #mqtt5_puback{reason_code = 16#97},
        request(C, #mqtt5_publish{
            message_id = 2,
            topic = [<<"a">>],
            qos = 1,
            retain = false,
            dup = false,
            payload = <<>>,
            properties = #{}
        })
    ).

mqtt_v5_session_expiry(Config) ->
    start([auth_on_register_m5], fun(_, _) -> ok(#{session_expiry_interval => 60}) end),
    Connect = connect_m5(#{}),
    {{Socket, _}, #mqtt5_connack{reason_code = 0, session_present = 0}} =
        mqtt(Config, vmq_parser_mqtt5, Connect),
    ok = gen_tcp:close(Socket),
    timer:sleep(500),
    %% the client asked for a session which ends with the connection
    {_, #mqtt5_connack{session_present = 1}} =
        mqtt(Config, vmq_parser_mqtt5, Connect#mqtt5_connect{clean_start = false}).

mqtt_events(Config) ->
    Hooks = [
        on_register,
        on_publish,
        on_subscribe,
        on_topic_unsubscribed,
        on_client_wakeup,
        on_client_gone
    ],
    start([auth_on_register, auth_on_publish, auth_on_subscribe | Hooks], fun
        ('Notify', _) -> #{};
        (_, _) -> ok()
    end),
    {{Socket, _} = C, #mqtt_connack{return_code = 0}} = mqtt(Config, vmq_parser, #mqtt_connect{
        proto_ver = 4, client_id = <<"events">>, clean_session = true, keep_alive = 60
    }),
    _ = request(C, #mqtt_subscribe{message_id = 1, topics = [{[<<"a">>], 1}]}),
    _ = request(C, #mqtt_publish{topic = [<<"a">>], qos = 0, payload = <<"p">>}),
    _ = request(C, #mqtt_unsubscribe{message_id = 2, topics = [[<<"a">>]]}),
    ok = gen_tcp:close(Socket),
    Names = recv_names([]),
    ?assertEqual([], Hooks -- Names, Names).

recv_names(Acc) ->
    receive
        {grpc, 'Notify', #{events := Events}} ->
            recv_names([Name || #{event := {Name, _}} <- Events] ++ Acc);
        {grpc, _, _} ->
            recv_names(Acc)
    after 1000 -> Acc
    end.

connect_m5(Props) ->
    #mqtt5_connect{
        proto_ver = 5,
        client_id = <<"v5">>,
        username = <<"user">>,
        password = <<"secret">>,
        clean_start = true,
        keep_alive = 60,
        properties = Props
    }.

mqtt(Config, Parser, Connect) ->
    {ok, Socket} = gen_tcp:connect("127.0.0.1", ?config(port, Config), [binary, {active, false}]),
    C = {Socket, Parser},
    {C, request(C, Connect)}.

request({Socket, Parser} = C, Frame) ->
    ok = gen_tcp:send(Socket, Parser:serialise(Frame)),
    response(C, <<>>).

response({Socket, Parser} = C, Buffer) ->
    case Parser:parse(Buffer) of
        more ->
            case gen_tcp:recv(Socket, 0, 5000) of
                {ok, Data} -> response(C, <<Buffer/binary, Data/binary>>);
                {error, Reason} -> Reason
            end;
        {Frame, <<>>} ->
            Frame
    end.

%%%===================================================================
%%% Helpers
%%%===================================================================
%% Disabling the plugin unloads the application, and thereby its environment
load_app() ->
    case application:load(vmq_grpc) of
        ok -> ok;
        {error, {already_loaded, _}} -> ok
    end.

start(Hooks, Handler) ->
    start(Hooks, Handler, #{transport => tcp}).

start(Hooks, Handler, ServerOpts) ->
    start_service(0, Handler, ServerOpts),
    Url = url(
        case ServerOpts of
            #{transport := tcp} -> "http";
            _ -> "https"
        end
    ),
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc),
    _ = [
        case Hook of
            {Name, Opts} -> ok = vmq_grpc_registry:register_endpoint(Url, Name, Opts);
            Name -> ok = vmq_grpc_registry:register_endpoint(Url, Name, #{})
        end
     || Hook <- Hooks
    ],
    PoolSize = vmq_grpc_client:pool_size(),
    wait_until(fun() -> vmq_grpc_client:connections() =:= PoolSize end).

url(Scheme) ->
    Port = vmq_grpc_test_service:port(get(service)),
    lists:flatten(io_lib:format("~s://localhost:~p", [Scheme, Port])).

start_service(Port, Handler) ->
    start_service(Port, Handler, #{transport => tcp}).

start_service(Port, Handler, ServerOpts) ->
    Ref = make_ref(),
    persistent_term:put(vmq_grpc_test_handlers, #{}),
    put(handler, Ref),
    persistent_term:put({handler, Ref}, Handler),
    Server = vmq_grpc_test_service:start(
        Port,
        fun(Name, Req) ->
            Own = persistent_term:get(vmq_grpc_test_handlers, #{}),
            (maps:get(Name, Own, persistent_term:get({handler, Ref})))(Name, Req)
        end,
        ServerOpts
    ),
    _ = put(service, Server),
    ok.

%% Replaces what the service does, for all calls or for a single one
set_handler(Handler) ->
    persistent_term:put({handler, get(handler)}, Handler).

set_handler(Handler, Name) ->
    persistent_term:put(vmq_grpc_test_handlers, #{Name => Handler}).

stop_service() ->
    vmq_grpc_test_service:stop(erase(service)),
    %% stopping the listener might leave the connections open
    _ = [exit(Conn, kill) || Conn <- connections()],
    ok.

failing_responses() ->
    [
        noreply,
        %% neither ok, nor error, nor next
        #{},
        {grpc_status, 13},
        {http_status, 503},
        {raw, <<>>},
        {raw, <<0, 100:32, 1>>},
        {raw, <<1, 0:32>>},
        {raw, <<0, 2:32, 255, 255>>}
    ].

conn_procs() ->
    [
        Pid
     || {_, Sup, _, _} <- supervisor:which_children(vmq_grpc_endpoints_sup),
        {{vmq_grpc_conn, _}, Pid, _, _} <- supervisor:which_children(Sup)
    ].

connections() ->
    [Conn || Pid <- conn_procs(), Conn <- [element(5, sys:get_state(Pid))], is_pid(Conn)].

clique_run(Args) ->
    Parsed = clique_parser:extract_global_flags(clique_parser:parse(clique_command:match(Args))),
    case clique_parser:validate(Parsed) of
        {error, _} = Error -> Error;
        Cmd -> {ok, element(1, clique_command:run(Cmd))}
    end.

register_client() ->
    vmq_plugin:all_till_ok(auth_on_register, [?PEER, ?SID, <<"user">>, <<"secret">>, true]).

register_client_m5() ->
    vmq_plugin:all_till_ok(auth_on_register_m5, [
        ?PEER, ?SID, <<"user">>, <<"secret">>, true, #{}
    ]).

publish(Topic) ->
    vmq_plugin:all_till_ok(auth_on_publish, [<<"user">>, ?SID, 1, Topic, <<"payload">>, true]).

publish_m5(Topic) ->
    publish_m5(Topic, #{}).

publish_m5(Topic, Props) ->
    vmq_plugin:all_till_ok(auth_on_publish_m5, [
        <<"user">>, ?SID, 1, Topic, <<"payload">>, true, Props
    ]).

subscribe(Topics) ->
    vmq_plugin:all_till_ok(auth_on_subscribe, [<<"user">>, ?SID, Topics]).

subscribe_m5(Topics) ->
    vmq_plugin:all_till_ok(auth_on_subscribe_m5, [<<"user">>, ?SID, Topics, #{}]).

notify_publish(Payload) ->
    _ = vmq_plugin:all(on_publish, [<<"user">>, ?SID, 1, [<<"a">>], Payload, false]),
    ok.

notifications() ->
    vmq_grpc_registry:hooks() -- vmq_grpc_registry:decisions().

ok() ->
    ok(#{}).

ok(Modifiers) ->
    #{verdict => {ok, Modifiers}}.

deny() ->
    #{verdict => {error, #{}}}.

deny(ReasonCode) ->
    #{verdict => {error, #{reason_code => ReasonCode}}}.

next() ->
    #{verdict => {next, #{}}}.

recv(Name) ->
    receive
        {grpc, Name, Req} -> Req
    after 5000 -> ct:fail({not_called, Name})
    end.

recv_event() ->
    #{events := [Event]} = recv('Notify'),
    Event.

event() ->
    maps:get(event, recv_event()).

recv_batches(N, Acc) when N =< 0 ->
    lists:reverse(Acc);
recv_batches(N, Acc) ->
    #{events := Events} = Batch = recv('Notify'),
    recv_batches(N - length(Events), [Batch | Acc]).

recv_none() ->
    receive
        {grpc, Name, _} -> ct:fail({called, Name})
    after 100 -> ok
    end.

pmap(Fun, List) ->
    Self = self(),
    Refs = [
        begin
            Ref = make_ref(),
            spawn_link(fun() -> Self ! {Ref, Fun(E)} end),
            Ref
        end
     || E <- List
    ],
    [
        receive
            {Ref, Result} -> Result
        end
     || Ref <- Refs
    ].

metric(Name) ->
    {_, _, _, _, _, Value} = lists:keyfind(Name, 3, vmq_grpc_metrics:metrics()),
    Value.

wait_until(Fun) ->
    wait_until(Fun, 100).

wait_until(_Fun, 0) ->
    ct:fail(timeout);
wait_until(Fun, N) ->
    case Fun() of
        true ->
            ok;
        false ->
            timer:sleep(100),
            wait_until(Fun, N - 1)
    end.

%% Server options with a certificate for `Host', and the client's settings
tls_config(Host, Config) ->
    San = #'Extension'{
        extnID = ?'id-ce-subjectAltName', extnValue = [{dNSName, Host}], critical = false
    },
    Opts = [{digest, sha256}, {key, {namedCurve, secp256r1}}],
    #{server_config := ServerConfig, client_config := ClientConfig} = public_key:pkix_test_data(#{
        server_chain => #{
            root => Opts, intermediates => [], peer => [{extensions, [San]} | Opts]
        },
        client_chain => #{root => Opts, intermediates => [], peer => Opts}
    }),
    File = fun(Name, Entries) ->
        %% unique, as ssl caches the content of files
        Unique = integer_to_list(erlang:unique_integer([positive])),
        Path = filename:join(?config(priv_dir, Config), Unique ++ "_" ++ Name),
        ok = file:write_file(
            Path, public_key:pem_encode([{T, D, not_encrypted} || {T, D} <- Entries])
        ),
        Path
    end,
    Certs = fun(Ders) -> [{'Certificate', D} || D <- Ders] end,
    SslOpts = fun(Prefix, TlsConfig) ->
        [
            {cafile, File(Prefix ++ "ca.pem", Certs(proplists:get_value(cacerts, TlsConfig)))},
            {certfile, File(Prefix ++ "cert.pem", Certs([proplists:get_value(cert, TlsConfig)]))},
            {keyfile, File(Prefix ++ "key.pem", [proplists:get_value(key, TlsConfig)])}
        ]
    end,
    Server = SslOpts("server_", ServerConfig),
    {
        #{
            transport => ssl,
            cert => proplists:get_value(certfile, Server),
            key => proplists:get_value(keyfile, Server),
            cacerts => proplists:get_value(cacerts, ServerConfig),
            verify => verify_peer
        },
        SslOpts("client_", ClientConfig)
    }.
