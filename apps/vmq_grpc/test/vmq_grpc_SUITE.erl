-module(vmq_grpc_SUITE).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("public_key/include/public_key.hrl").
-include_lib("vernemq_dev/include/vernemq_dev.hrl").

-compile([export_all, nowarn_export_all]).

-define(SID, {"", <<"client">>}).
-define(PEER, {{127, 0, 0, 1}, 12345}).
-define(TIMEOUT, 500).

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

init_per_testcase(_Case, Config) ->
    load_app(),
    Defaults = [
        {pool_size, 2},
        {request_timeout, ?TIMEOUT},
        {max_pending_requests, 1000},
        {failed_action, deny},
        {authz_cache_ttl, 0},
        {authz_cache_size, 32},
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
    case erase(provider) of
        undefined -> ok;
        Server -> vmq_grpc_test_provider:stop(Server)
    end,
    ok.

all() ->
    [
        {group, hooks},
        {group, failures},
        {group, connection}
    ].

groups() ->
    [
        {hooks, [
            loaded_and_unloaded,
            only_requested_hooks_are_called,
            unsupported_hook_is_skipped,
            authenticate,
            authenticate_m5,
            authenticate_ignored,
            authorize_publish,
            authorize_subscribe,
            authorize_subscribe_partially,
            authorize_subscribe_undecided,
            authz_cache,
            authz_cache_is_per_client,
            authz_cache_size,
            authz_cache_expires,
            message_publish_modifies,
            message_publish_denies,
            message_publish_topic_filter,
            message_publish_does_not_authorize,
            message_publish_invalid,
            message_publish_large_payload,
            notifications,
            notifications_m5,
            message_dropped,
            session_lifecycle,
            new_session_keeps_client_info
        ]},
        {failures, [
            failed_action_deny,
            failed_action_ignore,
            unreachable_provider_denies,
            unreachable_provider_ignored,
            timeout_leaves_no_messages,
            subscribe_has_a_single_deadline,
            overload_fails_fast,
            notifications_do_not_block_decisions,
            non_utf8_password
        ]},
        {connection, [
            provider_restart,
            goaway,
            stream_limit,
            latency,
            many_concurrent_calls,
            metrics,
            tls,
            tls_untrusted_server,
            schema
        ]}
    ].

%%%===================================================================
%%% Hooks
%%%===================================================================
loaded_and_unloaded(_) ->
    start(['client.authenticate']),
    #{broker := Broker, meta := Meta} = recv(<<"OnProviderLoaded">>),
    ?assertMatch(#{sysdescr := <<"VerneMQ">>, datetime := _, uptime := _}, Broker),
    ?assertEqual(atom_to_binary(node()), maps:get(node, Meta)),
    ok = vmq_plugin_mgr:disable_plugin(vmq_grpc),
    _ = recv(<<"OnProviderUnloaded">>),
    ?assertEqual(undefined, vmq_grpc_provider:hooks()).

only_requested_hooks_are_called(_) ->
    start([]),
    ?assertEqual({error, plugin_chain_exhausted}, register_client()),
    ?assertEqual({error, plugin_chain_exhausted}, publish([<<"a">>])),
    ?assertEqual({error, plugin_chain_exhausted}, subscribe([{[<<"a">>], 0}])),
    recv_none().

unsupported_hook_is_skipped(_) ->
    start(['session.takenover', no_such_hook, 'client.connected']),
    ?assertEqual(['client.connected'], maps:keys(vmq_grpc_provider:hooks())).

authenticate(_) ->
    start(['client.connect', 'client.authenticate'], fun
        (<<"OnClientAuthenticate">>, #{clientinfo := #{password := P}}) -> bool(P =:= <<"secret">>);
        (_, _) -> #{}
    end),
    Password = credentials_obfuscation:encrypt(<<"secret">>),
    Args = [?PEER, ?SID, <<"user">>, Password, true],
    ok = vmq_plugin:all_till_ok(auth_on_register, Args),
    #{conninfo := ConnInfo} = recv(<<"OnClientConnect">>),
    ?assertMatch(
        #{
            clientid := <<"client">>,
            username := <<"user">>,
            peerhost := <<"127.0.0.1">>,
            peerport := 12345,
            proto_ver := <<"4">>
        },
        ConnInfo
    ),
    #{clientinfo := ClientInfo} = recv(<<"OnClientAuthenticate">>),
    ?assertMatch(#{clientid := <<"client">>, username := <<"user">>}, ClientInfo),
    %% with connection metadata
    Opts = #{listener_addr => {0, 0, 0, 0}, listener_port => 1883, listener_type => mqtt},
    ok = vmq_plugin:all_till_ok(auth_on_register, Args ++ [Opts]),
    ?assertMatch(#{clientinfo := #{sockport := 1883}}, recv(<<"OnClientAuthenticate">>)),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_register, [
        ?PEER, ?SID, <<"user">>, <<"wrong">>, true
    ]),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_register, [
        ?PEER, ?SID, undefined, undefined, true
    ]).

authenticate_m5(_) ->
    start(['client.connect', 'client.authenticate'], fun
        (<<"OnClientAuthenticate">>, #{clientinfo := #{password := P}}) -> bool(P =:= <<"secret">>);
        (_, _) -> #{}
    end),
    Props = #{
        ?P_SESSION_EXPIRY_INTERVAL => 60,
        ?P_REQUEST_PROBLEM_INFO => true,
        ?P_USER_PROPERTY => [{<<"k">>, <<"v">>}]
    },
    Args = fun(Password) -> [?PEER, ?SID, <<"user">>, Password, true, Props] end,
    ok = vmq_plugin:all_till_ok(auth_on_register_m5, Args(<<"secret">>)),
    #{conninfo := #{proto_ver := <<"5">>}, props := ReqProps} = recv(<<"OnClientConnect">>),
    ?assertEqual(
        [
            {<<"Request-Problem-Information">>, <<"1">>},
            {<<"Session-Expiry-Interval">>, <<"60">>},
            {<<"User-Property">>, <<"k=v">>}
        ],
        lists:sort([{N, V} || #{name := N, value := V} <- ReqProps])
    ),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_register_m5, Args(<<"wrong">>)),
    ok = vmq_plugin:all_till_ok(auth_on_register_m5, Args(<<"secret">>) ++ [#{}]).

authenticate_ignored(_) ->
    start(['client.authenticate'], fun(_, _) -> #{type => 'IGNORE'} end),
    {error, plugin_chain_exhausted} = register_client().

authorize_publish(_) ->
    start(['client.authenticate', 'client.authorize'], fun
        (<<"OnClientAuthorize">>, #{topic := T}) -> bool(T =:= <<"allowed/a">>);
        (_, _) -> bool(true)
    end),
    ok = register_client(),
    ok = publish([<<"allowed">>, <<"a">>]),
    #{clientinfo := ClientInfo, type := 'PUBLISH'} = recv(<<"OnClientAuthorize">>),
    %% known since the client registered, but the password isn't kept
    ?assertMatch(#{peerhost := <<"127.0.0.1">>, username := <<"user">>}, ClientInfo),
    ?assertEqual(<<>>, maps:get(password, ClientInfo, <<>>)),
    {error, not_authorized} = publish([<<"denied">>]),
    ok = publish_m5([<<"allowed">>, <<"a">>]),
    {error, not_authorized} = publish_m5([<<"denied">>]).

authorize_subscribe(_) ->
    start(['client.subscribe', 'client.authorize'], fun(_, _) -> bool(true) end),
    ok = subscribe([{[<<"a">>, <<"+">>], 1}, {[<<"$share">>, <<"g">>, <<"b">>], 0}]),
    #{topic_filters := Filters} = recv(<<"OnClientSubscribe">>),
    ?assertMatch(
        [#{name := <<"a/+">>, subopts := #{qos := 1}}, #{name := <<"$share/g/b">>}], Filters
    ),
    ?assertMatch(#{topic := <<"a/+">>, type := 'SUBSCRIBE'}, recv(<<"OnClientAuthorize">>)),
    ?assertMatch(#{topic := <<"b">>}, recv(<<"OnClientAuthorize">>)),
    SubOpts = #{no_local => true, rap => true, retain_handling => dont_send},
    ok = subscribe_m5([{[<<"a">>], {2, SubOpts}}]),
    #{topic_filters := [Filter]} = recv(<<"OnClientSubscribe">>),
    ?assertMatch(#{subopts := #{qos := 2, nl := 1, rap := 1, rh := 2}}, Filter).

authorize_subscribe_partially(_) ->
    start(['client.authorize'], fun
        (<<"OnClientAuthorize">>, #{topic := <<"undecided">>}) -> #{type => 'IGNORE'};
        (<<"OnClientAuthorize">>, #{topic := T}) -> bool(T =/= <<"b">>)
    end),
    {ok, [{[<<"a">>], 1}, {[<<"b">>], not_allowed}]} = subscribe([{[<<"a">>], 1}, {[<<"b">>], 1}]),
    {ok, #{topics := [{[<<"b">>], not_allowed}, {[<<"a">>], {1, #{rap := true}}}]}} =
        subscribe_m5([{[<<"b">>], {1, #{}}}, {[<<"a">>], {1, #{rap => true}}}]),
    {error, not_authorized} = subscribe([{[<<"b">>], 1}]),
    %% an undecided topic isn't granted along with the others
    {ok, [{[<<"undecided">>], not_allowed}, {[<<"b">>], not_allowed}]} =
        subscribe([{[<<"undecided">>], 1}, {[<<"b">>], 1}]).

authorize_subscribe_undecided(_) ->
    start(['client.authorize'], fun(_, #{topic := T}) ->
        case T of
            <<"a">> -> bool(true);
            _ -> #{type => 'IGNORE'}
        end
    end),
    {error, plugin_chain_exhausted} = subscribe([{[<<"a">>], 0}, {[<<"b">>], 0}]).

authz_cache(_) ->
    application:set_env(vmq_grpc, authz_cache_ttl, 60),
    start(['client.authorize'], fun(_, #{topic := T}) -> bool(T =:= <<"a">>) end),
    ok = publish([<<"a">>]),
    _ = recv(<<"OnClientAuthorize">>),
    _ = [ok = publish([<<"a">>]) || _ <- lists:seq(1, 10)],
    recv_none(),
    %% denials are cached as well
    {error, not_authorized} = publish([<<"b">>]),
    _ = recv(<<"OnClientAuthorize">>),
    {error, not_authorized} = publish([<<"b">>]),
    recv_none(),
    %% permission to publish isn't permission to subscribe
    ok = subscribe([{[<<"a">>], 0}]),
    ?assertMatch(#{type := 'SUBSCRIBE'}, recv(<<"OnClientAuthorize">>)).

authz_cache_is_per_client(_) ->
    application:set_env(vmq_grpc, authz_cache_ttl, 60),
    start(['client.authorize'], fun(_, #{clientinfo := #{username := U}}) ->
        bool(U =:= <<"user">>)
    end),
    ok = publish([<<"a">>]),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_publish, [
        <<"other">>, ?SID, 0, [<<"a">>], <<>>, false
    ]).

authz_cache_size(_) ->
    application:set_env(vmq_grpc, authz_cache_ttl, 60),
    application:set_env(vmq_grpc, authz_cache_size, 3),
    start(['client.authorize'], fun(_, _) -> bool(true) end),
    _ = [ok = publish([integer_to_binary(I)]) || I <- lists:seq(1, 10)],
    ?assertEqual(3, map_size(get(vmq_grpc_authz_cache))).

authz_cache_expires(_) ->
    application:set_env(vmq_grpc, authz_cache_ttl, 1),
    start(['client.authorize'], fun(_, _) -> bool(true) end),
    ok = publish([<<"a">>]),
    _ = recv(<<"OnClientAuthorize">>),
    timer:sleep(2000),
    ok = publish([<<"a">>]),
    _ = recv(<<"OnClientAuthorize">>).

message_publish_modifies(_) ->
    start(['client.authorize', 'message.publish'], fun
        (<<"OnMessagePublish">>, #{message := #{topic := <<"same">>} = M}) ->
            message(M);
        (<<"OnMessagePublish">>, #{message := M}) ->
            message(M#{topic := <<"new/topic">>, payload := <<"new">>, qos => 1});
        (_, _) ->
            bool(true)
    end),
    ok = publish([<<"same">>]),
    #{message := Message} = recv(<<"OnMessagePublish">>),
    ?assertMatch(
        #{from := <<"client">>, payload := <<"payload">>, headers := #{<<"username">> := <<"user">>}},
        Message
    ),
    ?assertEqual(32, byte_size(maps:get(id, Message))),
    {ok, Modifiers} = publish([<<"a">>]),
    ?assertEqual(
        [{payload, <<"new">>}, {qos, 1}, {topic, [<<"new">>, <<"topic">>]}], lists:sort(Modifiers)
    ),
    {ok, #{payload := <<"new">>, qos := 1, topic := [<<"new">>, <<"topic">>]}} =
        publish_m5([<<"a">>]).

message_publish_denies(_) ->
    start(['client.authorize', 'message.publish'], fun
        (<<"OnMessagePublish">>, #{message := M}) ->
            message(M#{headers => #{<<"allow_publish">> => <<"false">>}});
        (_, _) ->
            bool(true)
    end),
    {error, not_authorized} = publish([<<"a">>]).

message_publish_topic_filter(_) ->
    start(['client.authorize', {'message.publish', [<<"a/#">>, <<"b/+">>]}], fun
        (<<"OnMessagePublish">>, #{message := M}) -> message(M);
        (_, _) -> bool(true)
    end),
    ok = publish([<<"c">>]),
    ok = publish([<<"b">>, <<"1">>, <<"2">>]),
    recv_none(<<"OnMessagePublish">>),
    ok = publish([<<"a">>, <<"1">>, <<"2">>]),
    _ = recv(<<"OnMessagePublish">>),
    ok = publish([<<"b">>, <<"1">>]),
    _ = recv(<<"OnMessagePublish">>).

message_publish_does_not_authorize(_) ->
    %% The provider changes messages, but doesn't say anything on permissions
    start(['message.publish'], fun(_, #{message := #{topic := T} = M}) ->
        case T of
            <<"explicit">> -> message(M#{headers => #{<<"allow_publish">> => <<"true">>}});
            _ -> message(M#{payload := <<"new">>})
        end
    end),
    {error, plugin_chain_exhausted} = publish([<<"a">>]),
    ok = publish([<<"explicit">>]).

message_publish_invalid(_) ->
    start(['client.authorize', 'message.publish'], fun
        (<<"OnMessagePublish">>, #{message := #{topic := <<"qos">>} = M}) -> message(M#{qos => 3});
        (<<"OnMessagePublish">>, #{message := M}) -> message(M#{topic := <<"a/#">>});
        (_, _) -> bool(true)
    end),
    {error, not_authorized} = publish([<<"qos">>]),
    {error, not_authorized} = publish([<<"topic">>]).

message_publish_large_payload(_) ->
    application:set_env(vmq_grpc, request_timeout, 10000),
    start(['client.authorize', 'message.publish'], fun
        (<<"OnMessagePublish">>, #{message := #{payload := P} = M}) ->
            message(M#{payload := <<P/binary, "!">>});
        (_, _) ->
            bool(true)
    end),
    Payload = crypto:strong_rand_bytes(3 * 1024 * 1024),
    {ok, Modifiers} = vmq_plugin:all_till_ok(auth_on_publish, [
        <<"user">>, ?SID, 0, [<<"a">>], Payload, false
    ]),
    ?assert(<<Payload/binary, "!">> =:= proplists:get_value(payload, Modifiers)).

notifications(_) ->
    start(notifications(), fun(_, _) -> #{} end),
    [next] = vmq_plugin:all(on_register, [?PEER, ?SID, <<"user">>]),
    ?assertMatch(
        #{clientinfo := #{username := <<"user">>, peerhost := <<"127.0.0.1">>}},
        recv(<<"OnClientConnected">>)
    ),
    [next] = vmq_plugin:all(on_subscribe, [<<"user">>, ?SID, [{[<<"a">>], 1}]]),
    ?assertMatch(#{topic := <<"a">>, subopts := #{qos := 1}}, recv(<<"OnSessionSubscribed">>)),
    _ = vmq_plugin:all_till_ok(on_unsubscribe, [<<"user">>, ?SID, [[<<"a">>]]]),
    ?assertMatch(#{topic_filters := [#{name := <<"a">>}]}, recv(<<"OnClientUnsubscribe">>)),
    _ = vmq_plugin:all(on_topic_unsubscribed, [?SID, [[<<"a">>]]]),
    ?assertMatch(#{topic := <<"a">>}, recv(<<"OnSessionUnsubscribed">>)),
    _ = vmq_plugin:all_till_ok(on_deliver, [
        <<"user">>, ?SID, 1, [<<"a">>], <<"payload">>, false, #{}
    ]),
    ?assertMatch(
        #{clientinfo := #{clientid := <<"client">>}, message := #{payload := <<"payload">>}},
        recv(<<"OnMessageDelivered">>)
    ).

notifications_m5(_) ->
    start(notifications(), fun(_, _) -> #{} end),
    [next] = vmq_plugin:all(on_register_m5, [?PEER, ?SID, <<"user">>, #{}]),
    _ = recv(<<"OnClientConnected">>),
    [next] = vmq_plugin:all(on_subscribe_m5, [
        %% a rejected topic is reported here with its reason code
        <<"user">>, ?SID, [{[<<"a">>], {1, #{}}}], #{}
    ]),
    _ = recv(<<"OnSessionSubscribed">>),
    _ = vmq_plugin:all_till_ok(on_unsubscribe_m5, [<<"user">>, ?SID, [[<<"a">>]], #{}]),
    _ = recv(<<"OnClientUnsubscribe">>),
    _ = vmq_plugin:all_till_ok(on_deliver_m5, [
        <<"user">>, ?SID, 1, [<<"a">>], <<"payload">>, false, #{}
    ]),
    _ = recv(<<"OnMessageDelivered">>).

message_dropped(_) ->
    start([{'message.dropped', [<<"a">>]}], fun(_, _) -> #{} end),
    Drop = fun(Promise) -> vmq_plugin:all(on_message_drop, [?SID, Promise, queue_full]) end,
    _ = Drop(fun() -> {[<<"a">>], 1, <<"payload">>, #{}} end),
    ?assertMatch(
        #{reason := <<"queue_full">>, message := #{topic := <<"a">>}}, recv(<<"OnMessageDropped">>)
    ),
    _ = Drop(fun() -> {[<<"b">>], 1, <<"payload">>, #{}} end),
    _ = Drop(fun() -> error end),
    recv_none().

session_lifecycle(_) ->
    start(['client.disconnected', 'session.terminated'], fun(_, _) -> #{} end),
    %% the username is known although these hooks aren't told
    with_session(fun() -> ok end),
    _ = vmq_plugin:all(on_client_gone, [?SID]),
    ?assertMatch(
        #{clientinfo := #{username := <<"user">>}, reason := <<"gone">>},
        recv(<<"OnClientDisconnected">>)
    ),
    ?assertMatch(#{clientinfo := #{username := <<"user">>}}, recv(<<"OnSessionTerminated">>)),
    ?assertEqual([], ets:tab2list(vmq_grpc_clients)),
    with_session(fun() -> ok end),
    _ = vmq_plugin:all(on_client_offline, [?SID]),
    ?assertMatch(#{reason := <<"offline">>}, recv(<<"OnClientDisconnected">>)),
    recv_none(),
    _ = vmq_plugin:all(on_session_expired, [?SID]),
    ?assertMatch(#{reason := <<"expired">>}, recv(<<"OnSessionTerminated">>)),
    ?assertEqual([], ets:tab2list(vmq_grpc_clients)).

new_session_keeps_client_info(_) ->
    start(['client.disconnected'], fun(_, _) -> #{} end),
    with_session(fun() ->
        %% the hook for the session taken over comes late
        _ = vmq_plugin:all(on_client_gone, [?SID]),
        ?assertMatch([_], ets:tab2list(vmq_grpc_clients))
    end).

%%%===================================================================
%%% Failures
%%%===================================================================
failed_action_deny(_) ->
    start_failing(),
    _ = [
        begin
            application:set_env(vmq_grpc, test_response, Response),
            ?assertEqual({Response, {error, not_authorized}}, {Response, register_client()}),
            ?assertEqual({Response, {error, not_authorized}}, {Response, publish([<<"a">>])}),
            ?assertEqual(
                {Response, {error, not_authorized}}, {Response, subscribe([{[<<"a">>], 0}])}
            )
        end
     || Response <- failing_responses()
    ],
    ok.

failed_action_ignore(_) ->
    application:set_env(vmq_grpc, failed_action, ignore),
    start_failing(),
    _ = [
        begin
            application:set_env(vmq_grpc, test_response, Response),
            ?assertEqual({error, plugin_chain_exhausted}, register_client()),
            ?assertEqual({error, plugin_chain_exhausted}, publish([<<"a">>])),
            ?assertEqual({error, plugin_chain_exhausted}, subscribe([{[<<"a">>], 0}]))
        end
     || Response <- failing_responses()
    ],
    ok.

unreachable_provider_denies(_) ->
    start_unreachable(),
    {error, not_authorized} = register_client(),
    {error, not_authorized} = publish([<<"a">>]),
    {error, not_authorized} = subscribe([{[<<"a">>], 0}]),
    {error, not_authorized} = publish_m5([<<"a">>]),
    %% nothing to decide
    [next] = vmq_plugin:all(on_register, [?PEER, ?SID, <<"user">>]).

unreachable_provider_ignored(_) ->
    application:set_env(vmq_grpc, failed_action, ignore),
    start_unreachable(),
    {error, plugin_chain_exhausted} = register_client(),
    {error, plugin_chain_exhausted} = publish([<<"a">>]),
    {error, plugin_chain_exhausted} = subscribe([{[<<"a">>], 0}]).

timeout_leaves_no_messages(_) ->
    start(['client.authenticate'], fun(_, _) ->
        timer:sleep(?TIMEOUT + 200),
        bool(true)
    end),
    {Time, {error, not_authorized}} = timer:tc(fun register_client/0),
    ?assert(Time < (?TIMEOUT + 150) * 1000),
    flush(),
    %% A late response must not end up in the mailbox of the session
    receive
        Msg -> ct:fail({unexpected_message, Msg})
    after 500 -> ok
    end.

subscribe_has_a_single_deadline(_) ->
    start(['client.authorize'], fun(_, _) -> noreply end),
    Topics = [{[integer_to_binary(I)], 0} || I <- lists:seq(1, 10)],
    {Time, {error, not_authorized}} = timer:tc(fun() -> subscribe(Topics) end),
    ?assert(Time < 2 * ?TIMEOUT * 1000).

overload_fails_fast(_) ->
    application:set_env(vmq_grpc, pool_size, 1),
    application:set_env(vmq_grpc, max_pending_requests, 5),
    start(['client.authenticate'], fun(_, _) -> noreply end),
    Times = pmap(fun(_) -> element(1, timer:tc(fun register_client/0)) end, lists:seq(1, 20)),
    ?assertEqual(15, length([T || T <- Times, T < ?TIMEOUT * 1000 div 2])).

notifications_do_not_block_decisions(_) ->
    application:set_env(vmq_grpc, pool_size, 1),
    application:set_env(vmq_grpc, max_pending_requests, 10),
    start(['client.authenticate', 'client.disconnected'], fun
        (<<"OnClientAuthenticate">>, _) -> bool(true);
        (_, _) -> noreply
    end),
    _ = [vmq_plugin:all(on_client_offline, [?SID]) || _ <- lists:seq(1, 100)],
    ok = register_client(),
    ?assertEqual(95, metric(grpc_client_disconnected_errors)).

non_utf8_password(_) ->
    start(['client.authenticate'], fun(_, _) -> bool(true) end),
    {error, not_authorized} = vmq_plugin:all_till_ok(auth_on_register, [
        ?PEER, ?SID, <<"user">>, <<255, 254>>, true
    ]),
    recv_none().

%%%===================================================================
%%% Connection
%%%===================================================================
provider_restart(_) ->
    start(['client.authenticate'], fun(_, _) -> bool(true) end),
    ok = register_client(),
    Port = vmq_grpc_test_provider:port(get(provider)),
    stop_provider(),
    wait_until(fun() -> vmq_grpc_client:connections() =:= 0 end),
    {error, not_authorized} = register_client(),
    flush(),
    start_provider(Port, ['client.authorize'], fun(_, _) -> bool(true) end),
    %% it is loaded again, and may ask for other hooks
    wait_until(fun() -> vmq_grpc_provider:hooks() =:= #{'client.authorize' => []} end),
    _ = recv(<<"OnProviderLoaded">>),
    ok = publish([<<"a">>]).

goaway(_) ->
    application:set_env(vmq_grpc, pool_size, 1),
    Self = self(),
    start(['client.authenticate'], fun(_, _) ->
        Self ! {handler, self()},
        receive
            continue -> bool(true)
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

stream_limit(_) ->
    application:set_env(vmq_grpc, pool_size, 1),
    Server = #{transport => tcp, settings => #{max_concurrent_streams => 3}},
    start(
        ['client.authenticate'],
        fun(_, _) ->
            timer:sleep(20),
            bool(true)
        end,
        Server
    ),
    Results = pmap(fun(_) -> register_client() end, lists:seq(1, 20)),
    ?assertEqual([ok], lists:usort(Results)).

latency(_) ->
    start(['client.authenticate'], fun(_, _) ->
        %% a "Trailers-Only" response comes in a single packet
        {grpc_status, 13}
    end),
    N = 50,
    {Time, _} = timer:tc(fun() -> [register_client() || _ <- lists:seq(1, N)] end),
    %% This is far less than the delay caused by Nagle's algorithm
    ?assert(Time div N < 20000, Time div N).

many_concurrent_calls(_) ->
    application:set_env(vmq_grpc, request_timeout, 10000),
    start(['client.authorize'], fun(_, #{topic := T}) ->
        bool(binary_to_integer(T) rem 2 =:= 0)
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
    start(['client.authenticate'], fun(_, #{clientinfo := #{clientid := Id}}) ->
        case Id of
            <<"client">> -> bool(true);
            _ -> {grpc_status, 13}
        end
    end),
    ok = register_client(),
    {error, _} = vmq_plugin:all_till_ok(auth_on_register, [
        ?PEER, {"", <<"other">>}, <<"user">>, <<"secret">>, true
    ]),
    Metrics = #{Id => Value || {_, _, Id, _, _, Value} <- vmq_grpc_metrics:metrics()},
    ?assertMatch(
        #{
            grpc_connections := 2,
            grpc_connects := 2,
            grpc_client_authenticate_requests := 2,
            grpc_client_authenticate_errors := 1
        },
        Metrics
    ),
    %% picked up by VerneMQ
    ?assertMatch(
        [_], [ok || {{metric_def, _, _, grpc_connects, _, _}, 2} <- vmq_metrics:metrics()]
    ).

tls(Config) ->
    {Server, Client} = tls_config("localhost", Config),
    start(['client.authenticate'], fun(_, _) -> bool(true) end, Server, Client),
    ok = register_client().

tls_untrusted_server(Config) ->
    {Server, ClientCert} = tls_config("localhost", Config),
    {_, Client} = tls_config("other", Config),
    _ = [application:set_env(vmq_grpc, K, V) || {K, V} <- Client, K =:= cafile],
    start_provider(0, ['client.authenticate'], fun(_, _) -> bool(true) end, Server),
    set_endpoint("https"),
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc),
    wait_until(fun() -> metric(grpc_connect_errors) > 0 end),
    ?assertEqual(0, vmq_grpc_client:connections()),
    {error, not_authorized} = register_client(),
    %% ... unless told otherwise
    ok = vmq_plugin_mgr:disable_plugin(vmq_grpc),
    load_app(),
    set_endpoint("https"),
    _ = [application:set_env(vmq_grpc, K, V) || {K, V} <- ClientCert],
    application:set_env(vmq_grpc, verify_peer, false),
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc),
    wait_until(fun() -> vmq_grpc_provider:hooks() =/= undefined end),
    ok = register_client().

schema(_) ->
    Schema = cuttlefish_schema:files([
        filename:join(code:priv_dir(vmq_grpc), "vmq_grpc.schema")
    ]),
    Defaults = proplists:get_value(vmq_grpc, cuttlefish_generator:map(Schema, [])),
    ?assertEqual("http://127.0.0.1:9000", proplists:get_value(endpoint, Defaults)),
    ?assertEqual(deny, proplists:get_value(failed_action, Defaults)),
    ?assertEqual(0, proplists:get_value(authz_cache_ttl, Defaults)),
    %% The defaults of the application are the same, for when there's no schema
    _ = [
        ?assertEqual({K, V}, {K, proplists:get_value(K, Defaults)})
     || {K, V} <- element(2, file_env()), proplists:is_defined(K, Defaults)
    ],
    _ = [
        ?assertMatch({error, _, _}, cuttlefish_generator:map(Schema, [{["vmq_grpc", K], V}]))
     || {K, V} <- [
            {"endpoint", "localhost:9000"},
            {"endpoint", "ftp://localhost:9000"},
            {"endpoint", "http://localhost:9000/path"},
            {"failed_action", "allow"},
            {"request_timeout", "0"},
            {"authz_cache_ttl", "-1"},
            {"cafile", "/no/such/file"}
        ]
    ],
    ok.

%%%===================================================================
%%% Helpers
%%%===================================================================
%% Disabling the plugin unloads the application, and thereby its environment
load_app() ->
    case application:load(vmq_grpc) of
        ok -> ok;
        {error, {already_loaded, _}} -> ok
    end.

start(Hooks) ->
    start(Hooks, fun(_, _) -> #{} end).

start(Hooks, Handler) ->
    start(Hooks, Handler, #{transport => tcp}).

start(Hooks, Handler, ServerOpts) ->
    start(Hooks, Handler, ServerOpts, []).

start(Hooks, Handler, ServerOpts, Env) ->
    _ = [application:set_env(vmq_grpc, K, V) || {K, V} <- Env],
    start_provider(0, Hooks, Handler, ServerOpts),
    set_endpoint(
        case ServerOpts of
            #{transport := tcp} -> "http";
            _ -> "https"
        end
    ),
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc),
    {ok, PoolSize} = application:get_env(vmq_grpc, pool_size),
    wait_until(fun() ->
        vmq_grpc_provider:hooks() =/= undefined andalso
            vmq_grpc_client:connections() =:= PoolSize
    end).

set_endpoint(Scheme) ->
    Port = vmq_grpc_test_provider:port(get(provider)),
    Url = lists:flatten(io_lib:format("~s://localhost:~p", [Scheme, Port])),
    application:set_env(vmq_grpc, endpoint, Url).

start_provider(Port, Hooks, Handler) ->
    start_provider(Port, Hooks, Handler, #{transport => tcp}).

start_provider(Port, Hooks, Handler, ServerOpts) ->
    HookSpecs = lists:map(
        fun
            ({Name, Topics}) -> #{name => atom_to_binary(Name), topics => Topics};
            (Name) -> #{name => atom_to_binary(Name)}
        end,
        Hooks
    ),
    Server = vmq_grpc_test_provider:start(
        Port,
        fun
            (<<"OnProviderLoaded">>, _) -> #{hooks => HookSpecs};
            (<<"OnProviderUnloaded">>, _) -> #{};
            (Method, Req) -> Handler(Method, Req)
        end,
        ServerOpts
    ),
    put(provider, Server).

stop_provider() ->
    vmq_grpc_test_provider:stop(erase(provider)),
    %% stopping the listener might leave the connections open
    _ = [exit(Conn, kill) || Conn <- connections()],
    ok.

start_unreachable() ->
    {ok, Socket} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Socket),
    ok = gen_tcp:close(Socket),
    application:set_env(vmq_grpc, endpoint, "http://127.0.0.1:" ++ integer_to_list(Port)),
    ok = vmq_plugin_mgr:enable_plugin(vmq_grpc).

start_failing() ->
    start(['client.authenticate', 'client.authorize'], fun(_, _) ->
        {ok, Response} = application:get_env(vmq_grpc, test_response),
        Response
    end).

failing_responses() ->
    [
        noreply,
        {grpc_status, 13},
        {http_status, 503},
        {raw, <<>>},
        {raw, <<0, 100:32, 1>>},
        {raw, <<1, 0:32>>},
        {raw, <<0, 2:32, 255, 255>>}
    ].

conn_procs() ->
    [Pid || {{vmq_grpc_conn, _}, Pid, _, _} <- supervisor:which_children(vmq_grpc_sup)].

connections() ->
    [Conn || Pid <- conn_procs(), Conn <- [element(6, sys:get_state(Pid))], is_pid(Conn)].

file_env() ->
    {ok, [{application, vmq_grpc, Props}]} = file:consult(code:where_is_file("vmq_grpc.app")),
    lists:keyfind(env, 1, Props).

register_client() ->
    vmq_plugin:all_till_ok(auth_on_register, [?PEER, ?SID, <<"user">>, <<"secret">>, true]).

publish(Topic) ->
    vmq_plugin:all_till_ok(auth_on_publish, [<<"user">>, ?SID, 0, Topic, <<"payload">>, false]).

publish_m5(Topic) ->
    vmq_plugin:all_till_ok(auth_on_publish_m5, [
        <<"user">>, ?SID, 0, Topic, <<"payload">>, false, #{}
    ]).

subscribe(Topics) ->
    vmq_plugin:all_till_ok(auth_on_subscribe, [<<"user">>, ?SID, Topics]).

subscribe_m5(Topics) ->
    vmq_plugin:all_till_ok(auth_on_subscribe_m5, [<<"user">>, ?SID, Topics, #{}]).

notifications() ->
    [
        'client.connected',
        'client.unsubscribe',
        'session.subscribed',
        'session.unsubscribed',
        'message.delivered'
    ].

%% Registers in another process, which is gone when this function returns
with_session(Fun) ->
    {_, Ref} = spawn_monitor(fun() ->
        _ = vmq_plugin:all(on_register, [?PEER, ?SID, <<"user">>]),
        Fun()
    end),
    receive
        {'DOWN', Ref, _, _, Reason} -> ?assertEqual(normal, Reason)
    end.

bool(Bool) ->
    #{type => 'STOP_AND_RETURN', value => {bool_result, Bool}}.

message(Message) ->
    #{type => 'STOP_AND_RETURN', value => {message, Message}}.

recv(Method) ->
    receive
        {grpc, Method, Req} -> Req
    after 5000 -> ct:fail({not_called, Method})
    end.

recv_none() ->
    receive
        {grpc, Method, _} when Method =/= <<"OnProviderLoaded">> -> ct:fail({called, Method})
    after 100 -> ok
    end.

recv_none(Method) ->
    receive
        {grpc, Method, _} -> ct:fail({called, Method})
    after 100 -> ok
    end.

flush() ->
    receive
        {grpc, _, _} -> flush()
    after 0 -> ok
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
        ok = file:write_file(Path, public_key:pem_encode([{T, D, not_encrypted} || {T, D} <- Entries])),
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
