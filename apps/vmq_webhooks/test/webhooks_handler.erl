-module(webhooks_handler).
-include_lib("vernemq_dev/include/vernemq_dev.hrl").
-include("vmq_webhooks_test.hrl").

-export([init/2]).
-export([terminate/3]).

-export([start_endpoint_clear/1,
         start_endpoint_tls/1,
         stop_endpoint_clear/0,
         stop_endpoint_tls/0]).

-define(DEBUG, false).

start_endpoint_tls(#{port:= _HTTPSPort,
                     keyfile:= _KeyFile,
                     certfile:= _CertFile,
                     cacertfile:= _CACertFile} = SocketOpts) ->
    RanchOpts = maps:to_list(SocketOpts),
    {ok, _} = cowboy:start_tls(https, RanchOpts, #{env => #{dispatch => route()}}),
    ok.

start_endpoint_clear(HTTPPort) ->
    {ok, _} = cowboy:start_clear(http, [{port, HTTPPort}],
                                 #{env => #{dispatch => route()}}).

route() -> cowboy_router:compile(
                 [{'_', [{"/", ?MODULE, []},
                           {"/auth-next", ?MODULE, []},
                           {"/auth-owner", ?MODULE, []},
                           {"/cache", ?MODULE, []},
                           {"/cache1s", ?MODULE, []},
                           {"/cache_no_store", ?MODULE, []},
                           {"/cache_no_cache", ?MODULE, []},
                           {"/cache_zero", ?MODULE, []},
                           {"/slow_chunks", ?MODULE, []},
                           {"/concurrency", ?MODULE, []}]}]).

stop_endpoint_tls() ->
    cowboy:stop_listener(https).
stop_endpoint_clear() ->
    cowboy:stop_listener(http).

%% Cowboy callbacks
init(Req, State) ->
    Hook = cowboy_req:header(<<"vernemq-hook">>, Req),
    {ok, Body, Req1} = cowboy_req:read_body(Req),
    ?DEBUG andalso io:format(user, ">>> ~s~n", [Body]),
    case cowboy_req:path(Req) of
        <<"/">> ->
            {Code, Resp} = process_hook(Hook, vmq_json:decode(Body, [{labels, atom}, return_maps])),
            Req2 =
                cowboy_req:reply(Code,
                                 #{<<"content-type">> => <<"text/json">>},
                                 encode(Resp), Req1),
            {ok, Req2, State};
        <<"/auth-next">> ->
            Auth = vmq_json:decode(Body, [{labels, atom}, return_maps]),
            {Code, Resp} = auth_next_endpoint(Hook, Auth),
            Req2 = cowboy_req:reply(Code,
                                    #{<<"content-type">> => <<"text/json">>},
                                    encode(Resp), Req1),
            {ok, Req2, State};
        <<"/auth-owner">> ->
            Auth = vmq_json:decode(Body, [{labels, atom}, return_maps]),
            {Code, Resp} = auth_owner_endpoint(Hook, Auth),
            Req2 = cowboy_req:reply(Code,
                                    #{<<"content-type">> => <<"text/json">>},
                                    encode(Resp), Req1),
            {ok, Req2, State};
        <<"/cache">> ->
            {Code, Resp} = process_cache_hook(Hook, vmq_json:decode(Body, [{labels, atom}, return_maps])),
            Req2 =
                cowboy_req:reply(Code,
                                 #{<<"content-type">> => <<"text/json">>,
                                   <<"Cache-control">> => <<"max-age=86400">>},
                                 encode(Resp), Req1),
            {ok, Req2, State};
        <<"/cache1s">> ->
            {Code, Resp} = process_cache_hook(Hook, vmq_json:decode(Body, [{labels, atom}, return_maps])),
            Req2 =
                cowboy_req:reply(Code,
                                  #{<<"content-type">> => <<"text/json">>,
                                    <<"Cache-control">> => <<"max-age=1">>},
                                  encode(Resp), Req1),
            {ok, Req2, State};
        <<"/cache_no_store">> ->
            {Code, Resp} = process_cache_hook(Hook, vmq_json:decode(Body, [{labels, atom}, return_maps])),
            Req2 =
                cowboy_req:reply(Code,
                                  #{<<"content-type">> => <<"text/json">>,
                                    <<"Cache-control">> => <<"no-store, max-age=86400">>},
                                  encode(Resp), Req1),
            {ok, Req2, State};
        <<"/cache_no_cache">> ->
            {Code, Resp} = process_cache_hook(Hook, vmq_json:decode(Body, [{labels, atom}, return_maps])),
            Req2 =
                cowboy_req:reply(Code,
                                  #{<<"content-type">> => <<"text/json">>,
                                    <<"Cache-control">> => <<"no-cache, max-age=86400">>},
                                  encode(Resp), Req1),
            {ok, Req2, State};
        <<"/cache_zero">> ->
            {Code, Resp} = process_cache_hook(Hook, vmq_json:decode(Body, [{labels, atom}, return_maps])),
            Req2 =
                cowboy_req:reply(Code,
                                  #{<<"content-type">> => <<"text/json">>,
                                    <<"Cache-control">> => <<"max-age=0">>},
                                  encode(Resp), Req1),
            {ok, Req2, State};
        <<"/slow_chunks">> ->
            Req2 = cowboy_req:stream_reply(200, #{<<"content-type">> => <<"text/json">>}, Req1),
            timer:sleep(60),
            ok = cowboy_req:stream_body(<<"{\"result\"">>, nofin, Req2),
            timer:sleep(60),
            ok = cowboy_req:stream_body(<<":\"ok\"}">>, fin, Req2),
            {ok, Req2, State};
        <<"/concurrency">> ->
            %% Hold every request until the expected number is in flight at
            %% once, so the test observes whether the client really runs them
            %% concurrently. Bounded so a capped client still gets answers.
            {Counters, Expected} = persistent_term:get(?CONCURRENCY_PROBE),
            case atomics:add_get(Counters, ?CONCURRENCY_IN_FLIGHT, 1) >= Expected of
                true -> atomics:put(Counters, ?CONCURRENCY_REACHED, 1);
                false -> await_concurrency(Counters, 100)
            end,
            atomics:sub(Counters, ?CONCURRENCY_IN_FLIGHT, 1),
            Req2 = cowboy_req:reply(200,
                                    #{<<"content-type">> => <<"text/json">>},
                                    encode(#{result => <<"ok">>}), Req1),
            {ok, Req2, State}
    end.

await_concurrency(_Counters, 0) ->
    ok;
await_concurrency(Counters, PollsLeft) ->
    case atomics:get(Counters, ?CONCURRENCY_REACHED) of
        1 -> ok;
        0 ->
            timer:sleep(10),
            await_concurrency(Counters, PollsLeft - 1)
    end.

encode(Term) ->
    Encoded = vmq_json:encode(Term),
    ?DEBUG andalso io:format(user, "<<< ~s~n", [Encoded]),
    Encoded.


process_cache_hook(<<"auth_on_register">>, #{username := SenderPid}) ->
    Pid = list_to_pid(binary_to_list(SenderPid)),
    Pid ! cache_auth_on_register_ok,
    {200, #{result => <<"ok">>}};
process_cache_hook(<<"auth_on_register_m5">>, #{username := SenderPid}) ->
    Pid = list_to_pid(binary_to_list(SenderPid)),
    Pid ! cache_auth_on_register_m5_ok,
    {200, #{result => <<"ok">>}};
process_cache_hook(<<"auth_on_publish">>, #{username := SenderPid}) ->
    Pid = list_to_pid(binary_to_list(SenderPid)),
    Pid ! cache_auth_on_publish_ok,
    {200, #{result => <<"ok">>}};
process_cache_hook(<<"auth_on_publish_m5">>, #{username := SenderPid}) ->
    Pid = list_to_pid(binary_to_list(SenderPid)),
    Pid ! cache_auth_on_publish_ok,
    {200, #{result => <<"ok">>}};
process_cache_hook(<<"auth_on_subscribe">>, #{username := SenderPid}) ->
    Pid = list_to_pid(binary_to_list(SenderPid)),
    Pid ! cache_auth_on_subscribe_ok,
    {200, #{result => <<"ok">>}};
process_cache_hook(<<"auth_on_subscribe_m5">>, #{username := SenderPid}) ->
    Pid = list_to_pid(binary_to_list(SenderPid)),
    Pid ! cache_auth_on_subscribe_ok,
    {200, #{result => <<"ok">>}}.

auth_on_register(#{peer_addr := ?PEER_BIN,
                   peer_port := ?PEERPORT,
                   client_id := <<"undefined_creds">>,
                   mountpoint := ?MOUNTPOINT_BIN,
                   username := null,
                   password := null,
                   clean_session := true
                 }) ->
    {200, #{result => <<"ok">>}};
auth_on_register(#{peer_addr := ?PEER_BIN,
                   peer_port := ?PEERPORT,
                   client_id := ?LISTENER_INFO_CLIENT_ID,
                   mountpoint := ?MOUNTPOINT_BIN,
                   username := ?USERNAME,
                   password := ?PASSWORD,
                   clean_session := true,
                   client_cert := <<"client cert">>,
                   listener_addr := ?PEER_BIN,
                   listener_port := 1883,
                   listener_type := <<"mqtt">>,
                   tls_sni := <<"mqtt.example.com">>
                 }) ->
    {200, #{result => <<"ok">>}};
auth_on_register(#{peer_addr := ?PEER_BIN,
                   peer_port := ?PEERPORT,
                   client_id := ?LISTENER_INFO_UNIX_CLIENT_ID,
                   mountpoint := ?MOUNTPOINT_BIN,
                   username := ?USERNAME,
                   password := ?PASSWORD,
                   clean_session := true,
                   listener_addr := <<"local">>,
                   listener_port := 0,
                   listener_type := <<"mqtt">>
                 }) ->
    {200, #{result => <<"ok">>}};
auth_on_register(#{peer_addr := ?PEER_BIN,
                   peer_port := ?PEERPORT,
                   client_id := ?LISTENER_INFO_NULLS_CLIENT_ID,
                   mountpoint := ?MOUNTPOINT_BIN,
                   username := ?USERNAME,
                   password := ?PASSWORD,
                   clean_session := true,
                   client_cert := null,
                   listener_addr := ?PEER_BIN,
                   listener_port := 8883,
                   listener_type := <<"mqtts">>,
                   tls_sni := null
                 }) ->
    {200, #{result => <<"ok">>}};
auth_on_register(#{peer_addr := ?PEER_BIN,
                   peer_port := ?PEERPORT,
                   client_id := ?ALLOWED_CLIENT_ID,
                   mountpoint := ?MOUNTPOINT_BIN,
                   username := ?USERNAME,
                   password := ?PASSWORD,
                   clean_session := true
                  }) ->
    {200, #{result => <<"ok">>}};
auth_on_register(#{client_id := ?CANCEL_CLIENT_ID}) ->
    timer:sleep(800),
    {200, #{result => <<"ok">>}};
auth_on_register(#{client_id := ?NOT_ALLOWED_CLIENT_ID}) ->
    {200, #{result => #{error => <<"not_allowed">>}}};
auth_on_register(#{client_id := ?IGNORED_CLIENT_ID}) ->
    {200, #{result => <<"next">>}};
auth_on_register(#{client_id := ?CHANGED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{mountpoint => <<"mynewmount">>,
                           client_id => <<"changed_client_id">>}}};
auth_on_register(#{username := ?CHANGED_USERNAME}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{username => <<"changed_username">>}}};
auth_on_register(#{subscriberid := <<"internal_server_error">>}) ->
    throw(internal_server_error).

auth_on_register_m5(#{peer_addr := ?PEER_BIN,
                      peer_port := ?PEERPORT,
                      client_id := ?LISTENER_INFO_CLIENT_ID,
                      mountpoint := ?MOUNTPOINT_BIN,
                      username := ?USERNAME,
                      password := ?PASSWORD,
                      clean_start := true,
                      properties := #{},
                      client_cert := <<"client cert">>,
                      listener_addr := ?PEER_BIN,
                      listener_port := 1883,
                      listener_type := <<"mqtt">>,
                      tls_sni := <<"mqtt.example.com">>
                     }) ->
    {200, #{result => <<"ok">>}};
auth_on_register_m5(#{client_id := <<"enhanced-webhook-client">>,
                      username := ?USERNAME}) ->
    {200, #{result => <<"ok">>}};
auth_on_register_m5(#{peer_addr := ?PEER_BIN,
                      peer_port := ?PEERPORT,
                      client_id := ?ALLOWED_CLIENT_ID,
                      mountpoint := ?MOUNTPOINT_BIN,
                      username := ?USERNAME,
                      password := ?PASSWORD,
                      clean_start := true
                     }) ->
    {200, #{result => <<"ok">>}};
auth_on_register_m5(#{client_id := ?CANCEL_CLIENT_ID_M5}) ->
    timer:sleep(800),
    {200, #{result => <<"ok">>}};
auth_on_register_m5(#{client_id := ?NOT_ALLOWED_CLIENT_ID}) ->
    {200, #{result => #{error => <<"not_allowed">>}}};
auth_on_register_m5(#{client_id := ?IGNORED_CLIENT_ID}) ->
    {200, #{result => <<"next">>}};
auth_on_register_m5(#{client_id := ?CHANGED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{mountpoint => <<"mynewmount">>,
                           client_id => <<"changed_client_id">>}}};
auth_on_register_m5(#{username := ?CHANGED_USERNAME}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{username => <<"changed_username">>}}};
auth_on_register_m5(#{client_id := ?WITH_PROPERTIES,
                      properties :=
                          #{?P_SESSION_EXPIRY_INTERVAL := 5,
                            ?P_RECEIVE_MAX := 10,
                            ?P_TOPIC_ALIAS_MAX := 15,
                            ?P_REQUEST_RESPONSE_INFO := true,
                            ?P_REQUEST_PROBLEM_INFO := true,
                            ?P_USER_PROPERTY :=
                                [#{key := <<"azE=">>,val := <<"djE=">>},
                                 #{key := <<"azE=">>,val := <<"djI=">>},
                                 #{key := <<"azI=">>,val := <<"djI=">>}] = UPS}}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{properties => #{?P_USER_PROPERTY => UPS}}}};
auth_on_register_m5(#{subscriberid := <<"internal_server_error">>}) ->
    throw(internal_server_error).

auth_on_publish(#{username := ?USERNAME,
                  client_id := ?ALLOWED_CLIENT_ID,
                  mountpoint := ?MOUNTPOINT_BIN,
                  qos := 1,
                  topic := ?TOPIC,
                  payload := ?PAYLOAD,
                  retain := false
                 }) ->
    {200, #{result => <<"ok">>}};
auth_on_publish(#{username := ?USERNAME,
                  client_id := ?BASE64_PAYLOAD_CLIENT_ID,
                  mountpoint := ?MOUNTPOINT_BIN,
                  qos := 1,
                  topic := ?TOPIC,
                  payload := Base64Payload,
                  retain := false
                 }) ->
    ?PAYLOAD = base64:decode(Base64Payload),
    {200, #{result => <<"ok">>,
            modifiers => #{payload => base64:encode(?PAYLOAD)}}};
auth_on_publish(#{username := ?USERNAME,
                  client_id := ?NO_PAYLOAD_CLIENT_ID,
                  mountpoint := ?MOUNTPOINT_BIN,
                  qos := 1,
                  topic := ?TOPIC,
                  retain := false
                 }=Args) ->
    false = maps:is_key(payload, Args),
    {200, #{result => <<"ok">>}};
auth_on_publish(#{client_id := ?NOT_ALLOWED_CLIENT_ID}) ->
    {200, #{result => #{error => <<"not_allowed">>}}};
auth_on_publish(#{client_id := ?IGNORED_CLIENT_ID}) ->
    {200, #{result => <<"next">>}};
auth_on_publish(#{client_id := ?CHANGED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{topic => <<"rewritten/topic">>}}};
auth_on_publish(#{subscriberid := <<"internal_server_error">>}) ->
    throw(internal_server_error).

auth_on_publish_m5(#{username := ?USERNAME,
                     client_id := ?ALLOWED_CLIENT_ID,
                     mountpoint := ?MOUNTPOINT_BIN,
                     qos := 1,
                     topic := ?TOPIC,
                     payload := ?PAYLOAD,
                     retain := false
                    }) ->
    {200, #{result => <<"ok">>}};
auth_on_publish_m5(#{username := ?USERNAME,
                     client_id := ?BASE64_PAYLOAD_CLIENT_ID,
                     mountpoint := ?MOUNTPOINT_BIN,
                     qos := 1,
                     topic := ?TOPIC,
                     payload := Base64Payload,
                     retain := false
                    }) ->
    ?PAYLOAD = base64:decode(Base64Payload),
    {200, #{result => <<"ok">>,
            modifiers => #{payload => base64:encode(?PAYLOAD)}}};
auth_on_publish_m5(#{username := ?USERNAME,
                     client_id := ?NO_PAYLOAD_CLIENT_ID,
                     mountpoint := ?MOUNTPOINT_BIN,
                     qos := 1,
                     topic := ?TOPIC,
                     retain := false
                    }=Args) ->
    false = maps:is_key(payload, Args),
    {200, #{result => <<"ok">>}};
auth_on_publish_m5(#{client_id := ?NOT_ALLOWED_CLIENT_ID}) ->
    {200, #{result => #{error => <<"not_allowed">>}}};
auth_on_publish_m5(#{client_id := ?IGNORED_CLIENT_ID}) ->
    {200, #{result => <<"next">>}};
auth_on_publish_m5(#{client_id := ?CHANGED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{topic => <<"rewritten/topic">>}}};
auth_on_publish_m5(#{client_id := <<"modify_props">>,
                properties := #{?P_USER_PROPERTY := [#{key := <<"azE=">>,
                                                       val := <<"djE=">>},
                                                     #{key := <<"azI=">>,
                                                       val := <<"djI=">>}],
                                ?P_CORRELATION_DATA := <<"correlation_data">>,
                                ?P_RESPONSE_TOPIC := <<"responsetopic">>,
                                ?P_PAYLOAD_FORMAT_INDICATOR := <<"utf8">>,
                                ?P_CONTENT_TYPE := <<"content_type">>}}) ->
    ModifiedProps =
        #{?P_USER_PROPERTY => [#{key => <<"azE=">>, val => <<"djE=">>},
                               #{key => <<"azI=">>, val => <<"djI=">>},
                               #{key => <<"azM=">>, val => <<"djM=">>}],
          ?P_CORRELATION_DATA => <<"modified_correlation_data">>,
          ?P_RESPONSE_TOPIC => <<"modified_responsetopic">>,
          ?P_PAYLOAD_FORMAT_INDICATOR => <<"undefined">>,
          ?P_CONTENT_TYPE => <<"modified_content_type">>},
    {200, #{result => <<"ok">>,
            modifiers =>
                #{properties => ModifiedProps}}};
auth_on_publish_m5(#{subscriberid := <<"internal_server_error">>}) ->
    throw(internal_server_error).

auth_on_subscribe(#{username := ?USERNAME,
                    client_id := ?ALLOWED_CLIENT_ID,
                    mountpoint := ?MOUNTPOINT_BIN,
                    topics := [#{topic := ?TOPIC, qos := 1}]
                 }) ->
    {200, #{result => <<"ok">>}};
auth_on_subscribe(#{client_id := ?NOT_ALLOWED_CLIENT_ID}) ->
    {200, #{result => #{error => <<"not_allowed">>}}};
auth_on_subscribe(#{client_id := ?IGNORED_CLIENT_ID}) ->
    {200, #{result => <<"next">>}};
auth_on_subscribe(#{client_id := ?CHANGED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>,
            topics =>
                [#{topic => <<"rewritten/topic">>,
                   qos => 2},
                 #{topic => <<"forbidden/topic">>,
                   qos => 128}]}};
auth_on_subscribe(#{subscriberid := <<"internal_server_error">>}) ->
    throw(internal_server_error).

auth_on_subscribe_m5(#{username := ?USERNAME,
                       client_id := ?ALLOWED_CLIENT_ID,
                       mountpoint := ?MOUNTPOINT_BIN,
                       topics := [#{topic := ?TOPIC,
                                    qos:= 1,
                                    no_local := false,
                                    rap := false,
                                    retain_handling := <<"send_retain">>
                                   }],
                       properties :=
                           #{?P_USER_PROPERTY :=
                                 [#{key := <<"azE=">>,val := <<"djE=">>}],
                             ?P_SUBSCRIPTION_ID := [1,2,3]}}) ->
    {200, #{result => <<"ok">>}};
auth_on_subscribe_m5(#{client_id := ?NOT_ALLOWED_CLIENT_ID}) ->
    {200, #{result => #{error => <<"not_allowed">>}}};
auth_on_subscribe_m5(#{client_id := ?IGNORED_CLIENT_ID}) ->
    {200, #{result => <<"next">>}};
auth_on_subscribe_m5(#{client_id := ?CHANGED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{topics =>
                      [#{topic => <<"rewritten/topic">>,
                         qos => 2,
                         no_local => false,
                         rap => false,
                         retain_handling => <<"send_retain">>},
                       #{topic => <<"forbidden/topic">>,
                         qos => 135}]}}};
auth_on_subscribe_m5(#{subscriberid := <<"internal_server_error">>}) ->
    throw(internal_server_error).

on_register(#{peer_addr := ?PEER_BIN,
              peer_port := ?PEERPORT,
              mountpoint := ?MOUNTPOINT_BIN,
              client_id := ?ALLOWED_CLIENT_ID,
              username := BinPid}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_register_ok,
    {200, #{}}.

on_register_m5(#{peer_addr := ?PEER_BIN,
                 peer_port := ?PEERPORT,
                 mountpoint := ?MOUNTPOINT_BIN,
                 client_id := ?ALLOWED_CLIENT_ID,
                 username := BinPid,
                 properties :=
                     #{?P_SESSION_EXPIRY_INTERVAL := 5,
                       ?P_RECEIVE_MAX := 10,
                       ?P_TOPIC_ALIAS_MAX := 15,
                       ?P_REQUEST_RESPONSE_INFO := true,
                       ?P_REQUEST_PROBLEM_INFO := true,
                       ?P_USER_PROPERTY :=
                           [#{key := <<"azE=">>,val := <<"djE=">>}]}}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_register_m5_ok,
    {200, #{}}.

on_publish(#{username := BinPid,
             mountpoint := ?MOUNTPOINT_BIN,
             client_id := ?ALLOWED_CLIENT_ID,
             topic := ?TOPIC,
             qos := 1,
             payload := ?PAYLOAD,
             retain := false}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_publish_ok,
    {200, #{}}.

on_publish_m5(#{username := BinPid,
                mountpoint := ?MOUNTPOINT_BIN,
                client_id := ?ALLOWED_CLIENT_ID,
                topic := ?TOPIC,
                qos := 1,
                payload := ?PAYLOAD,
                retain := false,
                properties := #{?P_USER_PROPERTY := [#{key := <<"azE=">>,
                                                       val := <<"djE=">>},
                                                     #{key := <<"azI=">>,
                                                       val := <<"djI=">>}],
                                ?P_CORRELATION_DATA := <<"correlation_data">>,
                                ?P_RESPONSE_TOPIC := <<"responsetopic">>,
                                ?P_PAYLOAD_FORMAT_INDICATOR := <<"utf8">>,
                                ?P_CONTENT_TYPE := <<"content_type">>}}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_publish_m5_ok,
    {200, #{}}.

on_subscribe(#{username := BinPid,
               mountpoint := ?MOUNTPOINT_BIN,
               client_id := ?ALLOWED_CLIENT_ID,
               topics := [#{topic := ?TOPIC, qos := 1},
                          #{topic := ?TOPIC, qos := 128}]
              }) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_subscribe_ok,
    {200, #{}}.

on_subscribe_m5(#{username := BinPid,
                  mountpoint := ?MOUNTPOINT_BIN,
                  client_id := ?ALLOWED_CLIENT_ID,
                  topics := [#{topic := ?TOPIC, qos := 1,
                               no_local := false,
                               rap := false,
                               retain_handling := <<"send_retain">>},
                             #{topic := ?TOPIC, qos := 128}],
                  properties :=
                      #{?P_USER_PROPERTY := [#{key := <<"azE=">>,
                                               val := <<"djE=">>}],
                        ?P_SUBSCRIPTION_ID := [1,2,3]}
                 }) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_subscribe_m5_ok,
    {200, #{}}.

on_unsubscribe(#{client_id := ?ALLOWED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>}};
on_unsubscribe(#{client_id := ?CHANGED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>,
            topics => [<<"rewritten/topic">>,
                       <<"anotherrewrittentopic">>]}}.

on_unsubscribe_m5(#{client_id := ?ALLOWED_CLIENT_ID,
                    properties := #{?P_USER_PROPERTY :=
                                        [#{key := <<"azE=">>,
                                           val := <<"djE=">>}]}}) ->
    {200, #{result => <<"ok">>}};
on_unsubscribe_m5(#{client_id := ?CHANGED_CLIENT_ID}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{topics => [<<"rewritten/topic">>]}}}.

on_deliver(#{username := BinPid,
             mountpoint := ?MOUNTPOINT_BIN,
             client_id := ?ALLOWED_CLIENT_ID,
             qos := 1,
             topic := ?TOPIC,
             payload := ?PAYLOAD,
             retain := false}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_deliver_ok,
    {200, #{result => <<"ok">>}}.

on_deliver_m5(#{username := BinPid,
                mountpoint := ?MOUNTPOINT_BIN,
                client_id := ?ALLOWED_CLIENT_ID,
                qos := 1,
                topic := ?TOPIC,
                payload := ?PAYLOAD,
                retain := false}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_deliver_m5_ok,
    {200, #{result => <<"ok">>}};
on_deliver_m5(#{client_id := <<"modify_props">>,
                username := BinPid,
                properties := #{?P_USER_PROPERTY := [#{key := <<"azE=">>,
                                                       val := <<"djE=">>},
                                                     #{key := <<"azI=">>,
                                                       val := <<"djI=">>}],
                                ?P_CORRELATION_DATA := <<"correlation_data">>,
                                ?P_RESPONSE_TOPIC := <<"responsetopic">>,
                                ?P_PAYLOAD_FORMAT_INDICATOR := <<"utf8">>,
                                ?P_CONTENT_TYPE := <<"content_type">>}}) ->
    ModifiedProps =
        #{?P_USER_PROPERTY => [#{key => <<"azE=">>, val => <<"djE=">>},
                               #{key => <<"azI=">>, val => <<"djI=">>},
                               #{key => <<"azM=">>, val => <<"djM=">>}],
          ?P_CORRELATION_DATA => <<"modified_correlation_data">>,
          ?P_RESPONSE_TOPIC => <<"modified_responsetopic">>,
          ?P_PAYLOAD_FORMAT_INDICATOR => <<"undefined">>,
          ?P_CONTENT_TYPE => <<"modified_content_type">>},
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_deliver_m5_ok,
    {200, #{result => <<"ok">>,
            modifiers =>
                #{properties => ModifiedProps}}}.

on_offline_message(#{mountpoint := ?MOUNTPOINT_BIN,
                     client_id := BinPid}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_offline_message_ok,
    {200, #{}}.

on_client_wakeup(#{mountpoint := ?MOUNTPOINT_BIN,
                   client_id := BinPid}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_client_wakeup_ok,
    {200, #{}}.

on_client_offline(#{mountpoint := ?MOUNTPOINT_BIN,
                   client_id := BinPid}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_client_offline_ok,
    {200, #{}}.

on_client_gone(#{mountpoint := ?MOUNTPOINT_BIN,
                 client_id := BinPid}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_client_gone_ok,
    {200, #{}}.

on_session_expired(#{mountpoint := ?MOUNTPOINT_BIN,
                     client_id := BinPid}) ->
    Pid = list_to_pid(binary_to_list(BinPid)),
    Pid ! on_session_expired_ok,
    {200, #{}}.

on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := <<>>,
                         client_id := <<"enhanced-webhook-client">>},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"Q2xpZW50MQ==">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"Server1">>),
                  plugin_state => #{step => 1},
                  reason_code => 16#18}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := <<>>,
                         client_id := <<"enhanced-webhook-client">>},
             plugin_state := #{step := 1},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"Q2xpZW50Mg==">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"ServerFinal">>),
                  reason_code => 0}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := <<>>,
                         client_id := <<"enhanced-webhook-client">>},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"UmVhdXRoMQ==">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"ReauthChallenge">>),
                  plugin_state => #{step => <<"reauth-mqtt">>},
                  reason_code => 16#18}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := <<>>,
                         client_id := <<"enhanced-webhook-client">>},
             plugin_state := #{step := <<"reauth-mqtt">>},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"UmVhdXRoMg==">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"ReauthFinal">>),
                  reason_code => 0}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := <<>>,
                         client_id := <<"enhanced-webhook-client">>},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"UmVqZWN0">>}}}) ->
    {200, #{result =>
                #{error =>
                    #{reason_code => 16#87,
                      reason_string => <<"rejected">>,
                      user_properties => [
                          #{key => base64:encode(<<"reason">>),
                            val => base64:encode(<<"denied">>)},
                          #{key => base64:encode(<<"reason">>),
                            val => base64:encode(<<"try later">>)}
                      ]}}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := <<>>,
                         client_id := <<"enhanced-webhook-client">>},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"SW52YWxpZFJlYXNvbg==">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers => #{reason_code => 999}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := ?MOUNTPOINT_BIN,
                         client_id := ?ALLOWED_CLIENT_ID},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"QVVUSF9DT05USU5VRQ==">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"AUTH_CHALLENGE">>),
                  plugin_state => #{step => <<"initial">>},
                  reason_code => 16#18}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := ?MOUNTPOINT_BIN,
                         client_id := ?ALLOWED_CLIENT_ID},
             plugin_state := #{step := <<"initial">>},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"QVVUSF9EQVRBMg==">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"AUTH_FINAL">>),
                  reason_code => 0}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := ?MOUNTPOINT_BIN,
                         client_id := ?ALLOWED_CLIENT_ID},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"UkVBVVRIX0NPTlRJTlVF">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"REAUTH_CHALLENGE">>),
                  plugin_state => #{step => <<"reauth">>},
                  reason_code => 16#18}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := ?MOUNTPOINT_BIN,
                         client_id := ?ALLOWED_CLIENT_ID},
             plugin_state := #{step := <<"reauth">>},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"UkVBVVRIX0RBVEEy">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"REAUTH_FINAL">>),
                  reason_code => 0}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := ?MOUNTPOINT_BIN,
                         client_id := ?ALLOWED_CLIENT_ID},
             mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                 #{?P_AUTHENTICATION_DATA := <<"QVVUSF9SRUpFQ1Q=">>}}}) ->
    {200, #{result =>
                #{error =>
                    #{reason_code => 16#87,
                      reason_string => <<"rejected">>}}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := ?MOUNTPOINT_BIN,
                          client_id := ?ALLOWED_CLIENT_ID},
              mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                  #{?P_AUTHENTICATION_DATA := <<"QVVUSF9SRUdJU1RSQVRJT04=">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"AUTH_REGISTERED">>),
                  principal => #{username => <<"authenticated-webhook-user">>},
                  registration => #{max_message_size => 2048},
                  reason_code => 0}}};
on_auth_m5(#{client := #{username := ?USERNAME, mountpoint := ?MOUNTPOINT_BIN,
                          client_id := ?ALLOWED_CLIENT_ID},
              mqtt := #{method := <<"AUTH_METHOD">>, properties :=
                  #{?P_AUTHENTICATION_DATA := <<"QVVUSF9EQVRBMA==">>}}}) ->
    {200, #{result => <<"ok">>,
            modifiers =>
                #{authentication_data => base64:encode(<<"AUTH_DATA1">>),
                  reason_code => 0}}}.

auth_next_endpoint(Hook, #{mqtt := #{properties := Props}})
    when Hook =:= <<"on_auth_m5">>; Hook =:= <<"on_reauth_m5">> ->
    case base64:decode(maps:get(?P_AUTHENTICATION_DATA, Props)) of
        <<"OWNER_FINISH">> ->
            {200, #{result => #{error => #{reason_code => 16#87,
                                           reason_string => <<"selection restarted">>}}}};
        <<"SELECT_ERROR">> ->
            {200, #{result => #{error => #{reason_code => 16#87,
                                           reason_string => <<"selection failed">>}}}};
        _ ->
            {200, #{result => <<"next">>}}
    end.

auth_owner_endpoint(Hook, #{mqtt := #{properties := Props}} = Auth)
    when Hook =:= <<"on_auth_m5">>; Hook =:= <<"on_reauth_m5">> ->
    case {base64:decode(maps:get(?P_AUTHENTICATION_DATA, Props)),
          maps:get(plugin_state, Auth, undefined)} of
        {<<"OWNER_START">>, undefined} ->
            {200, #{result => <<"ok">>,
                    modifiers => #{reason_code => 16#18,
                                   authentication_data => base64:encode(<<"OWNER_CHALLENGE">>),
                                   plugin_state => #{owner => <<"selected">>}}}};
        {<<"OWNER_FINISH">>, #{owner := <<"selected">>}} ->
            {200, #{result => <<"ok">>,
                    modifiers => #{reason_code => 0,
                                   authentication_data => base64:encode(<<"OWNER_FINAL">>)}}};
        {<<"PIN_NEXT_START">>, undefined} ->
            {200, #{result => <<"ok">>,
                    modifiers => #{reason_code => 16#18,
                                   plugin_state => #{owner => <<"next">>}}}};
        {<<"PIN_NEXT">>, #{owner := <<"next">>}} ->
            {200, #{result => <<"next">>}};
        {<<"PIN_INVALID_START">>, undefined} ->
            {200, #{result => <<"ok">>,
                    modifiers => #{reason_code => 16#18,
                                   plugin_state => #{owner => <<"invalid">>}}}};
        {<<"PIN_INVALID">>, #{owner := <<"invalid">>}} ->
            {200, #{result => <<"ok">>,
                    modifiers => #{reason_code => 999}}};
        {<<"SELECT_ERROR">>, undefined} ->
            {200, #{result => <<"ok">>, modifiers => #{reason_code => 0}}}
    end.

terminate(_Reason, _Req, _State) ->
	ok.

process_hook(<<"auth_on_register">>, Body) ->
    auth_on_register(Body);
process_hook(<<"auth_on_publish">>, Body) ->
    auth_on_publish(Body);
process_hook(<<"auth_on_subscribe">>, Body) ->
    auth_on_subscribe(Body);
process_hook(<<"on_register">>, Body) ->
    on_register(Body);
process_hook(<<"on_publish">>, Body) ->
    on_publish(Body);
process_hook(<<"on_subscribe">>, Body) ->
    on_subscribe(Body);
process_hook(<<"on_unsubscribe">>, Body) ->
    on_unsubscribe(Body);
process_hook(<<"on_deliver">>, Body) ->
    on_deliver(Body);
process_hook(<<"on_offline_message">>, Body) ->
    on_offline_message(Body);
process_hook(<<"on_client_wakeup">>, Body) ->
    on_client_wakeup(Body);
process_hook(<<"on_client_offline">>, Body) ->
    on_client_offline(Body);
process_hook(<<"on_client_gone">>, Body) ->
    on_client_gone(Body);
process_hook(<<"on_session_expired">>, Body) ->
    on_session_expired(Body);

process_hook(<<"auth_on_register_m5">>, Body) ->
    auth_on_register_m5(Body);
process_hook(<<"auth_on_publish_m5">>, Body) ->
    auth_on_publish_m5(Body);
process_hook(<<"auth_on_subscribe_m5">>, Body) ->
    auth_on_subscribe_m5(Body);
process_hook(<<"on_register_m5">>, Body) ->
    on_register_m5(Body);
process_hook(<<"on_publish_m5">>, Body) ->
    on_publish_m5(Body);
process_hook(<<"on_subscribe_m5">>, Body) ->
    on_subscribe_m5(Body);
process_hook(<<"on_unsubscribe_m5">>, Body) ->
    on_unsubscribe_m5(Body);
process_hook(<<"on_deliver_m5">>, Body) ->
    on_deliver_m5(Body);
process_hook(<<"on_auth_m5">>, Body) ->
    on_auth_m5(Body);
process_hook(<<"on_reauth_m5">>, Body) ->
    on_auth_m5(Body).
