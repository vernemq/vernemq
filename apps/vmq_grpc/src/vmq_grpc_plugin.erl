%% Copyright 2026 Octavo Labs/VerneMQ (https://vernemq.com/)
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

%% @doc Maps the VerneMQ hooks to those of the gRPC provider.
%%
%% The hooks which decide something (`client.authenticate', `client.authorize'
%% and `message.publish') wait for the provider's response. All others only
%% notify it, and don't delay the session.
%% @end
-module(vmq_grpc_plugin).

-include_lib("vernemq_dev/include/vernemq_dev.hrl").

-behaviour(auth_on_register_hook).
-behaviour(auth_on_publish_hook).
-behaviour(auth_on_subscribe_hook).
-behaviour(on_register_hook).
-behaviour(on_subscribe_hook).
-behaviour(on_unsubscribe_hook).
-behaviour(on_topic_unsubscribed_hook).
-behaviour(on_deliver_hook).
-behaviour(on_message_drop_hook).
-behaviour(on_client_offline_hook).
-behaviour(on_client_gone_hook).
-behaviour(on_session_expired_hook).

-behaviour(auth_on_register_m5_hook).
-behaviour(auth_on_publish_m5_hook).
-behaviour(auth_on_subscribe_m5_hook).
-behaviour(on_register_m5_hook).
-behaviour(on_subscribe_m5_hook).
-behaviour(on_unsubscribe_m5_hook).
-behaviour(on_deliver_m5_hook).

-export([init/0]).

-export([
    auth_on_register/5,
    auth_on_register/6,
    auth_on_publish/6,
    auth_on_subscribe/3,
    on_register/3,
    on_subscribe/3,
    on_unsubscribe/3,
    on_topic_unsubscribed/2,
    on_deliver/7,
    on_message_drop/3,
    on_client_offline/1,
    on_client_gone/1,
    on_session_expired/1,

    auth_on_register_m5/6,
    auth_on_register_m5/7,
    auth_on_publish_m5/7,
    auth_on_subscribe_m5/4,
    on_register_m5/4,
    on_subscribe_m5/4,
    on_unsubscribe_m5/4,
    on_deliver_m5/7
]).

%% Client info by subscriber id, for the hooks called by the queue process.
-define(CLIENTS, vmq_grpc_clients).
%% Keys in the process dictionary of the session
-define(CLIENT_INFO, vmq_grpc_client_info).
-define(AUTHZ_CACHE, vmq_grpc_authz_cache).

%% The provider allowed or denied it, or left the decision to other plugins.
-type verdict() :: allow | deny | next.

-spec init() -> ok.
init() ->
    ?CLIENTS = ets:new(?CLIENTS, [public, named_table, {write_concurrency, true}]),
    ok.

%%%===================================================================
%%% Authentication
%%%===================================================================
auth_on_register(Peer, SubscriberId, UserName, Password, CleanSession) ->
    auth_on_register(Peer, SubscriberId, UserName, Password, CleanSession, #{}).

auth_on_register(Peer, SubscriberId, UserName, Password, _CleanSession, Opts) ->
    %% The hook doesn't tell 3.1 from 3.1.1
    authenticate(Peer, SubscriberId, UserName, Password, <<"4">>, #{}, Opts).

auth_on_register_m5(Peer, SubscriberId, UserName, Password, CleanStart, Props) ->
    auth_on_register_m5(Peer, SubscriberId, UserName, Password, CleanStart, Props, #{}).

auth_on_register_m5(Peer, SubscriberId, UserName, Password, _CleanStart, Props, Opts) ->
    authenticate(Peer, SubscriberId, UserName, Password, <<"5">>, Props, Opts).

authenticate(Peer, SubscriberId, UserName, Password, ProtoVer, Props, Opts) ->
    ClientInfo = client_info(SubscriberId, UserName, Peer, Opts),
    notify('client.connect', SubscriberId, fun() ->
        #{conninfo => conn_info(ClientInfo, ProtoVer), props => properties(Props)}
    end),
    Verdict = decide('client.authenticate', SubscriberId, fun() ->
        #{clientinfo => ClientInfo#{password => password(Password)}, result => false}
    end),
    case Verdict of
        deny ->
            {error, not_authorized};
        _ ->
            %% Another plugin might still let the client in
            put(?CLIENT_INFO, {SubscriberId, ClientInfo}),
            to_hook_result(Verdict)
    end.

%%%===================================================================
%%% Authorization
%%%===================================================================
auth_on_subscribe(UserName, SubscriberId, Topics) ->
    case authorize_subscribe(UserName, SubscriberId, Topics, #{}) of
        {ok, NewTopics} -> {ok, NewTopics};
        Verdict -> to_hook_result(Verdict)
    end.

auth_on_subscribe_m5(UserName, SubscriberId, Topics, Props) ->
    case authorize_subscribe(UserName, SubscriberId, Topics, Props) of
        {ok, NewTopics} -> {ok, #{topics => NewTopics}};
        Verdict -> to_hook_result(Verdict)
    end.

authorize_subscribe(UserName, SubscriberId, Topics, Props) ->
    ClientInfo = session_client_info(SubscriberId, UserName),
    notify('client.subscribe', SubscriberId, fun() ->
        #{
            clientinfo => ClientInfo,
            props => properties(Props),
            topic_filters => [
                #{name => unword(T), subopts => sub_opts(SubInfo)}
             || {T, SubInfo} <- Topics
            ]
        }
    end),
    %% All topics have to be decided within the timeout of a single request
    Deadline = deadline(),
    Verdicts = [
        {T, authorize('SUBSCRIBE', ClientInfo, SubscriberId, real_topic(Topic), Deadline)}
     || {Topic, _} = T <- Topics
    ],
    case lists:usort([V || {_, V} <- Verdicts]) of
        [Verdict] ->
            Verdict;
        VerdictSet ->
            case lists:member(deny, VerdictSet) of
                true ->
                    %% We can't hand over only some of the topics to the next
                    %% plugin, hence the undecided ones are rejected as well.
                    {ok, [
                        case Verdict of
                            allow -> T;
                            _ -> {Topic, not_allowed}
                        end
                     || {{Topic, _} = T, Verdict} <- Verdicts
                    ]};
                false ->
                    next
            end
    end.

auth_on_publish(UserName, SubscriberId, QoS, Topic, Payload, _IsRetain) ->
    case authorize_publish(UserName, SubscriberId, QoS, Topic, Payload) of
        {ok, Modifiers} -> {ok, maps:to_list(Modifiers)};
        Verdict -> to_hook_result(Verdict)
    end.

auth_on_publish_m5(UserName, SubscriberId, QoS, Topic, Payload, _IsRetain, _Props) ->
    case authorize_publish(UserName, SubscriberId, QoS, Topic, Payload) of
        {ok, Modifiers} -> {ok, Modifiers};
        Verdict -> to_hook_result(Verdict)
    end.

authorize_publish(UserName, SubscriberId, QoS, Topic, Payload) ->
    ClientInfo = session_client_info(SubscriberId, UserName),
    Deadline = deadline(),
    case authorize('PUBLISH', ClientInfo, SubscriberId, Topic, Deadline) of
        deny ->
            deny;
        Verdict ->
            message_publish(Verdict, ClientInfo, SubscriberId, QoS, Topic, Payload, Deadline)
    end.

message_publish(Verdict, ClientInfo, SubscriberId, QoS, Topic, Payload, Deadline) ->
    case message_hook_enabled('message.publish', Topic) of
        false ->
            Verdict;
        unknown ->
            failed_verdict();
        true ->
            Req = #{message => message(ClientInfo, QoS, Topic, Payload)},
            case vmq_grpc_client:call('message.publish', SubscriberId, Req, Deadline) of
                {ok, #{type := 'IGNORE'}} ->
                    Verdict;
                {ok, #{value := {message, Message}}} ->
                    changed_message(Verdict, Message, QoS, Topic, Payload);
                {ok, _NoMessage} ->
                    Verdict;
                {error, _} ->
                    case failed_verdict() of
                        deny -> deny;
                        next -> Verdict
                    end
            end
    end.

changed_message(Verdict, Message, QoS, Topic, Payload) ->
    Headers = maps:get(headers, Message, #{}),
    case maps:get(<<"allow_publish">>, Headers, undefined) of
        <<"false">> ->
            deny;
        AllowPublish when Verdict =:= allow; AllowPublish =:= <<"true">> ->
            NewQoS = maps:get(qos, Message, 0),
            case vmq_topic:validate_topic(publish, maps:get(topic, Message, <<>>)) of
                {ok, NewTopic} when NewQoS =< 2 ->
                    New = #{
                        qos => NewQoS,
                        topic => NewTopic,
                        payload => maps:get(payload, Message, <<>>)
                    },
                    Old = #{qos => QoS, topic => Topic, payload => Payload},
                    case maps:filter(fun(K, V) -> V =/= maps:get(K, Old) end, New) of
                        Unchanged when map_size(Unchanged) =:= 0 -> allow;
                        Modifiers -> {ok, Modifiers}
                    end;
                _ ->
                    vmq_grpc_client:report(
                        'message.publish', {error, {malformed_response, invalid_message}}
                    ),
                    deny
            end;
        _ ->
            %% Nobody said that the client may publish this, and returning a
            %% modified message would do so.
            Verdict
    end.

%% Asks the provider unless there's a cached decision.
-spec authorize('PUBLISH' | 'SUBSCRIBE', map(), subscriber_id(), topic(), integer()) -> verdict().
authorize(Type, ClientInfo, SubscriberId, Topic, Deadline) ->
    case hook_enabled('client.authorize') of
        false ->
            next;
        unknown ->
            failed_verdict();
        true ->
            %% The session isn't necessarily the only client using this process
            Key = {SubscriberId, maps:get(username, ClientInfo), Type, Topic},
            case authz_cache_lookup(Key) of
                {ok, Verdict} ->
                    Verdict;
                Miss ->
                    Req = #{
                        clientinfo => ClientInfo,
                        type => Type,
                        topic => unword(Topic),
                        result => false
                    },
                    Resp = vmq_grpc_client:call('client.authorize', SubscriberId, Req, Deadline),
                    case bool_verdict(Resp) of
                        failed ->
                            failed_verdict();
                        Verdict ->
                            _ = [authz_cache_insert(Key, Verdict) || Miss =:= miss],
                            Verdict
                    end
            end
    end.

%%%===================================================================
%%% Authorization cache
%%%===================================================================
%% The cache lives in the process dictionary of the session, and is gone with it.
authz_cache_lookup(Key) ->
    case application:get_env(vmq_grpc, authz_cache_ttl, 0) of
        0 ->
            disabled;
        _ ->
            Now = erlang:monotonic_time(second),
            case get(?AUTHZ_CACHE) of
                #{Key := {Verdict, Expires}} when Expires > Now ->
                    vmq_grpc_metrics:incr(authz_cache_hits),
                    {ok, Verdict};
                _ ->
                    vmq_grpc_metrics:incr(authz_cache_misses),
                    miss
            end
    end.

authz_cache_insert(Key, Verdict) ->
    Now = erlang:monotonic_time(second),
    Expires = Now + application:get_env(vmq_grpc, authz_cache_ttl, 0),
    Cache0 =
        case get(?AUTHZ_CACHE) of
            undefined -> #{};
            C -> maps:remove(Key, C)
        end,
    MaxSize = application:get_env(vmq_grpc, authz_cache_size, 32),
    Cache1 =
        case map_size(Cache0) >= MaxSize of
            true -> make_room(maps:filter(fun(_, {_, E}) -> E > Now end, Cache0), MaxSize);
            false -> Cache0
        end,
    put(?AUTHZ_CACHE, Cache1#{Key => {Verdict, Expires}}).

make_room(Cache, MaxSize) when map_size(Cache) >= MaxSize ->
    {_, Oldest} = lists:min([{Expires, K} || {K, {_, Expires}} <- maps:to_list(Cache)]),
    maps:remove(Oldest, Cache);
make_room(Cache, _MaxSize) ->
    Cache.

%%%===================================================================
%%% Notifications
%%%===================================================================
on_register(Peer, SubscriberId, UserName) ->
    ClientInfo =
        case get(?CLIENT_INFO) of
            {SubscriberId, Info} -> Info#{username => str(UserName)};
            _ -> client_info(SubscriberId, UserName, Peer, #{})
        end,
    put(?CLIENT_INFO, {SubscriberId, ClientInfo}),
    case lists:any(fun enabled/1, ['client.disconnected', 'session.terminated']) of
        true -> ets:insert(?CLIENTS, {SubscriberId, self(), ClientInfo});
        false -> ok
    end,
    notify('client.connected', SubscriberId, fun() -> #{clientinfo => ClientInfo} end),
    next.

on_register_m5(Peer, SubscriberId, UserName, _Props) ->
    on_register(Peer, SubscriberId, UserName).

on_subscribe(UserName, SubscriberId, Topics) ->
    _ = [
        notify('session.subscribed', SubscriberId, fun() ->
            #{
                clientinfo => session_client_info(SubscriberId, UserName),
                topic => unword(Topic),
                subopts => sub_opts(SubInfo)
            }
        end)
     || {Topic, SubInfo} <- Topics
    ],
    next.

on_subscribe_m5(UserName, SubscriberId, Topics, _Props) ->
    on_subscribe(UserName, SubscriberId, Topics).

on_unsubscribe(UserName, SubscriberId, Topics) ->
    on_unsubscribe_m5(UserName, SubscriberId, Topics, #{}).

on_unsubscribe_m5(UserName, SubscriberId, Topics, Props) ->
    notify('client.unsubscribe', SubscriberId, fun() ->
        #{
            clientinfo => session_client_info(SubscriberId, UserName),
            props => properties(Props),
            topic_filters => [#{name => unword(T)} || T <- Topics]
        }
    end),
    next.

on_topic_unsubscribed(_SubscriberId, all_topics) ->
    %% the session is gone, see on_client_gone/1 and on_session_expired/1
    ok;
on_topic_unsubscribed(SubscriberId, Topics) ->
    _ = [
        notify('session.unsubscribed', SubscriberId, fun() ->
            #{clientinfo => session_client_info(SubscriberId), topic => unword(Topic)}
        end)
     || Topic <- Topics
    ],
    ok.

on_deliver(UserName, SubscriberId, QoS, Topic, Payload, _IsRetain, _Props) ->
    case message_hook_enabled('message.delivered', Topic) of
        true ->
            vmq_grpc_client:cast('message.delivered', SubscriberId, #{
                clientinfo => session_client_info(SubscriberId, UserName),
                message => message(#{}, QoS, Topic, Payload)
            });
        _ ->
            ok
    end,
    next.

on_deliver_m5(UserName, SubscriberId, QoS, Topic, Payload, IsRetain, Props) ->
    on_deliver(UserName, SubscriberId, QoS, Topic, Payload, IsRetain, Props).

on_message_drop(SubscriberId, Promise, Reason) ->
    maybe
        true ?= enabled('message.dropped'),
        %% might read the message from the message store
        {Topic, QoS, Payload, _Props} ?= Promise(),
        true ?= message_hook_enabled('message.dropped', Topic),
        vmq_grpc_client:cast('message.dropped', SubscriberId, #{
            message => message(#{}, QoS, Topic, Payload), reason => atom_to_binary(Reason)
        })
    else
        _ -> ok
    end.

on_client_offline(SubscriberId) ->
    disconnected(SubscriberId, <<"offline">>).

on_client_gone(SubscriberId) ->
    ClientInfo = disconnected(SubscriberId, <<"gone">>),
    terminated(SubscriberId, ClientInfo, <<"gone">>).

on_session_expired(SubscriberId) ->
    terminated(SubscriberId, client_info(SubscriberId), <<"expired">>).

disconnected(SubscriberId, Reason) ->
    ClientInfo =
        case ets:lookup(?CLIENTS, SubscriberId) of
            [{_, SessionPid, Info}] ->
                %% A new session could have taken over in the meantime. In this
                %% case the entry belongs to it already.
                _ = [ets:delete(?CLIENTS, SubscriberId) || not is_process_alive(SessionPid)],
                Info;
            [] ->
                client_info(SubscriberId)
        end,
    notify('client.disconnected', SubscriberId, fun() ->
        #{clientinfo => ClientInfo, reason => Reason}
    end),
    ClientInfo.

terminated(SubscriberId, ClientInfo, Reason) ->
    notify('session.terminated', SubscriberId, fun() ->
        #{clientinfo => ClientInfo, reason => Reason}
    end).

%%%===================================================================
%%% Calling the provider
%%%===================================================================
-spec notify(atom(), subscriber_id(), fun(() -> map())) -> ok.
notify(Hook, SubscriberId, ReqFun) ->
    case enabled(Hook) of
        true -> vmq_grpc_client:cast(Hook, SubscriberId, ReqFun());
        false -> ok
    end.

-spec decide(atom(), subscriber_id(), fun(() -> map())) -> verdict().
decide(Hook, SubscriberId, ReqFun) ->
    case hook_enabled(Hook) of
        true ->
            case bool_verdict(vmq_grpc_client:call(Hook, SubscriberId, ReqFun())) of
                failed -> failed_verdict();
                Verdict -> Verdict
            end;
        false ->
            next;
        unknown ->
            failed_verdict()
    end.

bool_verdict({ok, #{type := 'IGNORE'}}) -> next;
bool_verdict({ok, #{value := {bool_result, true}}}) -> allow;
bool_verdict({ok, #{value := {bool_result, false}}}) -> deny;
bool_verdict({ok, _}) -> next;
bool_verdict({error, _}) -> failed.

failed_verdict() ->
    case application:get_env(vmq_grpc, failed_action, deny) of
        ignore -> next;
        _ -> deny
    end.

to_hook_result(allow) -> ok;
to_hook_result(deny) -> {error, not_authorized};
to_hook_result(next) -> next.

%% The hooks are unknown as long as the provider has never been reached. It must
%% be treated as a failure then, and not as if the provider had no interest.
hook_enabled(Hook) ->
    case vmq_grpc_provider:hooks() of
        undefined -> unknown;
        Hooks -> is_map_key(Hook, Hooks)
    end.

enabled(Hook) ->
    hook_enabled(Hook) =:= true.

message_hook_enabled(Hook, Topic) ->
    case vmq_grpc_provider:hooks() of
        undefined -> unknown;
        #{Hook := []} -> true;
        #{Hook := Filters} -> lists:any(fun(F) -> vmq_topic:match(Topic, F) end, Filters);
        _ -> false
    end.

deadline() ->
    erlang:monotonic_time(millisecond) + application:get_env(vmq_grpc, request_timeout, 5000).

%%%===================================================================
%%% Building requests
%%%===================================================================
%% The details of the connection are only available when the client connects.
session_client_info(SubscriberId, UserName) ->
    case get(?CLIENT_INFO) of
        {SubscriberId, ClientInfo} -> ClientInfo#{username => str(UserName)};
        _ -> (client_info(SubscriberId))#{username => str(UserName)}
    end.

session_client_info(SubscriberId) ->
    case get(?CLIENT_INFO) of
        {SubscriberId, ClientInfo} -> ClientInfo;
        _ -> client_info(SubscriberId)
    end.

client_info({Mountpoint, ClientId}) ->
    #{
        node => atom_to_binary(node()),
        clientid => ClientId,
        username => <<>>,
        protocol => <<"mqtt">>,
        mountpoint => list_to_binary(Mountpoint)
    }.

client_info(SubscriberId, UserName, {PeerHost, PeerPort}, Opts) ->
    (client_info(SubscriberId))#{
        username => str(UserName),
        anonymous => UserName =:= undefined,
        peerhost => host(PeerHost),
        peerport => port(PeerPort),
        sockport => port(maps:get(listener_port, Opts, 0))
    }.

conn_info(ClientInfo, ProtoVer) ->
    Common = maps:with([node, clientid, username, peerhost, peerport, sockport], ClientInfo),
    Common#{proto_name => <<"MQTT">>, proto_ver => ProtoVer}.

%% `ClientInfo' is the one of the publisher
message(ClientInfo, QoS, Topic, Payload) ->
    Headers =
        #{
            atom_to_binary(K) => V
         || K := V <- maps:with([username, protocol, peerhost], ClientInfo), V =/= <<>>
        },
    #{
        node => atom_to_binary(node()),
        id => message_id(),
        qos => QoS,
        from => maps:get(clientid, ClientInfo, <<>>),
        topic => unword(Topic),
        payload => Payload,
        timestamp => erlang:system_time(millisecond),
        headers => Headers
    }.

message_id() ->
    Unique = erlang:unique_integer([positive]),
    binary:encode_hex(
        <<(erlang:system_time(microsecond)):64, (erlang:phash2(node())):32, Unique:32>>
    ).

sub_opts({QoS, SubOpts}) when is_map(SubOpts) ->
    #{
        qos => qos(QoS),
        rh => retain_handling(maps:get(retain_handling, SubOpts, send_retain)),
        rap => bool_to_int(maps:get(rap, SubOpts, false)),
        nl => bool_to_int(maps:get(no_local, SubOpts, false))
    };
sub_opts(QoS) ->
    #{qos => qos(QoS)}.

qos(QoS) when is_integer(QoS) -> QoS;
qos(_) -> 0.

retain_handling(send_if_new_sub) -> 1;
retain_handling(dont_send) -> 2;
retain_handling(_) -> 0.

bool_to_int(true) -> 1;
bool_to_int(_) -> 0.

properties(Props) ->
    maps:fold(
        fun
            (?P_USER_PROPERTY, UserProps, Acc) ->
                [
                    #{name => <<"User-Property">>, value => <<K/binary, "=", V/binary>>}
                 || {K, V} <- UserProps
                ] ++ Acc;
            (Name, Value, Acc) ->
                [#{name => property_name(Name), value => property_value(Value)} | Acc]
        end,
        [],
        Props
    ).

property_name(?P_SESSION_EXPIRY_INTERVAL) -> <<"Session-Expiry-Interval">>;
property_name(?P_RECEIVE_MAX) -> <<"Receive-Maximum">>;
property_name(?P_MAX_PACKET_SIZE) -> <<"Maximum-Packet-Size">>;
property_name(?P_TOPIC_ALIAS_MAX) -> <<"Topic-Alias-Maximum">>;
property_name(?P_REQUEST_RESPONSE_INFO) -> <<"Request-Response-Information">>;
property_name(?P_REQUEST_PROBLEM_INFO) -> <<"Request-Problem-Information">>;
property_name(?P_AUTHENTICATION_METHOD) -> <<"Authentication-Method">>;
property_name(?P_AUTHENTICATION_DATA) -> <<"Authentication-Data">>;
property_name(?P_SUBSCRIPTION_ID) -> <<"Subscription-Identifier">>;
property_name(Name) -> atom_to_binary(Name).

property_value(true) -> <<"1">>;
property_value(false) -> <<"0">>;
property_value(Value) when is_binary(Value) -> Value;
property_value(Value) when is_integer(Value) -> integer_to_binary(Value);
property_value([Value]) -> property_value(Value);
property_value(Value) -> iolist_to_binary(io_lib:format("~0p", [Value])).

%% For shared subscriptions the topic without `$share/group'
real_topic([<<"$share">>, _Group | Topic]) -> Topic;
real_topic(Topic) -> Topic.

unword(Topic) ->
    iolist_to_binary(vmq_topic:unword(Topic)).

password({encrypted, _} = Password) -> str(credentials_obfuscation:decrypt(Password));
password({plaintext, Password}) -> str(Password);
password(Password) -> str(Password).

str(undefined) -> <<>>;
str(Str) when is_binary(Str) -> Str.

host(Host) when is_tuple(Host) ->
    case inet:ntoa(Host) of
        {error, einval} -> <<>>;
        Addr -> list_to_binary(Addr)
    end;
host(_) ->
    <<>>.

port(Port) when is_integer(Port) -> Port;
port(_) -> 0.
