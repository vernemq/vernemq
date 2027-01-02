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

%% @doc Maps the hooks to the calls of the gRPC service, and back.
%%
%% The session waits for the hooks which decide something (`auth_on_*'). All
%% others only notify the service, and never delay anything.
%% @end
-module(vmq_grpc_plugin).

-include_lib("kernel/include/logger.hrl").
-include_lib("vernemq_dev/include/vernemq_dev.hrl").

-behaviour(auth_on_register_hook).
-behaviour(auth_on_publish_hook).
-behaviour(auth_on_subscribe_hook).
-behaviour(on_register_hook).
-behaviour(on_publish_hook).
-behaviour(on_subscribe_hook).

-behaviour(auth_on_register_m5_hook).
-behaviour(auth_on_publish_m5_hook).
-behaviour(auth_on_subscribe_m5_hook).
-behaviour(on_register_m5_hook).
-behaviour(on_publish_m5_hook).
-behaviour(on_subscribe_m5_hook).

-behaviour(on_topic_unsubscribed_hook).
-behaviour(on_offline_message_hook).
-behaviour(on_message_drop_hook).
-behaviour(on_client_wakeup_hook).
-behaviour(on_client_offline_hook).
-behaviour(on_client_gone_hook).
-behaviour(on_session_expired_hook).

-export([
    auth_on_register/5,
    auth_on_register/6,
    auth_on_publish/6,
    auth_on_subscribe/3,
    on_register/3,
    on_publish/6,
    on_subscribe/3,

    auth_on_register_m5/6,
    auth_on_register_m5/7,
    auth_on_publish_m5/7,
    auth_on_subscribe_m5/4,
    on_register_m5/4,
    on_publish_m5/7,
    on_subscribe_m5/4,

    on_topic_unsubscribed/2,
    on_offline_message/5,
    on_message_drop/3,
    on_client_wakeup/1,
    on_client_offline/1,
    on_client_gone/1,
    on_session_expired/1
]).

%% Key in the process dictionary of the session
-define(CACHE, vmq_grpc_cache).

%%%===================================================================
%%% Hooks which decide something
%%%===================================================================
auth_on_register(Peer, SubscriberId, UserName, Password, CleanSession) ->
    auth_on_register(Peer, SubscriberId, UserName, Password, CleanSession, #{}).

auth_on_register(Peer, SubscriberId, UserName, Password, CleanSession, Opts) ->
    decide(
        auth_on_register,
        SubscriberId,
        fun(_) ->
            (register_request(Peer, SubscriberId, UserName, Password, Opts))#{
                clean_session => flag(CleanSession)
            }
        end,
        fun(Mods) -> modifiers(fun(K, V) -> register_modifier(SubscriberId, K, V) end, Mods) end
    ).

auth_on_register_m5(Peer, SubscriberId, UserName, Password, CleanStart, Props) ->
    auth_on_register_m5(Peer, SubscriberId, UserName, Password, CleanStart, Props, #{}).

auth_on_register_m5(Peer, SubscriberId, UserName, Password, CleanStart, Props, Opts) ->
    to_m5(
        decide(
            auth_on_register_m5,
            SubscriberId,
            fun(_) ->
                (register_request(Peer, SubscriberId, UserName, Password, Opts))#{
                    clean_start => flag(CleanStart), properties => register_properties(Props)
                }
            end,
            fun(Mods) -> modifiers(fun(K, V) -> register_modifier(SubscriberId, K, V) end, Mods) end
        )
    ).

register_request(Peer, SubscriberId, UserName, Password, Opts) ->
    Req = #{peer => peer(Peer), client => client(SubscriberId, UserName)},
    maybe_put(connection, connection(Opts), maybe_put(password, password(Password), Req)).

auth_on_publish(UserName, SubscriberId, QoS, Topic, Payload, IsRetain) ->
    decide_publish(
        auth_on_publish,
        {UserName, SubscriberId, QoS, Topic, Payload, IsRetain},
        #{},
        fun(Mods) -> modifiers(fun publish_modifier/2, Mods) end
    ).

auth_on_publish_m5(UserName, SubscriberId, QoS, Topic, Payload, IsRetain, Props) ->
    to_m5(
        decide_publish(
            auth_on_publish_m5,
            {UserName, SubscriberId, QoS, Topic, Payload, IsRetain},
            #{properties => message_properties(Props)},
            fun
                (#{properties := New} = Mods) ->
                    maybe
                        true ?= is_response_topic(maps:get(response_topic, New, undefined)),
                        %% VerneMQ replaces all of them
                        NewProps = maps:merge(Props, from_message_properties(New)),
                        {ok, List} ?=
                            modifiers(fun publish_modifier/2, maps:remove(properties, Mods)),
                        {ok, [{properties, NewProps} || NewProps =/= Props] ++ List}
                    else
                        _ -> error
                    end;
                (Mods) ->
                    modifiers(fun publish_modifier/2, Mods)
            end
        )
    ).

decide_publish(Hook, {UserName, SubscriberId, QoS, Topic, Payload, IsRetain}, More, ToModifiers) ->
    decide(
        Hook,
        SubscriberId,
        Topic,
        {SubscriberId, UserName, QoS, Topic, flag(IsRetain)},
        fun(Opts) ->
            More#{
                client => client(SubscriberId, UserName),
                message => message(QoS, Topic, Payload, IsRetain, Opts)
            }
        end,
        ToModifiers
    ).

auth_on_subscribe(UserName, SubscriberId, Topics) ->
    decide_subscribe(
        auth_on_subscribe, UserName, SubscriberId, Topics, #{topics => subscriptions(Topics)}
    ).

auth_on_subscribe_m5(UserName, SubscriberId, Topics, Props) ->
    Req = #{
        topics => subscriptions_m5(Topics), properties => subscribe_properties(Props)
    },
    case decide_subscribe(auth_on_subscribe_m5, UserName, SubscriberId, Topics, Req) of
        {ok, NewTopics} -> {ok, #{topics => NewTopics}};
        Other -> Other
    end.

decide_subscribe(Hook, UserName, SubscriberId, Topics, Req) ->
    decide(
        Hook,
        SubscriberId,
        any_topic,
        {SubscriberId, UserName, Topics},
        fun(_) -> Req#{client => client(SubscriberId, UserName)} end,
        fun
            (#{topics := [_ | _] = Results}) when length(Results) =:= length(Topics) ->
                subscribe_results(Hook, Topics, Results);
            (#{topics := [_ | _]}) ->
                error;
            (_) ->
                {ok, []}
        end
    ).

%%%===================================================================
%%% Notifications
%%%===================================================================
on_register(Peer, SubscriberId, UserName) ->
    notify(on_register, client(SubscriberId, UserName), #{peer => peer(Peer)}).

on_register_m5(Peer, SubscriberId, UserName, Props) ->
    notify(on_register_m5, client(SubscriberId, UserName), #{
        peer => peer(Peer), properties => register_properties(Props)
    }).

on_publish(UserName, SubscriberId, QoS, Topic, Payload, IsRetain) ->
    notify_message(on_publish, client(SubscriberId, UserName), Topic, fun(Opts) ->
        message(QoS, Topic, Payload, IsRetain, Opts)
    end).

on_publish_m5(UserName, SubscriberId, QoS, Topic, Payload, IsRetain, Props) ->
    notify_message(on_publish_m5, client(SubscriberId, UserName), Topic, fun(Opts) ->
        #{
            message => message(QoS, Topic, Payload, IsRetain, Opts),
            properties => message_properties(Props)
        }
    end).

on_subscribe(UserName, SubscriberId, Topics) ->
    notify(on_subscribe, client(SubscriberId, UserName), #{
        topics => subscriptions(granted(Topics))
    }).

on_subscribe_m5(UserName, SubscriberId, Topics, Props) ->
    notify(on_subscribe_m5, client(SubscriberId, UserName), #{
        topics => subscriptions_m5(granted(Topics)), properties => subscribe_properties(Props)
    }).

on_topic_unsubscribed(SubscriberId, all_topics) ->
    notify(on_topic_unsubscribed, client(SubscriberId), #{all_topics => true});
on_topic_unsubscribed(SubscriberId, Topics) ->
    notify(on_topic_unsubscribed, client(SubscriberId), #{topics => [unword(T) || T <- Topics]}).

on_offline_message(SubscriberId, QoS, Topic, Payload, IsRetain) ->
    notify_message(on_offline_message, client(SubscriberId), Topic, fun(Opts) ->
        message(QoS, Topic, Payload, IsRetain, Opts)
    end).

on_message_drop(SubscriberId, Promise, Reason) ->
    case vmq_grpc_registry:endpoints(on_message_drop) of
        [] ->
            ok;
        _ ->
            %% might read the message from the message store
            case Promise() of
                {Topic, QoS, Payload, Props} ->
                    notify_message(on_message_drop, client(SubscriberId), Topic, fun(Opts) ->
                        #{
                            reason => drop_reason(Reason),
                            topic => unword(Topic),
                            qos => QoS,
                            payload => payload(Payload, Opts),
                            properties => message_properties(Props)
                        }
                    end);
                error ->
                    notify(on_message_drop, client(SubscriberId), #{reason => drop_reason(Reason)})
            end
    end.

on_client_wakeup(SubscriberId) ->
    notify(on_client_wakeup, client(SubscriberId), #{}).

on_client_offline(SubscriberId) ->
    notify(on_client_offline, client(SubscriberId), #{}).

on_client_gone(SubscriberId) ->
    notify(on_client_gone, client(SubscriberId), #{}).

on_session_expired(SubscriberId) ->
    notify(on_session_expired, client(SubscriberId), #{}).

drop_reason(expired) -> 'EXPIRED';
drop_reason(queue_full) -> 'QUEUE_FULL';
drop_reason(max_packet_size_exceeded) -> 'MAX_PACKET_SIZE_EXCEEDED';
drop_reason(_) -> 'REASON_UNSPECIFIED'.

%% Topics which another plugin didn't allow might still be in the list
granted(Topics) ->
    [T || {_, SubInfo} = T <- Topics, is_integer(sub_qos(SubInfo)), sub_qos(SubInfo) < 3].

notify(Hook, Client, Event) ->
    notify_message(Hook, Client, any_topic, fun(_) -> Event end).

notify_message(Hook, Client, Topic, EventFun) ->
    lists:foreach(
        fun({Url, Opts}) ->
            case matches(Topic, Opts) of
                true ->
                    #{client_id := ClientId, mountpoint := Mountpoint} = Client,
                    vmq_grpc_notifier:notify(Url, {Mountpoint, ClientId}, #{
                        time_ms => erlang:system_time(millisecond),
                        client => Client,
                        event => {Hook, EventFun(Opts)}
                    });
                false ->
                    ok
            end
        end,
        vmq_grpc_registry:endpoints(Hook)
    ).

%%%===================================================================
%%% Calling the service
%%%===================================================================
decide(Hook, SubscriberId, RequestFun, ToModifiers) ->
    decide(Hook, SubscriberId, any_topic, no_cache, RequestFun, ToModifiers).

%% Asks one endpoint after the other, until one of them decides.
decide(Hook, SubscriberId, Topic, CacheKey, RequestFun, ToModifiers) ->
    Ask = fun(Url, Opts) ->
        ask(Hook, SubscriberId, Url, Opts, CacheKey, RequestFun, ToModifiers)
    end,
    decide(vmq_grpc_registry:endpoints(Hook), Topic, Ask).

decide([], _Topic, _Ask) ->
    next;
decide([{Url, Opts} | Rest], Topic, Ask) ->
    case matches(Topic, Opts) andalso Ask(Url, Opts) of
        false -> decide(Rest, Topic, Ask);
        next -> decide(Rest, Topic, Ask);
        Decision -> Decision
    end.

ask(Hook, SubscriberId, Url, Opts, CacheKey, RequestFun, ToModifiers) ->
    case cache_lookup({Url, Hook, CacheKey}) of
        {ok, Decision} ->
            Decision;
        not_found ->
            vmq_grpc_metrics:incr(Hook, requests),
            #{response_timeout := Timeout, on_error := OnError} = Opts,
            maybe
                {ok, Resp} ?=
                    vmq_grpc_client:call(Url, rpc(Hook), SubscriberId, RequestFun(Opts), Timeout),
                {ok, Decision} ?= decision(Hook, Resp, ToModifiers),
                cache_insert({Url, Hook, CacheKey}, Decision, maps:get(max_age, Resp, 0)),
                Decision
            else
                {error, Reason} ->
                    vmq_grpc_metrics:incr(Hook, errors),
                    log_error(Hook, Url, Reason),
                    case OnError of
                        next -> next;
                        deny -> {error, not_authorized}
                    end
            end
    end.

%% These can happen for every message while the service is down or slow. This is
%% what the metrics are for.
log_error(Hook, Url, Reason) when
    Reason =:= not_sent; Reason =:= unavailable; Reason =:= overloaded; Reason =:= timeout
->
    ?LOG_DEBUG("~p call to gRPC endpoint ~s failed due to ~p", [Hook, Url, Reason]);
log_error(Hook, Url, Reason) ->
    ?LOG_WARNING("~p call to gRPC endpoint ~s failed due to ~p", [Hook, Url, Reason]).

rpc(auth_on_register) -> 'AuthOnRegister';
rpc(auth_on_publish) -> 'AuthOnPublish';
rpc(auth_on_subscribe) -> 'AuthOnSubscribe';
rpc(auth_on_register_m5) -> 'AuthOnRegisterM5';
rpc(auth_on_publish_m5) -> 'AuthOnPublishM5';
rpc(auth_on_subscribe_m5) -> 'AuthOnSubscribeM5'.

decision(_Hook, #{verdict := {next, _}}, _ToModifiers) ->
    {ok, next};
decision(Hook, #{verdict := {error, Error}}, _ToModifiers) ->
    {ok, {error, reason(Hook, maps:get(reason_code, Error, 0))}};
decision(_Hook, #{verdict := {ok, Mods}}, ToModifiers) ->
    case ToModifiers(Mods) of
        {ok, []} -> {ok, ok};
        {ok, Modifiers} -> {ok, {ok, Modifiers}};
        error -> {error, invalid_modifiers}
    end;
decision(_Hook, _NoVerdict, _ToModifiers) ->
    {error, no_verdict}.

%% The topics of a message are those of the hook, the filters are configured.
matches(any_topic, _Opts) ->
    true;
matches(_Topic, #{topics := []}) ->
    true;
matches(Topic, #{topics := Filters}) ->
    lists:any(fun(F) -> vmq_topic:match(Topic, F) end, Filters).

to_m5({ok, Modifiers}) -> {ok, maps:from_list(Modifiers)};
to_m5({error, Reason}) -> {error, #{reason_code => Reason}};
to_m5(Other) -> Other.

%% The reason codes which MQTT 5 has for the respective packet.
reason(auth_on_register_m5, Code) -> reason_name(Code, connack_codes());
reason(auth_on_publish_m5, Code) -> reason_name(Code, puback_codes());
reason(auth_on_subscribe_m5, Code) -> reason_name(Code, suback_codes());
reason(_Hook, _Code) -> not_authorized.

reason_name(Code, Names) ->
    maps:get(Code, Names, ?NOT_AUTHORIZED).

connack_codes() ->
    #{
        16#80 => ?UNSPECIFIED_ERROR,
        16#83 => ?IMPL_SPECIFIC_ERROR,
        16#85 => ?CLIENT_IDENTIFIER_NOT_VALID,
        16#86 => ?BAD_USERNAME_OR_PASSWORD,
        16#88 => ?SERVER_UNAVAILABLE,
        16#89 => ?SERVER_BUSY,
        16#8A => ?BANNED,
        16#8C => ?BAD_AUTHENTICATION_METHOD,
        16#95 => ?PACKET_TOO_LARGE,
        16#97 => ?QUOTA_EXCEEDED,
        16#9C => ?USE_ANOTHER_SERVER,
        16#9D => ?SERVER_MOVED,
        16#9F => ?CONNECTION_RATE_EXCEEDED
    }.

puback_codes() ->
    #{
        16#80 => ?UNSPECIFIED_ERROR,
        16#83 => ?IMPL_SPECIFIC_ERROR,
        16#90 => ?TOPIC_NAME_INVALID,
        16#97 => ?QUOTA_EXCEEDED,
        16#99 => ?PAYLOAD_FORMAT_INVALID
    }.

suback_codes() ->
    #{
        16#80 => ?UNSPECIFIED_ERROR,
        16#97 => ?QUOTA_EXCEEDED
    }.

%%%===================================================================
%%% Cache
%%%===================================================================
%% The service says for how long a decision may be used again. The cache lives in
%% the process dictionary of the session, and is gone with it.
cache_lookup({_Url, _Hook, no_cache}) ->
    not_found;
cache_lookup(Key) ->
    Now = erlang:monotonic_time(second),
    case get(?CACHE) of
        #{Key := {Decision, Expires}} when Expires > Now ->
            vmq_grpc_metrics:incr(cache_hits),
            {ok, Decision};
        _ ->
            not_found
    end.

cache_insert({_Url, _Hook, no_cache}, _Decision, _MaxAge) ->
    ok;
cache_insert(_Key, _Decision, 0) ->
    ok;
cache_insert({_Url, Hook, _}, {ok, _}, _MaxAge) when
    Hook =:= auth_on_publish; Hook =:= auth_on_publish_m5
->
    %% A changed message is only good for this one
    ok;
cache_insert(Key, Decision, MaxAge) ->
    Now = erlang:monotonic_time(second),
    Cache0 =
        case get(?CACHE) of
            undefined -> #{};
            C -> maps:remove(Key, C)
        end,
    MaxSize = application:get_env(vmq_grpc, cache_size, 32),
    Cache1 =
        case map_size(Cache0) >= MaxSize of
            true -> make_room(maps:filter(fun(_, {_, E}) -> E > Now end, Cache0), MaxSize);
            false -> Cache0
        end,
    _ = put(?CACHE, Cache1#{Key => {Decision, Now + MaxAge}}),
    ok.

make_room(Cache, MaxSize) when map_size(Cache) >= MaxSize ->
    {_, Oldest} = lists:min([{Expires, K} || {K, {_, Expires}} <- maps:to_list(Cache)]),
    maps:remove(Oldest, Cache);
make_room(Cache, _MaxSize) ->
    Cache.

%%%===================================================================
%%% Modifiers, from the service to VerneMQ
%%%===================================================================
modifiers(Fun, Mods) ->
    modifiers(Fun, maps:to_list(Mods), []).

modifiers(_Fun, [], Acc) ->
    {ok, Acc};
modifiers(Fun, [{K, V} | Rest], Acc) ->
    case Fun(K, V) of
        {_, _} = Modifier -> modifiers(Fun, Rest, [Modifier | Acc]);
        [_ | _] = Modifiers -> modifiers(Fun, Rest, Modifiers ++ Acc);
        error -> error
    end.

register_modifier({_, ClientId}, mountpoint, Mountpoint) ->
    {subscriber_id, {unicode:characters_to_list(Mountpoint), ClientId}};
register_modifier(_, shared_subscription_policy, Policy) ->
    case Policy of
        <<"prefer_local">> ->
            {shared_subscription_policy, prefer_local};
        <<"local_only">> ->
            {shared_subscription_policy, local_only};
        <<"random">> ->
            {shared_subscription_policy, random};
        <<"prefer_online_before_local">> ->
            {shared_subscription_policy, prefer_online_before_local};
        _ ->
            error
    end;
register_modifier(_, session_expiry_interval, Seconds) ->
    %% The session doesn't look at a p_session_expiry_interval in the properties.
    [{session_expiry_interval, Seconds}, {cleanup_on_disconnect, Seconds =:= 0}];
register_modifier(_, Key, Value) ->
    {Key, Value}.

publish_modifier(topic, Topic) ->
    case vmq_topic:validate_topic(publish, Topic) of
        {ok, Words} -> {topic, Words};
        {error, _} -> error
    end;
publish_modifier(qos, QoS) when QoS > 2 -> error;
publish_modifier(mountpoint, Mountpoint) ->
    {mountpoint, unicode:characters_to_list(Mountpoint)};
publish_modifier(throttle_ms, Ms) ->
    {throttle, Ms};
publish_modifier(Key, Value) ->
    {Key, Value}.

subscribe_results(Hook, Topics, Results) ->
    New = [subscribe_result(Hook, T, R) || {T, R} <- lists:zip(Topics, Results)],
    case lists:member(error, New) of
        true -> error;
        false when New =:= Topics -> {ok, []};
        false -> {ok, New}
    end.

subscribe_result(auth_on_subscribe, {Topic, _}, #{result := {refused, _}}) ->
    {Topic, not_allowed};
subscribe_result(auth_on_subscribe_m5, {Topic, _}, #{result := {refused, Error}}) ->
    case reason(auth_on_subscribe_m5, maps:get(reason_code, Error, 0)) of
        ?UNSPECIFIED_ERROR -> {Topic, 16#80};
        ?QUOTA_EXCEEDED -> {Topic, quota_exceeded};
        _ -> {Topic, not_allowed}
    end;
subscribe_result(_Hook, {_, OldInfo}, #{result := {granted, Granted}}) ->
    QoS = maps:get(qos, Granted, 0),
    case vmq_topic:validate_topic(subscribe, maps:get(topic, Granted, <<>>)) of
        {ok, Topic} when QoS < 3 -> {Topic, sub_info(OldInfo, QoS, Granted)};
        _ -> error
    end;
subscribe_result(_Hook, _Topic, _NoResult) ->
    error.

sub_info({_, SubOpts}, QoS, Granted) ->
    {QoS, SubOpts#{
        no_local => maps:get(no_local, Granted, false),
        rap => maps:get(retain_as_published, Granted, false),
        retain_handling =>
            case maps:get(retain_handling, Granted, 0) of
                0 -> send_retain;
                1 -> send_if_new_sub;
                _ -> dont_send
            end
    }};
sub_info(_, QoS, _Granted) ->
    QoS.

from_message_properties(Props) ->
    maps:fold(
        fun
            (payload_is_utf8, true, Acc) -> Acc#{?P_PAYLOAD_FORMAT_INDICATOR => utf8};
            (payload_is_utf8, false, Acc) -> Acc#{?P_PAYLOAD_FORMAT_INDICATOR => unspecified};
            (message_expiry_interval, V, Acc) -> Acc#{?P_MESSAGE_EXPIRY_INTERVAL => V};
            (content_type, V, Acc) -> Acc#{?P_CONTENT_TYPE => V};
            (response_topic, V, Acc) -> Acc#{?P_RESPONSE_TOPIC => vmq_topic:word(V)};
            (correlation_data, V, Acc) -> Acc#{?P_CORRELATION_DATA => V};
            (user_property, [], Acc) -> Acc;
            (user_property, V, Acc) -> Acc#{?P_USER_PROPERTY => [from_user_property(P) || P <- V]};
            (topic_alias, _, Acc) -> Acc
        end,
        #{},
        Props
    ).

is_response_topic(undefined) -> true;
is_response_topic(Topic) -> element(1, vmq_topic:validate_topic(publish, Topic)) =:= ok.

from_user_property(Prop) ->
    {maps:get(name, Prop, <<>>), maps:get(value, Prop, <<>>)}.

%%%===================================================================
%%% Requests, from VerneMQ to the service
%%%===================================================================
client({Mountpoint, ClientId}) ->
    #{mountpoint => unicode:characters_to_binary(Mountpoint), client_id => ClientId}.

client(SubscriberId, undefined) ->
    client(SubscriberId);
client(SubscriberId, UserName) ->
    (client(SubscriberId))#{username => UserName}.

peer({Address, Port}) ->
    maybe_put(port, port(Port), maybe_put(address, address(Address), #{}));
peer(_) ->
    #{}.

connection(Opts) when map_size(Opts) =:= 0 ->
    undefined;
connection(Opts) ->
    Get = fun(Key) -> maps:get(Key, Opts, undefined) end,
    lists:foldl(
        fun({Key, Value}, Acc) -> maybe_put(Key, Value, Acc) end,
        #{},
        [
            {listener_address, address(Get(listener_addr))},
            {listener_port, port(Get(listener_port))},
            {listener_type, type(Get(listener_type))},
            {client_cert, Get(client_cert)},
            {tls_sni, Get(tls_sni)}
        ]
    ).

address(undefined) ->
    undefined;
address({local, Path}) ->
    iolist_to_binary(["unix:", Path]);
address(Address) ->
    case inet:ntoa(Address) of
        {error, einval} -> undefined;
        String -> list_to_binary(String)
    end.

port(Port) when is_integer(Port) -> Port;
port(_) -> undefined.

type(undefined) -> undefined;
type(Type) when is_atom(Type) -> atom_to_binary(Type);
type(Type) -> iolist_to_binary(Type).

password({encrypted, _} = Password) -> credentials_obfuscation:decrypt(Password);
password({plaintext, Password}) -> Password;
password(Password) -> Password.

register_properties(Props) ->
    maps:fold(
        fun
            (?P_SESSION_EXPIRY_INTERVAL, V, Acc) -> Acc#{session_expiry_interval => V};
            (?P_RECEIVE_MAX, V, Acc) -> Acc#{receive_max => V};
            (?P_TOPIC_ALIAS_MAX, V, Acc) -> Acc#{topic_alias_max => V};
            (?P_MAX_PACKET_SIZE, V, Acc) -> Acc#{max_packet_size => V};
            (?P_REQUEST_RESPONSE_INFO, V, Acc) -> Acc#{request_response_info => V};
            (?P_REQUEST_PROBLEM_INFO, V, Acc) -> Acc#{request_problem_info => V};
            (?P_USER_PROPERTY, V, Acc) -> Acc#{user_property => user_property(V)};
            (_, _, Acc) -> Acc
        end,
        #{},
        Props
    ).

message(QoS, Topic, Payload, IsRetain, Opts) ->
    #{
        qos => QoS,
        topic => unword(Topic),
        payload => payload(Payload, Opts),
        retain => flag(IsRetain)
    }.

payload(_Payload, #{no_payload := true}) -> <<>>;
payload(Payload, _Opts) -> Payload.

message_properties(Props) ->
    maps:fold(
        fun
            (?P_PAYLOAD_FORMAT_INDICATOR, V, Acc) -> Acc#{payload_is_utf8 => V =:= utf8};
            (?P_MESSAGE_EXPIRY_INTERVAL, V, Acc) -> Acc#{message_expiry_interval => V};
            (?P_CONTENT_TYPE, V, Acc) -> Acc#{content_type => V};
            (?P_RESPONSE_TOPIC, V, Acc) -> Acc#{response_topic => unword(V)};
            (?P_CORRELATION_DATA, V, Acc) -> Acc#{correlation_data => V};
            (?P_USER_PROPERTY, V, Acc) -> Acc#{user_property => user_property(V)};
            (?P_TOPIC_ALIAS, V, Acc) -> Acc#{topic_alias => V};
            (_, _, Acc) -> Acc
        end,
        #{},
        Props
    ).

user_property(Props) ->
    [#{name => Name, value => Value} || {Name, Value} <- Props].

subscriptions(Topics) ->
    [#{topic => unword(T), qos => sub_qos(SubInfo)} || {T, SubInfo} <- Topics].

subscriptions_m5(Topics) ->
    [
        maps:merge(sub_opts(SubInfo), #{topic => unword(T), qos => sub_qos(SubInfo)})
     || {T, SubInfo} <- Topics
    ].

sub_qos({QoS, _SubOpts}) -> QoS;
sub_qos(QoS) -> QoS.

sub_opts({_QoS, SubOpts}) ->
    #{
        no_local => flag(maps:get(no_local, SubOpts, false)),
        retain_as_published => flag(maps:get(rap, SubOpts, false)),
        retain_handling =>
            case maps:get(retain_handling, SubOpts, send_retain) of
                send_if_new_sub -> 1;
                dont_send -> 2;
                _ -> 0
            end
    };
sub_opts(_QoS) ->
    #{}.

subscribe_properties(Props) ->
    maps:fold(
        fun
            (?P_SUBSCRIPTION_ID, V, Acc) when is_list(V) -> Acc#{subscription_id => V};
            (?P_SUBSCRIPTION_ID, V, Acc) -> Acc#{subscription_id => [V]};
            (?P_USER_PROPERTY, V, Acc) -> Acc#{user_property => user_property(V)};
            (_, _, Acc) -> Acc
        end,
        #{},
        Props
    ).

maybe_put(_Key, undefined, Map) -> Map;
maybe_put(Key, Value, Map) -> Map#{Key => Value}.

flag(true) -> true;
flag(1) -> true;
flag(_) -> false.

unword(Topic) when is_binary(Topic) -> Topic;
unword(Topic) -> iolist_to_binary(vmq_topic:unword(Topic)).
