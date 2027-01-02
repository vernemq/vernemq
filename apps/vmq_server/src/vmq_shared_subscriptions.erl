%% Copyright 2018 Erlio GmbH Basel Switzerland (http://erl.io)
%% Copyright 2018-2024 Octavo Labs/VerneMQ (https://vernemq.com/)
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
-module(vmq_shared_subscriptions).
-include("vmq_server.hrl").
-include_lib("kernel/include/logger.hrl").

-export([publish/5, publish/6]).

publish(Msg, Policy, SubscriberGroups, LocalMatches, RemoteMatches) ->
    publish(Msg, Policy, SubscriberGroups, LocalMatches, RemoteMatches, #{}).

%% Delivered holds the local subscribers that already got a copy of the
%% message, see vmq_reg:unique_msg_ref/3.
publish(Msg, Policy, SubscriberGroups, LocalMatches, RemoteMatches, Delivered) ->
    {Local, Remote, _} =
        publish(Msg, Policy, SubscriberGroups, {LocalMatches, RemoteMatches, Delivered}),
    {Local, Remote}.

publish(_, _, undefined, Acc) ->
    Acc;
publish(Msg, Policy, SubscriberGroups, Acc) when is_map(SubscriberGroups) ->
    publish(Msg, Policy, maps:to_list(SubscriberGroups), Acc);
publish(_, _, [], Acc) ->
    Acc;
publish(Msg, Policy, [{Group, []} | Rest], Acc) ->
    ?LOG_DEBUG("can't publish to shared subscription ~p due to no subscribers, msg: ~p", [
        Group, Msg
    ]),
    publish(Msg, Policy, Rest, Acc);
publish(Msg, Policy, [{Group, SubscriberGroup} | Rest], Acc0) ->
    Subscribers = filter_subscribers(SubscriberGroup, Policy),
    case publish_to_group(Msg, Subscribers, Acc0) of
        {ok, Acc1} ->
            publish(Msg, Policy, Rest, Acc1);
        {error, Reason} ->
            ?LOG_DEBUG(
                "can't publish to shared subscription ~p due to '~p', msg: ~p",
                [Group, Reason, Msg]
            ),
            publish(Msg, Policy, Rest, Acc0)
    end.

publish_to_group(_Msg, [], _Acc) ->
    {error, no_subscribers};
publish_to_group(Msg, Subscribers, Acc) ->
    First = lists:nth(rand:uniform(length(Subscribers)), Subscribers),
    publish_online(Msg, First, {unshuffled, Subscribers}, [], Acc).

publish_online(Msg, Subscriber, Remaining, Offline, Acc) ->
    case publish_(Msg, Subscriber, online, Acc) of
        {ok, _} = Delivered ->
            Delivered;
        {error, timeout} = Timeout ->
            %% The remote queue can still deliver after its reply times out.
            Timeout;
        {error, Reason} ->
            Retry =
                case Reason of
                    offline -> [Subscriber | Offline];
                    drain -> [Subscriber | Offline];
                    draining -> [Subscriber | Offline];
                    not_reachable -> [Subscriber | Offline];
                    _ -> Offline
                end,
            case remaining(Subscriber, Remaining) of
                [] -> publish_any(Msg, Retry, Acc);
                [Next | Rest] -> publish_online(Msg, Next, Rest, Retry, Acc)
            end
    end.

%% Shuffle only on fallback. Walking in list order would favor subscribers
%% immediately following an offline queue.
remaining(First, {unshuffled, Subscribers}) ->
    Rest = lists:delete(First, Subscribers),
    [S || {_, S} <- lists:sort([{rand:uniform(), S} || S <- Rest])];
remaining(_, Shuffled) ->
    Shuffled.

publish_any(_Msg, [], _Acc) ->
    {error, no_subscribers};
publish_any(Msg, [Subscriber | Subscribers], Acc0) ->
    case publish_(Msg, Subscriber, any, Acc0) of
        {ok, _} = Delivered ->
            Delivered;
        {error, timeout} = Timeout ->
            Timeout;
        {error, _} ->
            publish_any(Msg, Subscribers, Acc0)
    end.

publish_(Msg0, {Node, SubscriberId, SubInfo}, QState, {Local, Remote, Delivered0}) when
    Node == node()
->
    case vmq_reg:get_queue_pid(SubscriberId) of
        not_found ->
            {error, not_found};
        QPid ->
            try
                {QoS, Msg1} = maybe_add_sub_id(SubInfo, Msg0),
                {Msg2, Delivered} = vmq_reg:unique_msg_ref(SubscriberId, Msg1, Delivered0),
                case vmq_queue:enqueue_many(QPid, [{deliver, QoS, Msg2}], #{states => [QState]}) of
                    ok ->
                        {ok, {Local + 1, Remote, Delivered}};
                    E ->
                        E
                end
            catch
                _:_ ->
                    {error, cant_enqueue}
            end
    end;
publish_(Msg0, {Node, SubscriberId, SubInfo}, QState, {Local, Remote, Delivered}) ->
    {QoS, Msg1} = maybe_add_sub_id(SubInfo, Msg0),
    Term = {enqueue_many, SubscriberId, [{deliver, QoS, Msg1}], #{states => [QState]}},
    %% Do not leave a buffered copy behind while trying other online queues.
    BufferIfUnreachable = QState =:= any,
    case vmq_cluster:remote_enqueue(Node, Term, BufferIfUnreachable) of
        ok ->
            {ok, {Local, Remote + 1, Delivered}};
        E ->
            E
    end.

filter_subscribers(Subscribers, random) ->
    Subscribers;
filter_subscribers(Subscribers, prefer_local) ->
    Node = node(),
    LocalSubscribers =
        lists:filter(
            fun
                ({N, _, _}) when N == Node -> true;
                (_) -> false
            end,
            Subscribers
        ),
    case LocalSubscribers of
        [] -> Subscribers;
        _ -> LocalSubscribers
    end;
filter_subscribers(Subscribers, local_only) ->
    %% filtered in `vmq_reg`.
    Subscribers;
filter_subscribers(Subscribers, prefer_online_before_local) ->
    %% Prefer an online session on a remote node to an offline session
    %% on the local node.
    %% This policy is more expensive than the others as it
    %% has to check the status of local queues by calling their supervisor.
    %%
    %% Note that the only difference to the `prefer_local` policy is to
    %% ensure that we favor remote online over local offline.

    % 1. Partition local and remote subscribers
    Node = node(),
    {LocalSubscribers, RemoteSubscribers} =
        lists:partition(
            fun
                ({N, _, _}) when N == Node -> true;
                (_) -> false
            end,
            Subscribers
        ),

    % 2. Partition local online and local offline subscribers
    {LocalOnlineSubscribers, LocalOfflineSubscribers} =
        lists:partition(
            fun({_, S, _}) ->
                case check_online_status(S) of
                    online -> true;
                    _ -> false
                end
            end,
            LocalSubscribers
        ),
    % 3. Go to remote subscribers if no local online subscribers
    % For efficiency reasons, once we're in the remote list, we only come
    % back to LocalOfflineSubscribers if RemoteSubscribers is completely empty.

    case LocalOnlineSubscribers of
        [] ->
            case RemoteSubscribers of
                [] -> LocalOfflineSubscribers;
                _ -> RemoteSubscribers
            end;
        _ ->
            LocalOnlineSubscribers
    end.

check_online_status(SubscriberId) ->
    case vmq_reg:get_queue_pid(SubscriberId) of
        not_found ->
            {error, not_found};
        QPid ->
            try
                case vmq_queue:status(QPid) of
                    {online, _, _, _, _} ->
                        online;
                    Status ->
                        Status
                end
            catch
                _:_ ->
                    {error, cant_determine_queue_status}
            end
    end.

maybe_add_sub_id({QoS, #{sub_id := SubId}}, #vmq_msg{properties = Props} = Msg) ->
    {QoS, Msg#vmq_msg{properties = Props#{p_subscription_id => [SubId]}}};
maybe_add_sub_id({QoS, _UnusedSubInfo}, Msg) ->
    {QoS, Msg};
maybe_add_sub_id(QoS, Msg) ->
    {QoS, Msg}.
