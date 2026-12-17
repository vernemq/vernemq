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

-module(vmq_reg).
-include_lib("vmq_commons/include/vmq_types.hrl").
-include_lib("kernel/include/logger.hrl").
-include("vmq_server.hrl").

%% API
-export([
    %% used in mqtt fsm handling
    subscribe/3,
    unsubscribe/3,
    reauthorize_subscriptions/2,
    register_subscriber/5,
    %% used during testing
    register_subscriber_/5,
    replace_dead_queue/3,
    delete_subscriptions/1,
    %% used in mqtt fsm handling
    publish/4,

    %% used in :get_info/2
    get_session_pids/1,
    get_queue_pid/1,

    %% used in vmq_server_utils
    total_subscriptions/0,

    stored/1,
    status/1,

    prepare_offline_queue_migration/1,
    migrate_offline_queues/2,
    fix_dead_queues/2
]).

%% called by vmq_cluster_com
-export([route_remote_msg/4]).
%% used by vmq_shared_subscriptions
-export([unique_msg_ref/3]).
%% used from plugins
-export([
    direct_plugin_exports/1,
    direct_plugin_exports/2
]).
%% used by reg views
-export([
    subscribe_subscriber_changes/0,
    subscribe_subscriber_changes/1,
    sync_reg_view_update/3,
    fold_subscriptions/2,
    fold_subscribers/2
]).

%% exported because currently used by queue & netsplit tests
-export([subscriptions_for_subscriber_id/1]).

%% exported for testing purposes
-export([retain_pre/1]).

-ifdef(TEST).
-export([fold_subscriber_subscriptions/4]).
-endif.

-record(publish_fold_acc, {
    msg :: msg(),
    default_deliver_msg :: msg(),
    subscriber_groups = undefined :: undefined | map(),
    local_matches = 0 :: non_neg_integer(),
    remote_matches = 0 :: non_neg_integer(),
    %% local subscribers that already got a copy of the message
    delivered = #{} :: map()
}).

-define(NR_OF_REG_RETRIES, 10).

-spec subscribe(
    flag(),
    subscriber_id(),
    [subscription()]
) ->
    {ok, [qos() | not_allowed | quota_exceeded]}
    | {error, not_allowed | not_ready}.
subscribe(false, SubscriberId, Topics) ->
    %% trade availability for consistency
    vmq_cluster:if_ready(fun subscribe_op/2, [SubscriberId, Topics]);
subscribe(true, SubscriberId, Topics) ->
    %% trade consistency for availability
    if_ready(fun subscribe_op/2, [SubscriberId, Topics]).

subscribe_op(SubscriberId, Topics) ->
    OldSubs = subscriptions_for_subscriber_id(SubscriberId),
    LimitedTopics = enforce_subscription_limit(OldSubs, Topics),
    Existing = subscriptions_exist(OldSubs, LimitedTopics),
    add_subscriber(lists:usort(subscribable_topics(LimitedTopics)), OldSubs, SubscriberId),
    {QoSTable, _Ign} =
        lists:foldl(
            fun
                %% MQTTv4 clauses
                ({_, {_, not_allowed}}, {AccQoSTable, WaitSync}) ->
                    {[not_allowed | AccQoSTable], WaitSync};
                ({Exists, {T, QoS}}, {AccQoSTable, WaitSync}) when is_integer(QoS) ->
                    WaitSync0 = deliver_retained(SubscriberId, T, QoS, #{}, Exists, WaitSync),
                    {[QoS | AccQoSTable], WaitSync0};
                %% MQTTv5 clauses
                ({_, {_, {not_allowed, _}}}, {AccQoSTable, WaitSync}) ->
                    {[not_allowed | AccQoSTable], WaitSync};
                ({_, {_, {quota_exceeded, _}}}, {AccQoSTable, WaitSync}) ->
                    {[quota_exceeded | AccQoSTable], WaitSync};
                ({Exists, {T, {QoS, SubOpts}}}, {AccQoSTable, WaitSync}) when
                    is_integer(QoS), is_map(SubOpts)
                ->
                    WaitSync0 = deliver_retained(SubscriberId, T, QoS, SubOpts, Exists, WaitSync),
                    {[QoS | AccQoSTable], WaitSync0}
            end,
            {[], (vmq_config:get_env(subscriber_retain_mode, immediate) == syncwait)},
            lists:zip(Existing, LimitedTopics)
        ),
    {ok, lists:reverse(QoSTable)}.

enforce_subscription_limit(OldSubs, Topics) ->
    case vmq_config:get_env(max_subscriptions_per_client, 0) of
        Max when is_integer(Max), Max > 0 ->
            {LimitedTopics, _} = lists:mapfoldl(
                fun(Topic, {Count, NewTopics}) ->
                    case subscription_topic(Topic) of
                        not_allowed ->
                            {Topic, {Count, NewTopics}};
                        T ->
                            case vmq_subscriber:exists(T, OldSubs) of
                                true ->
                                    {Topic, {Count, NewTopics}};
                                false ->
                                    case lists:member(T, NewTopics) of
                                        true ->
                                            {Topic, {Count, NewTopics}};
                                        false when Count < Max ->
                                            {Topic, {Count + 1, [T | NewTopics]}};
                                        false ->
                                            {quota_exceeded_subscription(Topic), {Count, NewTopics}}
                                    end
                            end
                    end
                end,
                {subscription_count(OldSubs), []},
                Topics
            ),
            LimitedTopics;
        _ ->
            Topics
    end.

subscription_count(Subs) ->
    lists:sum([length(NodeSubs) || {_Node, _CleanSession, NodeSubs} <- Subs]).

subscription_topic({_T, {_QoS, not_allowed}}) ->
    not_allowed;
subscription_topic({_T, not_allowed}) ->
    not_allowed;
subscription_topic({_T, {not_allowed, _SubOpts}}) ->
    not_allowed;
subscription_topic({_T, {quota_exceeded, _SubOpts}}) ->
    not_allowed;
subscription_topic({T, _SubInfo}) ->
    T.

quota_exceeded_subscription({T, {_QoS, not_allowed}}) ->
    {T, {_QoS, not_allowed}};
quota_exceeded_subscription({T, {_QoS, SubOpts}}) when is_map(SubOpts) ->
    {T, {quota_exceeded, SubOpts}};
quota_exceeded_subscription({T, _QoS}) ->
    {T, not_allowed}.

subscribable_topics(Topics) ->
    lists:filter(
        fun
            ({_, not_allowed}) -> false;
            ({_, {not_allowed, _}}) -> false;
            ({_, {quota_exceeded, _}}) -> false;
            (_) -> true
        end,
        Topics
    ).

-spec unsubscribe(flag(), subscriber_id(), [topic()]) -> ok | {error, not_ready}.
unsubscribe(false, SubscriberId, Topics) ->
    %% trade availability for consistency
    vmq_cluster:if_ready(fun unsubscribe_op/2, [SubscriberId, Topics]);
unsubscribe(true, SubscriberId, Topics) ->
    %% trade consistency for availability
    unsubscribe_op(SubscriberId, Topics).

unsubscribe_op(SubscriberId, Topics) ->
    del_subscriptions(Topics, SubscriberId).

-spec reauthorize_subscriptions(subscriber_id(), fun((topic(), subinfo()) -> any())) ->
    {vmq_subscriber:changes(), vmq_subscriber:changes()}.
reauthorize_subscriptions(SubscriberId, AuthorizeFun) ->
    Subs0 = subscriptions_for_subscriber_id(SubscriberId),
    Subs1 =
        vmq_subscriber:fold(
            fun({Topic, SubInfo, Node}, AccSubs0) ->
                case AuthorizeFun(Topic, SubInfo) of
                    ok ->
                        AccSubs0;
                    {ok, Modifiers} when is_tuple(SubInfo), is_map(Modifiers) ->
                        NewTopics = maps:get(topics, Modifiers, []),
                        {AccSubs1, _} = vmq_subscriber:add(AccSubs0, NewTopics, Node),
                        AccSubs1;
                    {ok, NewTopics} when is_list(NewTopics) ->
                        {AccSubs1, _} = vmq_subscriber:add(AccSubs0, NewTopics, Node),
                        AccSubs1;
                    {error, _Reason} ->
                        {AccSubs1, _} = vmq_subscriber:remove(AccSubs0, [Topic], Node),
                        AccSubs1
                end
            end,
            Subs0,
            Subs0
        ),
    case Subs0 =:= Subs1 of
        true ->
            ok;
        false ->
            ok = vmq_subscriber_db:store(SubscriberId, Subs1),
            ok = sync_reg_view_update(SubscriberId, Subs0, Subs1)
    end,
    vmq_subscriber:get_changes(Subs0, Subs1).

delete_subscriptions(SubscriberId) ->
    del_subscriber(SubscriberId).

-spec register_subscriber(flag(), flag(), subscriber_id(), boolean(), map()) ->
    {ok, #{
        initial_msg_id := msg_id(),
        session_present := flag(),
        queue_pid := pid()
    }}
    | {error, _}.
register_subscriber(
    AllowRegister,
    CoordinateRegs,
    SubscriberId,
    StartClean,
    #{allow_multiple_sessions := false} = QueueOpts
) ->
    Netsplit = not vmq_cluster:is_ready(),
    %% we don't allow multiple sessions using same subscriber id
    %% allow_multiple_sessions is needed for session balancing
    SessionPid = self(),
    case {Netsplit, AllowRegister, CoordinateRegs} of
        {false, _, true} ->
            %% no netsplit, but coordinated registrations required.
            vmq_reg_sync:sync(
                SubscriberId,
                fun() ->
                    register_subscriber_(
                        SessionPid,
                        SubscriberId,
                        StartClean,
                        QueueOpts,
                        ?NR_OF_REG_RETRIES,
                        AllowRegister
                    )
                end,
                60000
            );
        {true, false, _} ->
            %% netsplit, registrations during netsplits not allowed.
            {error, not_ready};
        _ ->
            %% all other cases we allow registrations but unsynced.
            register_subscriber_(
                SessionPid,
                SubscriberId,
                StartClean,
                QueueOpts,
                ?NR_OF_REG_RETRIES,
                AllowRegister
            )
    end;
register_subscriber(
    CAPAllowRegister, _, SubscriberId, _StartClean, #{allow_multiple_sessions := true} = QueueOpts
) ->
    %% we allow multiple sessions using same subscriber id
    %%
    %% !!! CleanSession is disabled if multiple sessions are in use
    %%
    case vmq_cluster:is_ready() or CAPAllowRegister of
        true ->
            register_session(SubscriberId, QueueOpts);
        false ->
            {error, not_ready}
    end.

register_subscriber_(SessionPid, SubscriberId, StartClean, QueueOpts, N) ->
    register_subscriber_(SessionPid, SubscriberId, StartClean, QueueOpts, N, false).

register_subscriber_(SessionPid, SubscriberId, StartClean, QueueOpts, N, AllowRegister) ->
    Timeout = vmq_config:get_env(subscriber_migration_timeout, 5000),
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    register_subscriber_(
        SessionPid,
        SubscriberId,
        StartClean,
        QueueOpts,
        N,
        register_subscriber_retry_exhausted,
        Deadline,
        AllowRegister
    ).

-spec register_subscriber_(
    pid() | undefined,
    subscriber_id(),
    boolean(),
    map(),
    non_neg_integer(),
    any(),
    integer(),
    boolean()
) ->
    {'ok', map()} | {error, any()}.
register_subscriber_(_, _, _, _, 0, Reason, _, _) ->
    {error, Reason};
register_subscriber_(
    SessionPid, SubscriberId, StartClean, QueueOpts, N, Reason, Deadline, AllowRegister
) ->
    % won't create new queue in case it already exists
    {ok, QueuePresent, QPid} =
        case vmq_queue_sup_sup:start_queue(SubscriberId) of
            {ok, true, OldQPid} when StartClean ->
                %% cleanup queue
                vmq_queue:cleanup(OldQPid, ?SESSION_TAKEN_OVER),
                vmq_queue_sup_sup:start_queue(SubscriberId);
            Ret ->
                Ret
        end,
    case vmq_queue:info(QPid) of
        #{statename := drain} ->
            %% queue is draining it's offline queue to a different
            %% remote queue. This can happen if a client hops around
            %% different nodes very frequently... adjust load balancing!!
            timer:sleep(100),
            %% retry and see if it is finished soon before trying to
            %% remap the subscriber.
            register_subscriber_(
                SessionPid,
                SubscriberId,
                StartClean,
                QueueOpts,
                N - 1,
                {register_subscriber_retry_exhausted, draining},
                Deadline,
                AllowRegister
            );
        _ ->
            case
                maybe_remap_subscriber(
                    SubscriberId,
                    StartClean,
                    QueueOpts,
                    QueuePresent,
                    QPid,
                    Deadline,
                    AllowRegister
                )
            of
                {error, _} = RemapError ->
                    maybe_cleanup_candidate_queue(QueuePresent, QPid),
                    RemapError;
                {SubscriptionsPresent, UpdatedSubs, ChangedNodes, OldQueues} ->
                    SessionPresent1 = SubscriptionsPresent or QueuePresent,
                    SessionPresent2 =
                        case StartClean of
                            true ->
                                %% SessionPresent is always false in case CleanupSession=true
                                false;
                            false when QueuePresent ->
                                %% no migration expected to happen, as queue is already local.
                                SessionPresent1;
                            false ->
                                Fun = fun(Sid, OldNode) ->
                                    old_queue_state(
                                        Sid,
                                        OldNode,
                                        maps:get(OldNode, OldQueues, unknown),
                                        Deadline,
                                        AllowRegister
                                    )
                                end,
                                case
                                    block_until(
                                        SubscriberId,
                                        UpdatedSubs,
                                        ChangedNodes,
                                        Fun,
                                        Deadline
                                    )
                                of
                                    ok -> SessionPresent1;
                                    {error, _} = Error -> Error
                                end
                        end,
                    case SessionPresent2 of
                        {error, _} = BlockError ->
                            BlockError;
                        _ ->
                            add_session(
                                SessionPid,
                                SubscriberId,
                                StartClean,
                                QueueOpts,
                                N,
                                Reason,
                                QPid,
                                SessionPresent2,
                                Deadline,
                                AllowRegister
                            )
                    end
            end
    end.

%% Whether the queue of SubscriberId on OldNode is out of the way.
old_queue_state(Sid, OldNode, OldQueue, Deadline, AllowRegister) ->
    case lists:member(OldNode, nodes()) of
        false ->
            %% The old node is down: its queue can't be migrated, so there is
            %% nothing to wait for.
            done;
        true ->
            old_queue_state_(Sid, OldNode, OldQueue, Deadline, AllowRegister)
    end.

old_queue_state_(Sid, OldNode, unknown, Deadline, AllowRegister) ->
    case remaining_time(Deadline) of
        timeout ->
            migration_timeout(OldNode, AllowRegister);
        Timeout ->
            case rpc:call(OldNode, ?MODULE, get_queue_pid, [Sid], Timeout) of
                not_found ->
                    case get_queue_pid(Sid) of
                        not_found ->
                            block;
                        LocalPid when is_pid(LocalPid) ->
                            done
                    end;
                OldPid when is_pid(OldPid) ->
                    old_queue_state_(Sid, OldNode, OldPid, Deadline, AllowRegister);
                {badrpc, Reason} ->
                    old_node_rpc_error(OldNode, Reason, AllowRegister)
            end
    end;
old_queue_state_(Sid, OldNode, disconnected, Deadline, AllowRegister) ->
    %% The node reconnected after preflight. Query its queue before deciding
    %% that there is nothing to migrate.
    old_queue_state_(Sid, OldNode, unknown, Deadline, AllowRegister);
old_queue_state_(_Sid, _OldNode, unavailable, _Deadline, _AllowRegister) ->
    %% Availability mode proceeds without waiting for an owner that remained
    %% connected but did not answer the bounded preflight.
    done;
old_queue_state_(_Sid, _OldNode, not_found, _Deadline, _AllowRegister) ->
    done;
old_queue_state_(Sid, OldNode, OldPid, Deadline, AllowRegister) when is_pid(OldPid) ->
    case remaining_time(Deadline) of
        timeout ->
            migration_timeout(OldNode, AllowRegister);
        Timeout ->
            case vmq_queue:info(OldPid, Timeout) of
                #{statename := drain} ->
                    done;
                #{statename := _} ->
                    block;
                {error, noproc} ->
                    old_queue_state_(Sid, OldNode, unknown, Deadline, AllowRegister);
                {error, Reason} ->
                    old_node_rpc_error(OldNode, Reason, AllowRegister)
            end
    end.

old_node_rpc_error(OldNode, Reason, AllowRegister) ->
    case lists:member(OldNode, nodes()) of
        false ->
            done;
        true when AllowRegister ->
            done;
        true ->
            %% Still connected but not answering, e.g. a host that died
            %% without closing its connections. Refuse rather than leave this
            %% registration pending while the client reconnects elsewhere.
            {error, {old_node_unreachable, OldNode, Reason}}
    end.

migration_timeout(_OldNode, true) ->
    done;
migration_timeout(OldNode, false) ->
    {error, {subscriber_migration_timeout, OldNode}}.

maybe_cleanup_candidate_queue(false, QPid) ->
    _ = vmq_queue:cleanup(QPid, ?SESSION_TAKEN_OVER),
    ok;
maybe_cleanup_candidate_queue(true, _QPid) ->
    ok.

add_session(
    SessionPid,
    SubscriberId,
    StartClean,
    QueueOpts,
    N,
    RetryReason,
    QPid,
    SessionPresent2,
    Deadline,
    AllowRegister
) ->
    case subscriber_still_local(SubscriberId) of
        false ->
            {error, registration_superseded};
        true ->
            add_session_(
                SessionPid,
                SubscriberId,
                StartClean,
                QueueOpts,
                N,
                RetryReason,
                QPid,
                SessionPresent2,
                Deadline,
                AllowRegister
            )
    end.

add_session_(
    SessionPid,
    SubscriberId,
    StartClean,
    QueueOpts,
    N,
    _RetryReason,
    QPid,
    SessionPresent2,
    Deadline,
    AllowRegister
) ->
    case catch vmq_queue:add_session(QPid, SessionPid, QueueOpts) of
        {'EXIT', {normal, _}} ->
            %% queue went down in the meantime, retry
            register_subscriber_(
                SessionPid,
                SubscriberId,
                StartClean,
                QueueOpts,
                N - 1,
                register_subscriber_retry_exhausted,
                Deadline,
                AllowRegister
            );
        {'EXIT', {noproc, _}} ->
            timer:sleep(100),
            %% queue was stopped in the meantime, retry
            register_subscriber_(
                SessionPid,
                SubscriberId,
                StartClean,
                QueueOpts,
                N - 1,
                register_subscriber_retry_exhausted,
                Deadline,
                AllowRegister
            );
        {'EXIT', ExitReason} ->
            {error, ExitReason};
        {error, draining} ->
            %% queue is still draining it's offline queue to a different
            %% remote queue. This can happen if a client hops around
            %% different nodes very frequently... adjust load balancing!!
            timer:sleep(100),
            register_subscriber_(
                SessionPid,
                SubscriberId,
                StartClean,
                QueueOpts,
                N - 1,
                {register_subscriber_retry_exhausted, draining},
                Deadline,
                AllowRegister
            );
        {error, {cleanup, _Reason}} ->
            %% queue is still cleaning up.
            timer:sleep(100),
            register_subscriber_(
                SessionPid,
                SubscriberId,
                StartClean,
                QueueOpts,
                N - 1,
                register_subscriber_retry_exhausted,
                Deadline,
                AllowRegister
            );
        {ok, Opts} ->
            %% The queue overrides Session Present when takeover ended a clean
            %% session. Replace the deleted subscriber record with metadata for
            %% the newly attached session before its registration completes.
            case maps:is_key(session_present, Opts) of
                true ->
                    reset_subscriber(
                        SubscriberId, maps:get(cleanup_on_disconnect, QueueOpts, true)
                    );
                false ->
                    ok
            end,
            {ok, Opts#{
                session_present => maps:get(session_present, Opts, SessionPresent2),
                queue_pid => QPid
            }}
    end.

%% block_until/5 has three cases to consider, the logic for
%% these cases are handled by the BlockCond function
%%
%% migrate queue to local node (register_subscriber):
%%
%%    we wait until there is
%%      "the original queue has been terminated" OR "the original queue is indraining state"
%%
%% migrate local queue to remote node (cluster leave):
%%
%%    we wait until there is no local queue and until there is one on the remote node.
%%
%% migrate dead queue (node down) to another node in cluster (including this one):
%%
%%    we have no local queue, but wait until the (offline) queue exists on target node.
block_until(SubscriberId, UpdatedSubs, [], _, _) ->
    case same_owners(subscriptions_for_subscriber_id(SubscriberId), UpdatedSubs) of
        true -> ok;
        false -> {error, registration_superseded}
    end;
block_until(SubscriberId, UpdatedSubs, [Node | Rest] = ChangedNodes, BlockCond, Deadline) ->
    %% the call to subscriptions_for_subscriber_id will resolve any remaining
    %% conflicts to this entry by broadcasting the resolved value to the
    %% other nodes
    CurrentSubs = subscriptions_for_subscriber_id(SubscriberId),
    case same_owners(CurrentSubs, UpdatedSubs) of
        false ->
            %% A newer registration or SWC conflict resolution moved this
            %% subscriber elsewhere. Never reassert stale ownership.
            {error, registration_superseded};
        true ->
            case BlockCond(SubscriberId, Node) of
                {error, _} = Error ->
                    Error;
                block ->
                    case remaining_time(Deadline) of
                        timeout ->
                            {error, subscriber_migration_timeout};
                        Remaining ->
                            timer:sleep(min(100, Remaining)),
                            block_until(
                                SubscriberId,
                                UpdatedSubs,
                                ChangedNodes,
                                BlockCond,
                                Deadline
                            )
                    end;
                done ->
                    block_until(SubscriberId, UpdatedSubs, Rest, BlockCond, Deadline)
            end
    end.

-spec register_session(subscriber_id(), map()) ->
    {ok, #{
        initial_msg_id := msg_id(),
        session_present := flag(),
        queue_pid := pid()
    }}.
register_session(SubscriberId, QueueOpts) ->
    %% register_session allows to have multiple subscribers connected
    %% with the same session_id (as opposed to register_subscriber)
    SessionPid = self(),
    % won't create new queue in case it already exists
    {ok, QueuePresent, QPid} = vmq_queue_sup_sup:start_queue(SubscriberId),
    {ok, SessionOpts} = vmq_queue:add_session(QPid, SessionPid, QueueOpts),
    %% TODO: How to handle SessionPresent flag for allow_multiple_sessions=true
    SessionPresent = QueuePresent,
    {ok, SessionOpts#{
        session_present => SessionPresent,
        queue_pid => QPid
    }}.

%% publish/4
-spec publish(flag(), module(), client_id() | ?INTERNAL_CLIENT_ID, msg()) ->
    {ok, {integer(), integer()}} | {'error', _}.
publish(
    true,
    RegView,
    ClientId,
    #vmq_msg{
        mountpoint = MP,
        routing_key = Topic,
        payload = Payload,
        qos = PubQoS,
        retain = IsRetain,
        properties = Properties
    } = Msg
) ->
    %% trade consistency for availability
    %% if the cluster is not consistent at the moment, it is possible
    %% that subscribers connected to other nodes won't get this message
    case IsRetain of
        true when Payload == <<>> ->
            %% retain delete action
            vmq_retain_srv:delete(MP, Topic),
            publish_fold_wrapper(RegView, ClientId, Topic, Msg);
        true ->
            %% retain set action
            RetainResult = vmq_retain_srv:insert(MP, Topic, #retain_msg{
                payload = Payload,
                properties = Properties,
                expiry_ts = maybe_set_expiry_ts(Properties),
                qos = PubQoS
            }),
            maybe_publish_retained(RetainResult, RegView, ClientId, Topic, Msg);
        false ->
            publish_fold_wrapper(RegView, ClientId, Topic, Msg)
    end;
publish(
    false,
    RegView,
    ClientId,
    #vmq_msg{
        mountpoint = MP,
        routing_key = Topic,
        payload = Payload,
        qos = PubQoS,
        properties = Properties,
        retain = IsRetain
    } = Msg
) ->
    %% don't trade consistency for availability
    case vmq_cluster:is_ready() of
        true when (IsRetain == true) and (Payload == <<>>) ->
            %% retain delete action
            vmq_retain_srv:delete(MP, Topic),
            publish_fold_wrapper(RegView, ClientId, Topic, Msg);
        true when (IsRetain == true) ->
            %% retain set action
            RetainResult = vmq_retain_srv:insert(MP, Topic, #retain_msg{
                payload = Payload,
                properties = Properties,
                expiry_ts = maybe_set_expiry_ts(Properties),
                qos = PubQoS
            }),
            maybe_publish_retained(RetainResult, RegView, ClientId, Topic, Msg);
        true ->
            publish_fold_wrapper(RegView, ClientId, Topic, Msg);
        false ->
            {error, not_ready}
    end.

% route_remote_msg/4 is called by the vmq_cluster_com
-spec route_remote_msg(module(), mountpoint(), topic(), msg()) -> ok.
route_remote_msg(RegView, MP, Topic, Msg) ->
    SubscriberId = {MP, ?INTERNAL_CLIENT_ID},
    Acc = #publish_fold_acc{msg = Msg, default_deliver_msg = default_deliver_msg(Msg)},
    _ = vmq_reg_view:fold(RegView, SubscriberId, Topic, fun route_remote_msg_fold_fun/3, Acc),
    % don't increment the router_matches_[local|remote] here, as they're already counted
    % at the origin node.
    ok.
route_remote_msg_fold_fun({_, _} = SubscriberIdAndSubInfo, From, Acc) ->
    publish_fold_fun(SubscriberIdAndSubInfo, From, Acc);
route_remote_msg_fold_fun({_, _, _} = SubscriberIdSubInfoAndQPid, From, Acc) ->
    publish_fold_fun(SubscriberIdSubInfoAndQPid, From, Acc);
route_remote_msg_fold_fun(_Node, _, Acc) ->
    %% we ignore remote subscriptions, they are already covered
    %% by original publisher
    Acc.

-spec publish_fold_wrapper(module(), client_id(), topic(), msg()) -> {ok, {integer(), integer()}}.
publish_fold_wrapper(
    RegView,
    ClientId,
    Topic,
    #vmq_msg{
        sg_policy = SGPolicy,
        mountpoint = MP
    } = Msg
) ->
    Acc = #publish_fold_acc{
        msg = Msg,
        default_deliver_msg = default_deliver_msg(Msg)
    },
    #publish_fold_acc{
        msg = NewMsg,
        subscriber_groups = SubscriberGroups,
        local_matches = LocalMatches0,
        remote_matches = RemoteMatches0,
        delivered = Delivered
    } = vmq_reg_view:fold(RegView, {MP, ClientId}, Topic, fun publish_fold_fun/3, Acc),
    {LocalMatches1, RemoteMatches1} = vmq_shared_subscriptions:publish(
        NewMsg, SGPolicy, SubscriberGroups, LocalMatches0, RemoteMatches0, Delivered
    ),
    vmq_metrics:incr_router_matches_local(LocalMatches1),
    vmq_metrics:incr_router_matches_remote(RemoteMatches1),
    {ok, {LocalMatches1, RemoteMatches1}}.

%% publish_fold_fun/3 is used as the fold function in RegView:fold/4
publish_fold_fun({SubscriberId, {_, #{no_local := true}}, _QPid}, SubscriberId, Acc) ->
    %% Publisher is the same as subscriber, discard.
    Acc;
publish_fold_fun({SubscriberId, {_, #{no_local := true}}}, SubscriberId, Acc) ->
    %% Publisher is the same as subscriber, discard.
    Acc;
publish_fold_fun(
    {{_, _} = SubscriberId, SubInfo, CachedQPid},
    _FromClientId,
    #publish_fold_acc{
        msg = Msg0,
        default_deliver_msg = DefaultMsg,
        local_matches = N,
        delivered = Delivered0
    } = Acc
) ->
    QoS = qos(SubInfo),
    case cached_queue_pid(SubscriberId, CachedQPid) of
        not_found ->
            Acc;
        QPid ->
            Msg1 = decorated_deliver(SubInfo, Msg0, DefaultMsg),
            {Msg2, Delivered} = unique_msg_ref(SubscriberId, Msg1, Delivered0),
            ok = vmq_queue:enqueue_deliver(QPid, QoS, Msg2),
            Acc#publish_fold_acc{
                local_matches = N + 1,
                delivered = Delivered
            }
    end;
publish_fold_fun(
    {{_, _} = SubscriberId, SubInfo},
    _FromClientId,
    #publish_fold_acc{
        msg = Msg0,
        default_deliver_msg = DefaultMsg,
        local_matches = N,
        delivered = Delivered0
    } = Acc
) ->
    QoS = qos(SubInfo),
    case get_queue_pid(SubscriberId) of
        not_found ->
            Acc;
        QPid ->
            Msg1 = decorated_deliver(SubInfo, Msg0, DefaultMsg),
            {Msg2, Delivered} = unique_msg_ref(SubscriberId, Msg1, Delivered0),
            ok = vmq_queue:enqueue_deliver(QPid, QoS, Msg2),
            Acc#publish_fold_acc{
                local_matches = N + 1,
                delivered = Delivered
            }
    end;
publish_fold_fun({_Node, _Group, SubscriberId, #{no_local := true}}, SubscriberId, Acc) ->
    %% Publisher is the same as subscriber, discard.
    Acc;
publish_fold_fun(
    {_Node, _Group, _SubscriberId, _SubInfo} = Sub,
    _FromClientId,
    #publish_fold_acc{
        msg = #vmq_msg{sg_policy = SGPolicy},
        subscriber_groups = SubscriberGroups
    } = Acc
) ->
    %% collect subscriber group members for later processing
    Acc#publish_fold_acc{
        subscriber_groups = add_to_subscriber_group(Sub, SubscriberGroups, SGPolicy)
    };
publish_fold_fun(Node, _FromClientId, #publish_fold_acc{msg = Msg, remote_matches = N} = Acc) ->
    case vmq_cluster:publish(Node, Msg) of
        ok ->
            Acc#publish_fold_acc{remote_matches = N + 1};
        {error, Reason} ->
            ?LOG_WARNING("can't publish to remote node ~p due to '~p'", [Node, Reason]),
            Acc
    end.

cached_queue_pid(SubscriberId, QPid) when is_pid(QPid) ->
    case erlang:is_process_alive(QPid) of
        true -> QPid;
        false -> get_queue_pid(SubscriberId)
    end;
cached_queue_pid(SubscriberId, _CachedQPid) ->
    get_queue_pid(SubscriberId).

default_deliver_msg(Msg) ->
    Msg#vmq_msg{retain = false}.

decorated_deliver({_QoS, #{rap := true, sub_id := SubId}}, Msg, _DefaultMsg) ->
    add_sub_id(SubId, Msg);
decorated_deliver({_QoS, #{rap := true}}, Msg, _DefaultMsg) ->
    Msg;
decorated_deliver({_QoS, #{sub_id := SubId}}, _Msg, DefaultMsg) ->
    add_sub_id(SubId, DefaultMsg);
decorated_deliver({_QoS, _Opts}, _Msg, DefaultMsg) ->
    DefaultMsg;
decorated_deliver(_QoS, _Msg, DefaultMsg) ->
    DefaultMsg.

%% A subscriber with overlapping subscriptions gets one copy per matching
%% subscription. The message store keys messages by subscriber and msg_ref,
%% so every extra copy needs its own msg_ref, otherwise the copies overwrite
%% each other while the session is offline and all of them come back with
%% the QoS and Subscription Identifier of the last one.
unique_msg_ref(SubscriberId, Msg, Delivered) ->
    case maps:is_key(SubscriberId, Delivered) of
        true ->
            {Msg#vmq_msg{msg_ref = vmq_mqtt_fsm_util:msg_ref()}, Delivered};
        false ->
            {Msg, Delivered#{SubscriberId => true}}
    end.

add_sub_id(SubId, #vmq_msg{properties = Props} = Msg) ->
    Msg#vmq_msg{properties = Props#{p_subscription_id => [SubId]}}.

maybe_set_expiry_ts(#{p_message_expiry_interval := ExpireAfter}) ->
    {vmq_time:timestamp(second) + ExpireAfter, ExpireAfter};
maybe_set_expiry_ts(_) ->
    undefined.

maybe_publish_retained(ok, RegView, ClientId, Topic, Msg) ->
    publish_fold_wrapper(RegView, ClientId, Topic, Msg);
maybe_publish_retained({error, quota_exceeded}, _RegView, _ClientId, _Topic, _Msg) ->
    {error, {quota_exceeded, #{}}}.

maybe_add_sub_id({_, #{sub_id := SubId}}, #vmq_msg{properties = Props} = Msg) ->
    Msg#vmq_msg{properties = Props#{p_subscription_id => [SubId]}};
maybe_add_sub_id(_, Msg) ->
    Msg.

-spec qos(subinfo()) -> qos().
qos({QoS, _}) when is_integer(QoS) ->
    QoS;
qos(QoS) when is_integer(QoS) ->
    QoS.

add_to_subscriber_group(Sub, undefined, SGPolicy) ->
    add_to_subscriber_group(Sub, #{}, SGPolicy);
add_to_subscriber_group({Node, _Group, _SubscriberId, _SubInfo}, SubscriberGroups, local_only) when
    Node =/= node()
->
    SubscriberGroups;
add_to_subscriber_group({Node, Group, SubscriberId, SubInfo}, SubscriberGroups, _SGPolicy) ->
    SubscriberGroup = maps:get(Group, SubscriberGroups, []),
    maps:put(
        Group,
        [{Node, SubscriberId, SubInfo} | SubscriberGroup],
        SubscriberGroups
    ).

-spec deliver_retained(subscriber_id(), topic(), qos(), subopts(), boolean(), boolean()) -> 'ok'.
deliver_retained(_, _, _, #{retain_handling := dont_send}, _, WaitSync) ->
    %% don't send, skip
    WaitSync;
deliver_retained(_, _, _, #{retain_handling := send_if_new_sub}, true, WaitSync) ->
    %% subscription already existed, skip.
    WaitSync;
deliver_retained(_SubscriberId, [<<"$share">> | _], _QoS, _SubOpts, _, WaitSync) ->
    %% Never deliver retained messages to subscriber groups.
    WaitSync;
deliver_retained(SubscriberId, Topic, QoS, SubOpts, _, WaitSync) ->
    deliver_retained(SubscriberId, Topic, QoS, SubOpts, WaitSync).

deliver_retained({MP, _} = SubscriberId, Topic, QoS, SubOpts, WaitSync) ->
    Ret0 =
        case WaitSync of
            true ->
                timer:sleep(vmq_config:get_env(retain_persist_interval, 1000) * 2),
                false;
            _ ->
                false
        end,
    QPid = get_queue_pid(SubscriberId),
    vmq_retain_srv:match_fold(
        fun
            (
                {
                    {_M, T},
                    #retain_msg{
                        payload = Payload,
                        properties = Properties,
                        expiry_ts = ExpiryTs,
                        qos = PubQoS
                    } = RetainMessage
                },
                _
            ) ->
                Msg = #vmq_msg{
                    routing_key = T,
                    payload = retain_pre(Payload),
                    retain = true,
                    qos = PubQoS,
                    dup = false,
                    mountpoint = MP,
                    msg_ref = vmq_mqtt_fsm_util:msg_ref(),
                    expiry_ts = ExpiryTs,
                    properties = Properties
                },
                Msg1 = maybe_add_sub_id({QoS, SubOpts}, Msg),
                maybe_delete_expired(ExpiryTs, MP, T, RetainMessage),
                vmq_queue:front(QPid, {deliver, QoS, Msg1});
            ({{_M, T}, {retain_msg, Payload, Properties, ExpiryTs} = RetainMessage}, _) ->
                %% Records persisted before publication QoS was stored cannot be
                %% capped reliably. Preserve their previous delivery behaviour.
                Msg = #vmq_msg{
                    routing_key = T,
                    payload = retain_pre(Payload),
                    retain = true,
                    qos = QoS,
                    dup = false,
                    mountpoint = MP,
                    msg_ref = vmq_mqtt_fsm_util:msg_ref(),
                    expiry_ts = ExpiryTs,
                    properties = Properties
                },
                Msg1 = maybe_add_sub_id({QoS, SubOpts}, Msg),
                maybe_delete_expired(ExpiryTs, MP, T, RetainMessage),
                vmq_queue:front(QPid, {deliver, QoS, Msg1});
            ({{_M, T}, Payload}, _) when is_binary(Payload) ->
                %% compatibility with old style retained messages.
                Msg = #vmq_msg{
                    routing_key = T,
                    payload = retain_pre(Payload),
                    retain = true,
                    qos = QoS,
                    dup = false,
                    mountpoint = MP,
                    msg_ref = vmq_mqtt_fsm_util:msg_ref(),
                    properties = #{}
                },
                vmq_queue:front(QPid, {deliver, QoS, Msg})
        end,
        ok,
        MP,
        Topic
    ),
    Ret0.

maybe_delete_expired(undefined, _, _, _) ->
    ok;
maybe_delete_expired({Ts, _}, MP, Topic, RetainMessage) ->
    case vmq_time:is_past(Ts) of
        true ->
            vmq_retain_srv:delete_if_expired(MP, Topic, RetainMessage);
        _ ->
            ok
    end.

subscriptions_for_subscriber_id(SubscriberId) ->
    Default = [],
    vmq_subscriber_db:read(SubscriberId, Default).

prepare_offline_queue_migration([]) ->
    exit(no_target_available);
prepare_offline_queue_migration(Targets) ->
    Acc = #{
        offline_cnt => 0,
        offline_queues => [],
        draining_cnt => 0,
        draining_queues => [],
        total_queue_count => 0,
        total_msg_count => 0,
        migrated_queue_cnt => 0,
        migrated_msg_cnt => 0,
        targets => Targets
    },
    vmq_queue_sup_sup:fold_queues(fun migration_candidate_filter/3, Acc).

migrate_offline_queues(#{offline_queues := [], draining_queues := []} = State, _) ->
    {done, State};
migrate_offline_queues(S0, MaxConcurrency) ->
    S1 = update_state(S0),
    S2 = trigger_migration(S1, MaxConcurrency),
    {cont, S2}.

migration_candidate_filter(
    SubscriberId,
    QPid,
    #{
        offline_cnt := OCnt,
        offline_queues := OQueues,
        draining_cnt := DCnt,
        draining_queues := DQueues,
        targets := Targets,
        total_queue_count := TQCnt,
        total_msg_count := TMCnt
    } = Acc
) ->
    Target = lists:nth(rand:uniform(length(Targets)), Targets),
    try vmq_queue:status(QPid) of
        {_, _, _, _, true} ->
            %% this is a queue belonging to a plugin.. ignore it.
            Acc;
        {offline, _, Msgs, _, _} ->
            Acc#{
                offline_cnt => OCnt + 1,
                offline_queues => [{SubscriberId, QPid, Msgs, Target} | OQueues],
                total_queue_count := TQCnt + 1,
                total_msg_count := TMCnt + Msgs
            };
        {drain, _, Msgs, _, _} ->
            Acc#{
                draining_cnt => DCnt + 1,
                draining_queues => [{SubscriberId, QPid, Msgs, Target} | DQueues],
                total_queue_count => TQCnt + 1,
                total_msg_count => TMCnt + Msgs
            };
        _ ->
            Acc
    catch
        _:_ ->
            %% queue stopped in the meantime, that's ok.
            Acc
    end.

update_state(#{draining_queues := DrainingQueues} = S0) ->
    lists:foldl(
        fun(
            {_, QPid, Msgs, _} = Q,
            #{
                offline_cnt := OCnt,
                offline_queues := OQueues,
                draining_cnt := DCnt,
                draining_queues := DQueues,
                migrated_queue_cnt := MigratedQueueCnt,
                migrated_msg_cnt := MigratedMsgCnt
            } = Acc
        ) ->
            try vmq_queue:status(QPid) of
                {offline, _, _, _, _} ->
                    %% queue returned to offline state!
                    Acc#{
                        offline_cnt => OCnt + 1,
                        offline_queues => [Q | OQueues]
                    };
                {drain, _, _, _, _} ->
                    %% still draining
                    Acc#{
                        draining_cnt => DCnt + 1,
                        draining_queues => [Q | DQueues]
                    }
            catch
                _:_ ->
                    %% queue stopped in the meantime, so draining
                    %% finished.
                    Acc#{
                        migrated_queue_cnt := MigratedQueueCnt + 1,
                        migrated_msg_cnt := MigratedMsgCnt + Msgs
                    }
            end
        end,
        S0#{
            draining_queues => [],
            draining_cnt => 0
        },
        DrainingQueues
    ).

trigger_migration(#{draining_cnt := DCnt} = S, MaxConcurrency) when DCnt >= MaxConcurrency ->
    %% all are still draining and we may even more than max
    %% concurrency draining queues due to natural migration. Do
    %% nothing.
    S;
trigger_migration(#{offline_queues := []} = S, _) ->
    %% done for now
    S;
trigger_migration(
    #{
        draining_cnt := DCnt,
        draining_queues := DQueues,
        offline_cnt := OCnt,
        offline_queues := [{SubscriberId, _QPid, _Msgs, Target} = Q | OQueues]
    } = S,
    MaxConcurrency
) ->
    %% Remap Subscriptions, taking into account subscriptions
    %% on other nodes by only remapping subscriptions on 'OldNode'
    OldNode = node(),
    Subs = subscriptions_for_subscriber_id(SubscriberId),
    UpdatedSubs = vmq_subscriber:change_node(Subs, OldNode, Target, false),
    vmq_subscriber_db:store(SubscriberId, UpdatedSubs),
    sync_reg_view_update(SubscriberId, Subs, UpdatedSubs),
    S1 = S#{
        draining_queues => [Q | DQueues],
        draining_cnt => DCnt + 1,
        offline_queues => OQueues,
        offline_cnt => OCnt - 1
    },
    trigger_migration(S1, MaxConcurrency).

fix_dead_queues(_, []) ->
    exit(no_target_available);
fix_dead_queues(DeadNodes, AccTargets) ->
    %% The goal here is to:
    %%
    %% 1. create queues on another node for all clean_start = false
    %% sessions.
    %%
    %% 2. Purge the old nodename from the rest of the metadata to
    %% ensure publishes are not forwarded to the dead node.

    %% DeadNodes must be a list of offline VerneMQ nodes. Targets must
    %% be a list of online VerneMQ nodes
    {_, _, N} = fold_subscribers(fun fix_dead_queue/3, {DeadNodes, AccTargets, 0}),
    ?LOG_INFO("dead queues summary: ~p queues fixed", [N]).

fix_dead_queue(SubscriberId, Subs, {DeadNodes, [Target | Targets], N}) ->
    %%% Why not use maybe_remap_subscriber/3:
    %%%  it is possible that the original subscriber has used
    %%%  allow_multiple_sessions=true
    %%%
    %%%  we only remap the subscriptions on dead nodes
    %%%  and ensure that a queue exist for such subscriptions.
    %%%  In case allow_multiple_sessions=false (default) all
    %%%  subscriptions will be remapped

    %% check if there's any work to do:
    NewSubs = rewrite_dead_nodes(Subs, DeadNodes, '$notanodename', false),
    case Subs of
        NewSubs ->
            %% no subs were changed, nothing to do here.
            {DeadNodes, [Target | Targets], N};
        _ ->
            %% Assume all the subscriptions come with the same clean_session flag.
            [{_, StartClean, _} | _] = NewSubs,
            RepairQueueFun =
                fun() ->
                    case
                        rpc:call(Target, vmq_reg, replace_dead_queue, [
                            SubscriberId, DeadNodes, StartClean
                        ])
                    of
                        ok ->
                            {DeadNodes, Targets ++ [Target], N + 1};
                        Error ->
                            ?LOG_INFO("repairing dead queue for ~p on ~p failed due to ~p~n", [
                                SubscriberId, Target, Error
                            ]),
                            {DeadNodes, Targets ++ [Target], N}
                    end
                end,
            case vmq_reg_sync:sync(SubscriberId, RepairQueueFun, 60000) of
                {error, Error} ->
                    ?LOG_INFO("repairing dead queue for ~p on ~p failed due to ~p~n", [
                        SubscriberId, Target, Error
                    ]),
                    {DeadNodes, Targets ++ [Target], N};
                {_, _, _} = Acc ->
                    Acc
            end
    end.

replace_dead_queue(SubscriberId, _DeadNodes, _StartClean = true) ->
    %% At this point we may have a new subscriber on either this or
    %% other nodes which may have another set of subscriptions than
    %% what the old node had.

    case get_queue_pid(SubscriberId) of
        not_found ->
            %% To ensure we end up with a client which has a consistent state,
            %% we write an empty subscription to the store which will cause
            %% clients on other nodes to be disconnected (if
            %% allow_multiple_sessions=false) (TODO: formalize this behaviour
            %% in a test-case) and they'll then reconnect.
            OldSubs = subscriptions_for_subscriber_id(SubscriberId),
            Subs = vmq_subscriber:new(true),
            vmq_subscriber_db:store(SubscriberId, Subs),
            sync_reg_view_update(SubscriberId, OldSubs, Subs),
            %% no local queue, so we delete the client information.
            del_subscriber(SubscriberId),
            ok;
        QPid ->
            %% we force a disconnect to ensure the client reconnects
            %% and reestablishes consistent metadata.
            vmq_queue:force_disconnect(QPid, ?ADMINISTRATIVE_ACTION, true),
            ok
    end;
replace_dead_queue(SubscriberId, DeadNodes, _StartClean = false) ->
    %% At this point we may have a new subscriber on either this or
    %% other nodes and their subscribtions may differ from the ones we
    %% saw on the caller node.

    %% here the goal is that there is a (new) queue to receive any
    %% offline messages until the client reconnects.
    {ok, _, _QPid} = vmq_queue_sup_sup:start_queue(SubscriberId),
    case vmq_subscriber_db:read(SubscriberId) of
        undefined ->
            %% not clear why we ended up here - better return
            %% an error and let the caller retry.
            error;
        LocalSubs ->
            NewSubs = rewrite_dead_nodes(LocalSubs, DeadNodes, node(), false),
            %% store the updated subs, also to make sure to
            %% propagate the new values to all other nodes.
            vmq_subscriber_db:store(SubscriberId, NewSubs),
            sync_reg_view_update(SubscriberId, LocalSubs, NewSubs)
    end.

rewrite_dead_nodes(Subs, DeadNodes, TargetNode, CleanSession) ->
    lists:foldl(
        fun(DeadNode, AccSubs) ->
            %% Remapping the supbscriptions from DeadNode to
            %% TargetNode. In case a 'new' session is already
            %% present at TargetNode, we're merging the subscriptions
            %% IF it is using clean_session=false. IF it is using
            %% clean_session=true, the subscriptions are replaced.
            vmq_subscriber:change_node(AccSubs, DeadNode, TargetNode, CleanSession)
        end,
        Subs,
        DeadNodes
    ).

-spec wait_til_ready() -> 'ok'.
wait_til_ready() ->
    case catch vmq_cluster:if_ready(fun() -> true end, []) of
        true ->
            ok;
        _ ->
            timer:sleep(100),
            wait_til_ready()
    end.

-spec direct_plugin_exports(module()) ->
    {function(), function(), {function(), function()}} | {error, invalid_config}.
direct_plugin_exports(Mod) when is_atom(Mod) ->
    %% This Function exports a generic Register, Publish, and Subscribe
    %% Fun, that a plugin can use if needed. Currently all functions
    %% block until the cluster is ready.
    CAPPublish = vmq_config:get_env(allow_publish_during_netsplit, false),
    CAPSubscribe = vmq_config:get_env(allow_subscribe_during_netsplit, false),
    CAPUnsubscribe = vmq_config:get_env(allow_unsubscribe_during_netsplit, false),
    SGPolicyConfig = vmq_config:get_env(shared_subscription_policy, prefer_local),
    RegView = vmq_config:get_env(default_reg_view, vmq_reg_trie),
    {ok, #{
        register_fun := RegFun,
        publish_fun := PubFun,
        subscribe_fun := SubFun,
        unsubscribe_fun := UnsubFun
    }} =
        direct_plugin_exports(Mod, #{
            mountpoint => "",
            cap_publish => CAPPublish,
            cap_subscribe => CAPSubscribe,
            cap_unsubscribe => CAPUnsubscribe,
            sg_policy => SGPolicyConfig,
            reg_view => RegView
        }),
    {RegFun, PubFun, {SubFun, UnsubFun}}.

-spec direct_plugin_exports(module(), map()) ->
    {ok, #{
        client_id := client_id(),
        register_fun := function(),
        publish_fun := function(),
        subscribe_fun := function(),
        unsubscribe_fun := function()
    }}.
direct_plugin_exports(LogName, Opts) ->
    CAPPublish = maps:get(cap_publish, Opts, false),
    CAPSubscribe = maps:get(cap_subscribe, Opts, false),
    CAPUnsubscribe = maps:get(cap_unsubscribe, Opts, false),
    SGPolicy = maps:get(sg_policy, Opts, prefer_local),
    Mountpoint = maps:get(mountpoint, Opts, ""),
    RegView = maps:get(reg_view, Opts, vmq_config:get_env(default_reg_view, vmq_reg_trie)),

    CallingPid = self(),
    ClientIdDef = list_to_binary(
        base64:encode_to_string(
            integer_to_binary(
                erlang:phash2(CallingPid)
            )
        )
    ),
    ClientId = maps:get(client_id, Opts, ClientIdDef),
    SubscriberId = {Mountpoint, ClientId},
    MaybeWaitTillReady =
        case maps:get(wait_till_ready, Opts, undefined) of
            undefined -> fun wait_til_ready/0;
            true -> fun wait_til_ready/0;
            false -> fun() -> ok end
        end,
    RegisterFun =
        fun() ->
            PluginPid = self(),
            MaybeWaitTillReady(),
            PluginSessionPid = spawn_link(
                fun() ->
                    monitor(process, PluginPid),
                    vmq_mqtt_fsm_util:plugin_receive_loop(PluginPid, LogName)
                end
            ),
            QueueOpts = maps:merge(
                vmq_queue:default_opts(),
                #{
                    cleanup_on_disconnect => true,
                    is_plugin => true
                }
            ),
            {ok, _} = register_subscriber_(
                PluginSessionPid,
                SubscriberId,
                true,
                QueueOpts,
                ?NR_OF_REG_RETRIES
            ),
            ok
        end,

    PublishFun =
        fun([W | _] = Topic, Payload, Opts_) when
            is_binary(W) and
                is_binary(Payload) and
                is_map(Opts_)
        ->
            MaybeWaitTillReady(),
            %% allow a plugin developer to override
            %% - mountpoint
            %% - dup flag
            %% - retain flag
            %% - trade-consistency flag
            %% - reg_view
            %% - shared subscription policy
            %% - user_properties

            UserProperties = maps:get(user_property, Opts_, undefined),
            Properties =
                case UserProperties of
                    [] ->
                        #{};
                    UserPropertyList when is_list(UserPropertyList) ->
                        #{p_user_property => UserProperties};
                    _ ->
                        #{}
                end,
            Msg = #vmq_msg{
                routing_key = Topic,
                mountpoint = maps:get(mountpoint, Opts_, Mountpoint),
                payload = Payload,
                msg_ref = vmq_mqtt_fsm_util:msg_ref(),
                qos = maps:get(qos, Opts_, 0),
                dup = maps:get(dup, Opts_, false),
                properties = Properties,
                retain = maps:get(retain, Opts_, false),
                sg_policy = maps:get(shared_subscription_policy, Opts_, SGPolicy)
            },
            publish(CAPPublish, RegView, ClientId, Msg)
        end,

    SubscribeFun =
        fun
            ([W | _] = Topic) when is_binary(W) ->
                MaybeWaitTillReady(),
                CallingPid = self(),
                subscribe(CAPSubscribe, {Mountpoint, ClientId}, [{Topic, 0}]);
            %% accepts a tuple {Topic, SubInfo} where subinfo is a map e.g.
            %% #{rap => True} to allow a more MQTTv5 like experience
            ({[W | _] = Topic, SubInfo}) when is_binary(W) ->
                MaybeWaitTillReady(),
                CallingPid = self(),
                subscribe(CAPSubscribe, {Mountpoint, ClientId}, [{Topic, {0, SubInfo}}]);
            (_) ->
                {error, invalid_topic}
        end,

    UnsubscribeFun =
        fun
            ([W | _] = Topic) when is_binary(W) ->
                MaybeWaitTillReady(),
                CallingPid = self(),
                unsubscribe(CAPUnsubscribe, {Mountpoint, ClientId}, [Topic]);
            (_) ->
                {error, invalid_topic}
        end,
    {ok, #{
        register_fun => RegisterFun,
        publish_fun => PublishFun,
        subscribe_fun => SubscribeFun,
        unsubscribe_fun => UnsubscribeFun,
        client_id => ClientId
    }}.

subscribe_subscriber_changes() ->
    vmq_subscriber_db:subscribe_db_events().

subscribe_subscriber_changes(Opts) ->
    vmq_subscriber_db:subscribe_db_events(Opts).

fold_subscriptions(FoldFun, Acc) ->
    fold_subscribers(
        fun(SubscriberId, Subs, AAcc) ->
            fold_subscriber_subscriptions(SubscriberId, Subs, FoldFun, AAcc)
        end,
        Acc
    ).

fold_subscriber_subscriptions({MP, _} = SubscriberId, Subs, FoldFun, Acc) ->
    lists:foldl(
        fun({_, CleanSession, _} = NodeSubs, AAcc) ->
            vmq_subscriber:fold(
                fun({Topic, QoS, Node}, AAAcc) ->
                    FoldFun({MP, Topic, {SubscriberId, QoS, Node, CleanSession}}, AAAcc)
                end,
                AAcc,
                [NodeSubs]
            )
        end,
        Acc,
        Subs
    ).

fold_subscribers(FoldFun, Acc) ->
    vmq_subscriber_db:fold(
        fun({SubscriberId, Subs}, AccAcc) ->
            FoldFun(SubscriberId, Subs, AccAcc)
        end,
        Acc
    ).

-spec add_subscriber(
    [
        {topic(), qos() | not_allowed}
        | {topic(), {qos() | not_allowed, map()}}
    ],
    vmq_subscriber:subs(),
    subscriber_id()
) -> ok.
add_subscriber(Topics, OldSubs, SubscriberId) ->
    NewSubs =
        lists:filter(
            fun
                ({_T, QoS}) when is_integer(QoS) ->
                    true;
                ({_T, {QoS, _Opts}}) when is_integer(QoS) ->
                    true;
                (_) ->
                    false
            end,
            Topics
        ),
    case vmq_subscriber:add(OldSubs, NewSubs) of
        {NewSubs0, true} ->
            vmq_subscriber_db:store(SubscriberId, NewSubs0),
            sync_reg_view_changes(SubscriberId, OldSubs, NewSubs0);
        _ ->
            ok
    end.

-spec subscriptions_exist(vmq_subscriber:subs(), [topic()]) -> [boolean()].
subscriptions_exist(OldSubs, Topics) ->
    [vmq_subscriber:exists(Topic, OldSubs) || {Topic, _} <- Topics].

-spec del_subscriber(subscriber_id()) -> ok.
del_subscriber(SubscriberId) ->
    OldSubs = subscriptions_for_subscriber_id(SubscriberId),
    vmq_subscriber_db:delete(SubscriberId),
    sync_reg_view_update(SubscriberId, OldSubs, []).

-spec del_subscriptions([topic()], subscriber_id()) -> ok.
del_subscriptions(Topics, SubscriberId) ->
    OldSubs = subscriptions_for_subscriber_id(SubscriberId),
    case vmq_subscriber:remove(OldSubs, Topics) of
        {NewSubs, true} ->
            vmq_subscriber_db:store(SubscriberId, NewSubs),
            sync_reg_view_changes(SubscriberId, OldSubs, NewSubs);
        _ ->
            ok
    end.

sync_reg_view_update(SubscriberId, OldSubs, NewSubs) ->
    RegView = vmq_config:get_env(default_reg_view, vmq_reg_trie),
    try vmq_reg_view:update_subscriber(RegView, SubscriberId, OldSubs, NewSubs) of
        ok -> ok;
        {error, not_ready} -> ok
    catch
        exit:{noproc, _} -> ok;
        exit:{normal, _} -> ok
    end.

sync_reg_view_changes(SubscriberId, OldSubs, NewSubs) ->
    {ToRemove, ToAdd} = vmq_subscriber:get_changes(one_pass_ordered, OldSubs, NewSubs),
    sync_reg_view_delta(SubscriberId, ToRemove, ToAdd).

sync_reg_view_delta(_SubscriberId, [], []) ->
    ok;
sync_reg_view_delta(SubscriberId, ToRemove, ToAdd) ->
    RegView = vmq_config:get_env(default_reg_view, vmq_reg_trie),
    try vmq_reg_view:update_subscriber_changes(RegView, SubscriberId, ToRemove, ToAdd) of
        ok -> ok;
        {error, not_ready} -> ok
    catch
        exit:{noproc, _} -> ok;
        exit:{normal, _} -> ok
    end.

%% The return value is used to inform the caller if a session was already
%% present for the subscriber id. For a remote persistent session, check that
%% all old owners answer before publishing the new owner. A refused CONNECT
%% must not trigger a queue migration when the old node recovers.
-spec maybe_remap_subscriber(
    subscriber_id(), boolean(), map(), boolean(), pid(), integer(), boolean()
) ->
    {boolean(), vmq_subscriber:subs(), [node()], map()} | {error, any()}.
maybe_remap_subscriber(
    SubscriberId,
    _StartClean = true,
    QueueOpts,
    _QueuePresent,
    _QPid,
    _Deadline,
    _AllowRegister
) ->
    %% no need to remap, we can delete this subscriber
    %% we overwrite any other value
    %% A clean start only drops the old session. Whether the new one outlives
    %% the connection is up to the queue: an MQTT 5 session with a Session
    %% Expiry Interval does, so it's stored like clean_session=false and its
    %% queue and subscriptions are restored after a node restart.
    Subs = reset_subscriber(SubscriberId, maps:get(cleanup_on_disconnect, QueueOpts, true)),
    {false, Subs, [], #{}};
maybe_remap_subscriber(
    SubscriberId,
    _StartClean = false,
    _QueueOpts,
    QueuePresent,
    QPid,
    Deadline,
    AllowRegister
) ->
    case vmq_subscriber_db:read(SubscriberId) of
        undefined ->
            %% Store empty Subscriber Data
            Subs = vmq_subscriber:new(false),
            vmq_subscriber_db:store(SubscriberId, Subs),
            sync_reg_view_update(SubscriberId, [], Subs),
            {false, Subs, [], #{}};
        Subs ->
            case vmq_subscriber:change_node_all(Subs, node(), false) of
                {NewSubs, ChangedNodes} when length(ChangedNodes) > 0 ->
                    case
                        preflight_old_queues(
                            SubscriberId,
                            ChangedNodes,
                            QueuePresent,
                            Deadline,
                            AllowRegister
                        )
                    of
                        {ok, OldQueues} ->
                            case
                                copy_inbound_qos2_waiting_acks(
                                    OldQueues, QPid, Deadline, AllowRegister
                                )
                            of
                                ok ->
                                    vmq_subscriber_db:store(SubscriberId, NewSubs),
                                    sync_reg_view_update(SubscriberId, Subs, NewSubs),
                                    {true, NewSubs, ChangedNodes, OldQueues};
                                {error, _} = Error ->
                                    Error
                            end;
                        {error, _} = Error ->
                            Error
                    end;
                _ ->
                    {true, Subs, [], #{}}
            end
    end.

reset_subscriber(SubscriberId, Clean) ->
    OldSubs = subscriptions_for_subscriber_id(SubscriberId),
    Subs = vmq_subscriber:new(Clean),
    vmq_subscriber_db:store(SubscriberId, Subs),
    sync_reg_view_update(SubscriberId, OldSubs, Subs),
    Subs.

copy_inbound_qos2_waiting_acks(OldQueues, QPid, Deadline, AllowRegister) ->
    Result =
        maps:fold(
            fun
                (_OldNode, _OldQueue, {error, _} = Error) ->
                    Error;
                (OldNode, OldQueue, {ok, Acc}) when is_pid(OldQueue) ->
                    case remaining_time(Deadline) of
                        timeout ->
                            copy_inbound_qos2_waiting_acks_error(
                                OldNode, timeout, AllowRegister, Acc
                            );
                        Timeout ->
                            case vmq_queue:copy_inbound_qos2_waiting_acks(OldQueue, Timeout) of
                                {ok, WAcks} ->
                                    {ok, maps:merge(Acc, WAcks)};
                                {error, noproc} ->
                                    {ok, Acc};
                                {error, Reason} ->
                                    copy_inbound_qos2_waiting_acks_error(
                                        OldNode, Reason, AllowRegister, Acc
                                    )
                            end
                    end;
                (_OldNode, _OldQueue, {ok, Acc}) ->
                    {ok, Acc}
            end,
            {ok, #{}},
            OldQueues
        ),
    add_inbound_qos2_waiting_acks(Result, QPid, Deadline).

add_inbound_qos2_waiting_acks({error, _} = Error, _QPid, _Deadline) ->
    Error;
add_inbound_qos2_waiting_acks({ok, WAcks}, _QPid, _Deadline) when map_size(WAcks) =:= 0 ->
    ok;
add_inbound_qos2_waiting_acks({ok, WAcks}, QPid, Deadline) ->
    case remaining_time(Deadline) of
        timeout -> {error, subscriber_migration_timeout};
        Timeout -> vmq_queue:add_inbound_qos2_waiting_acks(QPid, WAcks, Timeout)
    end.

copy_inbound_qos2_waiting_acks_error(_OldNode, _Reason, true, Acc) ->
    {ok, Acc};
copy_inbound_qos2_waiting_acks_error(OldNode, Reason, false, _Acc) ->
    {error, {old_node_unreachable, OldNode, Reason}}.

preflight_old_queues(_SubscriberId, _ChangedNodes, true, _Deadline, _AllowRegister) ->
    %% An existing local queue means no remote migration is expected.
    {ok, #{}};
preflight_old_queues(SubscriberId, ChangedNodes, false, Deadline, AllowRegister) ->
    lists:foldl(
        fun
            (_OldNode, {error, _} = Error) ->
                Error;
            (OldNode, {ok, Acc}) ->
                case preflight_old_queue(SubscriberId, OldNode, Deadline, AllowRegister) of
                    {ok, OldQueue} -> {ok, Acc#{OldNode => OldQueue}};
                    {error, _} = Error -> Error
                end
        end,
        {ok, #{}},
        ChangedNodes
    ).

preflight_old_queue(SubscriberId, OldNode, Deadline, AllowRegister) ->
    case lists:member(OldNode, nodes()) of
        false ->
            {ok, disconnected};
        true ->
            case remaining_time(Deadline) of
                timeout ->
                    unavailable_old_queue(OldNode, timeout, AllowRegister);
                Timeout ->
                    case rpc:call(OldNode, ?MODULE, get_queue_pid, [SubscriberId], Timeout) of
                        not_found ->
                            {ok, not_found};
                        OldPid when is_pid(OldPid) ->
                            preflight_old_queue_pid(
                                OldNode, OldPid, Deadline, AllowRegister
                            );
                        {badrpc, Reason} ->
                            unavailable_old_queue(OldNode, Reason, AllowRegister)
                    end
            end
    end.

preflight_old_queue_pid(OldNode, OldPid, Deadline, AllowRegister) ->
    case remaining_time(Deadline) of
        timeout ->
            unavailable_old_queue(OldNode, timeout, AllowRegister);
        Timeout ->
            case vmq_queue:info(OldPid, Timeout) of
                #{statename := _} ->
                    {ok, OldPid};
                {error, noproc} ->
                    {ok, not_found};
                {error, Reason} ->
                    unavailable_old_queue(OldNode, Reason, AllowRegister)
            end
    end.

unavailable_old_queue(OldNode, Reason, AllowRegister) ->
    case lists:member(OldNode, nodes()) of
        false ->
            {ok, disconnected};
        true when AllowRegister ->
            %% Availability mode explicitly accepts a temporary split-brain
            %% session. SWC chooses the surviving owner when the split heals.
            {ok, unavailable};
        true ->
            {error, {old_node_unreachable, OldNode, Reason}}
    end.

subscriber_still_local(SubscriberId) ->
    case vmq_subscriber_db:read(SubscriberId) of
        undefined -> false;
        Subs -> lists:usort(vmq_subscriber:get_nodes(Subs)) =:= [node()]
    end.

same_owners(Subs1, Subs2) ->
    lists:usort(vmq_subscriber:get_nodes(Subs1)) =:=
        lists:usort(vmq_subscriber:get_nodes(Subs2)).

remaining_time(Deadline) ->
    case Deadline - erlang:monotonic_time(millisecond) of
        Remaining when Remaining > 0 -> Remaining;
        _ -> timeout
    end.

-spec get_session_pids(subscriber_id()) ->
    {'error', 'not_found'} | {'ok', pid(), [pid()]}.
get_session_pids(SubscriberId) ->
    case get_queue_pid(SubscriberId) of
        not_found ->
            {error, not_found};
        QPid ->
            Pids = vmq_queue:get_sessions(QPid),
            {ok, QPid, Pids}
    end.

-spec get_queue_pid(subscriber_id()) -> pid() | not_found.
get_queue_pid(SubscriberId) ->
    vmq_queue_sup_sup:get_queue_pid(SubscriberId).

total_subscriptions() ->
    Total =
        vmq_subscriber_db:fold(
            fun({_, Subs}, Acc) ->
                vmq_subscriber:fold(
                    fun(_, AccAcc) ->
                        AccAcc + 1
                    end,
                    Acc,
                    Subs
                )
            end,
            0
        ),
    [{total, Total}].

stored(SubscriberId) ->
    case get_queue_pid(SubscriberId) of
        not_found ->
            0;
        QPid ->
            {_, _, Queued, _, _} = vmq_queue:status(QPid),
            Queued
    end.

status(SubscriberId) ->
    case get_queue_pid(SubscriberId) of
        not_found -> {error, not_found};
        QPid -> {ok, vmq_queue:status(QPid)}
    end.

%% retain, pre-versioning
%% {MPTopic, MsgOrDeleted}
%% future version:
%% {retain_msg, version, payload, properties, expiry_ts, ...}

-define(RETAIN_PRE_V, 0).

-spec retain_pre(binary() | tuple()) -> binary().
retain_pre(Msg) when is_binary(Msg) ->
    Msg;
retain_pre(FutureRetain) when
    is_tuple(FutureRetain),
    element(1, FutureRetain) =:= retain_msg,
    is_integer(element(2, FutureRetain)),
    element(2, FutureRetain) > ?RETAIN_PRE_V
->
    element(3, FutureRetain).

-spec if_ready(_, _) -> any().
if_ready(Fun, Args) ->
    RegView = vmq_config:get_env(default_reg_view, vmq_reg_trie),
    case persistent_term:get({subscribe_trie_ready, RegView}, 0) of
        1 ->
            apply(Fun, Args);
        0 ->
            {error, not_ready}
    end.
