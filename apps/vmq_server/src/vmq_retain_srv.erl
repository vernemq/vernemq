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

-module(vmq_retain_srv).

-include("vmq_server.hrl").

-dialyzer(no_undefined_callbacks).
-behaviour(gen_server2).

%% API functions
-export([
    start_link/0,
    reset/0,
    insert/3,
    delete/2,
    delete_if_expired/3,
    match_fold/4,
    stats/0,
    fold_expired/0
]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-record(state, {
    expiry_cleanup,
    expiry_cursor = '$end_of_table',
    persist_cursor = '$end_of_table',
    mountpoint_usage = #{}
}).

-define(RETAIN_DB, {vmq, retain}).
-define(RETAIN_CACHE, ?MODULE).
-define(RETAIN_UPDATE, vmq_retain_srv_updates).

%%%===================================================================
%%% API functions
%%%===================================================================

%%--------------------------------------------------------------------
%% @doc
%% Starts the server
%%
%% @spec start_link() -> {ok, Pid} | ignore | {error, Error}
%% @end
%%--------------------------------------------------------------------
start_link() ->
    case lists:member(?RETAIN_CACHE, ets:all()) of
        true ->
            ignore;
        false ->
            ets:new(?RETAIN_CACHE, [
                public,
                ordered_set,
                named_table,
                {read_concurrency, true},
                {write_concurrency, true}
            ]),
            ets:new(?RETAIN_UPDATE, [
                public,
                named_table,
                {write_concurrency, true}
            ])
    end,
    gen_server2:start_link({local, ?MODULE}, ?MODULE, [], []).

reset() ->
    gen_server2:call(?MODULE, reset, infinity).

delete(MP, RoutingKey) ->
    Key = {MP, RoutingKey},
    case quotas_enabled() of
        true ->
            gen_server2:call(?MODULE, {delete, Key}, infinity);
        false ->
            ets:delete(?RETAIN_CACHE, Key),
            mark_updated(Key),
            ok
    end.

delete_if_expired(MP, RoutingKey, ExpectedMessage) ->
    Key = {MP, RoutingKey},
    case quotas_enabled() of
        true ->
            gen_server2:call(
                ?MODULE, {delete_if_expired, Key, ExpectedMessage}, infinity
            );
        false ->
            delete_if_expired_concurrent(Key, ExpectedMessage)
    end.

insert(MP, RoutingKey, Message) ->
    Key = {MP, RoutingKey},
    case quotas_enabled() of
        true ->
            gen_server2:call(?MODULE, {insert, Key, Message}, infinity);
        false ->
            ets:insert(?RETAIN_CACHE, {Key, Message}),
            mark_updated(Key),
            ok
    end.

match_fold(FoldFun, Acc, MP, Topic) ->
    case has_wildcard(Topic) of
        true ->
            %% the performance is worse the earlier a wildcard occurs
            %% in the subscription topic. Worst case is a # pr + as
            %% the first topic element which will cause the entire
            %% table to be scanned.
            MatchTopic = topic2ms(Topic),
            MS = [{{{MP, MatchTopic}, '_'}, [], ['$_']}],
            lists:foldl(
                fun
                    ({{_M, T}, Payload}, AccAcc) ->
                        case vmq_topic:match(T, Topic) of
                            true ->
                                FoldFun({{MP, T}, Payload}, AccAcc);
                            false ->
                                AccAcc
                        end;
                    (_, AccAcc) ->
                        AccAcc
                end,
                Acc,
                ets:select(?RETAIN_CACHE, MS)
            );
        false ->
            case ets:lookup(?RETAIN_CACHE, {MP, Topic}) of
                [] -> Acc;
                [{_, Payload}] -> FoldFun({{MP, Topic}, Payload}, Acc)
            end
    end.

-dialyzer({no_improper_lists, topic2ms/1}).
topic2ms([]) -> [];
topic2ms([<<"#">>]) -> '_';
topic2ms([E, <<"#">>]) -> [e2ms(E) | '_'];
topic2ms([E | Rest]) -> [e2ms(E) | topic2ms(Rest)].

e2ms(<<"+">>) -> '_';
e2ms(E) -> E.

stats() ->
    case ets:info(?RETAIN_CACHE, size) of
        undefined ->
            {0, 0};
        V ->
            MC = ets:info(?RETAIN_CACHE, memory),
            case ets:info(?RETAIN_UPDATE, memory) of
                undefined ->
                    {V, MC * erlang:system_info(wordsize)};
                MU ->
                    {V, (MC + MU) * erlang:system_info(wordsize)}
            end
    end.

fold_expired() ->
    fold_expired(ets:first(?RETAIN_CACHE), 0, 0).

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Initializes the server
%%
%% @spec init(Args) -> {ok, State} |
%%                     {ok, State, Timeout} |
%%                     ignore |
%%                     {stop, Reason}
%% @end
%%--------------------------------------------------------------------
init([]) ->
    ExpCleanup = vmq_config:get_env(expire_retain_cache, 0) * 1000,
    vmq_metadata:subscribe(?RETAIN_DB),
    vmq_metadata:fold(
        ?RETAIN_DB,
        fun
            ({MPTopic, '$deleted'}, _) ->
                ets:delete(?RETAIN_CACHE, MPTopic);
            ({MPTopic, Msg}, _) ->
                ets:insert(?RETAIN_CACHE, [{MPTopic, Msg}])
        end,
        ok
    ),
    erlang:send_after(
        vmq_config:get_env(retain_persist_interval, 1000),
        self(),
        persist
    ),
    case ExpCleanup of
        C when is_integer(C), C > 0 ->
            erlang:send_after(ExpCleanup, self(), remove_expired);
        _ ->
            ignore
    end,
    {ok, #state{
        expiry_cleanup = ExpCleanup,
        mountpoint_usage = rebuild_mountpoint_usage()
    }}.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Handling call messages
%%
%% @spec handle_call(Request, From, State) ->
%%                                   {reply, Reply, State} |
%%                                   {reply, Reply, State, Timeout} |
%%                                   {noreply, State} |
%%                                   {noreply, State, Timeout} |
%%                                   {stop, Reason, Reply, State} |
%%                                   {stop, Reason, State}
%% @end
%%--------------------------------------------------------------------
handle_call({insert, {MP, _} = Key, Message}, _From, State) ->
    OldMessage = lookup_message(Key),
    OldSize =
        case OldMessage of
            undefined -> 0;
            _ -> retained_size(Key, OldMessage)
        end,
    NewSize = retained_size(Key, Message),
    CountDelta =
        case OldMessage of
            undefined -> 1;
            _ -> 0
        end,
    ByteDelta = NewSize - OldSize,
    {Count, Bytes} = mountpoint_usage(MP, State),
    NewCount = Count + CountDelta,
    NewBytes = Bytes + ByteDelta,
    case within_mountpoint_quota(NewCount, NewBytes) of
        true ->
            ets:insert(?RETAIN_CACHE, {Key, Message}),
            mark_updated(Key),
            {reply, ok, set_mountpoint_usage(MP, NewCount, NewBytes, State)};
        false ->
            {reply, {error, quota_exceeded}, State}
    end;
handle_call(reset, _From, State) ->
    ets:delete_all_objects(?RETAIN_CACHE),
    ets:delete_all_objects(?RETAIN_UPDATE),
    {reply, ok, State#state{
        expiry_cursor = '$end_of_table',
        persist_cursor = '$end_of_table',
        mountpoint_usage = #{}
    }};
handle_call({delete, Key}, _From, State) ->
    {reply, ok, delete_local(Key, State)};
handle_call({delete_if_expired, Key, ExpectedMessage}, _From, State) ->
    case lookup_message(Key) of
        ExpectedMessage ->
            case is_expired(ExpectedMessage) of
                true -> {reply, true, delete_local(Key, State)};
                false -> {reply, false, State}
            end;
        _ ->
            {reply, false, State}
    end;
handle_call(_Req, _From, State) ->
    {reply, {error, not_implemented}, State}.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Handling cast messages
%%
%% @spec handle_cast(Msg, State) -> {noreply, State} |
%%                                  {noreply, State, Timeout} |
%%                                  {stop, Reason, State}
%% @end
%%--------------------------------------------------------------------
handle_cast(_Msg, State) ->
    {noreply, State}.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Handling all non call/cast messages
%%
%% @spec handle_info(Info, State) -> {noreply, State} |
%%                                   {noreply, State, Timeout} |
%%                                   {stop, Reason, State}
%% @end
%%--------------------------------------------------------------------
handle_info({deleted, ?RETAIN_DB, Key, _Val}, State) ->
    {noreply, delete_cached(Key, State)};
handle_info({updated, ?RETAIN_DB, Key, _OldVal, NewVal}, State) ->
    {noreply, replace_cached(Key, NewVal, State)};
handle_info(persist, #state{persist_cursor = Cursor0} = State) ->
    Cursor =
        case Cursor0 of
            '$end_of_table' -> ets:first(?RETAIN_UPDATE);
            _ -> Cursor0
        end,
    Next = persist_batch(Cursor, persist_batch_size()),
    ets:match_delete(?RETAIN_UPDATE, {'_', 0}),
    case Next of
        '$end_of_table' ->
            erlang:send_after(
                vmq_config:get_env(retain_persist_interval, 1000),
                self(),
                persist
            );
        _ ->
            erlang:send_after(0, self(), persist)
    end,
    {noreply, State#state{persist_cursor = Next}};
handle_info(remove_expired, #state{expiry_cleanup = ExpCleanup, expiry_cursor = Cursor0} = State) ->
    Cursor =
        case Cursor0 of
            '$end_of_table' -> ets:first(?RETAIN_CACHE);
            _ -> Cursor0
        end,
    {Next, State1} = expire_batch(Cursor, expiry_batch_size(), State),
    case Next of
        '$end_of_table' ->
            erlang:send_after(ExpCleanup, self(), remove_expired);
        _ ->
            erlang:send_after(0, self(), remove_expired)
    end,
    {noreply, State1#state{expiry_cursor = Next}};
handle_info(_, State) ->
    {noreply, State}.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% This function is called by a gen_server when it is about to
%% terminate. It should be the opposite of Module:init/1 and do any
%% necessary cleaning up. When it returns, the gen_server terminates
%% with Reason. The return value is ignored.
%%
%% @spec terminate(Reason, State) -> void()
%% @end
%%--------------------------------------------------------------------
terminate(_Reason, _State) ->
    ok.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Convert process state when code is changed
%%
%% @spec code_change(OldVsn, State, Extra) -> {ok, NewState}
%% @end
%%--------------------------------------------------------------------
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===================================================================
%%% Internal functions
%%%===================================================================
persist({Key, Counter}, _) ->
    case ets:lookup(?RETAIN_CACHE, Key) of
        [] ->
            %% cache line was deleted
            vmq_metadata:delete(?RETAIN_DB, Key);
        [{_, Message}] ->
            vmq_metadata:put(?RETAIN_DB, Key, Message)
    end,
    %% If a concurrent insert happened during the fold then the
    %% current counter value will be bigger than Counter, So
    %% decrementing by Counter means the resulting value will be
    %% greater than zero and the key/value will be persisted in the
    %% next persistence loop. In other words it is recorded that we
    %% have persisted Counter updates, but not more than that.
    ets:update_counter(?RETAIN_UPDATE, Key, -Counter).

persist_batch('$end_of_table', _Remaining) ->
    '$end_of_table';
persist_batch(Key, 0) ->
    Key;
persist_batch(Key, Remaining) ->
    Next = ets:next(?RETAIN_UPDATE, Key),
    case ets:lookup(?RETAIN_UPDATE, Key) of
        [Entry] -> persist(Entry, ignore);
        [] -> ok
    end,
    persist_batch(Next, Remaining - 1).

fold_expired('$end_of_table', Count, _BatchCount) ->
    Count;
fold_expired(Key, Count, BatchCount) ->
    Next = ets:next(?RETAIN_CACHE, Key),
    Count1 =
        case expired_message(Key) of
            undefined ->
                Count;
            ExpectedMessage ->
                case
                    gen_server2:call(
                        ?MODULE, {delete_if_expired, Key, ExpectedMessage}, infinity
                    )
                of
                    true -> Count + 1;
                    false -> Count
                end
        end,
    BatchCount1 = BatchCount + 1,
    case BatchCount1 >= expiry_batch_size() of
        true ->
            erlang:yield(),
            fold_expired(Next, Count1, 0);
        false ->
            fold_expired(Next, Count1, BatchCount1)
    end.

expire_batch('$end_of_table', _Remaining, State) ->
    {'$end_of_table', State};
expire_batch(Key, 0, State) ->
    {Key, State};
expire_batch(Key, Remaining, State) ->
    Next = ets:next(?RETAIN_CACHE, Key),
    State1 =
        case expired_message(Key) of
            undefined -> State;
            ExpectedMessage -> delete_if_expired_local(Key, ExpectedMessage, State)
        end,
    expire_batch(Next, Remaining - 1, State1).

expired_message(Key) ->
    case lookup_message(Key) of
        #retain_msg{properties = #{p_message_expiry_interval := _}} = Message ->
            case is_expired(Message) of
                true -> Message;
                false -> undefined
            end;
        {retain_msg, _, #{p_message_expiry_interval := _}, {_, _}} = Message ->
            case is_expired(Message) of
                true -> Message;
                false -> undefined
            end;
        _ ->
            undefined
    end.

delete_if_expired_local(Key, ExpectedMessage, State) ->
    case lookup_message(Key) of
        ExpectedMessage ->
            case is_expired(ExpectedMessage) of
                true -> delete_local(Key, State);
                false -> State
            end;
        _ ->
            State
    end.

is_expired(#retain_msg{properties = #{p_message_expiry_interval := _}, expiry_ts = {TS, _}}) ->
    vmq_time:is_past(TS) =:= true;
is_expired({retain_msg, _, #{p_message_expiry_interval := _}, {TS, _}}) ->
    vmq_time:is_past(TS) =:= true;
is_expired(_) ->
    false.

delete_if_expired_concurrent(Key, ExpectedMessage) ->
    case is_expired(ExpectedMessage) of
        true ->
            MatchSpec = [
                {
                    {'$1', '$2'},
                    [
                        {'=:=', '$1', {const, Key}},
                        {'=:=', '$2', {const, ExpectedMessage}}
                    ],
                    [true]
                }
            ],
            case ets:select_delete(?RETAIN_CACHE, MatchSpec) of
                1 ->
                    mark_updated(Key),
                    true;
                0 ->
                    false
            end;
        false ->
            false
    end.

delete_local(Key, State) ->
    State1 = delete_cached(Key, State),
    mark_updated(Key),
    State1.

delete_cached({MP, _} = Key, State) ->
    case lookup_message(Key) of
        undefined ->
            State;
        Message ->
            {Count, Bytes} = mountpoint_usage(MP, State),
            ets:delete(?RETAIN_CACHE, Key),
            set_mountpoint_usage(MP, Count - 1, Bytes - retained_size(Key, Message), State)
    end.

replace_cached({MP, _} = Key, NewMessage, State) ->
    OldMessage = lookup_message(Key),
    {Count, Bytes} = mountpoint_usage(MP, State),
    {CountDelta, OldSize} =
        case OldMessage of
            undefined -> {1, 0};
            _ -> {0, retained_size(Key, OldMessage)}
        end,
    NewSize = retained_size(Key, NewMessage),
    ets:insert(?RETAIN_CACHE, {Key, NewMessage}),
    set_mountpoint_usage(MP, Count + CountDelta, Bytes + NewSize - OldSize, State).

lookup_message(Key) ->
    case ets:lookup(?RETAIN_CACHE, Key) of
        [{_, Message}] -> Message;
        [] -> undefined
    end.

mark_updated(Key) ->
    ets:update_counter(?RETAIN_UPDATE, Key, 1, {Key, 0}).

retained_size({_MP, RoutingKey}, Message) ->
    erlang:external_size({RoutingKey, Message}).

mountpoint_usage(MP, #state{mountpoint_usage = Usage}) ->
    maps:get(MP, Usage, {0, 0}).

set_mountpoint_usage(MP, 0, 0, #state{mountpoint_usage = Usage} = State) ->
    State#state{mountpoint_usage = maps:remove(MP, Usage)};
set_mountpoint_usage(MP, Count, Bytes, #state{mountpoint_usage = Usage} = State) ->
    State#state{mountpoint_usage = Usage#{MP => {Count, Bytes}}}.

rebuild_mountpoint_usage() ->
    ets:foldl(
        fun({{MP, _} = Key, Message}, Usage) ->
            {Count, Bytes} = maps:get(MP, Usage, {0, 0}),
            Usage#{MP => {Count + 1, Bytes + retained_size(Key, Message)}}
        end,
        #{},
        ?RETAIN_CACHE
    ).

within_mountpoint_quota(Count, Bytes) ->
    within_limit(Count, vmq_config:get_env(max_retained_messages_per_mountpoint, 0)) andalso
        within_limit(Bytes, vmq_config:get_env(max_retained_bytes_per_mountpoint, 0)).

within_limit(_Value, 0) -> true;
within_limit(Value, Limit) when is_integer(Limit), Limit > 0 -> Value =< Limit;
within_limit(_Value, _InvalidLimit) -> true.

quotas_enabled() ->
    quota_enabled(vmq_config:get_env(max_retained_messages_per_mountpoint, 0)) orelse
        quota_enabled(vmq_config:get_env(max_retained_bytes_per_mountpoint, 0)).

quota_enabled(Limit) ->
    is_integer(Limit) andalso Limit > 0.

expiry_batch_size() ->
    case vmq_config:get_env(retain_expiry_batch_size, 1000) of
        Size when is_integer(Size), Size > 0 -> Size;
        _ -> 1000
    end.

persist_batch_size() ->
    case vmq_config:get_env(retain_persist_batch_size, 100) of
        Size when is_integer(Size), Size > 0 -> Size;
        _ -> 100
    end.

has_wildcard([<<"+">> | _]) -> true;
has_wildcard([<<"#">>]) -> true;
has_wildcard([_ | Rest]) -> has_wildcard(Rest);
has_wildcard([]) -> false.
