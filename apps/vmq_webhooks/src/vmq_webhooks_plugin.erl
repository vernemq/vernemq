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
-module(vmq_webhooks_plugin).

-include_lib("kernel/include/logger.hrl").
-include_lib("vernemq_dev/include/vernemq_dev.hrl").
-include_lib("hackney/include/hackney_lib.hrl").

-behaviour(gen_server).
-behaviour(auth_on_register_hook).
-behaviour(auth_on_publish_hook).
-behaviour(auth_on_subscribe_hook).
-behaviour(on_register_hook).
-behaviour(on_publish_hook).
-behaviour(on_subscribe_hook).
-behaviour(on_unsubscribe_hook).
-behaviour(on_deliver_hook).
-behaviour(on_offline_message_hook).
-behaviour(on_client_wakeup_hook).
-behaviour(on_client_offline_hook).
-behaviour(on_client_gone_hook).
-behaviour(on_session_expired_hook).

-behaviour(auth_on_register_m5_hook).
-behaviour(auth_on_publish_m5_hook).
-behaviour(auth_on_subscribe_m5_hook).
-behaviour(on_register_m5_hook).
-behaviour(on_publish_m5_hook).
-behaviour(on_subscribe_m5_hook).
-behaviour(on_unsubscribe_m5_hook).
-behaviour(on_deliver_m5_hook).
-behaviour(on_auth_m5_hook).
-behaviour(on_reauth_m5_hook).

-dialyzer({nowarn_function, ssl_options/1}).

-export([
    auth_on_register/5,
    auth_on_register/6,
    auth_on_publish/6,
    auth_on_subscribe/3,
    on_register/3,
    on_publish/6,
    on_subscribe/3,
    on_unsubscribe/3,
    on_deliver/7,
    on_offline_message/5,
    on_client_wakeup/1,
    on_client_offline/1,
    on_client_gone/1,
    on_session_expired/1,

    auth_on_register_m5/6,
    auth_on_register_m5/7,
    auth_on_publish_m5/7,
    auth_on_subscribe_m5/4,
    on_register_m5/4,
    on_publish_m5/7,
    on_subscribe_m5/4,
    on_unsubscribe_m5/4,
    on_deliver_m5/7,
    on_auth_m5/1,
    on_reauth_m5/1
]).

%% API
-export([
    start_link/0,
    register_endpoint/3,
    deregister_endpoint/2,
    all_hooks/0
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

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

-define(SERVER, ?MODULE).

-record(state, {}).
-define(TBL, vmq_webhooks_table).

%%%===================================================================
%%% API
%%%===================================================================

%%--------------------------------------------------------------------
%% @doc
%% Starts the server
%%
%% @spec start_link() -> {ok, Pid} | ignore | {error, Error}
%% @end
%%--------------------------------------------------------------------
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

-spec register_endpoint(binary(), hook_name(), _) -> any().
register_endpoint(Endpoint, HookName, Opts) when is_binary(Endpoint), is_atom(HookName) ->
    gen_server:call(?MODULE, {register_endpoint, Endpoint, HookName, Opts}).

-spec deregister_endpoint(binary(), hook_name()) -> any().
deregister_endpoint(Endpoint, HookName) when is_binary(Endpoint), is_atom(HookName) ->
    gen_server:call(?MODULE, {deregister_endpoint, Endpoint, HookName}).

-spec all_hooks() -> any().
all_hooks() ->
    ets:foldl(
        fun({HookName, Endpoints}, Acc) ->
            [{HookName, Endpoints} | Acc]
        end,
        [],
        ?TBL
    ).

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
    process_flag(trap_exit, true),
    ets:new(?TBL, [public, ordered_set, named_table, {read_concurrency, true}]),
    ok = vmq_webhooks_cache:new(),
    vmq_webhooks_metrics:init(),
    {ok, #state{}}.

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

handle_call({register_endpoint, Endpoint, Hook, Opts}, _From, State) ->
    Reply =
        case ets:lookup(?TBL, Hook) of
            [] ->
                enable_hook(Hook),
                ets:insert(?TBL, {Hook, [{Endpoint, Opts}]}),
                ok;
            [{_, Endpoints}] ->
                case lists:keymember(Endpoint, 1, Endpoints) of
                    false ->
                        %% Hooks/endpoints are invoked in list order
                        %% and oldest should be invoked first.
                        NewEndpoints = Endpoints ++ [{Endpoint, Opts}],
                        ets:insert(?TBL, {Hook, NewEndpoints}),
                        ok;
                    true ->
                        {error, already_registered}
                end
        end,
    maybe_start_pool(Endpoint),
    {reply, Reply, State};
handle_call({deregister_endpoint, Endpoint, Hook}, _From, State) ->
    Reply =
        case ets:lookup(?TBL, Hook) of
            [] ->
                {error, not_found};
            [{_, [{Endpoint, _}]}] ->
                disable_hook(Hook),
                ets:delete(?TBL, Hook),
                ok;
            [{_, Endpoints}] ->
                case lists:keymember(Endpoint, 1, Endpoints) of
                    false ->
                        {error, not_found};
                    true ->
                        ets:insert(?TBL, {Hook, lists:keydelete(Endpoint, 1, Endpoints)}),
                        ok
                end
        end,
    maybe_stop_pool(Endpoint),
    {reply, Reply, State}.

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
handle_info(_Info, State) ->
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
    {_Hooks, Vals} = lists:unzip(all_hooks()),
    {Endpoints, _Opts} = lists:unzip(lists:flatten(Vals)),
    [hackney_pool:stop_pool(E) || {E, _} <- lists:usort(Endpoints)],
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
%%% Hook functions
%%%===================================================================
%% called as an all_till_ok hook
-spec nullify(_) -> any().
nullify(undefined) ->
    null;
nullify(Val) ->
    Val.

connection_args(Opts) ->
    Opts1 = Opts#{
        listener_addr => listener_addr(maps:get(listener_addr, Opts, undefined)),
        listener_port => nullify(maps:get(listener_port, Opts, undefined)),
        listener_type => listener_type(maps:get(listener_type, Opts, undefined))
    },
    Opts2 =
        case maps:is_key(tls_sni, Opts1) of
            true -> Opts1#{tls_sni := nullify(maps:get(tls_sni, Opts1))};
            false -> Opts1
        end,
    maps:to_list(Opts2).

listener_addr(undefined) ->
    null;
listener_addr({local, _}) ->
    <<"local">>;
listener_addr(Addr) when is_tuple(Addr) ->
    case inet:ntoa(Addr) of
        {error, einval} -> null;
        AddrStr -> list_to_binary(AddrStr)
    end.

listener_type(undefined) ->
    null;
listener_type(Type) ->
    atom_to_binary(Type, utf8).

-spec auth_on_register(peer(), subscriber_id(), username(), password(), boolean()) ->
    'next' | 'ok' | {'error', _} | {'ok', [auth_on_register_hook:reg_modifiers()]}.
auth_on_register(Peer, SubscriberId, UserName, Password, CleanSession) ->
    {PPeer, Port} = peer(Peer),
    {MP, ClientId} = subscriber_id(SubscriberId),
    PasswordPlain =
        case Password of
            {encrypted, _} -> credentials_obfuscation:decrypt(Password);
            A -> A
        end,
    all_till_ok(auth_on_register, [
        {addr, PPeer},
        {port, Port},
        {mountpoint, MP},
        {client_id, ClientId},
        {username, nullify(UserName)},
        {password, nullify(PasswordPlain)},
        {clean_session, CleanSession}
    ]).

-spec auth_on_register(peer(), subscriber_id(), username(), password(), boolean(), map()) ->
    'next' | 'ok' | {'error', _} | {'ok', [auth_on_register_hook:reg_modifiers()]}.
auth_on_register(Peer, SubscriberId, UserName, Password, CleanSession, Opts) ->
    {PPeer, Port} = peer(Peer),
    {MP, ClientId} = subscriber_id(SubscriberId),
    PasswordPlain =
        case Password of
            {encrypted, _} -> credentials_obfuscation:decrypt(Password);
            A -> A
        end,
    all_till_ok(auth_on_register, [
        {addr, PPeer},
        {port, Port},
        {mountpoint, MP},
        {client_id, ClientId},
        {username, nullify(UserName)},
        {password, nullify(PasswordPlain)},
        {clean_session, CleanSession}
        | connection_args(Opts)
    ]).

-spec auth_on_register_m5(peer(), subscriber_id(), username(), password(), boolean(), properties()) ->
    'next'
    | 'ok'
    | {'error', #{reason_code => auth_on_register_m5_hook:err_reason_code_name()} | atom()}
    | {'ok', auth_on_register_m5_hook:reg_modifiers()}.
auth_on_register_m5(Peer, SubscriberId, UserName, Password, CleanStart, Props) ->
    {PPeer, Port} = peer(Peer),
    {MP, ClientId} = subscriber_id(SubscriberId),
    PasswordPlain =
        case Password of
            {encrypted, _} -> credentials_obfuscation:decrypt(Password);
            A -> A
        end,
    all_till_ok(auth_on_register_m5, [
        {addr, PPeer},
        {port, Port},
        {mountpoint, MP},
        {client_id, ClientId},
        {username, nullify(UserName)},
        {password, nullify(PasswordPlain)},
        {clean_start, CleanStart},
        {properties, Props}
    ]).

-spec auth_on_register_m5(
    peer(), subscriber_id(), username(), password(), boolean(), properties(), map()
) ->
    'next'
    | 'ok'
    | {'error', #{reason_code => auth_on_register_m5_hook:err_reason_code_name()} | atom()}
    | {'ok', auth_on_register_m5_hook:reg_modifiers()}.
auth_on_register_m5(Peer, SubscriberId, UserName, Password, CleanStart, Props, Opts) ->
    {PPeer, Port} = peer(Peer),
    {MP, ClientId} = subscriber_id(SubscriberId),
    PasswordPlain =
        case Password of
            {encrypted, _} -> credentials_obfuscation:decrypt(Password);
            A -> A
        end,
    all_till_ok(auth_on_register_m5, [
        {addr, PPeer},
        {port, Port},
        {mountpoint, MP},
        {client_id, ClientId},
        {username, nullify(UserName)},
        {password, nullify(PasswordPlain)},
        {clean_start, CleanStart},
        {properties, Props}
        | connection_args(Opts)
    ]).

-spec auth_on_publish(username(), subscriber_id(), qos(), topic(), payload(), flag()) ->
    'next' | 'ok' | {'error', any()} | {'ok', payload() | [auth_on_publish_hook:msg_modifier()]}.
auth_on_publish(UserName, SubscriberId, QoS, Topic, Payload, IsRetain) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all_till_ok(auth_on_publish, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {qos, QoS},
        {topic, unword(Topic)},
        {payload, Payload},
        {retain, IsRetain}
    ]).

-spec auth_on_publish_m5(
    username(), subscriber_id(), qos(), topic(), payload(), flag(), properties()
) ->
    'next'
    | 'ok'
    | {'error', auth_on_publish_m5_hook:error_values()}
    | {'ok', payload() | auth_on_publish_m5_hook:msg_modifier()}.
auth_on_publish_m5(UserName, SubscriberId, QoS, Topic, Payload, IsRetain, Props) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all_till_ok(auth_on_publish_m5, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {qos, QoS},
        {topic, unword(Topic)},
        {payload, Payload},
        {retain, IsRetain},
        {properties, Props}
    ]).

-spec auth_on_subscribe(username(), subscriber_id(), [topic()]) ->
    'next' | 'ok' | {'error', any()} | {'ok', auth_on_subscribe_hook:sub_modifiers()}.
auth_on_subscribe(UserName, SubscriberId, Topics) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all_till_ok(auth_on_subscribe, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {topics, [
            [unword(T), QoS]
         || {T, QoS} <- Topics
        ]}
    ]).

-spec auth_on_subscribe_m5(username(), subscriber_id(), [topic()], properties()) ->
    'next' | 'ok' | {'error', any()} | {'ok', auth_on_subscribe_m5_hook:sub_modifiers()}.
auth_on_subscribe_m5(UserName, SubscriberId, Topics, Props) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all_till_ok(auth_on_subscribe_m5, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {topics, [
            [unword(T), QoS]
         || {T, QoS} <- Topics
        ]},
        {properties, Props}
    ]).

-spec on_register(peer(), subscriber_id(), username()) -> 'next'.
on_register(Peer, SubscriberId, UserName) ->
    {PPeer, Port} = peer(Peer),
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_register, [
        {addr, PPeer},
        {port, Port},
        {mountpoint, MP},
        {client_id, ClientId},
        {username, nullify(UserName)}
    ]).

-spec on_register_m5(peer(), subscriber_id(), username(), properties()) -> 'next'.
on_register_m5(Peer, SubscriberId, UserName, Props) ->
    {PPeer, Port} = peer(Peer),
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_register_m5, [
        {addr, PPeer},
        {port, Port},
        {mountpoint, MP},
        {client_id, ClientId},
        {username, nullify(UserName)},
        {properties, Props}
    ]).

-spec on_publish(username(), subscriber_id(), qos(), topic(), payload(), flag()) -> 'next'.
on_publish(UserName, SubscriberId, QoS, Topic, Payload, IsRetain) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_publish, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {qos, QoS},
        {topic, unword(Topic)},
        {payload, Payload},
        {retain, IsRetain}
    ]).

-spec on_publish_m5(username(), subscriber_id(), qos(), topic(), payload(), flag(), properties()) ->
    'next'.
on_publish_m5(UserName, SubscriberId, QoS, Topic, Payload, IsRetain, Props) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_publish_m5, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {qos, QoS},
        {topic, unword(Topic)},
        {payload, Payload},
        {retain, IsRetain},
        {properties, Props}
    ]).

-spec on_subscribe(username(), subscriber_id(), [topic()]) -> 'next'.
on_subscribe(UserName, SubscriberId, Topics) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_subscribe, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {topics, [
            [unword(T), from_internal_qos(QoS)]
         || {T, QoS} <- Topics
        ]}
    ]).

-spec on_subscribe_m5(username(), subscriber_id(), [topic()], properties()) ->
    'next'.
on_subscribe_m5(UserName, SubscriberId, Topics, Props) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_subscribe_m5, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {topics, [
            [unword(T), from_internal_qos(QoS)]
         || {T, QoS} <- Topics
        ]},
        {properties, Props}
    ]).

-spec on_unsubscribe(username(), subscriber_id(), [topic()]) ->
    'next' | 'ok' | {'ok', on_unsubscribe_hook:unsub_modifiers()}.
on_unsubscribe(UserName, SubscriberId, Topics) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all_till_ok(on_unsubscribe, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {topics, [
            unword(T)
         || T <- Topics
        ]}
    ]).

-spec on_unsubscribe_m5(username(), subscriber_id(), [topic()], properties()) ->
    'next' | 'ok' | {'ok', on_unsubscribe_m5_hook:unsub_modifiers()}.
on_unsubscribe_m5(UserName, SubscriberId, Topics, Props) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all_till_ok(on_unsubscribe_m5, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {topics, [
            unword(T)
         || T <- Topics
        ]},
        {properties, Props}
    ]).

-spec on_deliver(username(), subscriber_id(), qos(), topic(), payload(), flag(), properties()) ->
    'next' | 'ok' | {'ok', payload() | [on_deliver_hook:msg_modifier()]}.
on_deliver(UserName, SubscriberId, QoS, Topic, Payload, IsRetain, Props) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all_till_ok(on_deliver, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {qos, QoS},
        {topic, unword(Topic)},
        {payload, Payload},
        {retain, IsRetain},
        {properties, Props}
    ]).

-spec on_deliver_m5(username(), subscriber_id(), qos(), topic(), payload(), flag(), properties()) ->
    'next' | 'ok' | {'ok', on_deliver_m5_hook:msg_modifier()}.
on_deliver_m5(UserName, SubscriberId, QoS, Topic, Payload, IsRetain, Props) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all_till_ok(on_deliver_m5, [
        {username, nullify(UserName)},
        {mountpoint, MP},
        {client_id, ClientId},
        {qos, QoS},
        {topic, unword(Topic)},
        {payload, Payload},
        {retain, IsRetain},
        {properties, Props}
    ]).

-spec on_auth_m5(map()) -> 'next' | {'error', any()} | {'ok', map()}.
on_auth_m5(Context) ->
    enhanced_auth_all_till_ok(on_auth_m5, Context).

-spec on_reauth_m5(map()) -> 'next' | {'error', any()} | {'ok', map()}.
on_reauth_m5(Context) ->
    enhanced_auth_all_till_ok(on_reauth_m5, Context).

webhook_auth_context(
    #{exchange := Exchange0, client := Client0, connection := Connection0} = Context
) ->
    {Mountpoint, ClientId} = subscriber_id(maps:get(subscriber_id, Client0)),
    Client = (maps:remove(subscriber_id, Client0))#{
        mountpoint => Mountpoint,
        client_id => ClientId,
        username => nullify(maps:get(username, Client0))
    },
    {PeerAddr, PeerPort} = peer(maps:get(peer, Connection0)),
    Connection = (maps:remove(peer, Connection0))#{
        peer_addr => PeerAddr,
        peer_port => PeerPort,
        listener_addr => listener_addr(maps:get(listener_addr, Connection0, undefined)),
        listener_port => nullify(maps:get(listener_port, Connection0, undefined)),
        listener_type => listener_type(maps:get(listener_type, Connection0, undefined))
    },
    Context#{
        exchange => Exchange0#{id => base64:encode(maps:get(id, Exchange0))},
        client => Client,
        connection => Connection
    }.

-spec on_offline_message(subscriber_id(), qos(), topic(), payload(), flag()) -> 'next'.
on_offline_message(SubscriberId, QoS, Topic, Payload, IsRetain) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_offline_message, [
        {mountpoint, MP},
        {client_id, ClientId},
        {qos, QoS},
        {topic, unword(Topic)},
        {payload, Payload},
        {retain, IsRetain}
    ]).

-spec on_client_wakeup(subscriber_id()) -> 'next'.
on_client_wakeup(SubscriberId) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_client_wakeup, [
        {mountpoint, MP},
        {client_id, ClientId}
    ]).

-spec on_client_offline(subscriber_id()) -> 'next'.
on_client_offline(SubscriberId) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_client_offline, [
        {mountpoint, MP},
        {client_id, ClientId}
    ]).

-spec on_client_gone(subscriber_id()) -> 'next'.
on_client_gone(SubscriberId) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_client_gone, [
        {mountpoint, MP},
        {client_id, ClientId}
    ]).

-spec on_session_expired(subscriber_id()) -> 'next'.
on_session_expired(SubscriberId) ->
    {MP, ClientId} = subscriber_id(SubscriberId),
    all(on_session_expired, [
        {mountpoint, MP},
        {client_id, ClientId}
    ]).

%%%===================================================================
%%% Internal functions
%%%===================================================================

-spec maybe_start_pool(_) -> 'ok'.
maybe_start_pool(Endpoint) ->
    {ok, PoolTimeout} = application:get_env(vmq_webhooks, pool_timeout),
    Opts = [{timeout, PoolTimeout}, {max_connections, pool_max_connections()}],
    ok = hackney_pool:start_pool(Endpoint, Opts).

%% Hackney 2+ caps concurrent requests per host:port with the max_per_host
%% request option (default 50); the pool's max_connections only sizes the
%% idle pool. Setting both from pool_max_connections keeps it the
%% concurrency cap it was with Hackney 1.x.
-spec pool_max_connections() -> pos_integer().
pool_max_connections() ->
    {ok, PoolMaxConn} = application:get_env(vmq_webhooks, pool_max_connections),
    PoolMaxConn.

-spec maybe_stop_pool(_) -> 'ok' | {'error', 'not_found' | 'simple_one_for_one'}.
maybe_stop_pool(Endpoint) ->
    InUse = lists:filter(
        fun({_, Endpoints}) ->
            lists:keymember(Endpoint, 1, Endpoints)
        end,
        all_hooks()
    ),
    case InUse of
        [] -> hackney_pool:stop_pool(Endpoint);
        _ -> ok
    end.

-spec enable_hook(hook_name()) -> 'ok' | {'error', 'no_matching_callback_found'}.
enable_hook(HookName) ->
    check_exported_callback(HookName, ?MODULE:module_info(exports)).

-spec disable_hook(hook_name()) -> 'ok' | {'error', 'no_matching_callback_found'}.
disable_hook(HookName) ->
    uncheck_exported_callback(HookName, ?MODULE:module_info(exports)).

-spec check_exported_callback(hook_name(), maybe_improper_list()) ->
    'ok' | {'error', 'no_matching_callback_found'}.
check_exported_callback(HookName, [{HookName, _Arity} | _]) ->
    ok;
check_exported_callback(HookName, [_ | Exports]) ->
    check_exported_callback(HookName, Exports);
check_exported_callback(_, []) ->
    {error, no_matching_callback_found}.

-spec uncheck_exported_callback(hook_name(), maybe_improper_list()) ->
    'ok' | {'error', 'no_matching_callback_found'}.
uncheck_exported_callback(HookName, [{HookName, _Arity} | _]) ->
    ok;
uncheck_exported_callback(HookName, [_ | Exports]) ->
    uncheck_exported_callback(HookName, Exports);
uncheck_exported_callback(_, []) ->
    {error, no_matching_callback_found}.

-type hook_arg() :: {atom(), _} | map().

-spec all_till_ok(hook_name(), [hook_arg(), ...]) -> 'next' | 'ok' | {'error', _} | {'ok', _}.
all_till_ok(HookName, Args) ->
    case ets:lookup(?TBL, HookName) of
        [] -> next;
        [{_, Endpoints}] -> all_till_ok(Endpoints, HookName, Args)
    end.

-spec all_till_ok(list(any()), hook_name(), any()) ->
    ok
    | {ok, any()}
    | {error, any()}.
all_till_ok([{Endpoint, EOpts} | Rest], HookName, Args) ->
    case maybe_call_endpoint(Endpoint, EOpts, HookName, Args) of
        [] ->
            ok;
        #{} = M when map_size(M) =:= 0 -> ok;
        Modifiers when is_list(Modifiers) ->
            NewModifiers = convert_subscriber_id(Modifiers),
            case vmq_plugin_util:check_modifiers(HookName, NewModifiers) of
                error ->
                    error;
                ValidatedModifiers ->
                    {ok, ValidatedModifiers}
            end;
        Modifiers when is_map(Modifiers) ->
            NewModifiers = convert_subscriber_id(maps:to_list(Modifiers)),
            case vmq_plugin_util:check_modifiers(HookName, NewModifiers) of
                error ->
                    error;
                ValidatedModifiers ->
                    {ok, maps:from_list(ValidatedModifiers)}
            end;
        {error, Reason} ->
            {error, Reason};
        _ ->
            all_till_ok(Rest, HookName, Args)
    end;
all_till_ok([], _, _) ->
    next.

enhanced_auth_all_till_ok(
    HookName,
    #{plugin_state := #{vmq_webhooks_owner := {Endpoint, EOpts}} = InternalState} = Context
) ->
    case ets:lookup(?TBL, HookName) of
        [{_, Endpoints}] ->
            case lists:member({Endpoint, EOpts}, Endpoints) of
                true ->
                    RemoteContext = restore_webhook_plugin_state(Context, InternalState),
                    case call_enhanced_auth_endpoint(Endpoint, EOpts, HookName, RemoteContext) of
                        next -> {error, pinned_webhook_returned_next};
                        Response -> wrap_webhook_plugin_state(Response, Endpoint, EOpts)
                    end;
                false ->
                    {error, pinned_webhook_disappeared}
            end;
        [] ->
            {error, pinned_webhook_disappeared}
    end;
enhanced_auth_all_till_ok(HookName, Context) ->
    case ets:lookup(?TBL, HookName) of
        [] -> next;
        [{_, Endpoints}] -> select_enhanced_auth_endpoint(Endpoints, HookName, Context)
    end.

select_enhanced_auth_endpoint([{Endpoint, EOpts} | Rest], HookName, Context) ->
    case call_enhanced_auth_endpoint(Endpoint, EOpts, HookName, Context) of
        next -> select_enhanced_auth_endpoint(Rest, HookName, Context);
        Response -> wrap_webhook_plugin_state(Response, Endpoint, EOpts)
    end;
select_enhanced_auth_endpoint([], _, _) ->
    next.

call_enhanced_auth_endpoint(Endpoint, EOpts, HookName, Context) ->
    case
        maybe_call_endpoint(
            Endpoint, EOpts, HookName, [webhook_auth_context(Context)]
        )
    of
        #{} = Modifiers when map_size(Modifiers) =:= 0 ->
            ok;
        Modifiers when is_map(Modifiers) ->
            case vmq_plugin_util:check_modifiers(HookName, maps:to_list(Modifiers)) of
                error -> {error, invalid_modifiers};
                ValidatedModifiers -> {ok, maps:from_list(ValidatedModifiers)}
            end;
        {error, Reason} ->
            {error, Reason};
        next ->
            next;
        Other ->
            {error, {invalid_webhook_response, Other}}
    end.

wrap_webhook_plugin_state(
    {ok, #{reason_code := ?CONTINUE_AUTHENTICATION} = Result}, Endpoint, EOpts
) ->
    RemoteState = maps:get(plugin_state, Result, undefined),
    InternalState = #{
        vmq_webhooks_owner => {Endpoint, EOpts},
        remote_plugin_state => RemoteState
    },
    {ok, Result#{plugin_state => InternalState}};
wrap_webhook_plugin_state(Response, _Endpoint, _EOpts) ->
    Response.

restore_webhook_plugin_state(Context, #{remote_plugin_state := undefined}) ->
    maps:remove(plugin_state, Context);
restore_webhook_plugin_state(Context, #{remote_plugin_state := RemoteState}) ->
    Context#{plugin_state => RemoteState}.

-spec convert_subscriber_id(maybe_improper_list()) -> maybe_improper_list().
%% Collect client_id and mountpoint if they exist and move them in to
%% a subscriber_id tuple. This is the format expected by
%% `vmq_plugins_util:check_modifiers/1`
convert_subscriber_id(Modifiers) ->
    case {lists:keyfind(client_id, 1, Modifiers), lists:keyfind(mountpoint, 1, Modifiers)} of
        {{_, ClientId}, {_, Mountpoint}} when is_binary(ClientId) and is_binary(Mountpoint) ->
            SubscriberId = {subscriber_id, [{client_id, ClientId}, {mountpoint, Mountpoint}]},
            [
                SubscriberId
                | lists:keydelete(mountpoint, 1, lists:keydelete(client_id, 1, Modifiers))
            ];
        _ ->
            Modifiers
    end.
-spec all(hook_name(), [
    {
        'addr'
        | 'client_id'
        | 'mountpoint'
        | 'payload'
        | 'port'
        | 'properties'
        | 'qos'
        | 'retain'
        | 'topic'
        | 'topics'
        | 'username',
        _
    },
    ...
]) -> 'next'.
all(HookName, Args) ->
    case ets:lookup(?TBL, HookName) of
        [] ->
            next;
        [{_, Endpoints}] ->
            all(Endpoints, HookName, Args)
    end.

-spec all(
    [_],
    hook_name(),
    [
        {
            'addr'
            | 'client_id'
            | 'mountpoint'
            | 'payload'
            | 'port'
            | 'properties'
            | 'qos'
            | 'retain'
            | 'topic'
            | 'topics'
            | 'username',
            _
        },
        ...
    ]
) ->
    'next'.
all([{Endpoint, EOpts} | Rest], HookName, Args) ->
    _ = call_endpoint(Endpoint, EOpts, HookName, Args),
    all(Rest, HookName, Args);
all([], _, _) ->
    next.

-spec unword(topic()) -> binary().
unword(T) ->
    iolist_to_binary(vmq_topic:unword(T)).

-spec peer({inet:ip_address(), integer()}) ->
    {'undefined' | binary(), 'undefined' | integer()}.
peer({Peer, Port}) when is_tuple(Peer) and is_integer(Port) ->
    case inet:ntoa(Peer) of
        {error, einval} ->
            {undefined, undefined};
        PeerStr ->
            {list_to_binary(PeerStr), Port}
    end.

-spec subscriber_id(subscriber_id()) -> {binary(), client_id()}.
subscriber_id({"", ClientId}) -> {<<>>, ClientId};
subscriber_id({MP, ClientId}) -> {list_to_binary(MP), ClientId}.

ssl_options(Endpoint) ->
    VerifyOpts =
        case application:get_env(vmq_webhooks, verify_peer) of
            {ok, false} ->
                [];
            _ ->
                VerifyFun = {
                    fun ssl_verify_hostname:verify_fun/3,
                    [{check_hostname, Endpoint}]
                },
                [
                    {verify, verify_peer},
                    {reuse_sessions, false},
                    {verify_fun, VerifyFun},
                    {customize_hostname_check, [
                        {match_fun, public_key:pkix_verify_hostname_match_fun(https)}
                    ]}
                ]
        end,
    {ok, TlsVersion} = application:get_env(vmq_webhooks, tls_version),
    TlsVersionOpts = [{versions, [TlsVersion]}],
    CACertFileOpts =
        case application:get_env(vmq_webhooks, cafile) of
            {ok, ""} -> [];
            {ok, CACF} -> [{cacertfile, CACF}];
            undefined -> []
        end,
    CRLOpts =
        case application:get_env(vmq_webhooks, use_crls) of
            {ok, false} ->
                [];
            _ ->
                [
                    {crl_check, peer},
                    {crl_cache, {ssl_crl_cache, {internal, [{http, 5000}]}}}
                ]
        end,
    {ok, Depth} = application:get_env(vmq_webhooks, depth),
    DepthOpts = [{depth, Depth}],
    CertFileOpts =
        case application:get_env(vmq_webhooks, certfile) of
            {ok, ""} -> [];
            {ok, CF} -> [{certfile, CF}];
            undefined -> []
        end,
    KeyFileOpts =
        case application:get_env(vmq_webhooks, keyfile) of
            {ok, ""} -> [];
            {ok, KF} -> [{keyfile, KF}];
            undefined -> []
        end,
    KeyfilePasswordOpts =
        case application:get_env(vmq_webhooks, keyfile_password) of
            {ok, ""} -> [];
            {ok, KFP} -> [{password, KFP}];
            undefined -> []
        end,
    lists:append([
        VerifyOpts,
        TlsVersionOpts,
        CACertFileOpts,
        CRLOpts,
        DepthOpts,
        CertFileOpts,
        KeyFileOpts,
        KeyfilePasswordOpts
    ]).

-spec maybe_ssl_opts(binary()) -> proplists:proplist().
maybe_ssl_opts(Endpoint) ->
    case Endpoint of
        <<"https://", _Rest/binary>> ->
            URL = hackney_url:parse_url(Endpoint),
            [{ssl_options, ssl_options(URL#hackney_url.host)}];
        _ ->
            []
    end.
-spec maybe_call_endpoint(_, _, hook_name(), [any()]) -> any().
maybe_call_endpoint(Endpoint, EOpts, Hook, Args) when
    Hook =:= auth_on_register;
    Hook =:= auth_on_publish;
    Hook =:= auth_on_subscribe;
    Hook =:= auth_on_register_m5;
    Hook =:= auth_on_publish_m5;
    Hook =:= auth_on_subscribe_m5
->
    case vmq_webhooks_cache:lookup(Endpoint, Hook, Args) of
        not_found ->
            case call_endpoint(Endpoint, EOpts, Hook, Args) of
                {Modifiers, ExpiryInSecs} when is_list(Modifiers); is_map(Modifiers) ->
                    vmq_webhooks_cache:insert(Endpoint, Hook, Args, ExpiryInSecs, Modifiers),
                    Modifiers;
                Res ->
                    Res
            end;
        Modifiers ->
            Modifiers
    end;
maybe_call_endpoint(Endpoint, EOpts, Hook, Args) ->
    call_endpoint(Endpoint, EOpts, Hook, Args).

-spec call_endpoint(
    binary()
    | [binary() | maybe_improper_list(any(), binary() | []) | char()]
    | {'hackney_url', atom(), atom(), binary(), 'undefined' | binary(),
        'nil' | 'undefined' | binary(), binary(), binary(), string(),
        'undefined'
        | integer(),
        binary(), binary()},
    map(),
    hook_name(),
    [any()]
) -> any().
call_endpoint(Endpoint, EOpts, Hook, Args0) ->
    Method = post,
    Headers = [
        {<<"Content-Type">>, <<"application/json">>},
        {<<"vernemq-hook">>, atom_to_binary(Hook, utf8)}
    ],
    Opts =
        [
            {pool, Endpoint},
            {max_per_host, pool_max_connections()},
            {connect_options, connect_options()},
            {recv_timeout, maps:get(response_timeout, EOpts)}
        ] ++ maybe_ssl_opts(Endpoint),
    Args1 = filter_args(Args0, Hook, EOpts),
    Payload = encode_payload(Hook, Args1, EOpts),
    AuthStart = maybe_auth_timer_start(Hook),
    Res =
        case Hook of
            auth_on_register ->
                call_endpoint_auth_with_cancel(
                    Method, Endpoint, Headers, Payload, Opts, Hook, EOpts
                );
            auth_on_register_m5 ->
                call_endpoint_auth_with_cancel(
                    Method, Endpoint, Headers, Payload, Opts, Hook, EOpts
                );
            _ ->
                call_endpoint_sync(Method, Endpoint, Headers, Payload, Opts, Hook, EOpts)
        end,
    maybe_record_auth_metrics(Hook, AuthStart, Res),
    vmq_webhooks_metrics:incr(Hook, requests),
    vmq_webhooks_metrics:incr(Hook, bytes_sent, size(Payload)),
    case Res of
        {error, request_cancelled_client_closed} ->
            ?LOG_DEBUG("calling endpoint cancelled due to closed client connection", []),
            {error, request_cancelled_client_closed};
        {decoded_error, Reason} ->
            vmq_webhooks_metrics:incr(Hook, errors),
            ?LOG_DEBUG("calling endpoint received error due to ~p", [Reason]),
            {error, Reason};
        {error, Reason} ->
            vmq_webhooks_metrics:incr(Hook, errors),
            ?LOG_ERROR("calling endpoint failed due to ~p", [Reason]),
            {error, Reason};
        Res ->
            Res
    end.

-spec connect_options() -> [any()].
connect_options() ->
    application:get_env(vmq_webhooks, connect_options, [{nodelay, true}]).

-spec maybe_auth_timer_start(hook_name()) -> undefined | integer().
maybe_auth_timer_start(Hook) ->
    case is_auth_register_hook(Hook) of
        true -> erlang:monotonic_time(millisecond);
        false -> undefined
    end.

-spec maybe_record_auth_metrics(hook_name(), undefined | integer(), any()) -> ok.
maybe_record_auth_metrics(_Hook, undefined, _Res) ->
    ok;
maybe_record_auth_metrics(Hook, StartMs, Res) when
    Hook =:= auth_on_register; Hook =:= auth_on_register_m5
->
    EndMs = erlang:monotonic_time(millisecond),
    ElapsedMs = erlang:max(0, EndMs - StartMs),
    vmq_webhooks_metrics:incr_auth(Hook, elapsed_ms, ElapsedMs),
    case Res of
        {error, request_cancelled_client_closed} ->
            vmq_webhooks_metrics:incr_auth(Hook, cancelled);
        {error, timeout} ->
            vmq_webhooks_metrics:incr_auth(Hook, timeouts);
        _ ->
            ok
    end;
maybe_record_auth_metrics(_Hook, _StartMs, _Res) ->
    ok.

-spec is_auth_register_hook(hook_name()) -> boolean().
is_auth_register_hook(auth_on_register) ->
    true;
is_auth_register_hook(auth_on_register_m5) ->
    true;
is_auth_register_hook(_) ->
    false.

-spec call_endpoint_sync(
    atom(), binary(), [{binary(), binary()}], binary(), list(), hook_name(), map()
) ->
    any().
call_endpoint_sync(Method, Endpoint, Headers, Payload, Opts, Hook, EOpts) ->
    case hackney:request(Method, Endpoint, Headers, Payload, Opts) of
        {ok, 200, RespHeaders, RespBody} ->
            decode_endpoint_response(Hook, RespHeaders, RespBody, EOpts);
        {ok, Code, _, _RespBody} ->
            {error, {invalid_response_code, Code}};
        {error, _} = E ->
            E
    end.

-spec call_endpoint_auth_with_cancel(
    atom(),
    binary(),
    [{binary(), binary()}],
    binary(),
    list(),
    hook_name(),
    map()
) -> any().
call_endpoint_auth_with_cancel(Method, Endpoint, Headers, Payload, Opts, Hook, EOpts) ->
    case hackney:request(Method, Endpoint, Headers, Payload, [async | Opts]) of
        {ok, ReqRef} ->
            Deadline = auth_response_deadline(maps:get(response_timeout, EOpts)),
            wait_auth_endpoint_response(
                ReqRef,
                Deadline,
                Hook,
                EOpts,
                undefined,
                undefined,
                [],
                []
            );
        {ok, _Code, _RespHeaders, _RespBody} ->
            {error, invalid_response};
        {error, _} = E ->
            E
    end.

-spec wait_auth_endpoint_response(
    pid(),
    integer() | infinity,
    hook_name(),
    map(),
    undefined | integer(),
    undefined | list(),
    [binary()],
    [any()]
) -> any().
wait_auth_endpoint_response(
    ReqRef, Deadline, Hook, EOpts, StatusCode, RespHeaders, BodyChunks, DeferredMessages
) ->
    Timeout = remaining_auth_response_timeout(Deadline),
    receive
        {hackney_response, ReqRef, {status, Code, _Reason}} ->
            wait_auth_endpoint_response(
                ReqRef, Deadline, Hook, EOpts, Code, RespHeaders, BodyChunks, DeferredMessages
            );
        {hackney_response, ReqRef, {headers, Headers}} ->
            wait_auth_endpoint_response(
                ReqRef, Deadline, Hook, EOpts, StatusCode, Headers, BodyChunks, DeferredMessages
            );
        {hackney_response, ReqRef, BodyChunk} when is_binary(BodyChunk) ->
            wait_auth_endpoint_response(
                ReqRef,
                Deadline,
                Hook,
                EOpts,
                StatusCode,
                RespHeaders,
                [BodyChunk | BodyChunks],
                DeferredMessages
            );
        {hackney_response, ReqRef, done} ->
            requeue_deferred_messages(DeferredMessages),
            finalize_auth_endpoint_response(StatusCode, RespHeaders, BodyChunks, Hook, EOpts);
        {hackney_response, ReqRef, {error, Reason}} ->
            requeue_deferred_messages(DeferredMessages),
            {error, Reason};
        {tcp_closed, _} = Msg ->
            cancel_async_request(ReqRef),
            requeue_deferred_messages(DeferredMessages),
            self() ! Msg,
            {error, request_cancelled_client_closed};
        {ssl_closed, _} = Msg ->
            cancel_async_request(ReqRef),
            requeue_deferred_messages(DeferredMessages),
            self() ! Msg,
            {error, request_cancelled_client_closed};
        {tcp_error, _, _} = Msg ->
            cancel_async_request(ReqRef),
            requeue_deferred_messages(DeferredMessages),
            self() ! Msg,
            {error, request_cancelled_client_closed};
        {ssl_error, _, _} = Msg ->
            cancel_async_request(ReqRef),
            requeue_deferred_messages(DeferredMessages),
            self() ! Msg,
            {error, request_cancelled_client_closed};
        Other ->
            wait_auth_endpoint_response(
                ReqRef, Deadline, Hook, EOpts, StatusCode, RespHeaders, BodyChunks, [
                    Other | DeferredMessages
                ]
            )
    after Timeout ->
        cancel_async_request(ReqRef),
        requeue_deferred_messages(DeferredMessages),
        {error, timeout}
    end.

-spec requeue_deferred_messages([any()]) -> ok.
requeue_deferred_messages(Messages) ->
    lists:foreach(fun(Msg) -> self() ! Msg end, lists:reverse(Messages)).

-spec auth_response_deadline(timeout() | infinity) -> integer() | infinity.
auth_response_deadline(infinity) ->
    infinity;
auth_response_deadline(Timeout) when is_integer(Timeout) ->
    erlang:monotonic_time(millisecond) + Timeout.

-spec remaining_auth_response_timeout(integer() | infinity) -> timeout() | infinity.
remaining_auth_response_timeout(infinity) ->
    infinity;
remaining_auth_response_timeout(Deadline) when is_integer(Deadline) ->
    erlang:max(0, Deadline - erlang:monotonic_time(millisecond)).

-spec finalize_auth_endpoint_response(
    undefined | integer(),
    undefined | list(),
    [binary()],
    hook_name(),
    map()
) -> any().
finalize_auth_endpoint_response(200, RespHeaders, BodyChunks, Hook, EOpts) when
    is_list(RespHeaders)
->
    Body = iolist_to_binary(lists:reverse(BodyChunks)),
    decode_endpoint_response(Hook, RespHeaders, Body, EOpts);
finalize_auth_endpoint_response(Code, _, _, _Hook, _EOpts) when is_integer(Code) ->
    {error, {invalid_response_code, Code}};
finalize_auth_endpoint_response(_, _, _, _Hook, _EOpts) ->
    {error, invalid_response}.

-spec cancel_async_request(pid()) -> ok.
cancel_async_request(ReqRef) ->
    _ = catch hackney:close(ReqRef),
    drain_async_responses(ReqRef),
    ok.

-spec drain_async_responses(pid()) -> ok.
drain_async_responses(ReqRef) ->
    receive
        {hackney_response, ReqRef, _} ->
            drain_async_responses(ReqRef)
    after 0 ->
        ok
    end.

-spec decode_endpoint_response(hook_name(), list(), binary(), map()) -> any().
decode_endpoint_response(Hook, RespHeaders, Body, EOpts) ->
    case vmq_json:is_json(Body) of
        true ->
            handle_response(
                Hook,
                parse_headers(RespHeaders),
                vmq_json:decode(Body, [{labels, binary}, {return_maps, false}]),
                EOpts
            );
        false ->
            {error, received_payload_not_json}
    end.

-spec parse_headers([any()]) -> #{'max_age' => pos_integer()}.
parse_headers(Headers) ->
    case lookup_header(<<"cache-control">>, Headers) of
        CC when is_binary(CC) ->
            parse_cache_control(CC);
        _ ->
            #{}
    end.

-spec parse_cache_control(binary()) -> #{'max_age' => pos_integer()}.
parse_cache_control(CC) ->
    Directives = cache_control_directives(CC),
    case has_no_cache_directive(Directives) of
        true ->
            #{};
        false ->
            case parse_max_age(Directives) of
                MaxAge when is_integer(MaxAge), MaxAge > 0 -> #{max_age => MaxAge};
                _ -> #{}
            end
    end.

-spec lookup_header(binary(), [any()]) -> binary() | undefined.
lookup_header(_HeaderName, []) ->
    undefined;
lookup_header(HeaderName, [{K, V} | Rest]) when is_binary(K), is_binary(V) ->
    case hackney_bstr:to_lower(K) of
        HeaderName ->
            V;
        _ ->
            lookup_header(HeaderName, Rest)
    end;
lookup_header(HeaderName, [_ | Rest]) ->
    lookup_header(HeaderName, Rest).

-spec cache_control_directives(binary()) -> [binary()].
cache_control_directives(CC) ->
    [
        hackney_bstr:to_lower(trim_ows(Directive))
     || Directive <- binary:split(CC, <<",">>, [global])
    ].

-spec trim_ows(binary()) -> binary().
trim_ows(Bin) ->
    trim_ows_right(trim_ows_left(Bin)).

-spec trim_ows_left(binary()) -> binary().
trim_ows_left(<<C, Rest/binary>>) when C =:= $\s; C =:= $\t ->
    trim_ows_left(Rest);
trim_ows_left(Bin) ->
    Bin.

-spec trim_ows_right(binary()) -> binary().
trim_ows_right(Bin) ->
    Size = byte_size(Bin),
    case Size of
        0 ->
            Bin;
        _ ->
            C = binary:at(Bin, Size - 1),
            case C of
                $\s -> trim_ows_right(binary:part(Bin, 0, Size - 1));
                $\t -> trim_ows_right(binary:part(Bin, 0, Size - 1));
                _ -> Bin
            end
    end.

-spec has_no_cache_directive([binary()]) -> boolean().
has_no_cache_directive([]) ->
    false;
has_no_cache_directive([<<"no-store">> | _]) ->
    true;
has_no_cache_directive([<<"no-cache">> | _]) ->
    true;
has_no_cache_directive([<<"no-cache=", _/binary>> | _]) ->
    true;
has_no_cache_directive([_ | Rest]) ->
    has_no_cache_directive(Rest).

-spec parse_max_age([binary()]) -> 'undefined' | integer() | {'error', 'badarg'}.
parse_max_age([]) ->
    undefined;
parse_max_age([<<"max-age=", MaxAgeVal/binary>> | _]) ->
    digits(MaxAgeVal);
parse_max_age([_ | Rest]) ->
    parse_max_age(Rest).

-spec digits(binary()) -> integer() | {'error', 'badarg'}.
digits(<<D, Rest/binary>>) when D >= $0, D =< $9 ->
    digits(Rest, D - $0);
digits(_Data) ->
    {error, badarg}.

-spec digits(binary(), integer()) -> integer().
digits(<<D, Rest/binary>>, Acc) when D >= $0, D =< $9 ->
    digits(Rest, Acc * 10 + (D - $0));
digits(_, Acc) ->
    Acc.

-spec handle_response(
    hook_name(),
    #{'max_age' => integer()},
    'false' | 'null' | 'true' | binary() | [any()] | number() | map(),
    map()
) -> any().
handle_response(Hook, #{max_age := MaxAge}, Decoded, EOpts) when
    Hook =:= auth_on_register;
    Hook =:= auth_on_register_m5;
    Hook =:= auth_on_publish;
    Hook =:= auth_on_publish_m5;
    Hook =:= auth_on_subscribe;
    Hook =:= auth_on_subscribe_m5
->
    case handle_response(Hook, Decoded, EOpts) of
        Res when is_list(Res); is_map(Res) ->
            {Res, MaxAge};
        Res ->
            Res
    end;
handle_response(Hook, _, Decoded, EOpts) ->
    handle_response(Hook, Decoded, EOpts).

-spec handle_response(
    hook_name(), 'false' | 'null' | 'true' | binary() | [any()] | number() | map(), map()
) -> any().
handle_response(Hook, Decoded, EOpts) when Hook =:= on_auth_m5; Hook =:= on_reauth_m5 ->
    case proplists:get_value(<<"result">>, Decoded) of
        <<"ok">> ->
            normalize_modifiers(
                Hook, proplists:get_value(<<"modifiers">>, Decoded, []), EOpts
            );
        <<"next">> ->
            next;
        Result when is_list(Result) ->
            normalize_auth_error(proplists:get_value(<<"error">>, Result, unknown_error), EOpts)
    end;
handle_response(Hook, Decoded, EOpts) when
    Hook =:= auth_on_register_m5;
    Hook =:= auth_on_publish_m5;
    Hook =:= auth_on_subscribe_m5;
    Hook =:= on_unsubscribe_m5;
    Hook =:= on_deliver_m5;
    Hook =:= auth_on_register;
    Hook =:= auth_on_publish;
    Hook =:= on_deliver
->
    %% this clause handles all results with modifiers in the return value.
    case proplists:get_value(<<"result">>, Decoded) of
        <<"ok">> ->
            normalize_modifiers(Hook, proplists:get_value(<<"modifiers">>, Decoded, []), EOpts);
        <<"next">> ->
            next;
        Result when is_list(Result) ->
            {decoded_error, proplists:get_value(<<"error">>, Result, unknown_error)}
    end;
handle_response(Hook, Decoded, EOpts) when
    Hook =:= auth_on_subscribe; Hook =:= on_unsubscribe
->
    %% this clause handles the cases where the results are not
    %% returned as modifiers.
    case proplists:get_value(<<"result">>, Decoded) of
        <<"ok">> ->
            normalize_modifiers(Hook, proplists:get_value(<<"topics">>, Decoded, []), EOpts);
        <<"next">> ->
            next;
        Result when is_list(Result) ->
            {decoded_error, proplists:get_value(<<"error">>, Result, unknown_error)}
    end;
handle_response(_Hook, _Decoded, _) ->
    next.

-spec normalize_auth_error(any(), map()) -> {decoded_error, any()}.
normalize_auth_error(Error, Opts) when is_list(Error) ->
    Mods0 = normalize_auth_modifiers(atomize_keys(Error), Opts),
    case lists:keyfind(reason_code, 1, Mods0) of
        {reason_code, ReasonCode} when is_integer(ReasonCode) ->
            case auth_error_reason_code(ReasonCode) of
                {ok, ReasonCodeName} ->
                    Mods1 = lists:keyreplace(
                        reason_code, 1, Mods0, {reason_code, ReasonCodeName}
                    ),
                    {decoded_error, maps:from_list(Mods1)};
                error ->
                    {decoded_error, invalid_auth_reason_code}
            end;
        _ ->
            {decoded_error, maps:from_list(Mods0)}
    end;
normalize_auth_error(Error, _Opts) ->
    {decoded_error, Error}.

auth_error_reason_code(ReasonCode) ->
    try vmq_parser_mqtt5:rc2rcn(ReasonCode) of
        ReasonCodeName when
            ReasonCodeName =/= ?SUCCESS,
            ReasonCodeName =/= ?CONTINUE_AUTHENTICATION,
            ReasonCodeName =/= reauthenticate
        ->
            {ok, ReasonCodeName};
        _ ->
            error
    catch
        error:function_clause -> error
    end.

-spec atomize_keys([any()]) -> [{atom(), _}].
atomize_keys(Mods) ->
    lists:map(
        fun
            ({K, V}) when is_binary(K) ->
                {binary_to_existing_atom(K, utf8), V};
            ({K, V}) when is_atom(K) ->
                {K, V}
        end,
        Mods
    ).

-spec normalize_modifiers(hook_name(), _, map()) -> any().
normalize_modifiers(Hook, Mods, Opts) when
    Hook =:= auth_on_register_m5;
    Hook =:= auth_on_unsubscribe_m5;
    Hook =:= on_unsubscribe_m5
->
    NMods0 = normalize_properties(atomize_keys(Mods), Opts),
    maps:from_list(NMods0);
normalize_modifiers(Hook, Mods, Opts) when
    Hook =:= on_auth_m5;
    Hook =:= on_reauth_m5
->
    NMods0 = normalize_auth_modifiers(atomize_keys(Mods), Opts),
    maps:from_list(NMods0);
normalize_modifiers(Hook, Mods, Opts) when
    Hook =:= auth_on_publish_m5;
    Hook =:= on_deliver_m5
->
    NMods0 = normalize_properties(atomize_keys(Mods), Opts),
    NMods1 = norm_payload(NMods0, Opts),
    maps:from_list(NMods1);
normalize_modifiers(auth_on_subscribe_m5, Mods, Opts) ->
    NMods0 = normalize_properties(atomize_keys(Mods), Opts),
    NMods1 = normalize_sub_topics(NMods0, Opts),
    maps:from_list(NMods1);
normalize_modifiers(auth_on_register, Mods, _) ->
    atomize_keys(Mods);
normalize_modifiers(auth_on_subscribe, Topics, _) ->
    lists:map(
        fun(PL) ->
            {proplists:get_value(<<"topic">>, PL), proplists:get_value(<<"qos">>, PL)}
        end,
        Topics
    );
normalize_modifiers(auth_on_publish, Mods, EOpts) ->
    norm_payload(atomize_keys(Mods), EOpts);
normalize_modifiers(on_deliver, Mods, EOpts) ->
    norm_payload(atomize_keys(Mods), EOpts);
normalize_modifiers(on_unsubscribe, Mods, _) ->
    Mods.

-spec normalize_properties([{atom(), _}], map()) -> [{atom(), _}].
normalize_properties(Modifiers, Opts) ->
    case lists:keyfind(properties, 1, Modifiers) of
        false ->
            Modifiers;
        {_, Props} ->
            NewProps =
                maps:from_list(
                    lists:map(
                        fun({K, V}) ->
                            normalize_property(binary_to_existing_atom(K, utf8), V, Opts)
                        end,
                        Props
                    )
                ),
            lists:keyreplace(properties, 1, Modifiers, {properties, NewProps})
    end.

normalize_auth_modifiers(Modifiers, Opts) ->
    lists:map(
        fun
            ({authentication_data, Value}) ->
                {authentication_data, base64:decode(Value)};
            ({user_properties, Values}) ->
                {_, UserProperties} = normalize_property(?P_USER_PROPERTY, Values, Opts),
                {user_properties, UserProperties};
            ({principal, Principal}) ->
                {principal, maps:from_list(atomize_keys(Principal))};
            ({registration, Registration}) ->
                Normalized = normalize_modifiers(auth_on_register_m5, Registration, Opts),
                {registration, maps:from_list(convert_subscriber_id(maps:to_list(Normalized)))};
            (Modifier) ->
                Modifier
        end,
        Modifiers
    ).

-spec normalize_property(atom(), _, map()) -> {atom(), _}.
normalize_property(?P_PAYLOAD_FORMAT_INDICATOR, Val, _Opts) ->
    {?P_PAYLOAD_FORMAT_INDICATOR, binary_to_existing_atom(Val, utf8)};
normalize_property(?P_RESPONSE_TOPIC, Val, _Opts) ->
    {?P_RESPONSE_TOPIC, Val};
normalize_property(?P_USER_PROPERTY, Values, Opts) ->
    NValues = [{maybe_b64decode(K, Opts), maybe_b64decode(V, Opts)} || [{_, K}, {_, V}] <- Values],
    {?P_USER_PROPERTY, NValues};
normalize_property(?P_AUTHENTICATION_DATA, Val, _Opts) ->
    {?P_AUTHENTICATION_DATA, base64:decode(Val)};
normalize_property(K, V, _Opts) ->
    %% let through unmodified.
    {K, V}.

-spec normalize_sub_topics([{atom(), _}], map()) -> [any()].
normalize_sub_topics(Mods, _Opts) ->
    lists:map(
        fun
            ({topics, Topics}) ->
                {topics,
                    lists:map(
                        fun(T) ->
                            Topic = proplists:get_value(<<"topic">>, T),
                            QoS = proplists:get_value(<<"qos">>, T),
                            case lists:member(QoS, [0, 1, 2]) of
                                true ->
                                    NL = proplists:get_value(<<"no_local">>, T, false),
                                    RAP = proplists:get_value(<<"rap">>, T, false),
                                    RH = retain_handling(
                                        proplists:get_value(<<"retain_handling">>, T, send_retain)
                                    ),
                                    {Topic,
                                        {QoS, #{
                                            no_local => NL,
                                            rap => RAP,
                                            retain_handling => RH
                                        }}};
                                _ ->
                                    {Topic, QoS}
                            end
                        end,
                        Topics
                    )};
            (E) ->
                E
        end,
        Mods
    ).

-spec retain_handling(atom() | bitstring()) -> atom().
retain_handling(<<"send_retain">>) ->
    send_retain;
retain_handling(<<"send_if_new_sub">>) ->
    send_if_new_sub;
retain_handling(<<"dont_send">>) ->
    dont_send;
retain_handling(Val) when is_atom(Val) ->
    Val;
retain_handling(Val) ->
    throw({invalid_retain_handling, Val}).

-spec norm_payload([{atom(), _}], map()) -> [any()].
norm_payload(Mods, EOpts) ->
    lists:map(
        fun
            ({payload, Payload}) ->
                {payload, b64decode(Payload, EOpts)};
            (E) ->
                E
        end,
        Mods
    ).

-spec filter_args([any()], hook_name(), map()) -> [any()].
filter_args(Args, Hook, #{no_payload := true}) when
    Hook =:= auth_on_publish;
    Hook =:= auth_on_publish_m5
->
    lists:keydelete(payload, 1, Args);
filter_args(Args, _, _) ->
    Args.

-spec encode_payload(hook_name(), [any()], map()) -> binary().
encode_payload(Hook, [#{mqtt := Mqtt0} = Context], Opts) when
    Hook =:= on_auth_m5; Hook =:= on_reauth_m5
->
    Mqtt = Mqtt0#{properties => encode_props(maps:get(properties, Mqtt0), Opts)},
    vmq_json:encode(Context#{mqtt => Mqtt});
encode_payload(Hook, Args, Opts) when
    Hook =:= auth_on_subscribe_m5;
    Hook =:= on_subscribe_m5
->
    RemappedKeys =
        lists:map(
            fun
                ({topics, Topics}) ->
                    {topics,
                        lists:map(
                            fun
                                (
                                    [
                                        T,
                                        {Q, #{
                                            no_local := NL,
                                            rap := Rap,
                                            retain_handling := RH
                                        }}
                                    ]
                                ) ->
                                    [
                                        {topic, T},
                                        {qos, Q},
                                        {no_local, NL},
                                        {rap, Rap},
                                        {retain_handling, RH}
                                    ];
                                ([T, Q]) ->
                                    [
                                        {topic, T},
                                        {qos, Q}
                                    ]
                            end,
                            Topics
                        )};
                ({client_id, V}) ->
                    {client_id, V};
                ({properties, V}) ->
                    {properties, encode_props(V, Opts)};
                (V) ->
                    V
            end,
            Args
        ),
    vmq_json:encode(RemappedKeys);
encode_payload(Hook, Args, Opts) when
    Hook =:= auth_on_subscribe; Hook =:= on_subscribe
->
    RemappedKeys =
        lists:map(
            fun
                ({topics, Topics}) ->
                    {topics,
                        lists:map(
                            fun([T, Q]) ->
                                [
                                    {topic, T},
                                    {qos, Q}
                                ]
                            end,
                            Topics
                        )};
                ({client_id, V}) ->
                    {client_id, V};
                ({properties, V}) ->
                    {properties, encode_props(V, Opts)};
                (V) ->
                    V
            end,
            Args
        ),
    vmq_json:encode(RemappedKeys);
encode_payload(_, Args, Opts) ->
    RemappedKeys =
        lists:map(
            fun
                ({addr, V}) -> {peer_addr, V};
                ({port, V}) -> {peer_port, V};
                ({client_id, V}) -> {client_id, V};
                ({properties, V}) -> {properties, encode_props(V, Opts)};
                ({payload, V}) -> {payload, b64encode(V, Opts)};
                ({client_cert, C}) -> {client_cert, b64encode(C, Opts)};
                (V) -> V
            end,
            Args
        ),
    vmq_json:encode(RemappedKeys).

-spec encode_props(properties(), map()) -> any().
encode_props(Props, Opts) when is_map(Props) ->
    maps:fold(
        fun(K, V, Acc) ->
            {K1, V1} = encode_property(K, V, Opts),
            maps:put(K1, V1, Acc)
        end,
        #{},
        Props
    ).

-spec encode_property(_, _, map()) -> {_, _}.
encode_property(?P_PAYLOAD_FORMAT_INDICATOR, Val, _Opts) ->
    {?P_PAYLOAD_FORMAT_INDICATOR, erlang:atom_to_binary(Val, utf8)};
encode_property(?P_RESPONSE_TOPIC, Val, _Opts) ->
    {?P_RESPONSE_TOPIC, enc_topic(Val)};
encode_property(?P_USER_PROPERTY, Values, Opts) ->
    Values1 = lists:map(
        fun({K, V}) ->
            #{
                <<"key">> => maybe_b64encode(K, Opts),
                <<"val">> => maybe_b64encode(V, Opts)
            }
        end,
        Values
    ),
    {?P_USER_PROPERTY, Values1};
encode_property(?P_AUTHENTICATION_DATA, Val, _Opts) ->
    {?P_AUTHENTICATION_DATA, base64:encode(Val)};
encode_property(Prop, Val, _) ->
    %% fall-through for properties that need no special handling.
    {Prop, Val}.

-spec maybe_b64encode(_, map()) -> any().
maybe_b64encode(V, #{base64 := false}) -> V;
maybe_b64encode(V, _) -> base64:encode(V).

-spec maybe_b64decode(_, map()) -> any().
maybe_b64decode(V, #{base64 := false}) -> V;
maybe_b64decode(V, _) -> base64:decode(V).

-spec b64encode(_, map()) -> any().
b64encode(undefined, _) -> null;
b64encode(V, #{base64_payload := false}) -> V;
b64encode(V, _) -> base64:encode(V).

-spec b64decode(_, map()) -> any().
b64decode(V, #{base64_payload := false}) -> V;
b64decode(V, _) -> base64:decode(V).

-spec from_internal_qos('not_allowed' | integer() | {integer(), map()}) ->
    integer() | {integer(), map()}.
from_internal_qos(not_allowed) ->
    128;
from_internal_qos(V) when is_integer(V) ->
    V;
from_internal_qos({QoS, Opts}) when
    is_integer(QoS),
    is_map(Opts)
->
    {QoS, Opts}.

-spec enc_topic(topic()) -> binary().
enc_topic(Topic) ->
    iolist_to_binary(Topic).

-ifdef(TEST).
auth_error_user_properties_test_() ->
    UserProperties = [{<<"reason">>, <<"denied">>}, {<<"reason">>, <<"try later">>}, {<<>>, <<>>}],
    [
        begin
            Encoded = [
                [
                    {<<"key">>, maybe_b64encode(Key, Opts)},
                    {<<"val">>, maybe_b64encode(Value, Opts)}
                ]
             || {Key, Value} <- UserProperties
            ],
            Decoded = [
                {<<"result">>, [
                    {<<"error">>, [
                        {<<"reason_code">>, 16#87},
                        {<<"reason_string">>, <<"rejected">>},
                        {<<"user_properties">>, Encoded}
                    ]}
                ]}
            ],
            ?_assertEqual(
                {decoded_error, #{
                    reason_code => ?NOT_AUTHORIZED,
                    reason_string => <<"rejected">>,
                    user_properties => UserProperties
                }},
                handle_response(Hook, Decoded, Opts)
            )
        end
     || Hook <- [on_auth_m5, on_reauth_m5],
        Opts <- [#{}, #{base64 => true}, #{base64 => false}]
    ].

parse_max_age_test() ->
    ?assertEqual(undefined, parse_max_age([])),
    ?assertEqual({error, badarg}, parse_max_age([<<"max-age=">>])),
    ?assertEqual({error, badarg}, parse_max_age([<<"max-age=x">>])),
    ?assertEqual(45, parse_max_age([<<"max-age=45">>])),
    ?assertEqual(45, parse_max_age([<<"public">>, <<"max-age=45">>])).

parse_cache_control_test() ->
    ?assertEqual(#{max_age => 45}, parse_cache_control(<<"max-age=45">>)),
    ?assertEqual(#{max_age => 45}, parse_cache_control(<<"  max-age=45,sthelse">>)),
    ?assertEqual(#{max_age => 45}, parse_cache_control(<<"public, MAX-AGE=45">>)),
    ?assertEqual(#{}, parse_cache_control(<<"max-age=0">>)),
    ?assertEqual(#{}, parse_cache_control(<<"no-store, max-age=45">>)),
    ?assertEqual(#{}, parse_cache_control(<<"no-cache, max-age=45">>)).
-endif.
