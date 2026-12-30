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

%% @doc Which hooks call which endpoints.
%%
%% As with vmq_webhooks, a hook can have several endpoints, which are called in
%% the order in which they were registered. The connections to an endpoint are
%% opened for its first hook, and closed with its last one.
%% @end
-module(vmq_grpc_registry).

-behaviour(gen_server).

-export([
    init/0,
    start_link/0,
    register_endpoint/3,
    deregister_endpoint/2,
    endpoints/1,
    all_hooks/0,
    hooks/0,
    decisions/0,
    default_opts/1
]).

-export([init/1, handle_call/3, handle_cast/2]).

-define(TBL, ?MODULE).

-type opts() :: #{
    %% for the hooks which decide something
    response_timeout => pos_integer(),
    on_error => deny | next,
    %% for the hooks with a message
    no_payload => boolean(),
    topics => [[binary()]]
}.
-export_type([opts/0]).

%% @doc The table belongs to the supervisor, and survives a crash of the server.
-spec init() -> ok.
init() ->
    ?TBL = ets:new(?TBL, [public, ordered_set, named_table, {read_concurrency, true}]),
    ok.

-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc `topics' are given as strings, such as "sensors/#".
-spec register_endpoint(string() | binary(), atom(), map()) -> ok | {error, term()}.
register_endpoint(Endpoint, Hook, Opts) ->
    maybe
        true ?= lists:member(Hook, hooks()) orelse {error, unknown_hook},
        {ok, Url} ?= vmq_grpc_endpoint:normalize(Endpoint),
        {ok, Opts1} ?= check_opts(Hook, Opts),
        gen_server:call(?MODULE, {register, Url, Hook, Opts1}, infinity)
    end.

-spec deregister_endpoint(string() | binary(), atom()) -> ok | {error, term()}.
deregister_endpoint(Endpoint, Hook) ->
    maybe
        {ok, Url} ?= vmq_grpc_endpoint:normalize(Endpoint),
        gen_server:call(?MODULE, {deregister, Url, Hook}, infinity)
    end.

-spec endpoints(atom()) -> [{vmq_grpc_endpoint:url(), opts()}].
endpoints(Hook) ->
    try
        ets:lookup_element(?TBL, Hook, 2, [])
    catch
        %% the plugin is being stopped
        error:badarg -> []
    end.

-spec all_hooks() -> [{atom(), [{vmq_grpc_endpoint:url(), opts()}]}].
all_hooks() ->
    ets:tab2list(?TBL).

-spec hooks() -> [atom()].
hooks() ->
    decisions() ++ notifications().

%% @doc The hooks for which the session waits.
-spec decisions() -> [atom()].
decisions() ->
    [
        auth_on_register,
        auth_on_publish,
        auth_on_subscribe,
        auth_on_register_m5,
        auth_on_publish_m5,
        auth_on_subscribe_m5
    ].

notifications() ->
    [
        on_register,
        on_publish,
        on_subscribe,
        on_register_m5,
        on_publish_m5,
        on_subscribe_m5,
        on_topic_unsubscribed,
        on_offline_message,
        on_message_drop,
        on_client_wakeup,
        on_client_offline,
        on_client_gone,
        on_session_expired
    ].

has_message(Hook) ->
    lists:member(Hook, [
        auth_on_publish,
        auth_on_publish_m5,
        on_publish,
        on_publish_m5,
        on_offline_message,
        on_message_drop
    ]).

%%%===================================================================
%%% Options
%%%===================================================================
%% @doc The options which a hook has.
-spec default_opts(atom()) -> opts().
default_opts(Hook) ->
    Decision =
        case lists:member(Hook, decisions()) of
            true -> #{response_timeout => 5000, on_error => deny};
            false -> #{}
        end,
    case has_message(Hook) of
        true -> Decision#{no_payload => false, topics => []};
        false -> Decision
    end.

check_opts(Hook, Opts) ->
    Defaults = default_opts(Hook),
    maybe
        [] ?= maps:keys(maps:without(maps:keys(Defaults), Opts)),
        [] ?= [K || K := V <- Opts, not is_valid(K, V)],
        {ok, parse_topics(maps:merge(Defaults, Opts))}
    else
        [Opt | _] -> {error, {invalid_option, Opt}}
    end.

is_valid(response_timeout, V) -> is_integer(V) andalso V > 0;
is_valid(on_error, V) -> V =:= deny orelse V =:= next;
is_valid(no_payload, V) -> is_boolean(V);
is_valid(topics, V) -> is_list(V) andalso lists:all(fun is_filter/1, V).

is_filter(Filter) ->
    case vmq_topic:validate_topic(subscribe, iolist_to_binary(Filter)) of
        {ok, [<<"$share">> | _]} -> false;
        {ok, _} -> true;
        {error, _} -> false
    end.

parse_topics(#{topics := Topics} = Opts) ->
    Opts#{topics => [vmq_topic:word(iolist_to_binary(T)) || T <- Topics]};
parse_topics(Opts) ->
    Opts.

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================
init([]) ->
    {ok, []}.

handle_call({register, Url, Hook, Opts}, _From, State) ->
    Endpoints = endpoints(Hook),
    Reply =
        maybe
            false ?= lists:keymember(Url, 1, Endpoints),
            ok ?= vmq_grpc_endpoints_sup:start_endpoint(Url),
            true = ets:insert(?TBL, {Hook, Endpoints ++ [{Url, Opts}]}),
            ok
        else
            true -> {error, already_registered};
            {error, _} = Error -> Error
        end,
    {reply, Reply, State};
handle_call({deregister, Url, Hook}, _From, State) ->
    Endpoints = endpoints(Hook),
    Reply =
        case lists:keymember(Url, 1, Endpoints) of
            true ->
                case lists:keydelete(Url, 1, Endpoints) of
                    [] -> ets:delete(?TBL, Hook);
                    Rest -> ets:insert(?TBL, {Hook, Rest})
                end,
                IsUsed = lists:any(fun({_, E}) -> lists:keymember(Url, 1, E) end, all_hooks()),
                _ = [vmq_grpc_endpoints_sup:stop_endpoint(Url) || not IsUsed],
                ok;
            false ->
                {error, not_found}
        end,
    {reply, Reply, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.
