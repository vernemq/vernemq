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

%% @doc Loads the gRPC provider, which tells the hooks it wants to be called for.
%%
%% The provider is loaded once a connection is up, and again after all
%% connections were lost, as it probably was restarted. The hooks last announced
%% remain in effect in the meantime.
%% @end
-module(vmq_grpc_provider).

-include_lib("kernel/include/logger.hrl").

-behaviour(gen_server).

-export([start_link/0, connection_up/0, connection_down/0, hooks/0, version/0]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(HOOKS, {?MODULE, hooks}).
-define(MIN_BACKOFF, 500).
-define(MAX_BACKOFF, 10000).
-define(UNLOAD_TIMEOUT, 1000).

%% Hook names to the topic filters given for them
-type hooks() :: #{atom() => [[binary()]]}.
-export_type([hooks/0]).

-record(state, {
    loaded = false :: boolean(),
    timer :: undefined | reference(),
    backoff = ?MIN_BACKOFF :: pos_integer()
}).

%%%===================================================================
%%% API
%%%===================================================================
-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec connection_up() -> ok.
connection_up() ->
    gen_server:cast(?MODULE, connection_up).

-spec connection_down() -> ok.
connection_down() ->
    gen_server:cast(?MODULE, connection_down).

%% @doc The hooks to call, `undefined' if they aren't known yet.
-spec hooks() -> undefined | hooks().
hooks() ->
    persistent_term:get(?HOOKS, undefined).

-spec version() -> binary().
version() ->
    case application:get_key(vmq_server, vsn) of
        {ok, Vsn} -> unicode:characters_to_binary(Vsn);
        undefined -> <<>>
    end.

%%%===================================================================
%%% gen_server callbacks
%%%===================================================================
init([]) ->
    process_flag(trap_exit, true),
    %% This process might have been restarted
    gen_server:cast(self(), connection_up),
    {ok, #state{}}.

handle_call(_Request, _From, State) ->
    {reply, {error, not_implemented}, State}.

handle_cast(connection_up, #state{loaded = false, timer = undefined} = State) ->
    case vmq_grpc_client:connections() of
        0 -> {noreply, State};
        _ -> {noreply, load(State)}
    end;
handle_cast(connection_down, #state{loaded = true} = State) ->
    case vmq_grpc_client:connections() of
        0 ->
            ?LOG_WARNING("all connections to the gRPC provider are down"),
            {noreply, State#state{loaded = false}};
        _ ->
            {noreply, State}
    end;
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(load, #state{loaded = false} = State) ->
    {noreply, load(State#state{timer = undefined})};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #state{loaded = Loaded}) ->
    _ = persistent_term:erase(?HOOKS),
    Deadline = erlang:monotonic_time(millisecond) + ?UNLOAD_TIMEOUT,
    _ = [vmq_grpc_client:call('provider.unloaded', self(), #{}, Deadline) || Loaded],
    ok.

%%%===================================================================
%%% Internal functions
%%%===================================================================
load(#state{backoff = Backoff} = State) ->
    case vmq_grpc_client:call('provider.loaded', self(), #{broker => broker_info()}) of
        {ok, Resp} ->
            Hooks = parse_hooks(maps:get(hooks, Resp, [])),
            persistent_term:put(?HOOKS, Hooks),
            ?LOG_INFO("gRPC provider loaded with hooks ~p", [maps:keys(Hooks)]),
            State#state{loaded = true, backoff = ?MIN_BACKOFF};
        {error, Reason} ->
            ?LOG_WARNING("can't load the gRPC provider due to ~p", [Reason]),
            State#state{
                timer = erlang:send_after(Backoff, self(), load),
                backoff = min(Backoff * 2, ?MAX_BACKOFF)
            }
    end.

broker_info() ->
    {UptimeMs, _} = erlang:statistics(wall_clock),
    #{
        version => version(),
        sysdescr => <<"VerneMQ">>,
        uptime => UptimeMs,
        datetime => list_to_binary(calendar:system_time_to_rfc3339(erlang:system_time(second)))
    }.

parse_hooks(HookSpecs) ->
    lists:foldl(
        fun(HookSpec, Acc) ->
            Name = maps:get(name, HookSpec, <<>>),
            case hook(Name) of
                {ok, Hook} ->
                    Topics = [vmq_topic:word(T) || T <- maps:get(topics, HookSpec, [])],
                    Acc#{Hook => Topics};
                error ->
                    ?LOG_WARNING(
                        "gRPC provider asks for hook ~s, which VerneMQ doesn't support", [Name]
                    ),
                    Acc
            end
        end,
        #{},
        HookSpecs
    ).

hook(Name) ->
    Supported = #{atom_to_binary(Hook) => Hook || Hook <- vmq_grpc_metrics:hooks()},
    maps:find(Name, Supported).
