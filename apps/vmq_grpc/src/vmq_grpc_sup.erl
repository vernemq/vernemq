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

-module(vmq_grpc_sup).

-include_lib("kernel/include/logger.hrl").

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    case supervisor:start_link({local, ?MODULE}, ?MODULE, []) of
        {ok, _} = Ret ->
            %% Before the plugin's hooks can be called
            lists:foreach(fun register_hook/1, application:get_env(vmq_grpc, user_hooks, [])),
            Ret;
        Error ->
            Error
    end.

init([]) ->
    ok = vmq_grpc_metrics:init(),
    ok = vmq_grpc_client:init(),
    ok = vmq_grpc_notifier:init(),
    ok = vmq_grpc_registry:init(),
    SupFlags = #{strategy => one_for_one, intensity => 5, period => 10},
    Children = [
        #{
            id => vmq_grpc_endpoints_sup,
            start => {vmq_grpc_endpoints_sup, start_link, []},
            type => supervisor
        },
        #{id => vmq_grpc_registry, start => {vmq_grpc_registry, start_link, []}}
    ],
    {ok, {SupFlags, Children}}.

register_hook({Name, #{hook := Hook, endpoint := Endpoint, options := Opts}}) ->
    case vmq_grpc_registry:register_endpoint(Endpoint, Hook, Opts) of
        ok ->
            ok;
        {error, Reason} ->
            ?LOG_ERROR("failed to register the ~p gRPC hook ~p ~s due to ~p", [
                Name, Hook, Endpoint, Reason
            ])
    end.
