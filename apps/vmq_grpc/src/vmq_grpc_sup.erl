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

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    ok = vmq_grpc_metrics:init(),
    ok = vmq_grpc_client:init(),
    ok = vmq_grpc_plugin:init(),
    PoolSize = application:get_env(vmq_grpc, pool_size, 8),
    Connections = [
        #{id => {vmq_grpc_conn, Idx}, start => {vmq_grpc_conn, start_link, [Idx]}}
     || Idx <- lists:seq(1, PoolSize)
    ],
    %% The provider process comes last: it is then terminated first, while there
    %% still are connections to send `OnProviderUnloaded' over.
    Provider = #{id => vmq_grpc_provider, start => {vmq_grpc_provider, start_link, []}},
    SupFlags = #{strategy => one_for_one, intensity => 10, period => 10},
    {ok, {SupFlags, Connections ++ [Provider]}}.
