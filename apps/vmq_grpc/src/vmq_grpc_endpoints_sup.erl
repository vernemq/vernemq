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

%% @doc Supervises the connections and the notifiers of all endpoints.
-module(vmq_grpc_endpoints_sup).

-behaviour(supervisor).

-export([start_link/0, start_endpoint/1, stop_endpoint/1]).
-export([start_endpoint_link/1, init/1]).

-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, all).

-spec start_endpoint(vmq_grpc_endpoint:url()) -> ok | {error, term()}.
start_endpoint(Url) ->
    Spec = #{id => Url, start => {?MODULE, start_endpoint_link, [Url]}, type => supervisor},
    case supervisor:start_child(?MODULE, Spec) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok;
        {error, _} = Error -> Error
    end.

-spec stop_endpoint(vmq_grpc_endpoint:url()) -> ok.
stop_endpoint(Url) ->
    _ = supervisor:terminate_child(?MODULE, Url),
    _ = supervisor:delete_child(?MODULE, Url),
    vmq_grpc_notifier:forget(Url).

-spec start_endpoint_link(vmq_grpc_endpoint:url()) -> {ok, pid()} | ignore | {error, term()}.
start_endpoint_link(Url) ->
    supervisor:start_link(?MODULE, {endpoint, Url}).

init(all) ->
    {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, []}};
init({endpoint, Url}) ->
    Children = [
        %% a connection attempt to a dead host shouldn't hold up the shutdown
        #{id => {Module, Idx}, start => {Module, start_link, [Url, Idx]}, shutdown => 500}
     || Module <- [vmq_grpc_conn, vmq_grpc_notifier],
        Idx <- lists:seq(1, vmq_grpc_client:pool_size())
    ],
    {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, Children}}.
