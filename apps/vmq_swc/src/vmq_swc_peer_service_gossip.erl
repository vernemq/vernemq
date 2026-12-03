%% -------------------------------------------------------------------
%%
%% Copyright (c) 2014 Helium Systems, Inc.  All Rights Reserved.
%% Copyright 2018-2024 Octavo Labs/VerneMQ (https://vernemq.com/)
%% and Individual Contributors.
%% This file is provided to you under the Apache License,
%% Version 2.0 (the "License"); you may not use this file
%% except in compliance with the License.  You may obtain
%% a copy of the License at
%%
%%   http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing,
%% software distributed under the License is distributed on an
%% "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
%% KIND, either express or implied.  See the License for the
%% specific language governing permissions and limitations
%% under the License.
%%
%% -------------------------------------------------------------------

-module(vmq_swc_peer_service_gossip).
-include_lib("kernel/include/logger.hrl").

-behavior(gen_server).

-define(GOSSIP_INTERVAL, 15000).

-export([start_link/0, stop/0]).
-export([receive_state/1]).
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

%%%==================================================================
%%% gen_server api
%%%==================================================================

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

stop() ->
    gen_server:call(?MODULE, stop).

receive_state(PeerState) ->
    gen_server:cast(?MODULE, {process_state, PeerState}).

%%%===============================================================
%%% gen_server callbacks
%%%===============================================================

init([]) ->
    erlang:send_after(?GOSSIP_INTERVAL, ?MODULE, gossip),
    {ok, []}.

handle_call(stop, _From, State) ->
    {stop, normal, State};
handle_call(send_state, _From, State) ->
    {ok, LocalState} = vmq_swc_peer_service_manager:get_local_state(),
    {reply, {ok, LocalState}, State};
handle_call({receive_state, PeerState}, _From, State) ->
    Merged = merge_state(PeerState),
    {reply, {ok, Merged}, State}.

handle_cast({receive_state, PeerState}, State) ->
    _ = merge_state(PeerState),
    {noreply, State}.

merge_state(PeerState) ->
    {ok, LocalState} = vmq_swc_peer_service_manager:get_local_state(),
    case riak_dt_orswot:equal(PeerState, LocalState) of
        true ->
            LocalState;
        false ->
            Merged = riak_dt_orswot:merge(PeerState, LocalState),
            vmq_swc_peer_service_manager:update_state(Merged),
            vmq_swc_peer_service_events:update(Merged),
            Merged
    end.

handle_info(gossip, State) ->
    _ = do_gossip(),
    erlang:send_after(?GOSSIP_INTERVAL, self(), gossip),
    {noreply, State};
handle_info(_Info, State) ->
    ?LOG_INFO("Unexpected: ~p,~p.~n", [_Info, State]),
    {noreply, State}.

terminate(_Reason, _State) ->
    ?LOG_INFO("terminate ~p, ~p.~n", [_Reason, _State]),
    {ok, _State}.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===============================================================
%%% private functions
%%%===============================================================

%% @doc initiate gossip on local node
do_gossip() ->
    {ok, Local} = vmq_swc_peer_service_manager:get_local_state(),
    case get_peers(Local) of
        [] ->
            {error, singleton};
        Peers ->
            {ok, Peer} = random_peer(Peers),
            gen_server:cast({?MODULE, Peer}, {receive_state, Local})
    end.

%% @doc returns a list of peer nodes
get_peers(Local) ->
    Members = riak_dt_orswot:value(Local),
    Peers = [X || X <- Members, X /= node()],
    Peers.

%% @doc return random peer from nodelist
random_peer(Peers) ->
    Idx = rand:uniform(length(Peers)),
    Peer = lists:nth(Idx, Peers),
    {ok, Peer}.
