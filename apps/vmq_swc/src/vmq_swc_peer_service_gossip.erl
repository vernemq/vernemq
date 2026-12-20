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

-define(DEFAULT_GOSSIP_INTERVAL, 15000).
-define(DEFAULT_FAST_GOSSIP_INTERVAL, 2000).
-define(DEFAULT_FAST_GOSSIP_DURATION, 30000).

-record(state, {
    mode = normal :: normal | fast,
    timer_ref :: reference() | undefined,
    fast_deadline = 0 :: integer()
}).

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
    gen_server:cast(?MODULE, {receive_state, PeerState}).

%%%===============================================================
%%% gen_server callbacks
%%%===============================================================

init([]) ->
    TimerRef = schedule_gossip(normal),
    {ok, #state{timer_ref = TimerRef}}.

handle_call(stop, _From, State) ->
    {stop, normal, ok, State};
handle_call(send_state, _From, State) ->
    {ok, LocalState} = vmq_swc_peer_service_manager:get_local_state(),
    {reply, {ok, LocalState}, State};
handle_call({receive_state, PeerState}, _From, State) ->
    {Merged, NewState} = merge_state(PeerState, State),
    {reply, {ok, Merged}, NewState}.

handle_cast({receive_state, PeerState}, State) ->
    {_, NewState} = merge_state(PeerState, State),
    {noreply, NewState}.

merge_state(PeerState, State) ->
    {ok, Local} = vmq_swc_peer_service_manager:get_local_state(),
    Merged = riak_dt_orswot:merge(PeerState, Local),
    case riak_dt_orswot:equal(Merged, Local) of
        true ->
            {Local, State};
        false ->
            vmq_swc_peer_service_manager:update_state(Merged),
            vmq_swc_peer_service_events:update(Merged),
            %% Older peers only understand receive_state. Each peer decides
            %% locally whether a merge actually changed its membership.
            case riak_dt_orswot:value(Merged) =:= riak_dt_orswot:value(Local) of
                true -> {Merged, State};
                false -> {Merged, enter_fast_mode(State)}
            end
    end.

handle_info({timeout, Ref, gossip}, #state{timer_ref = Ref, mode = fast} = State) ->
    case erlang:monotonic_time(millisecond) < State#state.fast_deadline of
        true ->
            _ = do_gossip_all(),
            {noreply, State#state{timer_ref = schedule_gossip(fast)}};
        false ->
            _ = do_gossip(),
            {noreply, #state{timer_ref = schedule_gossip(normal)}}
    end;
handle_info({timeout, Ref, gossip}, #state{timer_ref = Ref} = State) ->
    _ = do_gossip(),
    {noreply, State#state{timer_ref = schedule_gossip(normal)}};
handle_info({timeout, _, gossip}, State) ->
    %% An earlier timer may already have sent its message when cancelled.
    {noreply, State};
handle_info(gossip, State) ->
    %% A timer scheduled before a hot upgrade.
    {noreply, State};
handle_info(Info, State) ->
    ?LOG_INFO("Unexpected: ~p,~p.~n", [Info, State]),
    {noreply, State}.

terminate(_Reason, _State) ->
    ?LOG_INFO("terminate ~p, ~p.~n", [_Reason, _State]),
    {ok, _State}.

code_change(_OldVsn, [], _Extra) ->
    TimerRef = schedule_gossip(normal),
    {ok, #state{timer_ref = TimerRef}};
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%===============================================================
%%% private functions
%%%===============================================================

enter_fast_mode(#state{timer_ref = OldTimerRef} = State) ->
    _ = erlang:cancel_timer(OldTimerRef),
    _ = do_gossip_all(),
    Deadline = erlang:monotonic_time(millisecond) + fast_gossip_duration(),
    TimerRef = schedule_gossip(fast),
    State#state{mode = fast, timer_ref = TimerRef, fast_deadline = Deadline}.

%% @doc send local state to all peers
do_gossip_all() ->
    {ok, Local} = vmq_swc_peer_service_manager:get_local_state(),
    case get_peers(Local) of
        [] ->
            {error, singleton};
        Peers ->
            _ = [gen_server:cast({?MODULE, P}, {receive_state, Local}) || P <- Peers],
            ok
    end.

%% @doc initiate gossip to a single random peer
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
    [X || X <- Members, X /= node()].

%% @doc return random peer from nodelist
random_peer(Peers) ->
    Idx = rand:uniform(length(Peers)),
    Peer = lists:nth(Idx, Peers),
    {ok, Peer}.

schedule_gossip(normal) ->
    erlang:start_timer(gossip_interval(), self(), gossip);
schedule_gossip(fast) ->
    erlang:start_timer(fast_gossip_interval(), self(), gossip).

gossip_interval() ->
    application:get_env(vmq_swc, gossip_interval, ?DEFAULT_GOSSIP_INTERVAL).

fast_gossip_interval() ->
    application:get_env(vmq_swc, fast_gossip_interval, ?DEFAULT_FAST_GOSSIP_INTERVAL).

fast_gossip_duration() ->
    application:get_env(vmq_swc, fast_gossip_duration, ?DEFAULT_FAST_GOSSIP_DURATION).
