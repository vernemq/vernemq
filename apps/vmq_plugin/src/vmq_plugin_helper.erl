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

-module(vmq_plugin_helper).

-include("vmq_plugin.hrl").

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

-export([
    all/2,
    all_till_ok/2,
    all_till_ok/3,
    all_till_ok/4,
    all_till_ok_with_owner/2,
    all_till_ok_with_owner/3,
    all_till_ok_with_owner/4,
    call_owner/2,
    owner_active/3,
    filter_hooks/2
]).

all(Hooks, Params) ->
    all(Hooks, Params, []).

all([{compat, Hook, CompatMod, CompatFun, Module, Fun} | Rest], Params, Acc) ->
    Res = apply(CompatMod, CompatFun, [Hook, Module, Fun, Params]),
    all(Rest, Params, [Res | Acc]);
all([{Module, Fun} | Rest], Params, Acc) ->
    Res = apply(Module, Fun, Params),
    all(Rest, Params, [Res | Acc]);
all([], _, Acc) ->
    lists:reverse(Acc).

all_till_ok([{Module, Fun} | Rest], Params) ->
    case apply(Module, Fun, Params) of
        ok -> ok;
        {ok, V} -> {ok, V};
        {error, Error} -> {error, Error};
        next -> all_till_ok(Rest, Params);
        E -> {error, E}
    end;
all_till_ok([{compat, Hook, CompatMod, CompatFun, Module, Fun} | Rest], Params) ->
    case apply(CompatMod, CompatFun, [Hook, Module, Fun, Params]) of
        ok -> ok;
        {ok, V} -> {ok, V};
        {error, Error} -> {error, Error};
        next -> all_till_ok(Rest, Params);
        E -> {error, E}
    end;
all_till_ok([{_Plugin, Module, Fun} | Rest], Params) ->
    case apply(Module, Fun, Params) of
        ok -> ok;
        {ok, V} -> {ok, V};
        {error, Error} -> {error, Error};
        next -> all_till_ok(Rest, Params);
        E -> {error, E}
    end;
all_till_ok([{compat, Hook, CompatMod, CompatFun, _Plugin, Module, Fun} | Rest], Params) ->
    case apply(CompatMod, CompatFun, [Hook, Module, Fun, Params]) of
        ok -> ok;
        {ok, V} -> {ok, V};
        {error, Error} -> {error, Error};
        next -> all_till_ok(Rest, Params);
        E -> {error, E}
    end;
all_till_ok([], _) ->
    {error, plugin_chain_exhausted}.

all_till_ok(Hooks, Params, Plugins) ->
    all_till_ok(filter_hooks(Hooks, Plugins), Params).

all_till_ok(Hooks, Params, Plugins, NonMatchingResponse) ->
    case all_till_ok(Hooks, Params, Plugins) of
        {error, plugin_chain_exhausted} -> NonMatchingResponse;
        Res -> Res
    end.

all_till_ok_with_owner([Owner | Rest], Params) ->
    case call_owner(Owner, Params) of
        next -> all_till_ok_with_owner(Rest, Params);
        Response -> {selected, Owner, Response}
    end;
all_till_ok_with_owner([], _) ->
    {error, plugin_chain_exhausted}.

all_till_ok_with_owner(Hooks, Params, Plugins) ->
    all_till_ok_with_owner(filter_hooks(Hooks, Plugins), Params).

all_till_ok_with_owner(Hooks, Params, Plugins, NonMatchingResponse) ->
    case all_till_ok_with_owner(Hooks, Params, Plugins) of
        {error, plugin_chain_exhausted} -> NonMatchingResponse;
        Res -> Res
    end.

call_owner(Owner, Params) ->
    try call_owner_(Owner, Params) of
        ok -> ok;
        {ok, _} = Response -> Response;
        {error, _} = Response -> Response;
        next -> next;
        Other -> {error, Other}
    catch
        Class:Reason -> {error, {plugin_call_failed, Class, Reason}}
    end.

call_owner_({Plugin, Module, Fun}, Params) when is_atom(Plugin) ->
    apply(Module, Fun, Params);
call_owner_({compat, Hook, CompatMod, CompatFun, Plugin, Module, Fun}, Params) when
    is_atom(Plugin)
->
    apply(CompatMod, CompatFun, [Hook, Module, Fun, Params]).

owner_active(Hook, {Plugin, Module, Fun}, Arity) ->
    lists:any(
        fun(
            #hook{
                name = Hook0,
                plugin = Plugin0,
                module = Module0,
                function = Fun0,
                arity = Arity0
            }
        ) ->
            Hook0 =:= Hook andalso
                Plugin0 =:= Plugin andalso
                Module0 =:= Module andalso
                Fun0 =:= Fun andalso
                Arity0 =:= Arity
        end,
        active_hooks()
    );
owner_active(
    Hook,
    {compat, OriginalHook, CompatMod, CompatFun, Plugin, Module, Fun},
    Arity
) ->
    lists:any(
        fun(
            #hook{
                name = OriginalHook0,
                plugin = Plugin0,
                module = Module0,
                function = Fun0,
                compat = {Hook0, CompatMod0, CompatFun0, Arity0}
            }
        ) ->
            OriginalHook0 =:= OriginalHook andalso
                Module0 =:= Module andalso
                Fun0 =:= Fun andalso
                Hook0 =:= Hook andalso
                CompatMod0 =:= CompatMod andalso
                CompatFun0 =:= CompatFun andalso
                Arity0 =:= Arity andalso
                Plugin0 =:= Plugin
        end,
        active_hooks()
    );
owner_active(_Hook, _Owner, _Arity) ->
    false.

active_hooks() ->
    lists:flatmap(
        fun
            ({module, _Name, Options}) ->
                proplists:get_value(hooks, Options, []);
            ({application, _Name, Options}) ->
                proplists:get_value(hooks, Options, [])
        end,
        vmq_plugin:info(raw)
    ).

filter_hooks(Hooks, Plugins) ->
    lists:flatmap(
        fun(Plugin) ->
            lists:filter(
                fun
                    ({Plugin0, _, _}) -> Plugin0 =:= Plugin;
                    ({compat, _, _, _, Plugin0, _, _}) -> Plugin0 =:= Plugin;
                    (_) -> false
                end,
                Hooks
            )
        end,
        Plugins
    ).

-ifdef(TEST).
filter_hooks_preserves_configured_plugin_order_test() ->
    Hooks = [
        {plugin_a, mod_a, fun_a},
        {plugin_b, mod_b, fun_b},
        {plugin_a, mod_a, fun_a2}
    ],
    ?assertEqual(
        [
            {plugin_b, mod_b, fun_b},
            {plugin_a, mod_a, fun_a},
            {plugin_a, mod_a, fun_a2}
        ],
        filter_hooks(Hooks, [plugin_b, plugin_a])
    ).

all_till_ok_filtered_returns_non_matching_response_test() ->
    ?assertEqual(
        {error, no_match},
        all_till_ok([], [], [plugin_a], {error, no_match})
    ).
-endif.
