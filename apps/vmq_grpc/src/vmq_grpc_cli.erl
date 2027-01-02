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

-module(vmq_grpc_cli).

-include_lib("kernel/include/logger.hrl").

-behaviour(clique_handler).

-export([register_cli/0]).

-spec register_cli() -> ok.
register_cli() ->
    clique:register_usage(["vmq-admin", "grpc"], grpc_usage()),
    clique:register_usage(["vmq-admin", "grpc", "show"], show_usage()),
    clique:register_usage(["vmq-admin", "grpc", "register"], register_usage()),
    clique:register_usage(["vmq-admin", "grpc", "deregister"], deregister_usage()),
    show_cmd(),
    register_cmd(),
    deregister_cmd(),
    ok.

show_cmd() ->
    Callback =
        fun
            (_, [], []) ->
                Table =
                    [
                        [
                            {hook, Hook},
                            {endpoint, binary_to_list(Url)},
                            {connections, vmq_grpc_client:connections(Url)},
                            {response_timeout, maps:get(response_timeout, Opts, '')},
                            {on_error, maps:get(on_error, Opts, '')},
                            {no_payload, maps:get(no_payload, Opts, '')},
                            {topics, topics(maps:get(topics, Opts, []))}
                        ]
                     || {Hook, Endpoints} <- vmq_grpc_registry:all_hooks(),
                        {Url, Opts} <- Endpoints
                    ],
                [clique_status:table(Table)];
            (_, _, _) ->
                usage(show_usage())
        end,
    clique:register_command(["vmq-admin", "grpc", "show"], [], [], Callback).

topics(Filters) ->
    lists:flatten(
        lists:join(",", [binary_to_list(iolist_to_binary(vmq_topic:unword(F))) || F <- Filters])
    ).

register_cmd() ->
    FlagSpecs = [
        {response_timeout, [
            {longname, "response_timeout"},
            {typecast, fun(Val) ->
                try
                    list_to_integer(Val)
                catch
                    error:badarg -> {error, {invalid_flag_value, {response_timeout, Val}}}
                end
            end}
        ]},
        {on_error, [
            {longname, "on_error"},
            {typecast, fun
                ("deny") -> deny;
                ("next") -> next;
                (Val) -> {error, {invalid_flag_value, {on_error, Val}}}
            end}
        ]},
        {no_payload, [
            {longname, "no_payload"},
            {typecast, fun
                ("true") -> true;
                ("false") -> false;
                (Val) -> {error, {invalid_flag_value, {no_payload, Val}}}
            end}
        ]},
        {topics, [
            {longname, "topics"},
            {typecast, fun(Val) -> string:lexemes(Val, ",") end}
        ]}
    ],
    Callback =
        fun
            (_, [_, _] = Keys, Flags) ->
                {hook, Hook} = lists:keyfind(hook, 1, Keys),
                {endpoint, Endpoint} = lists:keyfind(endpoint, 1, Keys),
                result(
                    register,
                    vmq_grpc_registry:register_endpoint(Endpoint, Hook, maps:from_list(Flags))
                );
            (_, _, _) ->
                usage(register_usage())
        end,
    clique:register_command(["vmq-admin", "grpc", "register"], key_specs(), FlagSpecs, Callback).

deregister_cmd() ->
    Callback =
        fun
            (_, [_, _] = Keys, []) ->
                {hook, Hook} = lists:keyfind(hook, 1, Keys),
                {endpoint, Endpoint} = lists:keyfind(endpoint, 1, Keys),
                result(deregister, vmq_grpc_registry:deregister_endpoint(Endpoint, Hook));
            (_, _, _) ->
                usage(deregister_usage())
        end,
    clique:register_command(["vmq-admin", "grpc", "deregister"], key_specs(), [], Callback).

result(_Action, ok) ->
    [clique_status:text("Done")];
result(Action, {error, Reason}) ->
    ?LOG_WARNING("can't ~p gRPC endpoint due to ~p", [Action, Reason]),
    Text = io_lib:format("can't ~p endpoint due to '~p'", [Action, Reason]),
    [clique_status:alert([clique_status:text(Text)])].

usage(Usage) ->
    [clique_status:alert([clique_status:text(Usage)])].

key_specs() ->
    [
        {hook, [
            {typecast, fun(Hook) ->
                case [H || H <- vmq_grpc_registry:hooks(), atom_to_list(H) =:= Hook] of
                    [H] -> H;
                    [] -> {error, {invalid_value, Hook}}
                end
            end}
        ]},
        {endpoint, [
            {typecast, fun(Endpoint) ->
                case vmq_grpc_endpoint:normalize(Endpoint) of
                    {ok, Url} -> Url;
                    {error, _} -> {error, {invalid_value, Endpoint}}
                end
            end}
        ]}
    ].

grpc_usage() ->
    [
        "vmq-admin grpc <sub-command>\n\n",
        "  Manage the hooks which call gRPC endpoints.\n\n",
        "  Sub-commands:\n",
        "    show        Show all registered hooks\n",
        "    register    Register an endpoint for a hook\n",
        "    deregister  Deregister an endpoint for a hook\n\n",
        "  Use --help after a sub-command for more details.\n"
    ].

show_usage() ->
    [
        "vmq-admin grpc show\n\n",
        "  Shows the registered hooks, and the number of established connections\n",
        "  to their endpoints.\n\n"
    ].

register_usage() ->
    [
        "vmq-admin grpc register hook=<Hook> endpoint=<Url>\n\n",
        "  Registers a gRPC endpoint, like http://host:port or https://host:port,\n",
        "  for a hook. This is lost when the node restarts. To keep it, add it to\n",
        "  vernemq.conf.\n\n",
        "  --response_timeout=TimeoutInMilliseconds\n",
        "     How long to wait for a decision. Defaults to 5000 milliseconds.\n",
        "     Only for the auth_on_* hooks.\n",
        "  --on_error=<deny|next>\n",
        "     Whether to deny it if a call fails, or to leave the decision to the\n",
        "     next plugin. Defaults to deny. Only for the auth_on_* hooks.\n",
        "  --no_payload=<true|false>\n",
        "     Whether to leave out the payload of messages. Defaults to false.\n",
        "     Only for hooks with a message.\n",
        "  --topics=<Filter,Filter,...>\n",
        "     Only call the endpoint for messages whose topic matches one of the\n",
        "     filters. Defaults to all topics. Only for hooks with a message.\n\n"
    ].

deregister_usage() ->
    [
        "vmq-admin grpc deregister hook=<Hook> endpoint=<Url>\n\n",
        "  Deregisters a gRPC endpoint for a hook.\n\n"
    ].
