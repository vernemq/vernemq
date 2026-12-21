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

-module(vmq_server_app).

-behaviour(application).
-include_lib("kernel/include/logger.hrl").

%% Application callbacks
-export([start/2, prep_stop/1, stop/1]).

%% ===================================================================
%% Application callbacks
%% ===================================================================

-spec start(_, _) -> {'error', _} | {'ok', pid()} | {'ok', pid(), _}.
start(_StartType, _StartArgs) ->
    ok = ensure_started(vmq_metadata:start()),
    ok = ensure_started(vmq_message_store:start()),
    maybe_update_nodetool(),
    case vmq_server_sup:start_link() of
        {error, _} = E ->
            E;
        R ->
            %% we'll wait for some millis, this
            %% enables the vmq_plugin mechanism to be prepared...
            %% vmq_plugin_mgr waits for the 'vmq_server_sup' process
            %% to be registered.
            timer:sleep(500),
            vmq_server_cli:init_registry(),
            start_user_plugins(),
            vmq_config:configure_node(),
            start_listeners(),
            maybe_start_syslog(),
            R
    end.

start_listeners() ->
    Env = vmq_config:get_all_env(vmq_server),
    configure_listeners(Env, []).

configure_listeners([{listeners, _} = Item | Rest], Acc) ->
    configure_listeners(Rest, [Item | Acc]);
configure_listeners([{tcp_listen_options, _} = Item | Rest], Acc) ->
    configure_listeners(Rest, [Item | Acc]);
configure_listeners([_ | Rest], Acc) ->
    configure_listeners(Rest, Acc);
configure_listeners([], []) ->
    %% no need to reconfigure listeners
    ok;
configure_listeners([], Acc) ->
    vmq_ranch_config:reconfigure_listeners(Acc).

start_user_plugins() ->
    Plugins = application:get_env(vmq_server, user_plugins, []),
    [start_user_plugin(P) || P <- Plugins].

start_user_plugin(
    {_Order, #{
        path := Path,
        name := PluginName
    }}
) ->
    Res =
        case Path of
            undefined ->
                vmq_plugin_mgr:enable_plugin(PluginName);
            _ ->
                vmq_plugin_mgr:enable_plugin(PluginName, [{path, Path}])
        end,
    case Res of
        ok ->
            ok;
        {error, Reason} ->
            ?LOG_WARNING("could not start plugin ~p due to ~p", [PluginName, Reason])
    end.

%% OTP calls prep_stop/1 before the application's supervisor tree is
%% terminated. Stopping the listeners here lets every connection that is
%% still open run its FSM terminate/3 (which publishes a scheduled Will)
%% while the queues, registry and message store are still alive. The old
%% stop/1 below runs too late, after the tree is gone.
-spec prep_stop(_) -> any().
prep_stop(State) ->
    _ = vmq_ranch_config:stop_all_mqtt_listeners(true),
    State.

-spec stop(_) -> 'ok'.
stop(_State) ->
    ok = vmq_ranch_config:stop_all_mqtt_listeners(true),
    _ = vmq_message_store:stop(),
    _ = vmq_metadata:stop(),
    ok.

maybe_update_nodetool() ->
    case init:get_argument(proto_dist) of
        {ok, [[ProtoDist]]} ->
            Root = code:root_dir(),
            Nodetool = filename:join([
                Root, "erts-" ++ erlang:system_info(version), "bin", "nodetool"
            ]),
            case escript:extract(Nodetool, []) of
                {ok, [Shebang, Comment, _, Source]} ->
                    {ok, UpdatedScriptBin} = erlang:apply(escript, create, [
                        binary,
                        [Shebang, Comment, {emu_args, "+fnu -proto_dist " ++ ProtoDist}, Source]
                    ]),
                    try file:write_file(Nodetool, UpdatedScriptBin) of
                        ok -> ok
                    catch
                        E:R ->
                            ?LOG_INFO("Could not write nodetool due to ~p for reason ~p ~n", [
                                E, R
                            ]),
                            {error, R}
                    end;
                {error, Reason} ->
                    {error, Reason}
            end;
        error ->
            ignore
    end.

maybe_start_syslog() ->
    case application:get_env(syslog, logger, []) of
        [] -> ignore;
        _ -> application:start(syslog)
    end.

ensure_started(ok) ->
    ok;
ensure_started({error, already_enabled}) ->
    ok.
