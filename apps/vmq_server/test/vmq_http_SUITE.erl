-module(vmq_http_SUITE).
-export([
         init_per_suite/1,
         end_per_suite/1,
         init_per_testcase/2,
         end_per_testcase/2,
         all/0
        ]).

-export([
          simple_healthcheck_test/1,
          default_http_api_disabled_test/1
         ]).

init_per_suite(_Config) ->
    cover:start(),
    _Config.

end_per_suite(_Config) ->
    _Config.

init_per_testcase(_Case, Config) ->
    vmq_test_utils:setup(),
    vmq_server_cmd:set_config(allow_anonymous, true),
    Config.

end_per_testcase(_, Config) ->
    vmq_test_utils:teardown(),
    Config.

all() ->
    [simple_healthcheck_test,
     default_http_api_disabled_test].

simple_healthcheck_test(_) ->
    %% we have to setup the listener here, because vmq_test_utils is overriding
    %% the default set in vmq_server.app.src
    Port = 18888,
    vmq_server_cmd:listener_start(Port, [{http, true},
                                         {config_mod, vmq_health_http},
                                         {config_fun, routes}]),
    application:ensure_all_started(inets),
    BaseUrl = "http://localhost:" ++ integer_to_list(Port),
    {ok, {_Status, _Headers, Body}} = httpc:request(BaseUrl ++ "/health"),
    JsonResponse = vmq_json:decode(list_to_binary(Body), [return_maps, {labels, binary}]),
    <<"OK">> = maps:get(<<"status">>, JsonResponse),
    {ok, {_ReadyStatus, _ReadyHeaders, ReadyBody}} =
        httpc:request(BaseUrl ++ "/health/ready"),
    ReadyResponse = vmq_json:decode(list_to_binary(ReadyBody), [return_maps, {labels, binary}]),
    <<"OK">> = maps:get(<<"status">>, ReadyResponse).
    <<"OK">> = maps:get(<<"status">>, JsonResponse).

default_http_api_disabled_test(_) ->
    HttpModules = default_http_modules(),
    false = lists:member(vmq_http_mgmt_api, HttpModules),
    false = lists:member(vmq_http_v2_api, HttpModules),
    application:set_env(vmq_server, http_modules, HttpModules),
    Port = vmq_test_utils:get_free_port(),
    vmq_server_cmd:listener_start(Port, [{http, true},
                                         {config_mod, vmq_http_config},
                                         {config_fun, config},
                                         {http_modules, ""}]),
    application:ensure_all_started(inets),
    BaseUrl = "http://localhost:" ++ integer_to_list(Port),
    {ok, {{_, 200, _}, _, _}} = httpc:request(BaseUrl ++ "/health"),
    {ok, {{_, 404, _}, _, _}} = httpc:request(BaseUrl ++ "/api/v1/status"),
    {ok, {{_, 404, _}, _, _}} = httpc:request(BaseUrl ++ "/api/v2/show").

default_http_modules() ->
    SchemaFile = filename:join(code:priv_dir(vmq_server), "vmq_server.schema"),
    Schema = cuttlefish_schema:files([SchemaFile]),
    Conf = [{["metadata_plugin"], "vmq_swc"},
            {["listener", "max_connections"], "10000"},
            {["listener", "nr_of_acceptors"], "100"}],
    Generated = cuttlefish_generator:map(Schema, Conf),
    proplists:get_value(http_modules, proplists:get_value(vmq_server, Generated)).
