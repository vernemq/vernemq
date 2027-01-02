-module(vmq_schema_SUITE).

-compile([nowarn_export_all,export_all]).
-compile(nowarn_deprecated_function).

-include_lib("common_test/include/ct.hrl").

%%--------------------------------------------------------------------
%% @spec suite() -> Info
%% Info = [tuple()]
%% @end
%%--------------------------------------------------------------------
suite() ->
    [{timetrap,{seconds,30}}].

init_per_suite(Config) ->
    application:ensure_all_started(cuttlefish),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(_GroupName, Config) ->
    Config.

end_per_group(_GroupName, _Config) ->
    ok.

init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok.

groups() ->
    Tests =
        [proxy_protocol_inheritance_test,
          proxy_protocol_override_test,
          proxy_protocol_invalid_timeout_test,
         forward_connection_opts_inheritance_test,
         partial_chain_inheritance_override_test,
         partial_chain_requires_cafile_test,
         ssl_certs_opts_inheritance_test,
         ssl_certs_opts_override_test,
         tls_versions_test,
          allow_anonymous_override_test,
          allowed_protocol_versions_inheritance_test,
          allowed_protocol_versions_override_test,
          active_n_inheritance_test,
          active_n_override_test,
          allowed_eccs_test,
         default_eccs_test,
         invalid_eccs_test,
         balance_limits_test,
         listener_shutdown_timeout_test,
         tls_handshake_timeout_test,
         syslog_test,
         listener_auth_plugin_chain_test,
         listener_authz_plugin_chain_test,
         listener_auth_plugin_unknown_plugin_test,
         listener_auth_plugin_duplicate_test
         ],
    [{schema, [parallel], Tests}].

all() ->
    [{group, schema}].

global_substitutions() ->
    [{["metadata_plugin"], "vmq_swc"},
     {["listener", "max_connections"], "10000"},
     {["listener", "nr_of_acceptors"], "100"}].

balance_limits_test(_Config) ->
    Settings = fun(Threshold, Hysteresis) ->
        [{["balance_threshold"], Threshold}, {["balance_hysteresis"], Hysteresis}
         | global_substitutions()]
    end,
    Key = [vmq_server, balance_hysteresis],
    "0.1" = expect(global_substitutions(), Key),
    "0" = expect(Settings("1", "0"), Key),
    "1.1" = expect(Settings("1.2", "1.1"), Key),
    lists:foreach(fun({T, H}) ->
        {{error, _, _}, _} = (catch expect(Settings(T, H), Key))
    end, [{"0.9", "0"}, {"1", "-1"}, {"1.1", "1.1"}, {"1", "1.5"}, {"1", "invalid"}]).

listener_shutdown_timeout_test(_Config) ->
    30000 = expect(global_substitutions(), [vmq_server, mqtt_listener_shutdown_timeout]),
    45000 = expect(
        [{["listener", "shutdown_timeout"], "45000"} | global_substitutions()],
        [vmq_server, mqtt_listener_shutdown_timeout]
    ),
    case catch expect(
        [{["listener", "shutdown_timeout"], "0"} | global_substitutions()],
        [vmq_server, mqtt_listener_shutdown_timeout]
    ) of
        {{error, validation, _}, _} -> ok;
        _ -> ct:fail("Expected listener shutdown timeout to be positive")
    end.


dummy_file(Config, Name) ->
    DataFolder = ?config(data_dir, Config),
    filename:join([DataFolder, Name]).

tls_listener_types() ->
    [{"ssl", mqtts}, {"wss", mqttwss}, {"vmqs", vmqs}, {"https", https}].

tls_versions_test(_Config) ->
    lists:foreach(
      fun({LType, IntName}) ->
              Cases = [
                       {[], ['tlsv1.2']},
                       {[{["listener", LType, "tls_version"], "tlsv1.3"}],
                        ['tlsv1.3']},
                       {[{["listener", LType, "tls_version"], "tlsv1.2,tlsv1.3"}],
                        ['tlsv1.2', 'tlsv1.3']},
                       {[{["listener", LType, "tls_version"], "tlsv1.2,tlsv1.3"},
                         {["listener", LType, "mylistener", "tls_version"], "tlsv1.3"}],
                        ['tlsv1.3']},
                       {[{["listener", LType, "tls_version"], "tlsv1.2"},
                         {["listener", LType, "mylistener", "tls_version"], "tlsv1.2,tlsv1.3"}],
                        ['tlsv1.2', 'tlsv1.3']}
                      ],
              lists:foreach(
                fun({Settings, Expected}) ->
                        Conf = Settings ++
                            [{["listener", LType, "mylistener"], "127.0.0.1:1234"}
                             | global_substitutions()],
                        ct:pal("TLS versions for ~p with settings ~p", [LType, Settings]),
                        Expected = expect(Conf, [vmq_server, listeners, IntName,
                                                 {{127,0,0,1}, 1234}, tls_version])
                end, Cases)
      end, tls_listener_types()).

ssl_certs_opts_inheritance_test(Config) ->
    DummyCert = dummy_file(Config, "dummy.crt"),
    ConfFun =
        fun(LType) ->
                Base =
                [
                 {["listener", LType, "certfile"], DummyCert},
                 {["listener", LType, "cafile"], DummyCert},
                 {["listener", LType, "keyfile"], DummyCert},
                 {["listener", LType, "depth"], 10},
                 {["listener", LType, "ciphers"], "ciphers"},
                 {["listener", LType, "crlfile"], DummyCert},
                 {["listener", LType, "require_certificate"], "on"},

                 {["listener", LType, "tls_version"], "tlsv1.1"},
                 {["listener", LType, "default"], "127.0.0.1:1234"}
                 | global_substitutions()
                ],
                case LType of
                    "https" ->
                        Base;
                    _ ->
                        [{["listener", LType, "mountpoint"], "mpval"} | Base]
                end
        end,
    TestFun =
        fun(Conf, IntName) ->
                DummyCert = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, certfile]),
                DummyCert = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, cafile]),
                DummyCert = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, keyfile]),
                10        = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, depth]),
                case IntName of
                    https -> skip;
                    _ ->
                        "mpval"   = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, mountpoint])
                end,
                "ciphers" = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, ciphers]),
                DummyCert = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, crlfile]),
                true      = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, require_certificate]),
                ['tlsv1.1'] = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, tls_version])
        end,

    lists:foreach(
      fun({ConfName, IntName} = L) ->
              try
                  TestFun(ConfFun(ConfName), IntName)
              catch C:E:ST ->
                      ct:pal("Exception while running: ~p~n~p", [L, {C,E, ST}]),
                      throw(E)
              end
      end,
      tls_listener_types()).

ssl_certs_opts_override_test(Config) ->
    DummyCert = dummy_file(Config, "dummy.crt"),
    DummyCertOverride = dummy_file(Config, "dummy_override.crt"),
    ConfFun =
        fun(LType) ->
                Base = [
                 %% protocol defaults
                 {["listener", LType, "certfile"], DummyCert},
                 {["listener", LType, "cafile"], DummyCert},
                 {["listener", LType, "keyfile"], DummyCert},
                 {["listener", LType, "depth"], 10},
                 {["listener", LType, "ciphers"], "ciphers"},
                 {["listener", LType, "crlfile"], DummyCert},
                 {["listener", LType, "require_certificate"], "on"},
                 {["listener", LType, "tls_version"], "tlsv1.1"},

                 %% listener overrides
                 {["listener", LType, "mylistener", "certfile"], DummyCertOverride},
                 {["listener", LType, "mylistener", "cafile"], DummyCertOverride},
                 {["listener", LType, "mylistener", "keyfile"], DummyCertOverride},
                 {["listener", LType, "mylistener", "depth"], 20},
                 {["listener", LType, "mylistener", "ciphers"], "overridden"},
                 {["listener", LType, "mylistener", "crlfile"], DummyCertOverride},
                 {["listener", LType, "mylistener", "require_certificate"], "off"},
                 {["listener", LType, "mylistener", "tls_version"], "tlsv1.2"},

                 {["listener", LType, "mylistener"], "127.0.0.1:1234"}
                 | global_substitutions()
                ],
                case LType of
                    "https" ->
                        Base;
                    _ ->
                        [{["listener", LType, "mountpoint"], "mpval"},
                         {["listener", LType, "mylistener", "mountpoint"], "overridden"}
                         | Base]
                end

        end,
    TestFun =
        fun(Conf, IntName) ->
                DummyCertOverride = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, certfile]),
                DummyCertOverride = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, cafile]),
                DummyCertOverride = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, keyfile]),
                20                = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, depth]),
                "overridden"      = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, ciphers]),
                DummyCertOverride = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, crlfile]),
                false             = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, require_certificate]),
                ['tlsv1.2']         = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, tls_version]),
                case IntName of
                    https -> skip;
                    _ ->
                        "overridden"   = expect(Conf, [vmq_server, listeners, IntName,  {{127,0,0,1}, 1234}, mountpoint])
                end
        end,

    lists:foreach(
      fun({ConfName, IntName} = L) ->
              try
                  TestFun(ConfFun(ConfName), IntName)
              catch C:E:Stack ->
                      ct:pal("Exception while running: ~p~n~p", [L, {C,E, Stack}]),
                      throw(E)
              end
      end,
      tls_listener_types()).


proxy_protocol_inheritance_test(_Config) ->
    Conf = [
            %% tcp/mqtt
            {["listener","tcp","proxy_protocol"], "on"},
            {["listener","tcp","proxy_protocol_trusted_proxy"], "127.0.0.1"},
            {["listener","tcp","proxy_protocol_timeout"], "5000"},
            {["listener","tcp","default"],"127.0.0.1:1884"},
            %% ssl/mqtts
            {["listener","ssl","proxy_protocol"], "on"},
            {["listener","ssl","proxy_protocol_trusted_proxy"], "127.0.0.1"},
            {["listener","ssl","proxy_protocol_timeout"], "6000"},
            {["listener","ssl","default"],"127.0.0.1:8884"},
            %% http
            {["listener","http","proxy_protocol"], "on"},
            {["listener","http","default"],"127.0.0.1:8888"},
            %% websocket
            {["listener","ws","proxy_protocol"], "on"},
            {["listener","ws","proxy_protocol_trusted_proxy"], "127.0.0.1"},
            {["listener","ws","default"],"127.0.0.1:800"},
            %% secure websocket
            {["listener","wss","proxy_protocol"], "on"},
            {["listener","wss","proxy_protocol_trusted_proxy"], "127.0.0.2"},
            {["listener","wss","default"],"127.0.0.1:900"}
            | global_substitutions()
           ],
    true = expect(Conf, [vmq_server, listeners, mqtt,  {{127,0,0,1}, 1884},proxy_protocol]),
    true = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884},proxy_protocol_require_verified_client_cert]),
    "127.0.0.1" = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884},proxy_protocol_trusted_proxy]),
    5000 = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884},proxy_protocol_timeout]),
    true = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884},proxy_protocol]),
    true = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884},proxy_protocol_require_verified_client_cert]),
    "127.0.0.1" = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884},proxy_protocol_trusted_proxy]),
    6000 = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884},proxy_protocol_timeout]),
    true = expect(Conf, [vmq_server, listeners, http,  {{127,0,0,1}, 8888},proxy_protocol]),
    true = expect(Conf, [vmq_server, listeners, mqttws,{{127,0,0,1}, 800}, proxy_protocol]),
    true = expect(Conf, [vmq_server, listeners, mqttws,{{127,0,0,1}, 800}, proxy_protocol_require_verified_client_cert]),
    "127.0.0.1" = expect(Conf, [vmq_server, listeners, mqttws,{{127,0,0,1}, 800}, proxy_protocol_trusted_proxy]),
    true = expect(Conf, [vmq_server, listeners, mqttwss,{{127,0,0,1}, 900}, proxy_protocol]),
    true = expect(Conf, [vmq_server, listeners, mqttwss,{{127,0,0,1}, 900}, proxy_protocol_require_verified_client_cert]),
    "127.0.0.2" = expect(Conf, [vmq_server, listeners, mqttwss,{{127,0,0,1}, 900}, proxy_protocol_trusted_proxy]).

proxy_protocol_override_test(_Config) ->
    Conf = [
            %% tcp/mqtt
            {["listener","tcp","proxy_protocol"], "off"},
            {["listener","tcp","proxy_protocol_trusted_proxy"], "127.0.0.2"},
            {["listener","tcp","proxy_protocol_timeout"], "5000"},
            {["listener","tcp","default"],"127.0.0.1:1884"},
            {["listener","tcp","default","proxy_protocol"], "on"},
            {["listener","tcp","default","proxy_protocol_trusted_proxy"], "127.0.0.1"},
            {["listener","tcp","default","proxy_protocol_require_verified_client_cert"], "off"},
            {["listener","tcp","default","proxy_protocol_timeout"], "7000"},
            %% ssl/mqtts
            {["listener","ssl","proxy_protocol"], "off"},
            {["listener","ssl","proxy_protocol_trusted_proxy"], "127.0.0.2"},
            {["listener","ssl","proxy_protocol_timeout"], "6000"},
            {["listener","ssl","default"],"127.0.0.1:8884"},
            {["listener","ssl","default","proxy_protocol"], "on"},
            {["listener","ssl","default","proxy_protocol_trusted_proxy"], "127.0.0.1"},
            {["listener","ssl","default","proxy_protocol_require_verified_client_cert"], "off"},
            {["listener","ssl","default","proxy_protocol_timeout"], "8000"},
            %% http
            {["listener","http","proxy_protocol"], "off"},
            {["listener","http","default"],"127.0.0.1:8888"},
            {["listener","http","default","proxy_protocol"], "on"},
            %% websocket
            {["listener","ws","proxy_protocol"], "off"},
            {["listener","ws","proxy_protocol_trusted_proxy"], "127.0.0.2"},
            {["listener","ws","default"],"127.0.0.1:800"},
            {["listener","ws","default","proxy_protocol"], "on"},
            {["listener","ws","default","proxy_protocol_trusted_proxy"], "127.0.0.1"},
            {["listener","ws","default","proxy_protocol_require_verified_client_cert"], "off"},
            %% secure websocket
            {["listener","wss","proxy_protocol"], "off"},
            {["listener","wss","proxy_protocol_trusted_proxy"], "127.0.0.3"},
            {["listener","wss","default"],"127.0.0.1:900"},
            {["listener","wss","default","proxy_protocol"], "on"},
            {["listener","wss","default","proxy_protocol_trusted_proxy"], "127.0.0.4"},
            {["listener","wss","default","proxy_protocol_require_verified_client_cert"], "off"}
            | global_substitutions()
           ],
    true = expect(Conf, [vmq_server, listeners, mqtt,  {{127,0,0,1}, 1884},proxy_protocol]),
    false = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884},proxy_protocol_require_verified_client_cert]),
    "127.0.0.1" = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884},proxy_protocol_trusted_proxy]),
    7000 = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884},proxy_protocol_timeout]),
    true = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884},proxy_protocol]),
    false = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884},proxy_protocol_require_verified_client_cert]),
    "127.0.0.1" = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884},proxy_protocol_trusted_proxy]),
    8000 = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884},proxy_protocol_timeout]),
    true = expect(Conf, [vmq_server, listeners, http,  {{127,0,0,1}, 8888},proxy_protocol]),
    true = expect(Conf, [vmq_server, listeners, mqttws,{{127,0,0,1}, 800}, proxy_protocol]),
    false = expect(Conf, [vmq_server, listeners, mqttws,{{127,0,0,1}, 800}, proxy_protocol_require_verified_client_cert]),
    "127.0.0.1" = expect(Conf, [vmq_server, listeners, mqttws,{{127,0,0,1}, 800}, proxy_protocol_trusted_proxy]),
    true = expect(Conf, [vmq_server, listeners, mqttwss,{{127,0,0,1}, 900}, proxy_protocol]),
    false = expect(Conf, [vmq_server, listeners, mqttwss,{{127,0,0,1}, 900}, proxy_protocol_require_verified_client_cert]),
    "127.0.0.4" = expect(Conf, [vmq_server, listeners, mqttwss,{{127,0,0,1}, 900}, proxy_protocol_trusted_proxy]).

proxy_protocol_invalid_timeout_test(_Config) ->
    Conf = [
            {["listener","tcp","proxy_protocol_timeout"], "-1"},
            {["listener","tcp","default"], "127.0.0.1:1884"}
            | global_substitutions()
           ],
    case catch expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884}, proxy_protocol_timeout]) of
        {{error, _, _}, _} -> ok;
        _ -> ct:fail("Expected validation failure for negative PROXY protocol timeout")
    end.

forward_connection_opts_inheritance_test(_Config) ->
    Conf = [
            %% tcp/mqtt
            {["listener","tcp","forward_connection_opts"], "on"},
            {["listener","tcp","default"],"127.0.0.1:1884"},
            %% websocket
            {["listener","ws","forward_connection_opts"], "on"},
            {["listener","ws","default"],"127.0.0.1:800"}
            | global_substitutions()
           ],
    true = expect(Conf, [vmq_server, listeners, mqtt,   {{127,0,0,1}, 1884}, forward_connection_opts]),
    true = expect(Conf, [vmq_server, listeners, mqttws, {{127,0,0,1}, 800},  forward_connection_opts]).

partial_chain_inheritance_override_test(Config) ->
    DummyCert = dummy_file(Config, "dummy.crt"),
    lists:foreach(
      fun({LType, IntName}) ->
              Conf = [
                      {["listener",LType,"cafile"], DummyCert},
                      {["listener",LType,"partial_chain"], "on"},
                      {["listener",LType,"default"],"127.0.0.1:8883"},
                      {["listener",LType,"internal","partial_chain"], "off"},
                      {["listener",LType,"internal"],"127.0.0.1:8884"}
                      | global_substitutions()
                     ],
              true = expect(Conf, [vmq_server, listeners, IntName, {{127,0,0,1}, 8883}, partial_chain]),
              false = expect(Conf, [vmq_server, listeners, IntName, {{127,0,0,1}, 8884}, partial_chain])
      end,
      [
       {"ssl", mqtts},
       {"wss", mqttwss},
       {"vmqs", vmqs},
       {"https", https}
      ]).

partial_chain_requires_cafile_test(_Config) ->
    Conf = [
            {["listener","ssl","default"],"127.0.0.1:8883"},
            {["listener","ssl","default","partial_chain"], "on"}
            | global_substitutions()
           ],
    case catch expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8883}, partial_chain]) of
        {{error,apply_translations,{errorlist,[{error,{translation_invalid_configuration,{"vmq_server.listeners","listener mqtts enables partial_chain but has no cafile"}}}]}},_} -> ok;
        _ -> ct:fail("Expected translation failure for partial_chain without cafile")
    end.

allow_anonymous_override_test(_Config) ->
    Conf = [
            %% tcp/mqtt
            {["listener","tcp","default"],"127.0.0.1:1884"},
            {["listener","tcp","default","allow_anonymous_override"], "on"},
            %% tcp/ssl/mqtt
            {["listener","ssl","default"],"127.0.0.1:8884"},
            {["listener","ssl","default","allow_anonymous_override"], "on"},
            %% websocket
            {["listener","ws","default"],"127.0.0.1:800"},
            {["listener","ws","default","allow_anonymous_override"], "on"},
            %% websocket/ssl
            {["listener","wss","default"],"127.0.0.1:900"},
            {["listener","wss","default","allow_anonymous_override"], "on"}
            | global_substitutions()
           ],
    true = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884}, allow_anonymous_override]),
    true = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884}, allow_anonymous_override]),
    true = expect(Conf, [vmq_server, listeners, mqttws, {{127,0,0,1}, 800}, allow_anonymous_override]),
    true = expect(Conf, [vmq_server, listeners, mqttwss, {{127,0,0,1}, 900}, allow_anonymous_override]).

allowed_protocol_versions_inheritance_test(_Config) ->
    Conf = [
            %% tcp/mqtt
            {["listener","tcp","allowed_protocol_versions"], "3,4,5"},
            {["listener","tcp","default"],"127.0.0.1:1884"},
            %% tcp/ssl/mqtt
            {["listener","ssl","allowed_protocol_versions"], "3,4,5"},
            {["listener","ssl","default"],"127.0.0.1:8884"},
            %% websocket
            {["listener","ws","allowed_protocol_versions"], "3,4,5"},
            {["listener","ws","default"],"127.0.0.1:800"},
            %% websocket/ssl
            {["listener","wss","allowed_protocol_versions"], "3,4,5"},
            {["listener","wss","default"],"127.0.0.1:900"}
            | global_substitutions()
           ],
    [3,4,5] = expect(Conf, [vmq_server, listeners, mqtt,  {{127,0,0,1}, 1884},allowed_protocol_versions]),
    [3,4,5] = expect(Conf, [vmq_server, listeners, mqtts,  {{127,0,0,1}, 8884},allowed_protocol_versions]),
    [3,4,5] = expect(Conf, [vmq_server, listeners, mqttws,{{127,0,0,1}, 800}, allowed_protocol_versions]),
    [3,4,5] = expect(Conf, [vmq_server, listeners, mqttwss,{{127,0,0,1}, 900}, allowed_protocol_versions]).

allowed_eccs_test(_Config) ->
    [_ | Allowed_ECCS] = lists:usort(ssl:eccs()),
    ECC_List = string:join([atom_to_list(A) || A <- Allowed_ECCS], ", "),
    Conf = [
            {["listener","ssl","default", "eccs"], ECC_List},
            {["listener","ssl","default"],"127.0.0.1:8884"}
            | global_substitutions()
           ],
    ExpectedECCs = Allowed_ECCS,
    ExpectedECCs = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884}, eccs]).

default_eccs_test(_Config) ->
    Conf = [
            %% tcp/ssl/mqtt
            {["listener","ssl","default"],"127.0.0.1:8884"}
            | global_substitutions()
           ],
    KnownECCs = ssl:eccs(),
    KnownECCs = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884}, eccs]).

invalid_eccs_test(_Config) ->
    Allowed_ECCS_and_wrong = lists:usort(ssl:eccs() ++ [wrong]),
    ECC_List = string:join([atom_to_list(A) || A <- Allowed_ECCS_and_wrong], ", "),
    Conf = [
            %% tcp/ssl/mqtt
            {["listener","ssl","default","eccs"], ECC_List},
            {["listener","ssl","default"],"127.0.0.1:8884"}
            | global_substitutions()
           ],
    case catch expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884}, eccs]) of
        {{error,apply_translations,{errorlist,[{error,{translation_invalid_configuration,{"vmq_server.listeners","Unknown ECC named curves: wrong"}}}]}},_} -> ok;
        _ -> ct:fail("Did not receive exception for invalid named curve")
    end.

allowed_protocol_versions_override_test(_Config) ->
    Conf = [
            %% tcp/mqtt
            {["listener","tcp","allowed_protocol_versions"], "3,4"},
            {["listener","tcp","default"],"127.0.0.1:1884"},
            {["listener","tcp","default","allowed_protocol_versions"], "4"},
            %% tcp/ssl/mqtt
            {["listener","ssl","allowed_protocol_versions"], "3,4"},
            {["listener","ssl","default"],"127.0.0.1:8884"},
            {["listener","ssl","default","allowed_protocol_versions"], "4"},
            %% websocket
            {["listener","ws","allowed_protocol_versions"], "3,4"},
            {["listener","ws","default"],"127.0.0.1:800"},
            {["listener","ws","default","allowed_protocol_versions"], "4"},
            %% websocket/ssl
            {["listener","wss","allowed_protocol_versions"], "3,4"},
            {["listener","wss","default"],"127.0.0.1:900"},
            {["listener","wss","default","allowed_protocol_versions"], "4"}
            | global_substitutions()
           ],
    [4] = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884}, allowed_protocol_versions]),
    [4] = expect(Conf, [vmq_server, listeners, mqttws, {{127,0,0,1}, 800}, allowed_protocol_versions]),
    [4] = expect(Conf, [vmq_server, listeners, mqttws,{{127,0,0,1}, 800}, allowed_protocol_versions]),
    [4] = expect(Conf, [vmq_server, listeners, mqttwss,{{127,0,0,1}, 900}, allowed_protocol_versions]).

active_n_inheritance_test(_Config) ->
    Conf = [
            %% tcp/mqtt
            {["listener","tcp","active_n"], "10"},
            {["listener","tcp","default"],"127.0.0.1:1884"},
            %% tcp/ssl/mqtt
            {["listener","ssl","active_n"], "20"},
            {["listener","ssl","default"],"127.0.0.1:8884"}
            | global_substitutions()
           ],
    10 = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884}, active_n]),
    20 = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884}, active_n]).

active_n_override_test(_Config) ->
    Conf = [
            %% tcp/mqtt
            {["listener","tcp","active_n"], "10"},
            {["listener","tcp","default"],"127.0.0.1:1884"},
            {["listener","tcp","default","active_n"], "100"},
            %% tcp/ssl/mqtt
            {["listener","ssl","active_n"], "20"},
            {["listener","ssl","default"],"127.0.0.1:8884"},
            {["listener","ssl","default","active_n"], "200"}
            | global_substitutions()
           ],
    100 = expect(Conf, [vmq_server, listeners, mqtt, {{127,0,0,1}, 1884}, active_n]),
    200 = expect(Conf, [vmq_server, listeners, mqtts, {{127,0,0,1}, 8884}, active_n]).

tls_handshake_timeout_test(_Config) ->
    Conf = [
            %% tcp/ssl/mqtt
            {["listener","ssl","default"],"127.0.0.1:8884"},
            {["listener","ssl","default","tls_handshake_timeout"],"30000"},
            %% websocket/ssl
            {["listener","wss","default"],"127.0.0.1:900"},
            {["listener","wss","default","tls_handshake_timeout"], "infinity"},
            %% vmqs, inherited
            {["listener","vmqs","tls_handshake_timeout"],"2000"},
            {["listener","vmqs","default"],"127.0.0.1:1234"},
            %% https, inherited
            {["listener","https","tls_handshake_timeout"],"infinity"},
            {["listener","https","default"],"127.0.0.1:443"}
           | global_substitutions()
           ],
    30000 = expect(Conf, [vmq_server, listeners, mqtts,  {{127,0,0,1}, 8884}, tls_handshake_timeout]),
    infinity = expect(Conf, [vmq_server, listeners, mqttwss,  {{127,0,0,1}, 900}, tls_handshake_timeout]),
    2000 = expect(Conf, [vmq_server, listeners, vmqs,  {{127,0,0,1}, 1234}, tls_handshake_timeout]),
    infinity = expect(Conf, [vmq_server, listeners, https,  {{127,0,0,1}, 443}, tls_handshake_timeout]).

syslog_test(Config) ->
    CAFile = dummy_file(Config, "syslog-ca.crt"),
    rfc3164 = expect_vmq(
        [{["log", "syslog"], "on"}],
        [syslog, protocol]),
    BaseConf = [
        {["log", "syslog"], "on"},
        {["log", "syslog", "remote", "host"], "syslog.example.com"},
        {["log", "syslog", "remote", "port"], "6514"},
        {["log", "syslog", "facility"], "local0"}
    ],
    {rfc3164, udp} = expect_vmq(
        [{["log", "syslog", "remote", "protocol"], "udp"} | BaseConf],
        [syslog, protocol]),
    {rfc5424, udp} = expect_vmq(
        [{["log", "syslog", "format"], "rfc5424"} | BaseConf],
        [syslog, protocol]),
    {rfc5424, tcp} = expect_vmq(
        [{["log", "syslog", "format"], "rfc5424"},
         {["log", "syslog", "remote", "protocol"], "tcp"} | BaseConf],
        [syslog, protocol]),
    {rfc5424, tls, [{verify, verify_peer}, {cacertfile, CAFile}]} = expect_vmq(
        [{["log", "syslog", "format"], "rfc5424"},
         {["log", "syslog", "remote", "protocol"], "tls"},
         {["log", "syslog", "remote", "tls", "cafile"], CAFile} | BaseConf],
        [syslog, protocol]),
    case catch expect_vmq(
        [{["log", "syslog", "remote", "protocol"], "tls"},
         {["log", "syslog", "remote", "tls", "cafile"], CAFile} | BaseConf],
        [syslog, protocol]) of
        {{error, apply_translations, _}, _} -> ok;
        _ -> ct:fail("Expected TLS SysLog to require rfc5424 format")
    end,
    "vernemq" = expect_vmq(
        [{["log", "syslog", "app_name"], "vernemq"} | BaseConf],
        [syslog, app_name]),
    "syslog.example.com" = expect_vmq(BaseConf, [syslog, dest_host]),
    6514 = expect_vmq(BaseConf, [syslog, dest_port]),
    local0 = expect_vmq(BaseConf, [syslog, facility]).

listener_auth_plugin_chain_test(_Config) ->
    Conf = [
            {["plugins", "vmq_webhooks"], "on"},
            {["listener", "tcp", "default"], "127.0.0.1:1884"},
            {["listener", "tcp", "default", "auth_plugins"], "[vmq_passwd, vmq_webhooks]"}
            | global_substitutions()
           ],
    [vmq_passwd, vmq_webhooks] = expect(Conf, [
        vmq_server, listeners, mqtt, {{127, 0, 0, 1}, 1884}, auth_plugins
    ]).

listener_authz_plugin_chain_test(_Config) ->
    Conf = [
            {["listener", "tcp", "default"], "127.0.0.1:1884"},
            {["listener", "tcp", "default", "authz_plugins"], "[vmq_acl]"}
            | global_substitutions()
           ],
    [vmq_acl] = expect(Conf, [vmq_server, listeners, mqtt, {{127, 0, 0, 1}, 1884}, authz_plugins]).

listener_auth_plugin_unknown_plugin_test(_Config) ->
    Conf = [
            {["listener", "tcp", "default"], "127.0.0.1:1884"},
            {["listener", "tcp", "default", "auth_plugins"], "[unknown_plugin]"}
            | global_substitutions()
           ],
    case catch expect(Conf, [vmq_server, listeners, mqtt, {{127, 0, 0, 1}, 1884}, auth_plugins]) of
        {{error, apply_translations, _}, _} -> ok;
        _ -> ct:fail("Expected translation failure for unknown listener auth plugin")
    end.

listener_auth_plugin_duplicate_test(_Config) ->
    Conf = [
            {["listener", "tcp", "default"], "127.0.0.1:1884"},
            {["listener", "tcp", "default", "auth_plugins"], "[vmq_passwd, vmq_passwd]"}
            | global_substitutions()
           ],
    case catch expect(Conf, [vmq_server, listeners, mqtt, {{127, 0, 0, 1}, 1884}, auth_plugins]) of
        {{error, apply_translations, _}, _} -> ok;
        _ -> ct:fail("Expected translation failure for duplicate listener auth plugin")
    end.

-define(stacktrace, try throw(foo) catch _:foo:Stacktrace -> Stacktrace end).

expect(Conf, Setting) ->
    Schema = cuttlefish_schema:files([code:priv_dir(vmq_server) ++ "/vmq_server.schema"]),
    case cuttlefish_generator:map(Schema,Conf) of
        {error, _, _} = E ->
            StackTrace = ?stacktrace,
            throw({E, StackTrace});
        Gen ->
            deep_find(Gen, Setting)
    end.

expect_vmq(Conf, Setting) ->
    Schema = cuttlefish_schema:files([root_schema_file()]),
    case cuttlefish_generator:map(Schema, Conf ++ [{["log", "console"], "off"}]) of
        {error, _, _} = Error ->
            StackTrace = ?stacktrace,
            throw({Error, StackTrace});
        Generated ->
            deep_find(Generated, Setting)
    end.

root_schema_file() ->
    filename:join([code:lib_dir(vmq_server), "..", "..", "..", "..", "files", "vmq.schema"]).

deep_find(Value, []) ->
    Value;
deep_find(Conf, [Prop|T]) ->
    case lists:keyfind(Prop, 1, Conf) of
        false ->
            StackTrace = ?stacktrace,
            throw({could_not_find, Prop, in, Conf, StackTrace});
        {Prop, Value} ->
            deep_find(Value, T)
    end.
