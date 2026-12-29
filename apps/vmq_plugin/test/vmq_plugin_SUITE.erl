-module(vmq_plugin_SUITE).
-include_lib("common_test/include/ct.hrl").
-include_lib("vernemq_dev/include/vernemq_dev.hrl").

-compile(export_all).
-compile(nowarn_export_all).

all() ->
    [
        app_hook_without_proplist,
        bad_plugin_does_not_get_saved,
        good_plugin_gets_saved,
        cannot_enable_duplicate_module_plugin,
        cannot_enable_duplicate_app_plugin,
        module_plugin_mod_does_not_exist,
        module_plugin_function_does_not_exist,
        app_plugin_mod_does_not_exist,
        app_plugin_function_does_not_exist,
        cannot_load_plugin_with_existing_mod,
        plugin_with_compat_hooks,
        module_plugin_with_compat_hooks,
        all_till_ok_returns_selected_owner,
        auth_on_register_m5_modifier_contract,
        enhanced_auth_m5_registration_modifier_contract
    ].

init_per_suite(Config) ->
    Config.

init_per_testcase(_, Config) ->
    application:load(vmq_plugin),
    Config.

end_per_testcase(_, _Config) ->
    application:stop(vmq_plugin),
    application:unload(vmq_plugin),
    ok.

end_per_suite(_Config) ->
    ok.

%% Tests
app_hook_without_proplist(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    Hooks = [
        {?MODULE, sample_hook_function, 0},
        {hookname, ?MODULE, sample_hook_function, 0}
    ],
    application:set_env(vmq_plugin, vmq_plugin_hooks, Hooks),
    ok = vmq_plugin_mgr:enable_plugin(vmq_plugin, [{path, code:lib_dir(vmq_plugin)}]).

bad_plugin_does_not_get_saved(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    {error, _} = vmq_plugin_mgr:enable_plugin(bad_app, [{path, "bad_dir"}]),
    %% Expect that the bad plugin has not been written to file.
    {ok, []} = vmq_plugin_mgr:get_plugins().

good_plugin_gets_saved(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    %% `vmq_plugin` is an application, so we can cheat and use that as
    %% a plugin.
    Path = code:lib_dir(vmq_plugin),
    ok = vmq_plugin_mgr:enable_plugin(vmq_plugin, [{path, code:lib_dir(vmq_plugin)}]),
    {ok, [{application, vmq_plugin, [{hooks, []}, {path, Path}]}]} = vmq_plugin_mgr:get_plugins().

cannot_enable_duplicate_module_plugin(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    ok = vmq_plugin_mgr:enable_module_plugin(hookname, ?MODULE, sample_hook_function, 0),
    %% Enabling a module twice does not throw an error.
    ok = vmq_plugin_mgr:enable_module_plugin(hookname, ?MODULE, sample_hook_function, 0),
    %% but it does not get written to the config file again.
    {ok, [
        {module, ?MODULE, [
            {hooks, [{hook, hookname, undefined, ?MODULE, sample_hook_function, 0, undefined, []}]}
        ]}
    ]} =
        vmq_plugin_mgr:get_plugins().

cannot_enable_duplicate_app_plugin(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    ok = vmq_plugin_mgr:enable_plugin(vmq_plugin, [{path, code:lib_dir(vmq_plugin)}]),
    {error, already_enabled} = vmq_plugin_mgr:enable_plugin(vmq_plugin, [
        {path, code:lib_dir(vmq_plugin)}
    ]).

module_plugin_mod_does_not_exist(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    {error, {unknown_module, nonexistent_mod}} =
        vmq_plugin_mgr:enable_module_plugin(hookname, nonexistent_mod, sample_hook_function, 0).

module_plugin_function_does_not_exist(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    {error, {no_matching_fun_in_module, vmq_plugin_SUITE, nonexistent_fun, 0}} =
        vmq_plugin_mgr:enable_module_plugin(hookname, ?MODULE, nonexistent_fun, 0).

app_plugin_mod_does_not_exist(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    Hooks = [{nonexistent_mod, sample_hook, 0, []}],
    application:set_env(vmq_plugin, vmq_plugin_hooks, Hooks),
    {error, {unknown_module, nonexistent_mod}} =
        vmq_plugin_mgr:enable_plugin(vmq_plugin, [{path, code:lib_dir(vmq_plugin)}]).

app_plugin_function_does_not_exist(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    Hooks = [{?MODULE, nonexistent_fun, 0, []}],
    application:set_env(vmq_plugin, vmq_plugin_hooks, Hooks),
    {error, {no_matching_fun_in_module, vmq_plugin_SUITE, nonexistent_fun, 0}} =
        vmq_plugin_mgr:enable_plugin(vmq_plugin, [{path, code:lib_dir(vmq_plugin)}]).

cannot_load_plugin_with_existing_mod(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    {error, {module_conflict, {stdlib, lists}}} =
        vmq_plugin_mgr:enable_plugin(
            app_conflicting_mod,
            [
                {path,
                    code:lib_dir(vmq_plugin) ++
                        "/test/app_conflicting_mod"}
            ]
        ).

plugin_with_compat_hooks(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    Hooks =
        [{sample_hook_name_v0, test_compat_mod, sample_hook_v0, 2}],
    application:set_env(vmq_plugin, vmq_plugin_hooks, Hooks),
    ok = vmq_plugin_mgr:enable_plugin(vmq_plugin, [
        {path, code:lib_dir(vmq_plugin)},
        {compat, {sample_hook_name_m5, test_compat_mod, sample_hook_v1_to_v0, 3}}
    ]),
    {ok, {1, 2, 3}} = vmq_plugin:all_till_ok(sample_hook_name_m5, [1, 2, 3]),
    {selected, CompatOwner, {ok, {1, 2, 3}}} =
        vmq_plugin:all_till_ok_with_owner(sample_hook_name_m5, [1, 2, 3]),
    true = vmq_plugin_helper:owner_active(sample_hook_name_m5, CompatOwner, 3),
    [{ok, {1, 2, 3}}] = vmq_plugin:all(sample_hook_name_m5, [1, 2, 3]),
    {ok, {1, 2, 3}} = vmq_plugin:only(sample_hook_name_m5, [1, 2, 3]).

module_plugin_with_compat_hooks(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),

    %% register a normal hook
    ok = vmq_plugin_mgr:enable_module_plugin(
        sample_hook_name_v0,
        test_compat_mod,
        sample_hook_v0,
        2,
        []
    ),

    %% then register the same hook with compat code
    ok = vmq_plugin_mgr:enable_module_plugin(
        sample_hook_name_v0,
        test_compat_mod,
        sample_hook_v0,
        2,
        [{compat, {sample_hook_name_m5, test_compat_mod, sample_hook_v1_to_v0, 3}}]
    ),

    %% check the normal hook works
    {ok, {1, 2}} = vmq_plugin:all_till_ok(sample_hook_name_v0, [1, 2]),
    [{ok, {1, 2}}] = vmq_plugin:all(sample_hook_name_v0, [1, 2]),
    {ok, {1, 2}} = vmq_plugin:only(sample_hook_name_v0, [1, 2]),

    %% check that the compat hook works as well.
    {ok, {1, 2, 3}} = vmq_plugin:all_till_ok(sample_hook_name_m5, [1, 2, 3]),
    [{ok, {1, 2, 3}}] = vmq_plugin:all(sample_hook_name_m5, [1, 2, 3]),
    {ok, {1, 2, 3}} = vmq_plugin:only(sample_hook_name_m5, [1, 2, 3]),

    ok = vmq_plugin_mgr:disable_module_plugin(
        sample_hook_name_v0,
        test_compat_mod,
        sample_hook_v0,
        2,
        [{compat, {sample_hook_name_m5, test_compat_mod, sample_hook_v1_to_v0, 3}}]
    ),

    ok = vmq_plugin_mgr:disable_module_plugin(
        sample_hook_name_v0,
        test_compat_mod,
        sample_hook_v0,
        2,
        []
    ),

    %% check the normal hook is gone
    {error, no_matching_hook_found} = vmq_plugin:all_till_ok(sample_hook_name_v0, [1, 2]),
    {error, no_matching_hook_found} = vmq_plugin:all(sample_hook_name_v0, [1, 2]),
    {error, no_matching_hook_found} = vmq_plugin:only(sample_hook_name_v0, [1, 2]),

    %% check that the compat hook is gone as well.
    {error, no_matching_hook_found} = vmq_plugin:all_till_ok(sample_hook_name_m5, [1, 2, 3]),
    {error, no_matching_hook_found} = vmq_plugin:all(sample_hook_name_m5, [1, 2, 3]),
    {error, no_matching_hook_found} = vmq_plugin:only(sample_hook_name_m5, [1, 2, 3]).

all_till_ok_returns_selected_owner(_Config) ->
    {ok, _} = application:ensure_all_started(vmq_plugin),
    ok = vmq_plugin_mgr:enable_module_plugin(
        owner_hook, ?MODULE, owner_hook_next, 1
    ),
    ok = vmq_plugin_mgr:enable_module_plugin(
        owner_hook, ?MODULE, owner_hook_selected, 1
    ),

    Owner = {undefined, ?MODULE, owner_hook_selected},
    {selected, Owner, {ok, {selected, first}}} =
        vmq_plugin:all_till_ok_with_owner(owner_hook, [first]),
    {selected, Owner, {ok, {selected, filtered}}} =
        vmq_plugin:all_till_ok_with_owner(
            owner_hook, [filtered], [undefined], {error, no_match}
        ),
    true = vmq_plugin_helper:owner_active(owner_hook, Owner, 1),
    {ok, {selected, continuation}} =
        vmq_plugin_helper:call_owner(Owner, [continuation]),
    next = vmq_plugin_helper:call_owner(
        {undefined, ?MODULE, owner_hook_next}, [continuation]
    ),
    {error, {plugin_call_failed, error, undef}} =
        vmq_plugin_helper:call_owner({undefined, missing_plugin_module, missing}, []),
    ok = vmq_plugin_mgr:disable_module_plugin(
        owner_hook, ?MODULE, owner_hook_selected, 1
    ),
    false = vmq_plugin_helper:owner_active(owner_hook, Owner, 1).

auth_on_register_m5_modifier_contract(_Config) ->
    %% Preserve the historical auth_on_register_m5 schema. In particular,
    %% this validator inherits clean_session from auth_on_register.
    LegacyLimits = #{max_inflight_messages => 20, retry_interval => 10},
    LegacyLimits = vmq_plugin_util:check_modifiers(auth_on_register, LegacyLimits),
    LegacyLimits = vmq_plugin_util:check_modifiers(auth_on_register_m5, LegacyLimits),
    #{clean_session := true} =
        vmq_plugin_util:check_modifiers(auth_on_register_m5, #{clean_session => true}),
    error = vmq_plugin_util:check_modifiers(auth_on_register_m5, #{clean_start => true}).

enhanced_auth_m5_registration_modifier_contract(_Config) ->
    Modifiers = #{
        allow_register => true,
        allow_publish => true,
        allow_subscribe => true,
        allow_unsubscribe => true,
        max_message_size => 1024,
        max_connection_lifetime => 3600,
        subscriber_id => [
            {mountpoint, <<"enhanced">>},
            {client_id, <<"client">>}
        ],
        username => <<"user">>,
        clean_start => true,
        max_message_rate => 100,
        shared_subscription_policy => prefer_local,
        upgrade_qos => false,
        max_online_messages => 1000,
        max_offline_messages => 2000,
        queue_type => fifo,
        max_drain_time => 30,
        max_msgs_per_drain_step => 50,
        properties => #{
            ?P_SESSION_EXPIRY_INTERVAL => 60
        }
    },
    Expected = Modifiers#{subscriber_id => {"enhanced", <<"client">>}},
    Expected = vmq_plugin_util:check_modifiers(enhanced_auth_m5_registration, Modifiers),
    %% Adapter-level result validation must not apply the central broker
    %% normalization early; otherwise subscriber_id would be transformed twice.
    #{registration := Modifiers} = vmq_plugin_util:check_modifiers(on_auth_m5, #{
        reason_code => success, registration => Modifiers
    }),
    #{} = vmq_plugin_util:check_modifiers(enhanced_auth_m5_registration, #{}),
    #{queue_type := lifo, shared_subscription_policy := local_only} =
        vmq_plugin_util:check_modifiers(enhanced_auth_m5_registration, #{
            queue_type => <<"lifo">>,
            shared_subscription_policy => <<"local_only">>
        }),
    InvalidModifiers = [
        #{unknown => true},
        #{clean_session => true},
        #{max_inflight_messages => 20},
        #{retry_interval => 10},
        #{max_message_size => -1},
        #{queue_type => invalid},
        #{shared_subscription_policy => invalid},
        #{subscriber_id => [{mountpoint, <<>>}, {client_id, <<"id">>}, {extra, <<>>}]},
        #{properties => #{?P_USER_PROPERTY => [{<<"key">>, <<"value">>}]}},
        #{properties => #{unknown_property => true}}
    ],
    lists:foreach(
        fun(Invalid) ->
            error = vmq_plugin_util:check_modifiers(enhanced_auth_m5_registration, Invalid),
            lists:foreach(
                fun(Hook) ->
                    error = vmq_plugin_util:check_modifiers(Hook, #{
                        reason_code => success, registration => Invalid
                    })
                end,
                [on_auth_m5, on_reauth_m5]
            )
        end,
        InvalidModifiers
    ).

owner_hook_next(_) ->
    next.

owner_hook_selected(Value) ->
    {ok, {selected, Value}}.

sample_hook_function() ->
    ok.

sample_hook_function(_) ->
    ok.

sample_hook_function(_, _) ->
    ok.
