-module(vmq_swc_plugin_resolver_test).

-include_lib("eunit/include/eunit.hrl").

write(Prev, Actor, T, Subs) ->
    vmq_swc_subscriptions:write(Prev, Subs, Actor, {0, T, 0}).

resolve(Values) ->
    vmq_swc_subscriptions:resolve(Values).

subs(Values) ->
    {_, Subs} = resolve(Values),
    Subs.

empty_and_single_test() ->
    ?assertEqual(undefined, resolve([])),
    Legacy = {{0, 1, 0}, [{a, false, []}]},
    ?assertEqual(Legacy, resolve([Legacy])),
    V = write([Legacy], b, 2, [{a, false, [{x, 1}]}]),
    ?assertEqual(V, resolve([V])).

concurrent_subscribes_test() ->
    A = write([], a, 1, [{n, false, [{x, 0}, {y, 1}]}]),
    B = write([], b, 2, [{n, false, [{y, 1}, {z, 2}]}]),
    C = write([], c, 3, [{m, false, []}]),
    Expected = [{m, false, [{x, 0}, {y, 1}, {z, 2}]}],
    ?assertEqual(Expected, subs([A, B, C])),
    ?assertEqual(Expected, subs([C, B, A])),
    ?assertEqual(Expected, subs([resolve([C, A]), B])),
    ?assertEqual(Expected, subs([resolve([A, B]), A, C])).

unsubscribe_test_() ->
    Initial = [{n, false, [{x, 1}, {y, 0}]}],
    [
        {Name, fun() ->
            A = write([Base], a, 2, [{n, false, [{y, 0}]}]),
            B = write([Base], b, 3, [{n, false, [{x, 1}, {z, 2}]}]),
            Expected = [{n, false, [{z, 2}]}],
            ?assertEqual(Expected, subs([A, B])),
            ?assertEqual(Expected, subs([B, A])),
            ?assertEqual(Expected, subs([resolve([A, B]), B])),
            Again = [{n, false, [{x, 1}, {z, 2}]}],
            C = write([A, B], c, 4, Again),
            ?assertEqual(Again, subs([C, A, B]))
        end}
     || {Name, Base} <- [
            {"shared history", write([], a, 1, Initial)},
            {"first changes after upgrade", {{0, 1, 0}, Initial}}
        ]
    ].

concurrent_resubscribe_test() ->
    Base = write([], n, 1, [{n, false, [{x, 1}]}]),
    A = write([Base], a, 2, [{n, false, []}]),
    B = write([Base], b, 3, [{n, false, []}]),
    New = [{n, false, [{x, 2}]}],
    C = write([B], b, 4, New),
    ?assertEqual(New, subs([A, C])).

qos_change_test() ->
    Base = write([], n, 1, [{n, false, [{x, 2}]}]),
    A = write([Base], a, 2, [{n, false, [{x, 0}]}]),
    B = write([Base], b, 3, [{n, false, [{x, 2}, {y, 1}]}]),
    ?assertEqual([{n, false, [{x, 0}, {y, 1}]}], subs([A, B])),
    C = write([Base], c, 4, [{n, false, [{x, 1}]}]),
    ?assertEqual(subs([A, C]), subs([C, A])),
    ?assertMatch([{n, false, [{x, _}]}], subs([A, C])).

queue_move_test() ->
    Base = write([], a, 1, [{a, false, [{x, 1}]}]),
    A = write([Base], a, 4, [{a, false, [{y, 2}]}]),
    B = write([Base], b, 3, [{b, false, [{x, 1}]}]),
    ?assertEqual([{b, false, [{y, 2}]}], subs([A, B])).

competing_migrations_test() ->
    Base = write([], a, 1, [{a, false, [{x, 1}]}]),
    B = write([Base], b, 2, [{b, false, [{x, 1}, {y, 0}]}]),
    C = write([Base], c, 3, [{c, false, [{x, 1}, {z, 1}]}]),
    Expected = [{c, false, [{x, 1}, {y, 0}, {z, 1}]}],
    ?assertEqual(Expected, subs([B, C])),
    ?assertEqual(Expected, subs([C, B])),
    ?assertEqual(Expected, subs([resolve([B, C]), B])).

session_reset_test() ->
    A = write([], a, 1, [{a, false, [{x, 1}]}]),
    B = {{0, 2, 0}, [{b, true, []}]},
    ?assertEqual([{b, true, []}], subs([A, B])),
    C = write([B], c, 3, [{c, false, [{y, 1}]}]),
    ?assertEqual([{c, false, [{y, 1}]}], subs([B, C])).

legacy_sibling_uses_timestamp_test() ->
    Old = {{0, 1, 0}, [{n, false, [{x, 1}]}]},
    Removed = write([Old], a, 2, [{n, false, []}]),
    Newer = {{0, 3, 0}, [{n, false, [{y, 1}]}]},
    ?assertEqual(Removed, resolve([Old, Removed])),
    ?assertEqual(Newer, resolve([Newer, Removed])),
    ?assertEqual(Newer, resolve([Old, Newer])),
    ?assertEqual(Removed, vmq_swc_subscriptions:latest([Old, Removed])).
