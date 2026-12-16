-module(vmq_swc_subscriptions).

-export([write/4, resolve/1, latest/1]).

%% Keep the subscriber list in the second element for older readers. Only
%% subscriber writes carry causal context, alongside their timestamp.
write(Values, Subs, Actor, Time) ->
    Set = previous(resolve(Values)),
    Current = riak_dt_orswot:value(Set),
    Next = members(Subs),
    Removed = ordsets:subtract(Current, Next),
    Added = ordsets:subtract(Next, Current),
    %% A subscribe on the original node can race a queue migration. Keep
    %% its actual session flag with the new route in that case.
    Owners = maps:from_list([{Node, true} || {route, Node, _, _} <- Added]),
    Active = [Owner || {owner, Node, _} = Owner <- Next, is_map_key(Node, Owners)],
    Ops = [{remove_all, Removed}, {add_all, ordsets:union(Added, Active)}],
    {ok, Updated} = riak_dt_orswot:update({update, Ops}, Actor, Set),
    pack(Time, Updated, Subs).

previous(undefined) ->
    riak_dt_orswot:new();
previous({{_Time, Bin}, _Subs}) when is_binary(Bin) ->
    unpack(Bin);
previous({Time, Subs}) ->
    %% Both sides of a partition must assign identical dots to the same
    %% pre-upgrade snapshot, even if their first edits are different.
    {ok, Set} = riak_dt_orswot:update(
        {add_all, members(Subs)}, term_to_binary(Time), riak_dt_orswot:new()
    ),
    Set.

resolve([]) ->
    undefined;
resolve([Value]) ->
    Value;
resolve(Values) ->
    %% A legacy sibling has no removal history. Guessing that all of its
    %% topics are new would reintroduce subscriptions after an unsubscribe.
    States = [{Time, Bin} || {{Time, Bin}, _} <- Values, is_binary(Bin)],
    case length(States) =:= length(Values) of
        false ->
            latest(Values);
        true ->
            [{Time, First} | Rest] = lists:reverse(lists:sort(States)),
            Set = lists:foldl(
                fun({_, Bin}, Acc) -> riak_dt_orswot:merge(Acc, unpack(Bin)) end,
                unpack(First),
                Rest
            ),
            pack(Time, Set, subscriptions(riak_dt_orswot:value(Set)))
    end.

latest([]) ->
    undefined;
latest(Values) ->
    {_, Value} = lists:max([{timestamp(Val), Val} || Val <- Values]),
    Value.

timestamp({{Time, Bin}, _}) when is_binary(Bin) -> Time;
timestamp({Time, _}) -> Time.

pack(Time, Set, Subs) ->
    {{Time, riak_dt_orswot:to_binary(Set)}, Subs}.

unpack(Bin) ->
    {ok, Set} = riak_dt_orswot:from_binary(Bin),
    Set.

%% A queue can move to another node during the partition. Track the topic
%% independently of its route so moving a queue is not a resubscribe.
members(Subs) ->
    ordsets:from_list(
        [{owner, Node, Clean} || {Node, Clean, _} <- Subs] ++
            [{topic, Topic} || {_, _, Topics} <- Subs, {Topic, _} <- Topics] ++
            [{route, Node, Topic, Info} || {Node, _, Topics} <- Subs, {Topic, Info} <- Topics]
    ).

subscriptions(Members) ->
    Live = maps:from_list([{Topic, true} || {topic, Topic} <- Members]),
    Sessions = lists:foldl(
        fun({owner, Node, Clean}, Acc) ->
            maps:update_with(Node, fun(Other) -> Clean andalso Other end, Clean, Acc)
        end,
        #{},
        [Owner || {owner, _, _} = Owner <- Members]
    ),
    Routes = lists:foldl(
        fun
            ({route, Node, Topic, Info}, Acc) when is_map_key(Topic, Live) ->
                Topics = maps:get(Node, Acc, #{}),
                Acc#{Node => Topics#{Topic => Info}};
            (_, Acc) ->
                Acc
        end,
        #{},
        Members
    ),
    [
        {Node, Clean, lists:sort(maps:to_list(maps:get(Node, Routes, #{})))}
     || {Node, Clean} <- lists:sort(maps:to_list(Sessions))
    ].
