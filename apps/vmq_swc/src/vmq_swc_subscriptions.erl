-module(vmq_swc_subscriptions).

-export([write/4, resolve/1, latest/1]).

%% Keep the subscriber list in the second element for older readers. Only
%% subscriber writes carry causal context, alongside their timestamp.
write(Values, [{Node, false, Topics}] = Subs, Actor, Time) ->
    Set = previous(resolve(Values)),
    Current = riak_dt_orswot:value(Set),
    Owner =
        case owner(Current) of
            {owner, _, Node} = Existing -> Existing;
            _ -> {owner, Time, Node}
        end,
    Next = members(Owner, Topics),
    Removed = ordsets:subtract(Current, Next),
    Added = ordsets:subtract(Next, Current),
    Ops = [{remove_all, Removed}, {add_all, Added}],
    {ok, Updated} = riak_dt_orswot:update({update, Ops}, Actor, Set),
    pack(Time, Updated, Subs).

previous({{_Time, Bin}, _Subs}) when is_binary(Bin) ->
    unpack(Bin);
previous({Time, [{Node, false, Topics}]}) ->
    %% Pre-upgrade snapshots need identical dots on both sides of a partition.
    Initial = members({owner, Time, Node}, Topics),
    {ok, Set} = riak_dt_orswot:update(
        {add_all, Initial}, term_to_binary(Time), riak_dt_orswot:new()
    ),
    Set;
previous(_) ->
    riak_dt_orswot:new().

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

%% A queue move replaces the observed owner without re-adding its topics.
%% A QoS change likewise must not undo a concurrent unsubscribe.
members(Owner, Topics) ->
    ordsets:from_list(
        [Owner] ++
            [{topic, Topic} || {Topic, _} <- Topics] ++
            [{info, Topic, Info} || {Topic, Info} <- Topics]
    ).

%% Concurrent moves elect one owner by migration timestamp, then node.
%% Ordinary subscription writes leave that timestamp unchanged.
owner(Members) ->
    lists:foldl(
        fun
            ({owner, _, _} = Owner, undefined) -> Owner;
            ({owner, _, _} = Owner, Acc) -> max(Owner, Acc);
            (_, Acc) -> Acc
        end,
        undefined,
        Members
    ).

subscriptions(Members) ->
    {owner, _, Node} = owner(Members),
    Live = maps:from_list([{Topic, true} || {topic, Topic} <- Members]),
    Topics = maps:from_list([
        {Topic, Info}
     || {info, Topic, Info} <- Members, is_map_key(Topic, Live)
    ]),
    [{Node, false, lists:sort(maps:to_list(Topics))}].
