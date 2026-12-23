-module(vmq_swc_peer_service_gossip_tests).

-include_lib("eunit/include/eunit.hrl").

receive_state_cast_test() ->
    Gossip = vmq_swc_peer_service_gossip,
    true = register(Gossip, self()),
    try
        ok = Gossip:receive_state(peer_state),
        receive
            {'$gen_cast', Request} ->
                ?assertEqual({receive_state, peer_state}, Request)
        after 1000 ->
            error(missing_gossip_cast)
        end
    after
        unregister(Gossip)
    end.
