-module(vmq_parser_SUITE).

%% Note: This directive should only be used in test suites.
-compile(export_all).

-include_lib("common_test/include/ct.hrl").

%%--------------------------------------------------------------------
%% COMMON TEST CALLBACK FUNCTIONS
%%--------------------------------------------------------------------
init_per_suite(Config) ->
    application:ensure_started(credentials_obfuscation),    
    credentials_obfuscation:set_secret(<<"Testing">>),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok.

all() ->
    [
     no_max_size_more_data,
     no_max_size_ok,
     enough_data_max_exceeded,
     enough_data_max_not_exceeded,
     not_enough_data_max_exceeded,
      not_enough_data_max_not_exceeded,
      coalesced_packets_with_max_size,
      partial_trailing_packet_with_max_size,
      remaining_length_size_limit,
      parse_unparse_tests,
      suback_rejects_invalid_return_codes,
      no_null_char_in_client,
      subscribe_invalid_wildcard_in_word,
      will_qos_3_is_rejected
     ].

%%--------------------------------------------------------------------
%% TEST CASES
%%--------------------------------------------------------------------

no_max_size_more_data(_Config) ->
    CompletePacket = packet:gen_publish(<<"a nice topic">>, 1, <<"a complete payload">>, []),
    PartialSize = byte_size(CompletePacket) - 1,
    <<IncompletePacket:PartialSize/binary, _LastByte/binary>> = CompletePacket,
    more = vmq_parser:parse(IncompletePacket, 0).

no_max_size_ok(_Config) ->
    CompletePacket = packet:gen_publish(<<"a nice topic">>, 1, <<"a complete payload">>, []),
    {_, <<>>} = vmq_parser:parse(CompletePacket, 0).

enough_data_max_exceeded(_Config) ->
    CompletePacket = packet:gen_publish(<<"a nice topic">>, 1, <<"a complete payload">>, []),
    {error, packet_exceeds_max_size} = vmq_parser:parse(CompletePacket, 10).

enough_data_max_not_exceeded(_Config) ->
    CompletePacket = packet:gen_publish(<<"a nice topic">>, 1, <<"a complete payload">>, []),
    {_, <<>>} = vmq_parser:parse(CompletePacket, byte_size(CompletePacket)).

not_enough_data_max_exceeded(_Config) ->
    CompletePacket = packet:gen_publish(<<"a nice topic">>, 1, <<"a complete payload">>, []),
    PartialSize = byte_size(CompletePacket) - 1,
    <<IncompletePacket:PartialSize/binary, _LastByte/binary>> = CompletePacket,
    {error, packet_exceeds_max_size} = vmq_parser:parse(IncompletePacket, 3).

not_enough_data_max_not_exceeded(_Config) ->
    CompletePacket = packet:gen_publish(<<"a nice topic">>, 1, <<"a complete payload">>, []),
    PartialSize = byte_size(CompletePacket) - 1,
    <<IncompletePacket:PartialSize/binary, _LastByte/binary>> = CompletePacket,
    more  = vmq_parser:parse(IncompletePacket, byte_size(CompletePacket)).

coalesced_packets_with_max_size(_Config) ->
    %% Exercise one- and two-byte Remaining Length encodings. The limit
    %% applies to each packet's Remaining Length, not the receive buffer.
    lists:foreach(
      fun(PayloadSize) ->
          Payload = binary:copy(<<"x">>, PayloadSize),
          Packet = vmq_parser:gen_publish(<<"a">>, 0, Payload, []),
          MaxSize = PayloadSize + 3, % topic length field and one-byte topic
          {Frame, <<>>} = vmq_parser:parse(Packet, MaxSize),
          Tail = <<Packet/binary, Packet/binary>>,
          {Frame, Tail} = vmq_parser:parse(<<Packet/binary, Tail/binary>>, MaxSize),
          {Frame, Packet} = vmq_parser:parse(Tail, MaxSize),
          {Frame, <<>>} = vmq_parser:parse(Packet, MaxSize)
      end, [16, 4096]).

partial_trailing_packet_with_max_size(_Config) ->
    Packet = vmq_parser:gen_publish(<<"a">>, 0, <<"payload">>, []),
    <<_:8, MaxSize:8, _/binary>> = Packet,
    PartialSize = byte_size(Packet) - 1,
    <<Partial:PartialSize/binary, LastByte/binary>> = Packet,
    {Frame, <<>>} = vmq_parser:parse(Packet, MaxSize),
    {Frame, Partial} = vmq_parser:parse(<<Packet/binary, Partial/binary>>, MaxSize),
    more = vmq_parser:parse(Partial, MaxSize),
    {Frame, <<>>} = vmq_parser:parse(<<Partial/binary, LastByte/binary>>, MaxSize).

remaining_length_size_limit(_Config) ->
    Packet = vmq_parser:gen_publish(<<"a">>, 0, <<"payload">>, []),
    <<Header:2/binary, _/binary>> = Packet,
    <<_:8, MaxSize:8, _/binary>> = Packet,
    {Frame, <<>>} = vmq_parser:parse(Packet, MaxSize),
    {error, packet_exceeds_max_size} = vmq_parser:parse(Packet, MaxSize - 1),
    {error, packet_exceeds_max_size} = vmq_parser:parse(Header, MaxSize - 1),
    {Frame, Packet} = vmq_parser:parse(<<Packet/binary, Packet/binary>>, 0).

no_null_char_in_client(_Config) ->
    C = vmq_parser:gen_connect(<<1,0>>, []),
    {{error, invalid_utf8_string}, <<>>} = vmq_parser:parse(C).

will_qos_3_is_rejected(_Config) ->
    %% If the Will Flag is set, the Will QoS MUST NOT be 3 [MQTT-3.1.2-14].
    Will = [{will_topic, "will/topic"}, {will_msg, "will message"}],
    Bad = vmq_parser:gen_connect("test-client", [{will_qos, 3} | Will]),
    {{error, invalid_will_qos}, <<>>} = vmq_parser:parse(Bad),
    Good = vmq_parser:gen_connect("test-client", [{will_qos, 2} | Will]),
    {Frame, <<>>} = vmq_parser:parse(Good),
    mqtt_connect = element(1, Frame).

subscribe_invalid_wildcard_in_word(_Config) ->
    %% A SUBSCRIBE whose topic filter contains a '+' wildcard in the middle
    %% of a word is invalid per [MQTT-4.7.1-3] (the wildcard must occupy an
    %% entire level). The parser surfaces this as a frame-level error embedded
    %% in a {Frame, Rest} tuple, which the session FSM must treat as a protocol
    %% error rather than feeding it to the state machine as an unexpected
    %% message.
    SubPlus = vmq_parser:gen_subscribe(123, "sport/tennis+", 0),
    {{error, 'no_+_allowed_in_word'}, <<>>} = vmq_parser:parse(SubPlus),
    SubHash = vmq_parser:gen_subscribe(124, "sport/tennis#", 0),
    {{error, 'no_#_allowed_in_word'}, <<>>} = vmq_parser:parse(SubHash),
    %% Same handling applies to UNSUBSCRIBE topic filters.
    Unsub = vmq_parser:gen_unsubscribe(125, "sport/tennis+"),
    {{error, 'no_+_allowed_in_word'}, <<>>} = vmq_parser:parse(Unsub).

parse_unparse_tests(_Config) ->
    compare_frame("connect1", vmq_parser:gen_connect("test-client", [])),
    compare_frame("connect2", vmq_parser:gen_connect("test-client", [{will_topic, "test-will-topic"},
                                                          {will_msg, "this is a samp"},
                                                          {will_qos, 2},
                                                          {username, "joe"},
                                                          {password, "secret"}])),
    compare_frame("connack", vmq_parser:gen_connack()),
    compare_frame("connackSessionPresentTrue", vmq_parser:gen_connack(1, 0)),
    compare_frame("connackSessionPresentFalse", vmq_parser:gen_connack(0, 0)),
    compare_frame("publish1", vmq_parser:gen_publish("test-topic", 0, <<"test-payload">>, [{dup, true}, {retain, true}])),
    compare_frame("publish2", vmq_parser:gen_publish("test-topic", 2, crypto:strong_rand_bytes(1000), [{dup, true}, {retain, true}])),
    compare_frame("publish3", vmq_parser:gen_publish("test-topic", 2, crypto:strong_rand_bytes(100000), [{dup, true}, {retain, true}])),
    compare_frame("publish4", vmq_parser:gen_publish("test-topic", 2, crypto:strong_rand_bytes(2097153), [{dup, true}, {retain, true}])),

    compare_frame("puback", vmq_parser:gen_puback(123)),
    compare_frame("pubrec", vmq_parser:gen_pubrec(123)),
    compare_frame("pubrel1", vmq_parser:gen_pubrel(123)),
    compare_frame("pubcomp", vmq_parser:gen_pubcomp(123)),

    compare_frame("subscribe", vmq_parser:gen_subscribe(123, "test/hello/world", 2)),
    compare_frame("subscribe_multi", vmq_parser:gen_subscribe(123, [{"test/1", 1}, {"test/2", 2}])),
    compare_frame("suback", vmq_parser:gen_suback(123, 2)),
    compare_frame("suback_multi", vmq_parser:gen_suback(123, [0,1,2])),
    compare_frame("suback_0x80", vmq_parser:gen_suback(123, not_allowed)),
    compare_frame("suback_multi_0x80", vmq_parser:gen_suback(123, [0,not_allowed,2])),

    compare_frame("unsubscribe", vmq_parser:gen_unsubscribe(123, "test/hello/world")),
    compare_frame("unsuback", vmq_parser:gen_unsuback(123)),

    compare_frame("pingreq", vmq_parser:gen_pingreq()),
    compare_frame("pingresp", vmq_parser:gen_pingresp()),
    compare_frame("disconnect", vmq_parser:gen_disconnect()).

suback_rejects_invalid_return_codes(_Config) ->
    {{mqtt_suback, 123, {error, cant_parse_acks}}, <<>>} =
        vmq_parser:parse(<<16#90, 3, 0, 123, 3>>),
    {{mqtt_suback, 123, {error, cant_parse_acks}}, <<>>} =
        vmq_parser:parse(<<16#90, 3, 0, 123, 4>>).

compare_frame(Test, Frame) ->
    io:format(user, "---- compare test: ~p~n", [Test]),
    {ParsedFrame, <<>>} = vmq_parser:parse(Frame),
    SerializedFrame = iolist_to_binary(vmq_parser:serialise(ParsedFrame)),
    compare_frame(Test, Frame, SerializedFrame).
compare_frame(_, F, F) -> true.
    
