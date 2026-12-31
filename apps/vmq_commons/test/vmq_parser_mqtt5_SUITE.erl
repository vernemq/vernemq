-module(vmq_parser_mqtt5_SUITE).

-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include("vmq_parser_mqtt5.hrl").

-import(vmq_parser_mqtt5, [enc_properties/1,
                           parse_properties/3]).

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok.

groups() ->
    [].

all() -> 
    [coalesced_packets_with_max_size,
     partial_trailing_packet_with_max_size,
     remaining_length_size_limit,
     parse_unparse_tests,
     parse_unparse_properties_test,
     parse_unparse_publish_test,
     parse_unparse_puback_test,
     parse_unparse_pubrec_test,
     parse_unparse_pubrel_test,
     parse_unparse_pubcomp_test,
     parse_unparse_subscribe_test,
     parse_unparse_suback_test,
     parse_unparse_unsubscribe_test,
     parse_unparse_unsuback_test,
     parse_unparse_pingreq_test,
     parse_unparse_pingresp_test,
     parse_unparse_disconnect_test,
     parse_unparse_auth_test,
     no_null_char_in_client,
     response_topic_utf8,
     subscribe_invalid_wildcard_in_word,
     duplicate_subscription_id_is_rejected,
     will_qos_3_is_rejected].

coalesced_packets_with_max_size(_Config) ->
    %% Exercise one- and two-byte Remaining Length encodings. The limit
    %% applies to each packet's Remaining Length, not the receive buffer.
    lists:foreach(
      fun(PayloadSize) ->
          Payload = binary:copy(<<"x">>, PayloadSize),
          Packet = vmq_parser_mqtt5:gen_publish(<<"a">>, 0, Payload, []),
          MaxSize = PayloadSize + 4, % topic length, topic and properties length
          {Frame, <<>>} = vmq_parser_mqtt5:parse(Packet, MaxSize),
          Tail = <<Packet/binary, Packet/binary>>,
          {Frame, Tail} = vmq_parser_mqtt5:parse(<<Packet/binary, Tail/binary>>, MaxSize),
          {Frame, Packet} = vmq_parser_mqtt5:parse(Tail, MaxSize),
          {Frame, <<>>} = vmq_parser_mqtt5:parse(Packet, MaxSize)
      end, [16, 4096]).

partial_trailing_packet_with_max_size(_Config) ->
    Packet = vmq_parser_mqtt5:gen_publish(<<"a">>, 0, <<"payload">>, []),
    <<_:8, MaxSize:8, _/binary>> = Packet,
    PartialSize = byte_size(Packet) - 1,
    <<Partial:PartialSize/binary, LastByte/binary>> = Packet,
    {Frame, <<>>} = vmq_parser_mqtt5:parse(Packet, MaxSize),
    {Frame, Partial} = vmq_parser_mqtt5:parse(<<Packet/binary, Partial/binary>>, MaxSize),
    more = vmq_parser_mqtt5:parse(Partial, MaxSize),
    {Frame, <<>>} = vmq_parser_mqtt5:parse(<<Partial/binary, LastByte/binary>>, MaxSize).

remaining_length_size_limit(_Config) ->
    Packet = vmq_parser_mqtt5:gen_publish(<<"a">>, 0, <<"payload">>, []),
    <<Header:2/binary, _/binary>> = Packet,
    <<_:8, MaxSize:8, _/binary>> = Packet,
    {Frame, <<>>} = vmq_parser_mqtt5:parse(Packet, MaxSize),
    {error, packet_exceeds_max_size} = vmq_parser_mqtt5:parse(Packet, MaxSize - 1),
    {error, packet_exceeds_max_size} = vmq_parser_mqtt5:parse(Header, MaxSize - 1),
    {Frame, Packet} = vmq_parser_mqtt5:parse(<<Packet/binary, Packet/binary>>, 0).

parse_unparse_tests(_Config) ->
    Properties = #{p_session_expiry_interval => 12341234},
    Opts = [{properties, Properties}],
    parse_unparse("connect", vmq_parser_mqtt5:gen_connect("test-client", Opts)),

    parse_unparse("connack SP=0, RC=0", vmq_parser_mqtt5:gen_connack(0, ?M5_CONNACK_ACCEPT, #{})),
    parse_unparse("connack SP=1, RC=0", vmq_parser_mqtt5:gen_connack(1, ?M5_CONNACK_ACCEPT, #{})),
    parse_unparse("connack SP=0, RC=16#81 (malformed packet)",
                  vmq_parser_mqtt5:gen_connack(0, ?M5_MALFORMED_PACKET, #{})),
    ConnAckProps =
        #{p_session_expiry_interval => 3600,
          p_receive_max => 10,
          p_max_qos => 1,
          p_retain_available => true,
          p_max_packet_size => 1024,
          p_assigned_client_id =>  <<"assigned_client_id">>,
          p_topic_alias_max => 100,
          p_reason_string =>  <<"there's a reason!">>,
          p_user_property => [{<<"key1">>, <<"val1">>},
                              {<<"key2">>, <<"val2">>}],
          p_wildcard_subs_available => true,
          p_sub_ids_available => true,
          p_shared_subs_available => true,
          p_server_keep_alive => 10000,
          p_response_info =>  <<"response information">>,
          p_server_ref =>  <<"server reference">>,
          p_authentication_method => <<"authentication method">>,
          p_authentication_data => <<"authentication data">>},
    parse_unparse("connack with properties", vmq_parser_mqtt5:gen_connack(0, ?M5_CONNACK_ACCEPT, ConnAckProps)).

parse_unparse_publish_test(_Config) ->
    parse_unparse("publish qos0", vmq_parser_mqtt5:gen_publish(<<"some/topic">>, 0, <<"payload">>, [])),
    parse_unparse("publish qos1", vmq_parser_mqtt5:gen_publish(<<"some/topic">>, 1, <<"payload">>, [{mid, 16}])),
    parse_unparse("publish qos2", vmq_parser_mqtt5:gen_publish(<<"some/topic">>, 2, <<"payload">>, [{mid, 32}])),

    Properties = #{p_payload_format_indicator => utf8,
                   p_message_expiry_interval => 3600,
                   p_topic_alias => 42,
                   p_response_topic => <<"my/response/topic">>,
                   p_correlation_data => <<"correlation data">>},

    parse_unparse("publish with properties",
                  vmq_parser_mqtt5:gen_publish(<<"some/topic">>, 2, <<"payload">>, [{properties, Properties}])),
    parse_unparse("publish topic alias",
                  vmq_parser_mqtt5:gen_publish(<<>>, 1, <<"topic alias payload">>,
                                               [{properties, #{p_topic_alias => 3}}, {mid, 6}])).

parse_unparse_puback_test(_Config) ->
    parse_unparse("puback", vmq_parser_mqtt5:gen_puback(5, ?M5_GRANTED_QOS0, #{})),
    Properties = #{p_reason_string => <<"no subscribers for topic /topic">>,
                   p_user_property => [{<<"key">>, <<"val">>}]},
    parse_unparse("puback with reason_code and properties",
                  vmq_parser_mqtt5:gen_puback(5, ?M5_NO_MATCHING_SUBSCRIBERS, Properties)).

parse_unparse_pubrec_test(_Config) ->
    parse_unparse("pubrec", vmq_parser_mqtt5:gen_pubrec(5, 0, #{})),
    Properties = #{p_reason_string => <<"no subscribers for topic /topic">>,
                   p_user_property => [{<<"key">>, <<"val">>}]},
    parse_unparse("pubrec with reason_code and properties",
                  vmq_parser_mqtt5:gen_pubrec(5, ?M5_NO_MATCHING_SUBSCRIBERS, Properties)).

parse_unparse_pubrel_test(_Config) ->
    parse_unparse("pubrel", vmq_parser_mqtt5:gen_pubrel(5, 0, #{})),
    Properties = #{p_reason_string => <<"no subscribers for topic /topic">>,
                   p_user_property => [{<<"key">>, <<"val">>}]},
    parse_unparse("pubrel with reason_code and properties",
                  vmq_parser_mqtt5:gen_pubrel(5, ?M5_NO_MATCHING_SUBSCRIBERS, Properties)).

parse_unparse_pubcomp_test(_Config) ->
    parse_unparse("pubcomp", vmq_parser_mqtt5:gen_pubcomp(5, 0, #{})),
    Properties = #{p_reason_string => <<"no subscribers for topic /topic">>,
                   p_user_property => [{<<"key">>, <<"val">>}]},
    parse_unparse("pubcomp with reason_code and properties",
                  vmq_parser_mqtt5:gen_pubcomp(5, ?M5_NO_MATCHING_SUBSCRIBERS, Properties)).

parse_unparse_subscribe_test(_Config) ->
    Properties = #{p_subscription_id => [45],
                   p_user_property => [{<<"key">>, <<"val">>}]},
    Topics = [#mqtt5_subscribe_topic{
                 topic = <<"topic/0">>,
                 qos = 0,
                 no_local = false,
                 rap = false,
                 retain_handling = send_retain},
              #mqtt5_subscribe_topic{
                 topic = <<"topic/1">>,
                 qos = 1,
                 no_local = true,
                 rap = true,
                 retain_handling = send_if_new_sub},
              #mqtt5_subscribe_topic{
                 topic = <<"topic/2">>,
                 qos = 2,
                 no_local = false,
                 rap = false,
                 retain_handling = dont_send}],
    parse_unparse("subscribe with properties",
                  vmq_parser_mqtt5:gen_subscribe(6, Topics, Properties)).

parse_unparse_suback_test(_Config) ->
    Properties = #{p_reason_string => <<"a great reason">>,
                   p_user_property => [{<<"key">>, <<"val">>}]},
    ReasonCodes = [?M5_GRANTED_QOS0, ?M5_GRANTED_QOS1, ?M5_GRANTED_QOS2,
                   ?M5_UNSPECIFIED_ERROR, ?M5_IMPL_SPECIFIC_ERROR, 
                   ?M5_NOT_AUTHORIZED, ?M5_TOPIC_FILTER_INVALID, 
                   ?M5_PACKET_ID_IN_USE, ?M5_QUOTA_EXCEEDED, 
                   ?M5_SHARED_SUBS_NOT_SUPPORTED, 
                   ?M5_SUBSCRIPTION_IDS_NOT_SUPPORTED, 
                   ?M5_WILDCARD_SUBS_NOT_SUPPORTED],
    parse_unparse("suback with properties",
                  vmq_parser_mqtt5:gen_suback(7, ReasonCodes, Properties)), 
    parse_unparse("suback",
                  vmq_parser_mqtt5:gen_suback(8, [?M5_GRANTED_QOS0], #{})).

parse_unparse_unsubscribe_test(_Config) ->
    Properties = #{p_user_property => [{<<"key">>, <<"val">>}]},
    Topics = [<<"topic/0">>,
              <<"topic/#">>,
              <<"topic/+/1">>],
    parse_unparse("unsubscribe with properties",
                  vmq_parser_mqtt5:gen_unsubscribe(6, Topics, Properties)).

parse_unparse_unsuback_test(_Config) ->
    Properties = #{p_reason_string => <<"a great reason">>,
                   p_user_property => [{<<"key">>, <<"val">>}]},
    ReasonCodes = [?M5_SUCCESS,
                   ?M5_NO_SUBSCRIPTION_EXISTED,
                   ?M5_UNSPECIFIED_ERROR,
                   ?M5_IMPL_SPECIFIC_ERROR,
                   ?M5_NOT_AUTHORIZED,
                   ?M5_TOPIC_FILTER_INVALID,
                   ?M5_PACKET_ID_IN_USE],
    parse_unparse("unsuback with properties",
                  vmq_parser_mqtt5:gen_unsuback(7, ReasonCodes, Properties)),
    parse_unparse("unsuback",
                  vmq_parser_mqtt5:gen_unsuback(8, [?M5_SUCCESS], #{})).

parse_unparse_pingreq_test(_Config) ->
    parse_unparse("pingreq", vmq_parser_mqtt5:gen_pingreq()).

parse_unparse_pingresp_test(_Config) ->
    parse_unparse("pingresp", vmq_parser_mqtt5:gen_pingresp()).

parse_unparse_disconnect_test(_Config) ->
    Properties = #{p_session_expiry_interval => 3600,
                   p_reason_string => <<"a great reason">>,
                   p_user_property => [{<<"key">>, <<"val">>}],
                   p_server_ref => <<"some other server">>},
    parse_unparse("disconnect with properties", vmq_parser_mqtt5:gen_disconnect(?M5_NORMAL_DISCONNECT, Properties)).

parse_unparse_auth_test(_Config) ->
    Properties = #{p_authentication_method => <<"auth method">>,
                   p_authentication_data => <<"auth data">>,
                   p_reason_string => <<"a great reason">>,
                   p_user_property => [{<<"key">>, <<"val">>}]},
    parse_unparse("auth with properties", vmq_parser_mqtt5:gen_auth(?M5_SUCCESS, Properties)).

parse_unparse_properties_test(_Config) ->
    parse_unparse_property(#{p_payload_format_indicator => utf8}),
    parse_unparse_property(#{p_payload_format_indicator => unspecified}),

    parse_unparse_property(#{p_message_expiry_interval => 123}),

    parse_unparse_property(#{p_content_type => <<"some content type">>}),

    parse_unparse_property(#{p_response_topic => <<"a response topic">>}),

    parse_unparse_property(#{p_correlation_data => <<"correlation data">>}),

    parse_unparse_property(#{p_subscription_id => [123412345]}),

    parse_unparse_property(#{p_session_expiry_interval => 123412345}),

    parse_unparse_property(#{p_assigned_client_id => <<"assigned client id">>}),

    parse_unparse_property(#{p_server_keep_alive => 3600}),

    parse_unparse_property(#{p_authentication_method => <<"authentication method">>}),

    parse_unparse_property(#{p_authentication_data => <<"authentication data">>}),

    parse_unparse_property(#{p_request_problem_info => true}),
    parse_unparse_property(#{p_request_problem_info => false}),

    parse_unparse_property(#{p_will_delay_interval => 3600}),

    parse_unparse_property(#{p_request_response_info => true}),
    parse_unparse_property(#{p_request_response_info => false}),

    parse_unparse_property(#{p_response_info => <<"response information">>}),

    parse_unparse_property(#{p_server_ref => <<"server reference">>}),

    parse_unparse_property(#{p_reason_string => <<"reason string">>}),

    parse_unparse_property(#{p_receive_max => 65535}),

    parse_unparse_property(#{p_topic_alias_max => 65535}),

    parse_unparse_property(#{p_topic_alias => 65535}),

    parse_unparse_property(#{p_max_qos => 0}),
    parse_unparse_property(#{p_max_qos => 1}),

    parse_unparse_property(#{p_retain_available => true}),
    parse_unparse_property(#{p_retain_available => false}),

    parse_unparse_property(#{p_user_property => [{<<"key">>, <<"val">>}]}),

    parse_unparse_property(#{p_max_packet_size => 12341234}),

    parse_unparse_property(#{p_wildcard_subs_available => true}),
    parse_unparse_property(#{p_wildcard_subs_available => false}),

    parse_unparse_property(#{p_sub_ids_available => true}),
    parse_unparse_property(#{p_sub_ids_available => false}),

    parse_unparse_property(#{p_shared_subs_available => true}),
    parse_unparse_property(#{p_shared_subs_available => false}).

no_null_char_in_client(_Config) ->
    C = vmq_parser_mqtt5:gen_connect(<<1,0>>, []),
    {{error, invalid_utf8_string}, <<>>} = vmq_parser_mqtt5:parse(C).

response_topic_utf8(_Config) ->
    %% Exact QoS 1 PUBLISH from issue #2661.
    Bad = binary:decode_hex(<<"32130003612F6200070608000361FF62736C696365">>),
    {{error, invalid_utf8_string}, <<>>} = vmq_parser_mqtt5:parse(Bad),
    InvalidTopics = [<<"a", 255, "b">>, <<"a", 0, "b">>,
                     <<16#C0, 16#AF>>, <<16#ED, 16#A0, 16#80>>,
                     <<16#F4, 16#90, 16#80, 16#80>>, <<"a", 16#E2, 16#82>>],
    lists:foreach(
      fun(Topic) ->
          lists:foreach(
            fun(QoS) ->
                Publish = vmq_parser_mqtt5:gen_publish(
                            <<"a/b">>, QoS, <<"slice">>,
                            [{mid, 7}, {properties, #{p_response_topic => Topic}}]),
                {{error, invalid_utf8_string}, <<>>} = vmq_parser_mqtt5:parse(Publish)
            end, [0, 1, 2]),
          %% Will Properties share the same property parser.
          LWT = #mqtt5_lwt{will_properties = #{p_response_topic => Topic},
                          will_topic = [<<"will">>], will_msg = <<"message">>,
                          will_retain = false, will_qos = 0},
          Connect = vmq_parser_mqtt5:gen_connect("response-topic-test", [{lwt, LWT}]),
          {{error, invalid_utf8_string}, <<>>} = vmq_parser_mqtt5:parse(Connect)
      end, InvalidTopics),
    %% Valid UTF-8 stays a binary; Binary Data properties need not be UTF-8.
    Properties = #{p_response_topic => <<"réponse/主题"/utf8>>,
                   p_correlation_data => <<0, 255, 16#E2>>},
    Good = vmq_parser_mqtt5:gen_publish(
             <<"a/b">>, 1, <<"slice">>, [{mid, 7}, {properties, Properties}]),
    {#mqtt5_publish{properties = Properties}, <<>>} = vmq_parser_mqtt5:parse(Good),
    parse_unparse("publish with UTF-8 Response Topic", Good),
    GoodLWT = #mqtt5_lwt{will_properties = Properties, will_topic = [<<"will">>],
                         will_msg = <<"message">>, will_retain = false, will_qos = 0},
    GoodConnect = vmq_parser_mqtt5:gen_connect("response-topic-test", [{lwt, GoodLWT}]),
    {#mqtt5_connect{lwt = #mqtt5_lwt{will_properties = Properties}}, <<>>} =
        vmq_parser_mqtt5:parse(GoodConnect).

will_qos_3_is_rejected(_Config) ->
    %% A Will QoS of 3 is a Malformed Packet [MQTT-3.1.2-12].
    LWT = #mqtt5_lwt{will_properties = #{}, will_topic = [<<"will">>, <<"topic">>],
                     will_msg = <<"will message">>, will_retain = false, will_qos = 3},
    Bad = vmq_parser_mqtt5:gen_connect("test-client", [{lwt, LWT}]),
    {{error, invalid_will_qos}, <<>>} = vmq_parser_mqtt5:parse(Bad),
    Good = vmq_parser_mqtt5:gen_connect("test-client", [{lwt, LWT#mqtt5_lwt{will_qos = 2}}]),
    {#mqtt5_connect{lwt = #mqtt5_lwt{will_qos = 2}}, <<>>} = vmq_parser_mqtt5:parse(Good).

subscribe_invalid_wildcard_in_word(_Config) ->
    %% A SUBSCRIBE whose topic filter contains a '+' wildcard in the middle
    %% of a word is invalid per [MQTT-4.7.1-3] (the wildcard must occupy an
    %% entire level). The parser surfaces this as a frame-level error embedded
    %% in a {Frame, Rest} tuple, which the session FSM must treat as a protocol
    %% error rather than feeding it to the state machine as an unexpected
    %% message.
    SubPlus = vmq_parser_mqtt5:gen_subscribe(
                123, [#mqtt5_subscribe_topic{topic = <<"sport/tennis+">>, qos = 0,
                                       no_local = false, rap = false,
                                       retain_handling = send_retain}], #{}),
    {{error, 'no_+_allowed_in_word'}, <<>>} = vmq_parser_mqtt5:parse(SubPlus),
    SubHash = vmq_parser_mqtt5:gen_subscribe(
                124, [#mqtt5_subscribe_topic{topic = <<"sport/tennis#">>, qos = 0,
                                       no_local = false, rap = false,
                                       retain_handling = send_retain}], #{}),
    {{error, 'no_#_allowed_in_word'}, <<>>} = vmq_parser_mqtt5:parse(SubHash),
    %% Same handling applies to UNSUBSCRIBE topic filters.
    Unsub = vmq_parser_mqtt5:gen_unsubscribe(125, [<<"sport/tennis+">>], #{}),
    {{error, 'no_+_allowed_in_word'}, <<>>} = vmq_parser_mqtt5:parse(Unsub).

duplicate_subscription_id_is_rejected(_Config) ->
    %% It is a Protocol Error to include the Subscription Identifier more
    %% than once in a SUBSCRIBE packet (MQTT 5.0 section 3.8.2.1.2).
    Topic = #mqtt5_subscribe_topic{topic = <<"duplicate/subscription/id">>, qos = 0,
                                   no_local = false, rap = false,
                                   retain_handling = send_retain},
    Subscribe = vmq_parser_mqtt5:gen_subscribe(
                  126, [Topic], #{p_subscription_id => [42, 43]}),
    {{error, duplicate_subscription_id}, <<>>} = vmq_parser_mqtt5:parse(Subscribe),

    %% Multiple Subscription Identifiers remain valid in a PUBLISH packet.
    Publish = vmq_parser_mqtt5:gen_publish(
                <<"duplicate/subscription/id">>, 0, <<"payload">>,
                [{properties, #{p_subscription_id => [42, 43]}}]),
    {#mqtt5_publish{properties = #{p_subscription_id := PublishIds}}, <<>>} =
        vmq_parser_mqtt5:parse(Publish),
    [42, 43] = lists:sort(PublishIds).

parse_unparse_property(Property) ->
    Encoded = enc_property_(Property),
    Parsed = parse_properties(Encoded, #{}, ?allProps),
    compare_property(Property, Parsed).

enc_property_(Property) ->
    iolist_to_binary(enc_properties(maps:to_list(Property))).

compare_property(P, P) -> true.

parse_unparse(Test, Frame) ->
    io:format(user, "parse/unparse: ~p~n", [Test]),
    {ParsedFrame, <<>>} = vmq_parser_mqtt5:parse(Frame),
    SerializedFrame = iolist_to_binary(vmq_parser_mqtt5:serialise(ParsedFrame)),
    compare_frame(Test, Frame, SerializedFrame).

compare_frame(_, F, F) -> true;
compare_frame(_, F1, F2) ->
    throw({not_equal, F1, F2, {parsed, vmq_parser_mqtt5:parse(F1), vmq_parser_mqtt5:parse(F2)}}).
