%% @doc A minimal gRPC server which implements vernemq.hooks.v1.HookService.
%%
%% `Handler' is called with the name of the call and the decoded request. All
%% requests are also sent to the test process as `{grpc, Name, Request}'.
-module(vmq_grpc_test_service).

-export([start/2, start/3, stop/1, port/1]).

-define(PB, vmq_grpc_pb).

start(Port, Handler) ->
    start(Port, Handler, #{transport => tcp}).

start(Port, Handler, Opts) ->
    TestPid = self(),
    {ok, Server} = h2:start_server(Port, Opts#{
        handler => fun(Conn, Sid, <<"POST">>, Path, Headers) ->
            <<"application/grpc">> = proplists:get_value(<<"content-type">>, Headers),
            <<"trailers">> = proplists:get_value(<<"te">>, Headers),
            <<"/vernemq.hooks.v1.HookService/", Name0/binary>> = Path,
            Name = binary_to_existing_atom(Name0),
            _ = h2:set_stream_handler(Conn, Sid, self()),
            <<0, Len:32, Body:Len/binary>> = recv_body(Conn, Sid, <<>>),
            #{input := ReqMsg, output := RespMsg} = ?PB:find_rpc_def('HookService', Name),
            Req = ?PB:decode_msg(Body, ReqMsg),
            TestPid ! {grpc, Name, Req},
            respond(Conn, Sid, RespMsg, Handler(Name, Req))
        end
    }),
    Server.

stop(Server) ->
    h2:stop_server(Server).

port(Server) ->
    h2:server_port(Server).

recv_body(Conn, Sid, Acc) ->
    receive
        {h2, Conn, {data, Sid, Data, true}} -> <<Acc/binary, Data/binary>>;
        {h2, Conn, {data, Sid, Data, false}} -> recv_body(Conn, Sid, <<Acc/binary, Data/binary>>)
    after 5000 -> exit(no_body)
    end.

respond(_Conn, _Sid, _RespMsg, noreply) ->
    ok;
respond(Conn, Sid, _RespMsg, {http_status, Status}) ->
    h2:respond(Conn, Sid, Status, [], <<"no gRPC here">>);
respond(Conn, Sid, _RespMsg, {grpc_status, Status}) ->
    %% a "Trailers-Only" response
    h2:respond(
        Conn,
        Sid,
        200,
        [
            {<<"content-type">>, <<"application/grpc">>},
            {<<"grpc-status">>, integer_to_binary(Status)},
            {<<"grpc-message">>, <<"failed">>}
        ],
        <<>>
    );
respond(Conn, Sid, _RespMsg, {raw, Data}) ->
    respond_data(Conn, Sid, Data);
respond(Conn, Sid, RespMsg, Resp) ->
    Msg = ?PB:encode_msg(Resp, RespMsg),
    respond_data(Conn, Sid, <<0, (byte_size(Msg)):32, Msg/binary>>).

respond_data(Conn, Sid, Data) ->
    ok = h2:send_response(Conn, Sid, 200, [{<<"content-type">>, <<"application/grpc">>}]),
    case h2:send_data(Conn, Sid, Data, false, #{block => 5000}) of
        ok -> h2:send_trailers(Conn, Sid, [{<<"grpc-status">>, <<"0">>}]);
        Error -> Error
    end.
