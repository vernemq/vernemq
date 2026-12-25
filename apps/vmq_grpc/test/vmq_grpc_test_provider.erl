%% @doc A minimal gRPC server implementing emqx.exhook.v2.HookProvider.
%%
%% `Handler' is called with the method's name and the decoded request. All
%% requests are also sent to the test process as `{grpc, Method, Request}'.
-module(vmq_grpc_test_provider).

-export([start/2, start/3, stop/1, port/1]).

-define(PB, vmq_grpc_exhook_pb).

start(Port, Handler) ->
    start(Port, Handler, #{transport => tcp}).

start(Port, Handler, Opts) ->
    TestPid = self(),
    {ok, Server} = h2:start_server(Port, Opts#{
        handler => fun(Conn, Sid, <<"POST">>, Path, Headers) ->
            <<"application/grpc">> = proplists:get_value(<<"content-type">>, Headers),
            <<"trailers">> = proplists:get_value(<<"te">>, Headers),
            <<"/emqx.exhook.v2.HookProvider/", Method/binary>> = Path,
            _ = h2:set_stream_handler(Conn, Sid, self()),
            <<0, Len:32, Body:Len/binary>> = recv_body(Conn, Sid, <<>>),
            {ReqMsg, RespMsg} = messages(Method),
            Req = ?PB:decode_msg(Body, ReqMsg),
            TestPid ! {grpc, Method, Req},
            respond(Conn, Sid, RespMsg, Handler(Method, Req))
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

respond(Conn, _Sid, _RespMsg, close) ->
    exit(Conn, kill);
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

messages(Method) ->
    #{input := Input, output := Output} = ?PB:find_rpc_def(
        'HookProvider', binary_to_existing_atom(Method)
    ),
    {Input, Output}.
