%% Copyright 2026 Octavo Labs/VerneMQ (https://vernemq.com/)
%% and Individual Contributors.
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.

%% @doc The URL of a gRPC service, and the TLS options for all of them.
-module(vmq_grpc_endpoint).

-export([normalize/1, parse/1, ssl_opts/0]).

%% As returned by `normalize/1'
-type url() :: binary().
-type endpoint() :: #{
    host := string(),
    port := inet:port_number(),
    scheme := binary(),
    authority := binary(),
    transport := tcp | ssl
}.
-export_type([url/0, endpoint/0]).

%% @doc Endpoints are compared by their URL, so there has to be one for each.
-spec normalize(string() | binary()) -> {ok, url()} | {error, invalid_endpoint}.
normalize(Url) ->
    maybe
        {ok, #{scheme := Scheme, authority := Authority}} ?= parse(Url),
        {ok, <<Scheme/binary, "://", Authority/binary>>}
    end.

-spec parse(string() | binary()) -> {ok, endpoint()} | {error, invalid_endpoint}.
parse(Url) ->
    try uri_string:parse(unicode:characters_to_list(Url)) of
        #{scheme := Scheme, host := [_ | _] = Host, path := Path} = Uri when
            Path =:= ""; Path =:= "/"
        ->
            IsPlain = map_size(maps:with([userinfo, query, fragment], Uri)) =:= 0,
            Port = maps:get(port, Uri, undefined),
            case string:lowercase(Scheme) of
                "http" when IsPlain -> endpoint(tcp, <<"http">>, Host, Port, 80);
                "https" when IsPlain -> endpoint(ssl, <<"https">>, Host, Port, 443);
                _ -> {error, invalid_endpoint}
            end;
        _ ->
            {error, invalid_endpoint}
    catch
        _:_ -> {error, invalid_endpoint}
    end.

endpoint(Transport, Scheme, Host0, Port0, DefaultPort) ->
    Host = string:lowercase(Host0),
    Port =
        case is_integer(Port0) of
            true -> Port0;
            false -> DefaultPort
        end,
    case Port > 0 andalso Port < 65536 of
        true ->
            {ok, #{
                host => Host,
                port => Port,
                scheme => Scheme,
                authority => iolist_to_binary([authority_host(Host), $:, integer_to_list(Port)]),
                transport => Transport
            }};
        false ->
            {error, invalid_endpoint}
    end.

authority_host(Host) ->
    case inet:parse_ipv6strict_address(Host) of
        {ok, _} -> [$[, Host, $]];
        {error, _} -> Host
    end.

%% @doc The certificates of the operating system are used unless there's a `cafile'.
-spec ssl_opts() -> {ok, [ssl:tls_client_option()]} | {error, term()}.
ssl_opts() ->
    try
        Verify =
            case application:get_env(vmq_grpc, verify_peer, true) of
                true ->
                    [
                        {verify, verify_peer},
                        {customize_hostname_check, [
                            {match_fun, public_key:pkix_verify_hostname_match_fun(https)}
                        ]}
                        | ca_opts()
                    ];
                false ->
                    [{verify, verify_none}]
            end,
        {ok,
            Verify ++ file_opt(certfile, certfile) ++ file_opt(keyfile, keyfile) ++
                file_opt(keyfile_password, password)}
    catch
        error:Reason -> {error, {no_ca_certificates, Reason}}
    end.

ca_opts() ->
    case file_opt(cafile, cacertfile) of
        [] -> [{cacerts, public_key:cacerts_get()}];
        Opts -> Opts
    end.

file_opt(Key, SslKey) ->
    case application:get_env(vmq_grpc, Key, "") of
        "" -> [];
        Val -> [{SslKey, Val}]
    end.
