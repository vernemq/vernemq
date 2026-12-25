# vmq_grpc

A plugin which calls a gRPC service, the *provider*, for authentication,
authorization, and to notify it of events.

The provider implements the service `emqx.exhook.v2.HookProvider`, defined in
[`exhook.proto`](priv/protos/exhook.proto). This is the protocol of EMQX's
ExHook, taken unchanged from the Apache 2.0 licensed EMQX 5.8.9, see
[`NOTICE`](priv/protos/NOTICE). Existing providers can be used with VerneMQ, and
there are examples for many languages.

EMQX is a trademark of EMQ Technologies. This plugin is neither affiliated with
nor endorsed by them.

## Configuration

```
plugins.vmq_grpc = on
vmq_grpc.endpoint = http://127.0.0.1:9000

## If the provider decides on everything, disable the other auth plugins
plugins.vmq_passwd = off
plugins.vmq_acl = off
```

| Setting | Default | |
|---|---|---|
| `vmq_grpc.endpoint` | `http://127.0.0.1:9000` | Use `https://` for TLS |
| `vmq_grpc.failed_action` | `deny` | `deny` or `ignore` (leave it to other plugins) if a decision can't be obtained |
| `vmq_grpc.request_timeout` | `5000` | In milliseconds |
| `vmq_grpc.authz_cache_ttl` | `0` | Seconds for which a session remembers authorization results. `0` disables the cache |
| `vmq_grpc.authz_cache_size` | `32` | Results remembered per session |
| `vmq_grpc.pool_size` | `8` | HTTP/2 connections per VerneMQ node |
| `vmq_grpc.max_pending_requests` | `5000` | Per connection. Further calls fail immediately |
| `vmq_grpc.cafile`, `certfile`, `keyfile`, `keyfile_password`, `verify_peer` | | TLS |

Without the cache, every publish is a call to the provider. With it, a revoked
permission remains in effect until the entry expires or the client reconnects.

## Hooks

The provider returns the hooks it's interested in from `OnProviderLoaded`. It is
called again after the connection to the provider was lost, so the hooks can be
changed by restarting it.

| Provider hook | VerneMQ hook | |
|---|---|---|
| `client.authenticate` | `auth_on_register` | waits |
| `client.authorize` | `auth_on_publish`, `auth_on_subscribe` | waits |
| `message.publish` | `auth_on_publish` | waits |
| `client.connect` | `auth_on_register` | |
| `client.connected` | `on_register` | |
| `client.disconnected` | `on_client_offline`, `on_client_gone` | |
| `client.subscribe` | `auth_on_subscribe` | |
| `client.unsubscribe` | `on_unsubscribe` | |
| `session.subscribed` | `on_subscribe` | |
| `session.unsubscribed` | `on_topic_unsubscribed` | |
| `session.terminated` | `on_client_gone`, `on_session_expired` | |
| `message.delivered` | `on_deliver` | |
| `message.dropped` | `on_message_drop` | |

The session waits for the hooks which decide something. The others are
notifications: they are sent in the background, may arrive in any order, and are
dropped if the provider can't keep up.

`client.connack`, `session.created`, `session.resumed`, `session.discarded`,
`session.takenover` and `message.acked` are not supported. A warning is logged if
the provider asks for them.

### Differences to EMQX

- If the provider responds with `IGNORE`, the next plugin decides. If there is
  none, VerneMQ rejects the operation. Accordingly, `result` is always `false` in
  the requests.
- With `failed_action = deny`, a message is also rejected if the call to
  `message.publish` fails.
- `message.publish` doesn't grant permission to publish by itself. Either
  `client.authorize` has to allow it, or the returned message must have the header
  `allow_publish` set to `"true"`.
- `keepalive`, `cn` and `dn` are not available. `proto_ver` is `4` for MQTT 3.1 as
  well. `sockport` is only set if the listener passes on its address.
- The publisher (`from`) isn't known in `message.delivered` and
  `message.dropped`, and the `id` of a message differs between hooks.
- Protobuf strings have to be valid UTF-8. A client with a password which isn't
  is treated as if the call had failed.

## Metrics

`grpc_connections`, `grpc_connects`, `grpc_connect_errors`,
`grpc_authz_cache_hits`, `grpc_authz_cache_misses`, and for every hook
`grpc_<hook>_requests` and `grpc_<hook>_errors`, e.g.
`grpc_client_authenticate_errors`.

## Development

`src/vmq_grpc_exhook_pb.erl` is generated from the `.proto` file at compile time.

    ./rebar3 ct --suite apps/vmq_grpc/test/vmq_grpc_SUITE
