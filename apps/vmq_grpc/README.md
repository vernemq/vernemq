# vmq_grpc

Calls a gRPC service for the hooks of VerneMQ. The service can decide whether a client may log in, publish and subscribe,
change some of what it does, and get notified about events. It implements `vernemq.hooks.v1.HookService` of
[`vmq_grpc.proto`](priv/protos/vmq_grpc.proto), in any language that supports gRPC.

The plugin is part of VerneMQ, and disabled by default.

## Configuration

As with `vmq_webhooks`, each hook and its endpoint share a name in `vernemq.conf`:

```
plugins.vmq_grpc = on

vmq_grpc.login.hook = auth_on_register
vmq_grpc.login.endpoint = http://127.0.0.1:9000

vmq_grpc.events.hook = on_publish
vmq_grpc.events.endpoint = http://127.0.0.1:9000
```

MQTT 5 clients use the hooks which end with `_m5`. To let the service decide about all clients, configure both versions, and
disable the plugins `vmq_passwd` and `vmq_acl` if they shouldn't decide as well.

Several endpoints for one of the `auth_on_*` hooks are asked in the order of their names, until one of them answers with `ok`
or `error`. All endpoints of the other hooks are notified.

| `vmq_grpc.<name>.` | Default | |
| --- | --- | --- |
| `hook` | | The name of the hook |
| `endpoint` | | `http://host:port`, or `https://host:port` for TLS |
| `response_timeout` | 5000 | Milliseconds to wait for a decision |
| `on_error` | deny | `deny`, or `next` to leave the decision to the next plugin if a call fails |
| `no_payload` | off | Leave out the payload of messages |
| `topics` | | Only call the service for messages which match one of these topic filters: `sensors/#,alarms/+` |

`response_timeout` and `on_error` apply to the `auth_on_*` hooks. `no_payload` and `topics` apply to the hooks with a message.
Be careful with `topics` for `auth_on_publish`: about all other messages, the next plugin decides.

These settings apply to all endpoints:

| `vmq_grpc.` | Default | |
| --- | --- | --- |
| `pool_size` | 8 | HTTP/2 connections to each endpoint |
| `max_pending_requests` | 5000 | Calls per connection which wait for a response. Further ones fail |
| `max_queued_events` | 10000 | Events in each of the `pool_size` queues of an endpoint. Further ones are dropped |
| `max_queued_bytes` | 32MB | Size of these events |
| `cache_size` | 32 | Decisions which a session remembers, if the service sets `max_age` |
| `cafile` | | CA certificates. By default, those of the operating system |
| `verify_peer` | on | Verify the certificate of the service |
| `certfile`, `keyfile`, `keyfile_password` | | Client certificate |

Endpoints can also be changed while VerneMQ runs. This isn't kept after a restart, and only applies to the node on which the
command runs:

```
vmq-admin grpc show
vmq-admin grpc register hook=auth_on_register endpoint=http://127.0.0.1:9000 --response_timeout=2000
vmq-admin grpc deregister hook=auth_on_register endpoint=http://127.0.0.1:9000
```

## Hooks

The session waits for the answer of these:

- `auth_on_register`, `auth_on_publish`, `auth_on_subscribe`
- `auth_on_register_m5`, `auth_on_publish_m5`, `auth_on_subscribe_m5`

The service answers with one of

- `ok`, optionally with modifiers. A subscribe request can be refused as a whole, or for some of its topics.
- `error`, for MQTT 5 with a reason code
- `next`, to leave the decision to the next plugin

A failed call, a timeout, and an answer without a verdict or with an invalid modifier are treated according to `on_error`.
Calls which wait for an answer when the connection is lost aren't repeated, as the service might have processed them.

With `max_age`, the service allows the session to use a decision again for some seconds, for the same topic, QoS and retain
flag. The payload isn't considered.

The other hooks only notify the service:

- `on_register`, `on_publish`, `on_subscribe`, and their `_m5` versions
- `on_topic_unsubscribed`, `on_offline_message`, `on_message_drop`, `on_client_wakeup`, `on_client_offline`,
  `on_client_gone`, `on_session_expired`

These events are sent in batches with the call `Notify`, and never delay a session. The events of a client arrive in order
as long as `pool_size` doesn't change. Events are dropped if the service can't keep up, or fails to process a batch. The next
batch has the number of dropped events.

`on_deliver`, `on_unsubscribe` and `on_auth_m5` aren't supported yet.

## Metrics

`vmq-admin metrics show` has these metrics:

- `grpc_<hook>_requests` and `grpc_<hook>_errors` for the `auth_on_*` hooks, and `grpc_cache_hits`
- `grpc_events_sent`, `grpc_events_dropped`, `grpc_event_batches` and `grpc_event_batch_errors`
- `grpc_connections`, `grpc_connects` and `grpc_connect_errors`

## Example

A service in Node.js, with `@grpc/grpc-js` and `@grpc/proto-loader`:

```js
const grpc = require('@grpc/grpc-js');
const loader = require('@grpc/proto-loader');

const definition = loader.loadSync('vmq_grpc.proto', { keepCase: true, oneofs: true });
const { HookService } = grpc.loadPackageDefinition(definition).vernemq.hooks.v1;

const server = new grpc.Server();
server.addService(HookService.service, {
  AuthOnRegister: ({ request }, callback) => {
    const allowed = request.client.username === 'alice' && request.password?.toString() === 'secret';
    callback(null, allowed ? { ok: {} } : { error: {} });
  },
  Notify: ({ request }, callback) => {
    for (const event of request.events) console.log(event.client.client_id, event.event);
    callback(null, {});
  },
});
server.bindAsync('127.0.0.1:9000', grpc.ServerCredentials.createInsecure(), (error) => {
  if (error) throw error;
});
```
