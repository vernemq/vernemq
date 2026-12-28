# VerneMQ monitoring with Prometheus and Grafana

This directory contains a starting point for monitoring VerneMQ:

- [`prometheus/vernemq-alert-rules.yml`](prometheus/vernemq-alert-rules.yml) provides baseline Prometheus alerts.
- [`grafana/VerneMQ Overview.json`](grafana/VerneMQ%20Overview.json) is the general health and node drill-down dashboard.
- [`grafana/VerneMQ Cluster Overview.json`](grafana/VerneMQ%20Cluster%20Overview.json) compares nodes and highlights cluster-wide load, imbalance, capacity, and failure signals.
- [`grafana/VerneMQ Node Metrics.json`](grafana/VerneMQ%20Node%20Metrics.json) is the legacy Grafana 4 dashboard. It is retained for compatibility and is not recommended for new installations.

The supplied rules and dashboard are templates. Review alert thresholds, retention, scrape intervals, and access controls before using them in production.

## 1. Expose VerneMQ metrics

The `vmq_metrics_http` module serves Prometheus metrics at `/metrics`. It is included in VerneMQ's default HTTP module list. Configure an HTTP listener if the broker does not already have one:

```ini
listener.http.metrics = 127.0.0.1:8888
listener.http.metrics.http_modules = [vmq_metrics_http]
```

For containers or a remote Prometheus server, bind to an address reachable by Prometheus and protect the listener with firewall or network policy rules. Use an HTTPS listener where metrics cross an untrusted network.

Verify the endpoint:

```console
curl http://127.0.0.1:8888/metrics
```

VerneMQ uses this Prometheus namespace by default:

```ini
prometheus_namespace = vernemq_
```

The overview dashboard and alert rules expect that default. If you change or disable the namespace, update their metric names as well.

### Authentication

The metrics endpoint defaults to `noauth`. It can instead use a VerneMQ API key with the `metrics` scope:

```ini
http_module.vmq_metrics_http.auth.mode = apikey
```

API-key authentication accepts HTTP Basic authentication with the API key as the username, or an `X-API-Key` header. Configure the corresponding header in the Prometheus scrape job. Do not expose an unauthenticated metrics listener to the public internet.

## 2. Configure Prometheus

Add a scrape job for every VerneMQ node. For example:

```yaml
scrape_configs:
  - job_name: vernemq
    scrape_interval: 15s
    static_configs:
      - targets:
          - vernemq-1.example.net:8888
          - vernemq-2.example.net:8888
```

After reloading Prometheus, confirm that all expected targets are healthy on its **Status > Targets** page. A 15-second scrape interval is a useful starting point; the dashboard uses Grafana's `$__rate_interval` so its rate queries adapt to the configured interval and selected time range.

## 3. Install the alert rules

Copy the rules file into the Prometheus rules directory and reference it from `prometheus.yml`:

```yaml
rule_files:
  - /etc/prometheus/rules/vernemq-alert-rules.yml
```

Validate and reload the configuration:

```console
promtool check rules /etc/prometheus/rules/vernemq-alert-rules.yml
promtool check config /etc/prometheus/prometheus.yml
```

The 13 rules require Prometheus 2.42 or newer because sustained alerts use `keep_firing_for`. They assume a Prometheus job named `vernemq`, the default `vernemq_` namespace, and example thresholds. They cover target and scrape-job availability, sustained scheduler/run-queue/memory pressure, message loss, publish/socket/keepalive health, netsplits, and dropped cluster traffic.

The baseline deliberately:

- scopes every broker expression to `job="vernemq"`;
- alerts when the entire scrape job disappears as well as when an individual target is down;
- aggregates MQTT versions for node-level error and keepalive alerts;
- requires minimum traffic before ratio-based publish or socket alerts can fire;
- treats queue loss, netsplits, and dropped cluster bytes as discrete events rather than pretending a rolling counter increase is continuously sustained;
- prevents the warning and critical memory alerts from firing simultaneously; and
- includes the node, target, measured value, threshold, and first-response hint where applicable.

Memory, run-queue, traffic-volume, and client-health thresholds must still be tuned to the size and normal workload of your deployment. The broker exports Erlang VM memory, not the container or host memory limit; combine it with cAdvisor or node-exporter metrics when percentage-of-limit alerting is required.

## 4. Import the Grafana dashboards

The dashboards target Grafana 10 or newer and use only built-in panels.

1. In Grafana, select **Dashboards > New > Import**.
2. Upload [`grafana/VerneMQ Overview.json`](grafana/VerneMQ%20Overview.json), [`grafana/VerneMQ Cluster Overview.json`](grafana/VerneMQ%20Cluster%20Overview.json), or both.
3. Select the Prometheus datasource from the dashboard's **Datasource** selector.
4. Use the **Job**, **Instance**, **Node**, and **MQTT version** selectors that are available on the selected dashboard to choose the desired scope.

Use the dashboards together:

- **VerneMQ Overview** is the default operational view for general health and detailed diagnosis. It supports cluster-wide totals and individual-node drill-down. Selecting multiple nodes deliberately aggregates summary stats while retaining a `node` legend on time-series panels.
- **VerneMQ Cluster Overview** is optimized for comparing a medium-sized cluster at a glance. It has no node-count limit, but its side-by-side bars and per-node legends are most readable with roughly 3–7 nodes. Use it to spot skew, a saturated outlier, cluster traffic problems, netsplits, and message loss. Bar-gauge values link to the corresponding node in the general overview.

Each dashboard also links to the other while preserving the selected time range and applicable variables.

For file provisioning, place the JSON file in a directory referenced by a Grafana dashboard provider. Grafana's provisioning documentation describes the provider YAML and polling options.

## Dashboard sections

The general overview focuses on signals useful during incident detection and diagnosis:

- **Overview:** active connections, queues, subscriptions, retained messages, uptime, and scheduler utilization.
- **Traffic and connections:** MQTT publish rates, network throughput, and socket lifecycle.
- **Errors and client health:** publish and authorization errors, invalid packets, keepalive expiry, and CONNECT timeouts.
- **Queues:** queue ingress/egress, drops, expiry, and unhandled messages.
- **MQTT connection outcomes:** accepted and rejected MQTT 4 and MQTT 5 connections, grouped by return or reason code.
- **Cluster:** inter-node traffic, dropped cluster bytes, and netsplit events.
- **Erlang VM:** memory, scheduler utilization, run queue, process count, and garbage collection.

The cluster overview emphasizes comparison and cluster-level symptoms:

- **Cluster summary:** reporting targets and nodes, aggregate connections and publish rate, peak scheduler load, queue loss, and firing critical/warning alert counts.
- **Firing alert details:** a collapsed row containing active Prometheus alerts and their severity, alert name, node or target labels, state, and current value. Expand it when the warning or critical counters are nonzero.
- **Node balance:** side-by-side connections, scheduler utilization, memory, queue processes, run queue, and inbound publish rate.
- **Cluster traffic:** per-node publish, network, socket churn, and local-versus-remote routing rates.
- **Reliability and message loss:** publish failures, queue loss, client health, and rejected connections by node.
- **Cluster internals:** inter-node traffic, dropped cluster bytes, netsplit events, subscriptions, and retained data.

## Troubleshooting

### The dashboard has no data

1. Check the Prometheus target is healthy.
2. Run `vernemq_total_active_connections` in the Prometheus expression browser.
3. Confirm `prometheus_namespace` is still `vernemq_`.
4. Check the Grafana datasource and dashboard selectors. Selecting **All** is a useful first test.

### Some MQTT series appear more than once

MQTT packet metrics can have `mqtt_version` and, for MQTT 5, `reason_code` labels. Use the MQTT-version selector or inspect the panel legend before aggregating them. The dashboard explicitly sums or groups these series where appropriate.

### A counter drops to zero

Prometheus counters reset when a VerneMQ node restarts or when metrics are manually reset. Use `rate()` or `increase()` for counters rather than subtracting raw samples. The supplied dashboard follows this pattern.

## Compatibility

The dashboard references the metric names and labels exported by the current VerneMQ `vmq_metrics_http` endpoint. Metric names are part of the monitoring interface: when upgrading VerneMQ, review release notes and validate dashboards and alert rules in a staging environment.
