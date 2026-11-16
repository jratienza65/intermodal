# intermodal

**intermodal** is a single Go binary that turns any [Railway](https://railway.app) account or project into a first-class observability source. It runs as a Railway service and does two jobs at once: it **exports Railway platform metrics** in Prometheus format (pull) with optional OTLP push, and it acts as a **log drain**, streaming your services' logs off Railway and fanning them out to pluggable sinks (stdout, Loki, OTLP). It works unchanged with either an account/workspace token (all projects) or a single project token.

## Why

Railway ships a nice metrics UI and a live log viewer, but no Prometheus endpoint and no log drain you can point at your own stack. If you run Grafana/Loki/Mimir or an OpenTelemetry collector, there's no supported way to get Railway's CPU/memory/disk/network numbers or your application logs into it.

intermodal is that missing piece, as **one binary**:

- Scrape-ready `/metrics` for Prometheus, plus optional OTLP metric push.
- A log drain that reconnects, batches, and forwards to Loki, an OTLP collector, or stdout.
- Works with **both** Railway token types — an account/workspace token that enumerates every project you can see, or a project token scoped to one environment.
- Zero-config-friendly: it reads Railway's own `PORT` and token variables, so it drops into a Railway service with almost nothing to set.

## Quick start (deploy on Railway)

1. Create a new service in your Railway project from this repo (or a prebuilt image).
2. Set service variables:

   ```bash
   # Auth — an account/workspace token sees every project you can access.
   RAILWAY_API_TOKEN=<your-account-or-workspace-token>

   # Turn on the log drain sinks you want (metrics + stdout are on by default).
   INTERMODAL_SINKS=loki,otlp

   # Loki push target (base URL; /loki/api/v1/push is appended automatically).
   INTERMODAL_LOKI_URL=https://loki.example.com

   # OTLP collector (shared by the otlp log sink and the otlp metric exporter).
   INTERMODAL_OTLP_ENDPOINT=otel-collector.railway.internal:4318
   INTERMODAL_OTLP_INSECURE=true   # plain-http internal collector

   # Also push metrics via OTLP (Prometheus pull stays on unless removed).
   INTERMODAL_METRICS_EXPORTERS=prometheus,otlp
   ```

3. Railway injects `PORT`; intermodal binds `0.0.0.0:$PORT`. Point Prometheus at the service's `/metrics`.
4. Before (or after) deploying, run `intermodal doctor` to confirm the token can see targets and pull metrics/logs. See [`intermodal doctor`](#intermodal-doctor).

An example Prometheus scrape config lives at [`examples/prometheus-scrape.yml`](examples/prometheus-scrape.yml).

## The two token types

Railway has two kinds of API tokens, and they use different HTTP auth schemes. intermodal supports both and picks the scheme automatically from which variable you set. **Setting both an account token and a project token at once is a hard error.**

| | Account / workspace token | Project token |
|---|---|---|
| Header | `Authorization: Bearer <token>` | `Project-Access-Token: <token>` |
| Scope | Every project/environment/service the token can see | One project + one environment |
| Discovery | Enumerates projects via GraphQL (cached, TTL `INTERMODAL_DISCOVERY_TTL`) | The single environment the token is bound to |
| Set via | `RAILWAY_API_TOKEN` or `INTERMODAL_ACCOUNT_TOKEN` | `RAILWAY_PROJECT_TOKEN`, `RAILWAY_TOKEN`, or `INTERMODAL_PROJECT_TOKEN` |
| Optional scoping | `INTERMODAL_WORKSPACE_ID` limits enumeration to one workspace | — |

**Creating an account or workspace token:** Railway dashboard → **Account Settings → Tokens**. A token created with no team selected is a personal (account) token; a token created for a specific team is a workspace token. Both are used as `RAILWAY_API_TOKEN`.

**Creating a project token:** open the project → **Settings → Tokens → Create Token**, choosing the environment it should be scoped to. Use it as `RAILWAY_PROJECT_TOKEN`.

You can further narrow an account/workspace token to specific projects, environments, or services with the `INTERMODAL_PROJECTS` / `INTERMODAL_ENVIRONMENTS` / `INTERMODAL_SERVICES` allowlists (comma-separated Railway IDs).

## Configuration reference

All configuration is environment variables. intermodal-specific knobs use the `INTERMODAL_` prefix; Railway's own token variable names are accepted so it drops in with no renaming. Defaults are shown in parentheses.

### Auth

| Variable | Description |
|---|---|
| `RAILWAY_API_TOKEN` | Account/workspace token (`Authorization: Bearer`). Enumerates all visible projects. |
| `INTERMODAL_ACCOUNT_TOKEN` | Alias for the account/workspace token. |
| `RAILWAY_PROJECT_TOKEN` / `RAILWAY_TOKEN` / `INTERMODAL_PROJECT_TOKEN` | Project token (`Project-Access-Token`), single environment. |
| `INTERMODAL_WORKSPACE_ID` | Optional. Scope account-token enumeration to one workspace. |

> Provide exactly one of {account, project} token. Setting both fails at startup.

### Railway client tuning

| Variable | Default | Description |
|---|---|---|
| `INTERMODAL_RAILWAY_RPS` | `5` | Client request rate limit (requests/sec). |
| `INTERMODAL_RAILWAY_BURST` | `5` | Rate-limiter burst. |
| `INTERMODAL_RAILWAY_MAX_RETRIES` | `4` | Max retries on transient/API errors. |
| `INTERMODAL_CONCURRENCY` | `4` | Default fan-out width for every subsystem. See [Concurrency](#concurrency). |
| `INTERMODAL_HTTP_ENDPOINTS` | Railway default | Comma-separated override for GraphQL HTTP endpoint(s). |
| `INTERMODAL_WS_ENDPOINTS` | Railway default | Comma-separated override for GraphQL-WS endpoint(s). |

#### Concurrency

intermodal fans out over the targets that discovery returns. `INTERMODAL_CONCURRENCY` (default `4`) sets how wide, and each subsystem can override it:

| Variable | Bounds |
|---|---|
| `INTERMODAL_POLL_CONCURRENCY` | Target environments polled at once. Each one is a Railway `metrics` call, so this is the burst width against the rate limit, and it caps the memory one poll cycle holds. |
| `INTERMODAL_BUILD_LOG_CONCURRENCY` | Build-log streams fetched at once. The first reconcile finds one deployment per service, so a large fleet would otherwise open every stream together. |

Values below `1` are raised to `1` (a fan-out of zero would stall), and values above `256` are lowered to `256`. Rate is a separate control: `INTERMODAL_RAILWAY_RPS` and `INTERMODAL_RAILWAY_BURST` throttle the request rate, while concurrency bounds the requests in flight. Raise concurrency for a large fleet that polls slowly; lower it to soften the burst against Railway.

Deploy-log and HTTP-log sources are **not** bounded this way. Each one is a long-lived poller (or subscription) that holds its goroutine until the target goes away, so a limit would starve every target that did not get a slot. One source per environment (deploy) or per service deployment (HTTP) is the design; scope them with `INTERMODAL_SERVICES` / `INTERMODAL_HTTP_LOG_SERVICES` instead. Their request rate is bounded by the poll interval and by `INTERMODAL_RAILWAY_RPS`.

### Discovery / target selection

| Variable | Default | Description |
|---|---|---|
| `INTERMODAL_DISCOVERY_TTL` | `5m` | How long discovered targets are cached (account token). |
| `INTERMODAL_PROJECTS` | — | Allowlist of project IDs. |
| `INTERMODAL_ENVIRONMENTS` | — | Allowlist of environment IDs. |
| `INTERMODAL_SERVICES` | — | Allowlist of service IDs. |

### HTTP server

| Variable | Default | Description |
|---|---|---|
| `INTERMODAL_HTTP_ADDR` | — | Explicit listen address. If unset, falls back to `PORT`, then `0.0.0.0:8080`. |
| `PORT` | — | Injected by Railway; used as `0.0.0.0:$PORT` when `INTERMODAL_HTTP_ADDR` is unset. |

### Metrics

| Variable | Default | Description |
|---|---|---|
| `INTERMODAL_METRICS_ENABLED` | `true` | Enable the metrics exporter. |
| `INTERMODAL_METRICS_EXPORTERS` | `prometheus` | Comma-separated: `prometheus` (pull) and/or `otlp` (push). |
| `INTERMODAL_POLL_INTERVAL` | `60s` | How often Railway metrics are polled (also the OTLP push interval). |
| `INTERMODAL_SAMPLE_RATE_SECONDS` | `60` | Railway metrics sample resolution. |
| `INTERMODAL_METRICS_WINDOW` | `10m` | Look-back window per poll (`startDate = now − window`). |
| `INTERMODAL_POLL_CONCURRENCY` | `INTERMODAL_CONCURRENCY` | Target environments polled at once. |

### Logs

| Variable | Default | Description |
|---|---|---|
| `INTERMODAL_LOGS_ENABLED` | `true` | Enable the log drain. |
| `INTERMODAL_SINKS` | `stdout` | Comma-separated sinks: `stdout`, `loki`, `otlp` (e.g. `loki,otlp`). |
| `INTERMODAL_LOG_SOURCE` | `poll` | How deploy and HTTP logs are read: `poll` pages Railway's log history from a cursor; `subscribe` uses the live GraphQL subscriptions. See [Log source](#log-source-poll-vs-subscribe). |
| `INTERMODAL_LOG_CURSOR_FILE` | — | Poll mode. File that keeps the cursors across restarts, e.g. `/data/intermodal-cursors.json` on a Railway volume. Unset keeps them in memory. |
| `INTERMODAL_LOG_POLL_INTERVAL` | `10s` | Poll mode. Poll period while a source returns lines. |
| `INTERMODAL_LOG_POLL_MAX_INTERVAL` | `60s` | Poll mode. Idle sources back off up to this. Below 20% of Railway's hourly request budget (`X-RateLimit-Remaining` / `X-RateLimit-Limit`), every wait stretches in proportion to how little is left, up to 20×. |
| `INTERMODAL_LOG_SETTLE` | `20s` | Poll mode. Lines newer than `now − settle` wait for the next poll, so late lines reach Railway first. |
| `INTERMODAL_LOG_MAX_CATCHUP` | `6h` | Poll mode. Furthest back a stored cursor is resumed from. Older gaps are skipped with a warning. |
| `INTERMODAL_LOG_INITIAL_LOOKBACK` | `5m` | Poll mode. Where a source with no stored cursor starts, back from process start. |
| `INTERMODAL_LOG_FILTER` | — | Railway filter DSL applied to every deploy-log query or subscription (e.g. `@level:error`). |
| `INTERMODAL_LOG_DEPLOY_SCOPE` | `environment` | Poll mode. `environment` reads all of an environment's deploy logs in one query. `service` runs one query per service with an active deployment, filtered by `@service:<id>` (and `INTERMODAL_LOG_FILTER`, if set). Use `service` when Railway refuses the environment query with "This log query scans too much data". It costs one poller per service against the token's request budget. |
| `INTERMODAL_LOG_BACKFILL` | `0` | Subscribe mode. Number of prior lines to fetch on connect (`beforeLimit`). |
| `INTERMODAL_LOG_QUEUE_SIZE` | `10000` | Per-sink buffered queue depth. Subscribe mode drops on overflow (counted); poll mode waits. |
| `INTERMODAL_LOG_BATCH_SIZE` | `500` | Max records per sink flush. |
| `INTERMODAL_LOG_BATCH_TIMEOUT` | `2s` | Max time to wait before flushing a partial batch. |

### Loki sink

| Variable | Default | Description |
|---|---|---|
| `INTERMODAL_LOKI_URL` | — | **Required if `loki` enabled.** Base URL; `/loki/api/v1/push` is appended. |
| `INTERMODAL_LOKI_TENANT_ID` | — | Sent as `X-Scope-OrgID` for multi-tenant Loki. |
| `INTERMODAL_LOKI_LABELS` | — | Extra static stream labels, `k=v,k=v`. |

### OTLP (shared by the otlp log sink and otlp metric exporter)

| Variable | Default | Description |
|---|---|---|
| `INTERMODAL_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT` | — | **Required if any otlp path enabled.** Host:port or full URL (e.g. `otel-collector.railway.internal:4318`). |
| `INTERMODAL_OTLP_INSECURE` | `false` | Set `true` for plain-http internal collectors. |
| `INTERMODAL_OTLP_HEADERS` | — | Extra headers, `k=v,k=v`. |

### General

| Variable | Default | Description |
|---|---|---|
| `INTERMODAL_LOG_LEVEL` | `info` | intermodal's own log level (`debug`, `info`, `warn`, `error`). |
| `INTERMODAL_SERVICE_NAME` | `intermodal` | Resource/service-name attribute and self-identification. |
| `INTERMODAL_INSTANCE_ID` | `RAILWAY_SERVICE_ID`, else `HOSTNAME` | `service.instance.id` on the self-metrics resource. See [Instance identity](#instance-identity). |
| `INTERMODAL_RESOURCE_ATTRIBUTES` | — | Extra OTLP resource attributes on the self-metrics, `k=v,k=v`. Overrides the defaults above. `OTEL_RESOURCE_ATTRIBUTES` is also honored. |

Railway injects `RAILWAY_PROJECT_ID`, `RAILWAY_PROJECT_NAME`, `RAILWAY_ENVIRONMENT_ID`, `RAILWAY_ENVIRONMENT_NAME`, `RAILWAY_SERVICE_ID`, and `RAILWAY_SERVICE_NAME` into every service. intermodal reads them to identify itself, so on Railway there is nothing to configure.

> Validation: if both metrics and logs are disabled, startup fails. If `loki` is enabled without `INTERMODAL_LOKI_URL`, or any otlp path is enabled without an OTLP endpoint, startup fails.

## Exported metrics

### Railway service metrics

Polled from Railway and exposed on `/metrics` (and optionally pushed via OTLP). Byte-valued metrics are converted from Railway's decimal GB (1 GB = 1e9 bytes).

| Metric | Type | Description |
|---|---|---|
| `railway_service_cpu_usage_cores` | gauge | Current CPU usage in vCPU cores. |
| `railway_service_cpu_limit_cores` | gauge | Allocated CPU limit in vCPU cores. |
| `railway_service_memory_usage_bytes` | gauge | Current memory usage in bytes. |
| `railway_service_memory_limit_bytes` | gauge | Allocated memory limit in bytes. |
| `railway_service_disk_usage_bytes` | gauge | Current disk usage in bytes. |
| `railway_service_ephemeral_disk_usage_bytes` | gauge | Current ephemeral disk usage in bytes. |
| `railway_service_backup_usage_bytes` | gauge | Current backup storage usage in bytes. |
| `railway_service_network_receive_bytes_total` | counter | Cumulative network bytes received (ingress). |
| `railway_service_network_transmit_bytes_total` | counter | Cumulative network bytes transmitted (egress). |
| `railway_service_cpu_utilization_ratio` | gauge | Derived: CPU usage ÷ CPU limit (0–1). |
| `railway_service_memory_utilization_ratio` | gauge | Derived: memory usage ÷ memory limit (0–1). |

All of the above carry the labels: `project_id`, `project_name`, `environment_id`, `environment_name`, `service_id`, `service_name`, `region`, `deployment_id`, `deployment_instance_id`.

### Self / operational metrics

| Metric | Type | Description |
|---|---|---|
| `intermodal_build_info{version}` | gauge | Constant `1`, labeled by build version. |
| `railway_api_requests_total{op,code}` | counter | Railway GraphQL requests by operation and outcome (HTTP status or `error`). |
| `railway_api_rate_limit_remaining` | gauge | Most recent `X-RateLimit-Remaining` from Railway. Absent until Railway sends the header; some tokens (e.g. project tokens) never get one. |
| `intermodal_metrics_poll_success` | gauge | `1` if the last poll cycle fully succeeded, else `0`. |
| `intermodal_metrics_poll_duration_seconds` | histogram | Duration of a full metrics poll cycle. |
| `intermodal_metrics_poll_errors_total` | counter | Per-target errors encountered while polling. |
| `intermodal_targets_discovered` | gauge | Number of environments currently discovered as targets. |
| `intermodal_logs_received_total` | counter | Log records received from Railway. |
| `intermodal_logs_forwarded_total{sink}` | counter | Records successfully forwarded, by sink. |
| `intermodal_log_sink_errors_total{sink}` | counter | Sink write errors, by sink. |
| `intermodal_logs_dropped_total{sink}` | counter | Records dropped due to a full sink queue, by sink. |
| `intermodal_log_subscriptions_active` | gauge | Currently-open Railway log subscriptions. |
| `intermodal_log_subscription_reconnects_total` | counter | Log subscription reconnect attempts. |
| `intermodal_log_cursor_lag_seconds{kind,project,environment,service}` | gauge | Poll mode. Seconds since the point up to which every line of a source was delivered. Computed at scrape time from the live cursor, so it keeps growing during a long catch-up or a stalled sink, and it exists from poller start. Normally about `settle` plus the poll interval; alert when it grows past a few minutes, and on its absence. `service` is empty for `deploy` polled per environment (the default `INTERMODAL_LOG_DEPLOY_SCOPE`). |
| `intermodal_log_poll_errors_total{kind}` | counter | Poll mode. Failed poll rounds (Railway query error, or a sink dropped part of a page). One sink failure can fail every poller that was waiting on that sink at the time; they resend, so this overcounts. |
| `intermodal_log_catchup_skipped_seconds_total{kind}` | counter | Poll mode. Seconds of history skipped because a cursor was older than `INTERMODAL_LOG_MAX_CATCHUP`. Any increase is a gap to backfill. |
| `intermodal_log_timestamp_skips_total{kind}` | counter | Poll mode. Times a poller stepped past a timestamp holding more than a page of lines; lines past the page at that instant are lost. |
| `intermodal_log_gaps_total{kind,project,environment,service,reason}` | counter | Poll mode. Stretches of a source that were skipped, by `reason`: `catch_up`, `kind_lag`, `unreadable_page`, `timestamp` or `dense_window` (more than 5,000 lines in one second of a deployment-logs fallback). Each is also logged as a `logs: gap` line with exact `from`/`to` edges. Any increase is a gap to backfill. |
| `intermodal_log_gap_seconds_total{kind,project,environment,service,reason}` | counter | Poll mode. Seconds of history in those gaps. |
| `intermodal_log_fallback_active{kind,project,environment,service,mode}` | gauge | Poll mode, per-service scope. 1 on the fallback `mode` (`deployment_filter` or `deployment_logs`) a deploy poller is in because Railway refused its `@service` query as scanning too much data. No series while it reads normally. |
| `intermodal_log_fallback_queries_total{kind,project,environment,service,mode}` | counter | Poll mode. Queries made in each fallback mode. |

Standard Go runtime and process collectors are also registered.

#### Instance identity

These metrics describe **intermodal itself**, not a Railway service, so their labels hold nothing that tells one instance from another. When you run several intermodal instances — one per project, say — they must be told apart, or they all write to the same series in your backend: gauges flap between each instance's value and counters go backwards.

The `instance` label carries that identity:

- **Pull path.** Prometheus adds `instance` from the scrape target. Nothing to do.
- **Push path (OTLP).** intermodal sets `service.instance.id` on the self-metrics resource, which the OTLP-to-Prometheus translation turns into `instance`. It defaults to `RAILWAY_SERVICE_ID` — unique per instance and stable across redeploys, so counters keep one series. The resource also carries `railway.project.id`, `railway.project.name`, `railway.environment.id`, `railway.environment.name`, `railway.service.id`, and `railway.service.name`, for grouping by a readable name where your collector converts resource attributes into labels.

Run `intermodal doctor` to see the resolved instance id. To confirm the fleet is distinct, `count(intermodal_build_info)` must equal the number of instances you run.

Two cases need `INTERMODAL_INSTANCE_ID`:

- **More than one replica of one Railway service.** All replicas share `RAILWAY_SERVICE_ID`. Set `INTERMODAL_INSTANCE_ID=${{RAILWAY_REPLICA_ID}}`. Railway makes a new replica id on each deploy, so expect a new series per deploy.
- **Off Railway,** where `RAILWAY_SERVICE_ID` is unset and the fallback is `HOSTNAME`. Set the variable if hostnames are not unique.

## Logs: record shape and sinks

Railway log lines are read from Railway (see [Log source](#log-source-poll-vs-subscribe)), normalized into a common record, and fanned out to every configured sink through per-sink batched queues. Railway's free-form `severity` is folded into a canonical `level` (`debug`/`info`/`warn`/`error`), with the raw value preserved as `severity`.

The `stdout` sink writes each record as one JSON object per line (JSONL). intermodal's own diagnostics go to **stderr** (slog JSON), so stdout JSONL stays clean for a tailing collector.

```json
{
  "timestamp": "2026-07-02T12:34:56.789Z",
  "message": "handled request",
  "level": "info",
  "severity": "info",
  "kind": "deploy",
  "project_id": "...",
  "project_name": "...",
  "environment_id": "...",
  "environment_name": "...",
  "service_id": "...",
  "service_name": "...",
  "deployment_id": "...",
  "deployment_instance_id": "...",
  "region": "us-west1",
  "attributes": { "path": "/health", "status": "200" }
}
```

Empty fields are omitted. `kind` is one of `deploy`, `http`, or `build`. Structured key/values from the log line are nested under `attributes`.

### Log source: poll vs subscribe

Railway's `environmentLogs` and `httpLogs` GraphQL subscriptions deliver only part of the lines Railway stores. In one measured 30-minute window a subscription delivered about 1% of a service's deploy lines and about 27% of its HTTP lines, while intermodal dropped none of what it received. They also cannot catch up after an outage. So by default (`INTERMODAL_LOG_SOURCE=poll`) intermodal reads the history queries instead:

- **Deploy logs:** one poller per environment, paging `environmentLogs(anchorDate, beforeLimit: 0, afterLimit: 1000)`. One query covers every service in the environment.
- **HTTP logs:** one poller per active domained deployment, paging `httpLogs` the same way. When a redeploy replaces a deployment, the old poller keeps going until it has read up to the handover, then stops.
- Each poll reads from the source's cursor up to `now − INTERMODAL_LOG_SETTLE` and keeps paging while pages come back full. A page starts at the previous page's last timestamp, and lines already delivered at that timestamp are skipped by content hash.
- The cursor moves only after every sink has accepted the page. If a sink drops a batch, the next poll sends the page again: healthy sinks see duplicates, which Loki collapses. A full sink queue makes the poller wait, so poll mode never drops on overflow. "Accepted" is the sink's own reply. For `otlp` that is the first collector, and a later hop (another collector, or Loki) can still drop the lines.
- With `INTERMODAL_LOG_CURSOR_FILE` on a volume, a restart resumes from the cursors and catches up oldest-first, up to `INTERMODAL_LOG_MAX_CATCHUP`. Loki rejects lines more than 1h (by default) behind a stream's newest entry. Behind an OTLP collector, `railway.log_kind` is usually only an attribute, so a service's deploy and HTTP lines share one stream. HTTP pollers catch up much faster than an environment's deploy poller, so they are held to at most 45 minutes ahead of it. Without that gate, the deploy lines behind them would be rejected. The other way round, an HTTP poller more than 50 minutes behind its deploy poller (say, after `httpLogs` kept failing) skips ahead to that point. Loki would reject the older lines anyway, so the skip is logged with its window and counted in `intermodal_log_catchup_skipped_seconds_total`, ready for a backfill. Deploy logs never wait for HTTP logs, so one failing HTTP source cannot hold up an environment's deploy logs.

On Railway, attach a volume to the intermodal service (say at `/data`) and set `INTERMODAL_LOG_CURSOR_FILE=/data/intermodal-cursors.json`. A volume belongs to one service, so give each intermodal service its own. Without it, every redeploy loses whatever is older than `INTERMODAL_LOG_INITIAL_LOOKBACK`.

Railway refuses an environment query that would scan too much data ("This log query scans too much data. Narrow the time range or add a filter"), whatever the time range: a large environment can hit this with a 10-minute window. Set `INTERMODAL_LOG_DEPLOY_SCOPE=service` there. Each service then gets its own deploy poller and cursor (`deploy|<env>|<service>`), and its HTTP pollers gate on that service's deploy poller instead of the environment's. Switching scope starts the new cursors from `INTERMODAL_LOG_INITIAL_LOOKBACK`; the old environment cursor is ignored.

A single noisy service can make even its own `@service:<id>` query scan too much data. Railway then refuses the query at any page size and any time, even for a minute with no lines, because the refusal is about the service's stored volume, not the window. `afterDate` and `beforeDate` don't bound the query, so splitting the window doesn't help. A per-service deploy poller that gets this refusal falls back in two steps, for 30 minutes before it tries the `@service` query again:

1. `deployment_filter`: the same query, narrowed to the service's active deployment with `@deployment:<id>`. Paging, cursors and page shrinking work as before.
2. `deployment_logs`: if Railway refuses that too, the poller reads the deployment with `deploymentLogs`, which takes a start/end range and a limit (5,000 lines), one time window at a time. The first window is 5 minutes. A window whose result is full, too large or refused is halved and asked again; after a good window the width doubles, up to 1 hour. A full result is never taken as complete, because Railway returns the newest lines of an over-full window.

While a poller is in fallback, `intermodal_log_fallback_active{mode=...}` is 1 and `intermodal_log_fallback_queries_total{mode=...}` counts its queries. Lines that a replaced deployment logs after a redeploy are not read in fallback. In environment scope there is no fallback; the poll-failure warning suggests `INTERMODAL_LOG_DEPLOY_SCOPE=service`.

A page Railway sends back unreadable (over the client's 8 MiB body cap, cut off in transit, or not valid JSON) is asked for again at half the size, down to one line, and the page size grows back after each good page. So a stretch of very large lines is read in smaller pages instead of failing the same request forever. If even a one-line page stays unreadable for 5 rounds (a few minutes, since failing rounds back off), the poller steps 1 second past it and records a gap.

Every skip, whatever the reason, is counted in `intermodal_log_gaps_total` and `intermodal_log_gap_seconds_total` and logged once as a `logs: gap` warning with `reason`, `source`, `project`, `environment`, `service`, and `from`/`to` (RFC 3339, UTC). `source` is the cursor key: `deploy|<environment id>`, `deploy|<environment id>|<service id>` or `http|<deployment id>`. That is enough to backfill the window from Railway's history queries. Alert on any increase of `intermodal_log_gaps_total`. To catch a source stuck failing, alert on a sustained rise of `intermodal_log_poll_errors_total` together with a rising `intermodal_log_cursor_lag_seconds`.

Expect far more lines than subscribe mode delivered. A busy environment can produce over 100 lines a second, which is about 400 page queries an hour for its deploy poller alone, plus up to 360 an hour for each HTTP poller. Railway's budget is per token (10,000 requests an hour when measured), and every intermodal instance and tool on that token shares it. Filter noisy services with `INTERMODAL_LOG_FILTER` or `INTERMODAL_SERVICES` if the volume is more than you want.

The record shape is the same in both modes. `INTERMODAL_LOG_SOURCE=subscribe` restores the old behavior.

**Available sinks:**

- `stdout` — JSONL to stdout. Great for local debugging or hand-off to a stdout-tailing collector (e.g. Vector).
- `loki` — pushes to a Grafana Loki `/loki/api/v1/push` endpoint. Low-cardinality stream labels; identity and attributes ride along as Loki structured metadata. Honors `INTERMODAL_LOKI_TENANT_ID` and `INTERMODAL_LOKI_LABELS`.
- `otlp` — exports logs to an OpenTelemetry collector using the shared OTLP settings.

## `intermodal doctor`

`doctor` probes the configured token and prints a plain-text capability report, so the account-vs-project question and any scope/auth issue is answered before you run for real. It reports:

- **token type** and the resolved HTTP/WS endpoints,
- **identity** (account token: `Me` name/email) or **project scope** (project token: bound project + environment),
- **discovery**: the target environments found (with service counts),
- a **trial metrics call** against the first target,
- in poll mode, a **trial log query** that reads up to 100 deploy lines from the last hour of the first target.
- a **trial log subscription** that connects briefly and reports how many lines it saw.

```bash
intermodal doctor
```

```text
intermodal doctor
=================
token type:      account
http endpoint:   https://backboard.railway.com/graphql/v2
ws endpoint:     wss://backboard.railway.com/graphql/v2

identity:        Ada Lovelace <ada@example.com>
discovery:       2 target environment(s)
  - web-api / production (env=..., 3 service(s))
  - web-api / staging (env=..., 2 service(s))
metrics probe:   OK (5 series for env ...)
log probe:       OK (received 1 log line(s))

Done.
```

## HTTP endpoints

| Path | Description |
|---|---|
| `/metrics` | Prometheus exposition (scrape target). |
| `/healthz` | Liveness probe. |
| `/readyz` | Readiness probe. |
| `/` | Plain-text index describing the endpoints. |

## Commands

| Command | Description |
|---|---|
| `intermodal serve` | Run the exporter + log drain (default when no subcommand is given). |
| `intermodal doctor` | Print the token capability report described above and exit. |
| `intermodal version` | Print the version and exit (`--version` / `-v` also work). |

## Extending: add a log sink

A log sink is one file. Implement `internal/sink.Sink` and register a factory from an `init()` — no core changes, no wiring. The name you register under is what users put in `INTERMODAL_SINKS`. (Push metric exporters follow the identical pattern with `internal/exporter.Exporter` and `INTERMODAL_METRICS_EXPORTERS`.)

```go
// Sink is a log destination. Write is called from a single per-sink worker
// goroutine and should treat the batch as read-only.
type Sink interface {
    Name() string
    Write(ctx context.Context, batch []model.LogRecord) error
    Close(ctx context.Context) error
}
```

```go
package sink

import (
    "context"

    "github.com/jratienza65/intermodal/internal/model"
)

// Self-register so the sink is available by name in INTERMODAL_SINKS.
func init() { Register("mysink", newMySink) }

type mySink struct{ /* client, config, logger... */ }

func newMySink(opts Options) (Sink, error) {
    // Read typed fields off opts.Config; opts.Logger is always non-nil.
    return &mySink{}, nil
}

func (s *mySink) Name() string { return "mysink" }

func (s *mySink) Write(ctx context.Context, batch []model.LogRecord) error {
    for _, r := range batch {
        _ = r // ship it
    }
    return nil
}

func (s *mySink) Close(ctx context.Context) error { return nil }
```

Sink factories receive `Options{ Config *config.Config; Logger *slog.Logger }`. Use `sink.EncodeRecord` if you want the same flat JSON shape the stdout sink emits.

## Local development

Requires **Go 1.25**.

```bash
# Build
CGO_ENABLED=0 go build -o intermodal ./cmd/intermodal

# Build with an explicit version stamp
CGO_ENABLED=0 go build -ldflags "-X main.version=$(git describe --tags --always)" \
  -o intermodal ./cmd/intermodal

# Run locally against a project token, stdout sink only
export RAILWAY_PROJECT_TOKEN=... 
export INTERMODAL_SINKS=stdout
go run ./cmd/intermodal serve
# metrics at http://localhost:8080/metrics

# Probe your token first
go run ./cmd/intermodal doctor

# Tests
go test ./...
```
