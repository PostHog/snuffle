# Snuffle

**PromQL and LogQL APIs for telemetry stored in ClickHouse.**

> Keep ClickHouse as your storage engine. Keep the Prometheus and Loki APIs
> your tools already understand. Avoid operating a second telemetry database
> just to bridge the two.

Snuffle is a Go service that sits between observability clients and
ClickHouse. It accepts Prometheus remote write and read, PromQL queries, Loki
pushes, and LogQL queries, then translates that work into ClickHouse-native
reads and writes.

It is useful when your metrics or logs belong in ClickHouse, but your users,
dashboards, and agents expect Prometheus- or Loki-compatible APIs rather than
SQL.

## Why Snuffle?

ClickHouse is a strong fit for high-volume analytical data, but most
observability tooling speaks PromQL, LogQL, Prometheus remote storage, or the
Loki HTTP API. Without a bridge, teams usually have to choose between:

- duplicating telemetry into a separate Prometheus or Loki deployment;
- replacing familiar dashboards and query workflows with ClickHouse SQL; or
- building and maintaining protocol adapters in every producer and consumer.

Snuffle provides one focused compatibility layer instead.

| What you need | What Snuffle provides |
| --- | --- |
| Standard observability clients | Prometheus-compatible query, metadata, remote write, and remote read endpoints, plus Loki-compatible push and query endpoints |
| PromQL compatibility | The Prometheus evaluation engine supports functions, aggregations, binary matching, subqueries, `@`, and `offset`, with selected MetricsQL improvements. |
| ClickHouse-scale execution | SQL pruning and pushdowns for common selectors, range queries, and aggregations so less data crosses into Go |
| One backend for metrics and logs | Purpose-built Snuffle schemas or compatibility with PostHog-style ClickHouse tables |
| Tenant isolation | A tenant is resolved per request and included in every ClickHouse data query |
| One authentication source of truth | Incoming HTTP Basic credentials are passed to ClickHouse; Snuffle does not maintain its own users or passwords |
| Encryption for client traffic | Optional inbound TLS with a supplied certificate or an automatically generated self-signed certificate |
| Operational visibility | Health, readiness, Prometheus metrics, structured query logs, and optional pprof endpoints |

## How it fits

```mermaid
flowchart LR
    P[Prometheus / agents] -->|remote write & read| S[Snuffle]
    G[Grafana / API clients] -->|PromQL & LogQL| S
    L[Loki-compatible senders] -->|push logs| S
    S --> PE[Prometheus parser & engine]
    S --> LE[LogQL parser & evaluator]
    PE --> Q[ClickHouse SQL planner & fast paths]
    LE --> Q
    Q -->|native protocol with request identity| C[(ClickHouse)]
```

Snuffle is the API and query layer, not another durable store. ClickHouse owns
the data, authentication policy, grants, replication, retention, and storage
operations.

### A good fit when

- telemetry is already in ClickHouse, or you want ClickHouse to become its
  primary store;
- existing tools must continue using Prometheus or Loki APIs;
- high-cardinality queries need database-side pruning and aggregation;
- metrics and logs need the same tenant boundary and operational model; or
- you want ClickHouse users and grants to control query access directly.

### Know the boundaries

Snuffle is not a full Prometheus or Loki server:

- it does not scrape targets, run service discovery, or evaluate recording and
  alerting rules;
- `/api/v1/rules` and `/api/v1/alerts` are compatibility stubs;
- streamed chunk responses for Prometheus remote read are not implemented;
- LogQL support is broad but not complete—see [LogQL support](#logql-support);
- duplicate remote-write retries are not deduplicated in the float sample
  table; and
- float samples and native histograms are snapped to 15-second buckets by
  default. Set `REMOTE_WRITE_SAMPLE_INTERVAL=0` to preserve incoming
  timestamps.

## Quick start

You need Go 1.26.1 or newer and Docker with Compose.

### 1. Start ClickHouse

```bash
docker compose up -d clickhouse
```

### 2. Create the default metrics and logs schemas

> [!WARNING]
> The schema scripts drop and recreate their named tables. Use an empty
> database for the quick start, and review the SQL before applying it to an
> existing deployment.

```bash
docker exec -i snuffle-clickhouse clickhouse-client --multiquery \
  < scripts/create_metrics_schema.sql

docker exec -i snuffle-clickhouse clickhouse-client --multiquery \
  < scripts/create_logs_snuffle_schema.sql
```

These scripts create the Snuffle-native layouts. Existing PostHog-style
tables are also supported; see [Storage layouts](#storage-layouts).

### 3. Run Snuffle

```bash
go run ./cmd/snuffle
```

Snuffle listens on `0.0.0.0:9091` and connects to
`localhost:9000/default` by default.

### 4. Check it

```bash
curl http://localhost:9091/-/ready

curl --get http://localhost:9091/api/v1/query \
  --data-urlencode 'query=vector(1)'
```

The service is now ready for Prometheus remote write, Prometheus-compatible
queries, Loki pushes, and LogQL queries.

## Connect existing tools

### Prometheus remote storage

Use Snuffle as a remote write and remote read target:

```yaml
remote_write:
  - url: https://snuffle.example.com/api/v1/write
    basic_auth:
      username: observability_writer
      password_file: /run/secrets/clickhouse_writer_password

remote_read:
  - url: https://snuffle.example.com/api/v1/read
    read_recent: true
    basic_auth:
      username: observability_reader
      password_file: /run/secrets/clickhouse_reader_password
```

Those usernames and passwords must be ClickHouse credentials. Snuffle passes
them through; it does not keep a separate user database.

### Grafana

Create a Prometheus data source whose URL is the Snuffle base URL for metrics.
Create a Loki data source using the same base URL for logs. Configure Basic
authentication with a ClickHouse user that has the required table grants.

### Direct PromQL

```bash
curl --user reader:password \
  --get https://snuffle.example.com/api/v1/query \
  --data-urlencode 'query=topk(5, rate(http_requests_total[5m]))'
```

### Direct LogQL

```bash
curl --user reader:password \
  --get https://snuffle.example.com/loki/api/v1/query_range \
  --data-urlencode 'query={service_name="api"} |= "error"' \
  --data-urlencode 'start=1700100060000000000' \
  --data-urlencode 'end=1700100360000000000' \
  --data-urlencode 'limit=100'
```

## Security model

### ClickHouse authentication pass-through

Every incoming HTTP request that accesses ClickHouse gets a request-scoped
native connection pool using that request's HTTP Basic username and password.
Native connections use LZ4 compression to reduce network traffic.
ClickHouse performs authentication and authorization; Snuffle does not
maintain a user database or make authentication decisions.

Requests without a decodable Basic Authorization header connect as
ClickHouse's `default` user by default. During a staged rollout, set
`SNUFFLE_ALLOW_UNAUTHENTICATED=true` to allow requests without credentials by
using `CH_USER` and `CH_PASSWORD`. Credentials that are present—including a
blank password—are always passed through unchanged and never replaced after
ClickHouse rejects them.

Outside that optional fallback, `CH_USER` and `CH_PASSWORD` are only used for
Snuffle-initiated work such as downstream self-scraping.

Use TLS whenever Basic credentials cross an untrusted network.

### Incoming TLS

Enable HTTPS with an in-memory self-signed certificate:

```bash
SNUFFLE_TLS_ENABLED=true go run ./cmd/snuffle
```

The generated certificate is valid for one year and is recreated whenever
Snuffle restarts. It is convenient for development, but clients must trust it
explicitly.

For a stable production identity, provide a PEM certificate and private key:

```bash
SNUFFLE_TLS_CERT_FILE=/etc/snuffle/tls.crt \
SNUFFLE_TLS_KEY_FILE=/etc/snuffle/tls.key \
go run ./cmd/snuffle
```

Providing the certificate paths enables TLS automatically unless
`SNUFFLE_TLS_ENABLED=false` is explicitly set. Both files are required, and
Snuffle fails at startup if the pair cannot be loaded. These settings protect
client-to-Snuffle traffic only; they do not change the native connection from
Snuffle to ClickHouse.

### Multi-tenancy

Snuffle resolves a numeric team ID in this order:

1. `/t/{team_id}/...` or `/team/{team_id}/...` in the request path;
2. the configured tenant header, `X-Team-ID` by default;
3. the configured query parameter, `team_id` by default; then
4. `SNUFFLE_DEFAULT_TEAM_ID`, default `0`.

Examples:

```bash
curl --header 'X-Team-ID: 42' \
  --get http://localhost:9091/api/v1/query \
  --data-urlencode 'query=up'

curl --get http://localhost:9091/t/42/api/v1/query \
  --data-urlencode 'query=up'
```

Every ClickHouse query against series, labels, samples, histograms, exemplars,
metadata, or logs includes the resolved tenant filter.

### Query attribution

Every ClickHouse query and insert that Snuffle sends carries a JSON
`log_comment`, so `system.query_log` can attribute it:

```json
{"service_name":"snuffle","team_id":42,"product":"metrics","query_type":"query_range"}
```

- `service_name` is always `snuffle`.
- `team_id` is the resolved tenant above.
- `product` is `metrics` for `/api/v1/*` routes and `logs` for
  `/loki/api/v1/*` routes.
- `query_type` names the endpoint: `query`, `query_range`, `series`, `labels`,
  `label_values`, `metadata`, `query_exemplars`, `remote_read`,
  `remote_write`, `loki_query`, `loki_query_range`, `loki_series`,
  `loki_labels`, `loki_label_values`, `loki_index_stats`, or `loki_push`.
  Self-scrape writes use `self_scrape`. One PromQL or LogQL request can run
  several ClickHouse queries, and they all share the request's tags.

Callers can add tags with the `X-PostHog-Query-Tags` header, which holds a JSON
object of at most 4 KiB. Snuffle copies only these keys, and only with these
JSON types:

| Type | Keys |
| --- | --- |
| string | `access_method`, `api_key_label`, `api_key_mask`, `client_query_id`, `feature`, `id`, `kind`, `name`, `org_id`, `product`, `request_name`, `route_id`, `session_id`, `workload` |
| integer | `user_id`, `dashboard_id`, `insight_id` |
| boolean | `is_impersonated` |

A caller `product` replaces the route default. `service_name`, `team_id`, and
`query_type` always come from Snuffle. Snuffle never rejects a request because
of this header: it drops an oversized or malformed header, `null` values, and
unknown, reserved, or mistyped keys, and counts each drop in
`snuffle_query_tags_rejected_total{reason}`. The tags are caller-supplied
attribution, not authorization. Set `SNUFFLE_QUERY_TAGS_HEADER=` to ignore the
header.

## API compatibility

### Prometheus-compatible API

| Capability | Endpoints |
| --- | --- |
| Instant and range queries | `GET\|POST /api/v1/query`, `GET\|POST /api/v1/query_range` |
| Labels and series | `GET\|POST /api/v1/labels`, `/api/v1/label/<name>/values`, `/api/v1/series` |
| Metadata and exemplars | `GET\|POST /api/v1/metadata`, `/api/v1/query_exemplars` |
| Remote storage | `POST /api/v1/write`, `POST /api/v1/read` |
| Compatibility stubs | `GET\|POST /api/v1/rules`, `/api/v1/alerts` |

Snuffle provides a PromQL-compatible API through the Prometheus evaluation engine,
with selected improvements from MetricsQL for query windows and counter calculations.
These improvements apply to both ClickHouse storage formats. The storage layer
supports float samples, native histograms, exemplars, and metric metadata.

`/api/v1/query` evaluates the expression once, at `time` (default: now).
A bare selector returns an instant vector with one value per series.
Numeric constants also return vectors. Results omit `NaN` values.
For a time series, use `/api/v1/query_range` with `start`, `end`, and `step`.
This endpoint returns a matrix. Both endpoints accept `step`.
For an instant query, `step` defaults to `PROMQL_LOOKBACK_DELTA` (five minutes).

A bare selector uses `default_rollup`. In an instant query, it reads the latest
sample in the lookback window, as Prometheus does. In a range query, its
automatic window uses the query step and the sample interval, with a margin for
timestamp variation. A series with one sample in the range is visible for one
step only. Stale markers stop the series. `PROMQL_LOOKBACK_DELTA` limits the
automatic selector window and the history read before counter windows.

Rollup functions accept omitted windows, such as `increase(metric)` and
`rate(metric)`. The default window is the query step. `rate` can widen an
omitted window to cover the sample interval. Explicit windows keep their size.
Inside a subquery, omitted windows and step units use the subquery step.
The parser also accepts `WITH` expressions, fractional durations, durations
without a unit, and step units such as `[4i]`.

An `offset` can follow an aggregate or another expression, for example
`sum(increase(requests_total[5m])) offset 24h`. Snuffle evaluates the expression
as a subquery at the query step and returns samples at the original query times.

`increase(metric[1m])` includes the sample before the one-minute window.
It can return an increase when only one sample is inside the window.
`increase` and `rate` handle counter resets without extrapolation to window edges.
`rate` divides the counter change by the elapsed time between samples.
A window with no samples returns no data.

`=` and `!=` matchers on `le` and `quantile` compare bounds, not spellings:
`le="1.0"` also selects `le="1"`, and `le!="1"` drops both. Clients write the
same bound as `1` or `1.0`, and PostHog stores classic histogram bounds as
floats, so a bucket scraped as `le="1.0"` reads back as `le="1"`. Returned
labels keep the stored spelling. Regexp matchers compare spellings.

Other functions retain Prometheus behavior, including metric-name removal and
native histogram calculations. Functions that MetricsQL does not define, such
as `histogram_count`, are still available. `timestamp` and `absent` read their
selector with the Prometheus lookback. Scalar and vector operations also retain
the Prometheus type rules. Unsupported extensions return a query error.
`running_sum` requires a range query. It adds the values of each series from
`start` to each step. As the outermost function, it runs on the query result.
Inside another expression, it runs as a subquery over the range and requires
`start` aligned to `step`.

`histogram_quantiles("phi", 0.5, 0.9, buckets)` calculates several histogram
quantiles in one call. The first argument names the output label, the middle
arguments are constant numeric quantiles, and the last argument is the histogram
vector. It supports classic `le` buckets and Prometheus native histograms. The
output label replaces an existing label with the same name and uses MetricsQL
number formatting, such as `"0"`, `"0.5"`, and `"1"`. Dynamic quantile expressions
and `keep_metric_names` are not supported. Histogram calculations otherwise use
the same behavior as `histogram_quantile`.

`median(values)` calculates the median across input series at each evaluation
step. It supports `by (...)`, `without (...)`, and multiple arguments. `limit`
is supported only for instant queries outside subqueries, not for range queries.
Multiple arguments contribute all their values, including repeated inputs.
NaN values are ignored. For an even number of values, the result is the average
of the two middle values. This is not a histogram median: use
`histogram_quantile(0.5, buckets)` for that.

```promql
histogram_quantiles("phi", 0.5, 0.9, 0.99, sum by (le) (rate(request_duration_seconds_bucket[5m])))
median(cpu_usage) by (service_name)
```

Instant aggregates, `topk`, and nested counts over bare selectors keep their SQL
fast paths. Range queries and counter rollups read raw samples through the
evaluation engine: automatic selector windows depend on the samples of each
series, and SQL cannot reproduce the MetricsQL counter calculations. These
queries can read more samples than before. The existing
query timeout, sample limit, and series limit still apply.

### Loki-compatible API

| Capability | Endpoints |
| --- | --- |
| Log ingestion | `POST /loki/api/v1/push` |
| Instant and range queries | `GET\|POST /loki/api/v1/query`, `GET\|POST /loki/api/v1/query_range` |
| Labels and series | `GET\|POST /loki/api/v1/labels`, `/loki/api/v1/label/<name>/values`, `/loki/api/v1/series` |
| Index and build information | `GET /loki/api/v1/index/stats`, `GET /loki/api/v1/status/buildinfo` |

### LogQL support

Supported LogQL features include:

- stream selectors and line filters;
- label filters;
- `json`, `logfmt`, `regexp`, and `pattern` parsers;
- `line_format`, `label_format`, and `drop` pipeline stages;
- `unwrap`;
- range aggregations such as `count_over_time` and `rate`;
- simple vector aggregations; and
- `topk` and `bottomk`.

## Storage layouts

Metrics and logs choose their layouts independently.

| Data | Layout | Best for | Schema |
| --- | --- | --- | --- |
| Metrics | `current` (default) | New Snuffle deployments optimized around Prometheus series, samples, labels, histograms, exemplars, and metadata | [`scripts/create_metrics_schema.sql`](scripts/create_metrics_schema.sql) |
| Metrics | `posthog` | PostHog `metrics4_samples`, `metrics4_series`, `metrics4_attributes`, and `metrics4_names` tables, which store the points of each series-hour as arrays | [`scripts/create_metrics_posthog_schema.sql`](scripts/create_metrics_posthog_schema.sql) |
| Logs | `snuffle` (default with `current` metrics) | New deployments with a narrow log table, stream dictionary, label index, and minute rollups | [`scripts/create_logs_snuffle_schema.sql`](scripts/create_logs_snuffle_schema.sql) |
| Logs | `posthog` (default with `posthog` metrics) | Existing PostHog-style `logs34` and `log_attributes3` tables | [`scripts/create_logs_posthog_schema.sql`](scripts/create_logs_posthog_schema.sql) |

### Snuffle-native metrics

The default metrics schema separates the hot paths:

- `metrics_series` stores series identity and full label JSON;
- `metrics_label_index` prunes arbitrary label matchers;
- `metrics_samples` stores float samples;
- `metrics_histograms` stores native histogram payloads;
- `metrics_exemplars` stores exemplar values and labels; and
- `metrics_metadata` stores metric type, unit, and help.

Hot columns are non-null. Label matching uses the index, while exact
Prometheus matcher semantics are checked in Go. ClickHouse does not need to
run `JSONExtract` over full label sets on the normal query path.

### Snuffle-native logs

The default log schema stores repeated stream metadata once:

- `logs` contains the timestamp, body, stream ID, expiry, and per-entry fields;
- `log_streams` contains stream labels and resource attributes;
- `log_stream_labels` supports label pruning; and
- `log_stream_stats` stores minute-level count and byte rollups.

Snuffle reconstructs the logical Loki label surface at query time. This keeps
the hot log table narrow while retaining selector and aggregation support.

### PostHog-compatible data

In PostHog metrics mode, series identity is the `series_fingerprint` shared by
`metrics4_series` and `metrics4_samples`. `metrics4_samples` stores the points
of one series and hour in parallel arrays (`timestamp_arr`, `value_arr`,
`count_arr`, `histogram_counts_arr`) under the key
`(team_id, metric_name, time_bucket, series_fingerprint)`. Partial rows for one
series-hour exist until ClickHouse merges them, so every read combines the
arrays of all rows. Snuffle selects series from `metrics4_series`, builds
Prometheus labels from `metric_name`, `service_name`, `resource_attributes`,
and `attributes`, and reads samples by fingerprint. The `service_name` label
is the `service_name` attribute when a series has one, otherwise the
`service_name` column: capture moves a remote-written `job` into the column
and keeps a scraped `service_name` label as an attribute, so `service_name`
matchers and grouping read the series table. Labels are read once per
series, never per sample. `metrics4_series` keeps one label row for each
series and hour, so series selection filters on the hour buckets of the query
window and collapses duplicates by fingerprint.

Range reads and the range pushdown filter each row's points to the window
with `arrayFilter`, then combine and sort them with `groupArrayArray`, so no
sample becomes a row inside ClickHouse. Instant reads and histogram reads
expand the arrays with `ARRAY JOIN`; ClickHouse applies the primary key before
the expansion. Every sample read adds `indexHint(arrayMin(timestamp_arr) <=
maxt AND arrayMax(timestamp_arr) >= mint)`, so minmax skip indexes on those
expressions drop the series-hour rows whose points all fall outside the
window. The hint takes part in index analysis only and filters no rows.

Label discovery reads the hourly rollups instead of the series table:
`metrics4_names` lists metric names, filtered by any `__name__` matcher, and
`metrics4_attributes` lists attribute keys and values, filtered by exact
`__name__` and `service_name` matchers. A `service_name` matcher keeps the
rollup groups whose column matches or that hold a matching `service_name`
attribute. Other matchers fall back to the series table. Remote write inserts into `metrics4_input`; its materialized views fan
each row out to the samples, series, attribute, and name tables.

PostHog capture moves the Prometheus `job` label of a remote-written series
into `service_name` and the `service.name` resource attribute, so the stored
series has no `job` attribute. For a series without a `job` attribute, Snuffle
reads `job` from `service_name`: matchers, `by (job)`, returned label sets,
label names, label values, and series all see it. A series with its own `job`
attribute keeps that value. `job` values from the attribute rollup list a
service name only for a metric and service pair without a `job` attribute.

#### OpenTelemetry histogram queries

Snuffle exposes three virtual metrics for each stored PostHog explicit histogram:

- `<name>_bucket{le="..."}` contains cumulative counts across bucket boundaries,
  including the final `le="+Inf"` bucket.
- `<name>_count` contains the observation count.
- `<name>_sum` contains the observation sum, stored in the `value` column.

These are read-time conversions of `histogram_bounds`, `histogram_counts`,
`count`, and `value`. They do not write new series or change the stored base
metric. Resource and metric labels are preserved. For buckets, the generated
`le` label replaces any input attribute with that name. Units are not converted.
A prom-client histogram that declares an explicit `Infinity` bucket stores
`+Inf` as its last bound, followed by an empty overflow bucket. Snuffle drops
that bound and reads the layout as one `le="+Inf"` bucket, as Prometheus does.

Stored series with a generated name, such as classic Prometheus `_bucket`,
`_count`, and `_sum` series written through remote write, are read together
with the virtual series. Capture folds a complete classic histogram scrape into
one native row, and writes the parts of a split scrape as plain rows. Snuffle
merges a stored series and a virtual series that carry the same label set into
one series, so a histogram that is stored in both forms reads as one continuous
counter. Samples merge by timestamp. Where both forms have a sample at one
timestamp, the stored sample is used. Stored series with other label sets are
returned next to the virtual series.

For example, a histogram named `request_duration_seconds` supports:

```promql
sum by (le) (rate(request_duration_seconds_bucket[5m]))
histogram_quantile(0.95, sum by (le) (rate(request_duration_seconds_bucket[5m])))
```

Virtual names and labels are available through metric search, label discovery,
and the series API. Real name searches still use the name rollup; virtual name
discovery also reads histogram names and types from the series table. Bucket
label discovery reads the distinct stored bound sets within the requested time
range, not the samples.

Cumulative and delta histogram samples can be read as virtual counters.

Delta series follow one rule, for counters and for the `_bucket`, `_count`,
and `_sum` series of histograms alike. A delta series, such as a counter or
histogram from posthog-js, posthog-node, or another OTLP exporter with delta
temporality, reads back as sent: one point per export, holding what changed
since the previous export.

- A bare selector, or a range selector such as `x[5m]`, returns the points as
  sent. Histogram points of one series that share a timestamp, such as points
  from several clients, are summed into one point.
- `sum_over_time(x[5m])` returns the sum of the points in the window, for
  example the number of calls.
- `increase`, `increase_pure`, `increase_prometheus`, and `delta` return the
  sum of the points in the window `(t-w, t]`, and `rate` returns that sum
  divided by `w`. For a series that reports regularly throughout the window,
  this is what `increase`, `delta`, and `rate` return for the cumulative
  equivalent of the series. `increase_prometheus` over the cumulative
  equivalent leaves out the first point in the window, which for a delta
  series is a real increment. A series that starts inside the range counts
  its first point, as `increase` does for a new cumulative counter. A series
  with one point in the window,
  or with a pause before it longer than `PROMQL_LOOKBACK_DELTA`, counts each of
  its points once, where MetricsQL counter rules over the cumulative series
  would drop the first, and `histogram_quantile` over
  `sum by (le) (rate(...))` weights each series by its observations in the
  window. A window with no point returns no value.
- `irate` and `idelta` read the last two points of the running total of the
  series, as they read the cumulative equivalent.
- A counter function over a subquery, such as `rate(x[5m:1m])`, reads the
  points as sent with MetricsQL counter rules, as VictoriaMetrics does for a
  series stored as sent. Use `sum_over_time` or a counter function on the
  selector instead.

Snuffle computes window sums as the difference of two running totals, which
are 64-bit floats. Once a `_sum` total passes about 2^53 (9e15) within the
query range, adding a small point no longer changes it, so the window sum can
miss small points. Bucket and count totals stay exact below 2^53 observations.
Stale markers, such as those for a removed bucket bound, do not count as
points. Cumulative series keep MetricsQL counter rules. A histogram series
with both delta and cumulative points, or with unspecified temporality,
returns an error rather than an incorrect counter or rate. The compact
histogram path reads cumulative histograms, and delta histograms under `rate`,
`increase`, and `delta`, which it sums over each window as the general engine
does. A delta histogram under `irate` or `idelta`, or a series with both
temporalities, uses the general engine. The range pushdown leaves counter
functions over delta series to the general engine. Exponential histograms
expose `_count` and `_sum` only: the stored flattened arrays do not
preserve enough information to reconstruct their bucket boundaries. Use explicit
histograms for `_bucket` queries. Invalid explicit bucket arrays return an error.
These errors apply to selectors that name the metric exactly. A selector that
can reach every histogram of a team, such as a regex on `__name__` or a label
filter alone, skips an invalid histogram and logs a warning, so one bad
histogram does not fail discovery or broad queries for the team.
Removed bucket boundaries produce stale markers.

Query fast paths stay available for exact `_bucket`, `_count`, and `_sum`
names when the team stores no histogram with the base name inside the query
window, so classic histograms that are never folded keep their pushdown.
Selectors without an exact name use the general engine because any virtual name
can match. The compact histogram path also uses the general engine when the
window contains stored series for the generated name. The compact path also
accepts functions that read each series on its own around a quantile
(`label_replace`, `label_join`, `abs`, `ceil`, `floor`, `round`, `clamp`,
`clamp_min`, `clamp_max`, `sgn`, `sqrt`, `exp`, `ln`, `log2`, `log10`), and
quantiles joined with `or` without `on` or `ignoring`. Quantiles of the same
buckets read the buckets once.
`CH_MAX_SERIES` and `PROMQL_MAX_SAMPLES` also limit histogram expansion. The
compact path counts the samples it holds at once, as the Prometheus engine
does: the step grid plus the in-range points of the one source series it is
reading. A week of a histogram can read more samples than the limit as long as
it never holds that many.

Over delta histograms, `rate`, `increase`, `increase_pure`, and `delta` read the
sum of the points in each window. The histogram pushdown sums those windows in
ClickHouse, for instant and range queries, so a week of a delta histogram
returns one point per series and evaluation time instead of every raw row. The
engine then evaluates the rest of the expression (`and ignoring(le)`, `sum by`,
`histogram_quantile`, division) over those points. `PROMQL_MAX_SAMPLES` counts
the cells ClickHouse returns, not raw bucket values. The pushdown needs an exact
`_bucket`, `_count`, or `_sum` name, an explicit or step window, and no offset
or subquery around the rollup. Cumulative or exponential histograms, invalid
bucket layouts, stored series with the generated name, and queries that read
`__name__` or call label functions use the paths above.

The separate `CH_HISTOGRAMS_TABLE` setting is for serialized Prometheus native
histograms, not these OpenTelemetry arrays.

The rollups set two limits on the Prometheus label surface:

- Attribute keys and values must be shorter than 256 characters. The
  attribute rollup drops longer pairs, so label discovery does not list them.
- When a key exists in both `resource_attributes` and `attributes`, the
  Prometheus label carries the resource attribute value. Label value
  discovery for that key can also list the metric attribute value.

Set `CH_SERIES_TABLE=metric_series2`, `CH_ATTRIBUTE_TABLE=metric_attributes2`,
`CH_ATTRIBUTE_TABLE_HAS_METRIC_NAME=false`, and an empty
`CH_METRIC_NAMES_TABLE` to read the previous PostHog tables, for example
before their backfill into the `3` tables is complete.

In PostHog logs mode, Loki stream labels and structured metadata map onto the
OpenTelemetry-shaped `logs34` columns. Service, severity, trace, span, resource,
and other attributes are promoted into their corresponding native or map
columns.

## Query execution

Snuffle uses the upstream Prometheus engine for correctness and ClickHouse
fast paths for query shapes that can be safely pushed down.

Important execution choices include:

- positive label filters are pruned through indexes before samples are read;
- instant selectors fetch only the latest sample in the lookback window;
- selective reads use exact series IDs, while broad reads use ClickHouse
  subqueries rather than oversized `IN (...)` lists;
- plain range selectors use ClickHouse time-series grid functions so Snuffle
  receives one row per series instead of one row per raw sample;
- safe `rate`, `irate`, `increase`, `delta`, and `idelta` range aggregations
  are executed server-side;
- safe instant aggregations such as `sum`, `avg`, `count`, `min`, `max`,
  `group`, `topk`, and `bottomk` are pushed down where possible;
- `/series` avoids loading samples; and
- remote write uses ClickHouse native protocol batches.

Snuffle does not call ClickHouse `prometheusQuery` or
`prometheusQueryRange`.

For schema design, benchmark methodology, query-shape details, and regression
workflows, see [PERFORMANCE.md](PERFORMANCE.md).

### Range result cache

A dashboard repeats one range query over a window that moves forward. Most
steps of the new window are also steps of the previous window. The range
result cache keeps those steps in memory, so Snuffle evaluates only the steps
after them. The design follows the rollup result cache of VictoriaMetrics.

The cache is on by default with a limit of 512 MiB. Set
`SNUFFLE_RANGE_CACHE_MAX_BYTES` to change the limit, or to `0` to disable it.

- **Settled steps.** Samples can arrive late, so the cache keeps a step only
  when it is older than `SNUFFLE_RANGE_CACHE_OFFSET` plus one step. Snuffle
  evaluates newer steps on every request.
- **Late backfills.** Snuffle cannot see a sample that arrives later than the
  offset, for example after an ingestion delay. An entry expires after
  `SNUFFLE_RANGE_CACHE_TTL`, and the next request evaluates every step again.
  Send `nocache=1` to evaluate every step now and replace the entry.
- **Memory.** The limit counts the estimated size of the cached results. The Go
  heap needs headroom above them, so a full cache can raise the memory of the
  process by more than the limit. When a pod has a tight memory limit, lower
  `SNUFFLE_RANGE_CACHE_MAX_BYTES`, set `GOMEMLIMIT`, or disable the cache.
  `snuffle_range_cache_bytes` shows the current size.
- **Step grid.** Two requests share cached steps only when their `start` times
  are on the same step grid: `start` modulo `step` must be equal. Clients that
  align `start` to the step, as Grafana does, get this without more work.
- **Scope.** An entry belongs to one tenant, one ClickHouse user, one query,
  one step and one lookback. The password is not part of an entry. Snuffle
  uses or stores cached steps only after ClickHouse accepted a query with the
  request credentials. When the request evaluates nothing in ClickHouse,
  Snuffle sends a query that reads no rows, which checks the user, the
  password and the grant to read samples. A request that ClickHouse does not
  accept is evaluated in full, as without the cache. A change to a row policy
  or to the grant on another table reaches fully cached requests when the
  entry expires.
- **Queries that are not cached.** A step must have the same value in every
  request range. Snuffle evaluates these queries in full: `@` modifiers,
  negative offsets, `running_sum`, `quantiles`, native histogram results,
  and ranges of fewer than three steps.
- **New steps only.** A request for only the newest steps can differ in two
  ways from a request for the complete range. A range pushdown estimates the
  sample interval of a series from the samples that the request reads, so a
  series with irregular intervals can get a slightly different `rate`. The
  request can also use another execution path, and `CH_MAX_SERIES` is checked
  for the new steps only. A response that would hold more samples than
  `PROMQL_MAX_SAMPLES` is evaluated in full, so the engine applies its limit.

The `X-Snuffle-Range-Cache` response header and the `range_cache` field of the
request log report `hit`, `partial`, `miss` or `bypass`.
`snuffle_range_cache_requests_total{status}`, `snuffle_range_cache_entries`,
`snuffle_range_cache_bytes` and `snuffle_range_cache_evictions_total` report
the same on `/metrics`. Series in a result that can use the cache are sorted
by their labels.

## Configuration

Snuffle is configured with environment variables.

### Server and security

| Variable | Default | Purpose |
| --- | --- | --- |
| `SIDECAR_HOST` | `0.0.0.0` | HTTP listen host |
| `SIDECAR_PORT` | `9091` | HTTP listen port |
| `SNUFFLE_TLS_ENABLED` | `false` | Enable incoming HTTPS; automatically true when a certificate path is configured |
| `SNUFFLE_TLS_CERT_FILE` | empty | PEM server certificate; omit with the key to generate a self-signed certificate |
| `SNUFFLE_TLS_KEY_FILE` | empty | PEM private key; required with the certificate |
| `SNUFFLE_PPROF` | `false` | Expose Go pprof handlers under `/debug/pprof/` |
| `SNUFFLE_POSTHOG_HISTOGRAM_PUSHDOWN` | `true` | Sum `rate`, `increase`, `increase_pure`, and `delta` windows over delta histogram series in ClickHouse for instant and range queries; unsupported data falls back to the other paths. Set `false` to read raw histogram rows as before |
| `SNUFFLE_POSTHOG_COMPACT_HISTOGRAMS` | `true` | Evaluate exact histogram quantile range queries over `sum by (le)` of `rate`, `irate`, `increase`, `delta`, or `idelta` without expanding bucket series; unsupported data falls back to the general engine. Set `false` to send every histogram query to the general engine |

### ClickHouse connection

| Variable | Default | Purpose |
| --- | --- | --- |
| `CH_ADDR` | `localhost:9000` | Native ClickHouse address; accepts a comma-separated replica list |
| `CH_DATABASE` | `default` | Database containing the configured tables |
| `CH_USER` | `default` | User for Snuffle-initiated work and optional request fallback |
| `CH_PASSWORD` | empty | Password for Snuffle-initiated work and optional request fallback |
| `SNUFFLE_ALLOW_UNAUTHENTICATED` | `false` | Allow requests without decodable Basic credentials by using `CH_USER` and `CH_PASSWORD` |
| `CH_TIMEOUT_SECONDS` | `30` | ClickHouse connection and operation timeout in seconds |
| `CH_COMPRESSION` | `zstd` | Compression for ClickHouse native protocol blocks in both directions: `zstd`, `lz4`, or `none`. ZSTD moved about half the bytes of LZ4 for sample reads at the same ClickHouse CPU |

### Schema and tables

| Variable | Default | Purpose |
| --- | --- | --- |
| `CH_SCHEMA_LAYOUT` | `current` | Metrics layout: `current` or `posthog`; `SNUFFLE_SCHEMA_LAYOUT` is accepted as a legacy fallback |
| `CH_SERIES_TABLE` | `metrics_series` / `metrics4_series` | Series table |
| `CH_SAMPLES_TABLE` | `metrics_samples` / `metrics4_samples` | Float sample table |
| `CH_LABEL_INDEX_TABLE` | `metrics_label_index` / empty | Metrics label index |
| `CH_ATTRIBUTE_TABLE` | `metric_attributes` / `metrics4_attributes` | PostHog attribute discovery table |
| `CH_METRIC_NAMES_TABLE` | empty / `metrics4_names` | PostHog metric name discovery table; empty reads metric names from the series table |
| `CH_ATTRIBUTE_TABLE_HAS_METRIC_NAME` | `false` / `true` | Whether the PostHog attribute table has a `metric_name` column |
| `CH_METRICS_INPUT_TABLE` | empty / `metrics4_input` | PostHog remote write target; its materialized views feed the samples, series, attribute, and name tables |
| `CH_LABEL_POSTINGS_TABLE` | empty | Optional optimized metrics postings table |
| `CH_ACTIVITY_TABLE` | empty | Optional series-activity table |
| `CH_METRICS_TABLE` | `metrics_metadata` / empty | Metric metadata table |
| `CH_HISTOGRAMS_TABLE` | `metrics_histograms` / empty | Native histogram table |
| `CH_EXEMPLARS_TABLE` | `metrics_exemplars` / empty | Exemplar table |
| `CH_LOG_SCHEMA_LAYOUT` | derived | Logs layout: `snuffle` or `posthog`; follows the metrics layout by default |
| `CH_LOGS_TABLE` | `logs` / `logs34` | Log events table |
| `CH_LOG_STREAMS_TABLE` | `log_streams` / empty | Snuffle log stream dictionary |
| `CH_LOG_STREAM_LABELS_TABLE` | `log_stream_labels` / empty | Snuffle log label index |
| `CH_LOG_STREAM_STATS_TABLE` | `log_stream_stats` / empty | Snuffle log minute rollups |
| `CH_LOG_ATTRIBUTES_TABLE` | empty / `log_attributes3` | PostHog log attributes table; `CH_LOG_ATTRIBUTE_TABLE` is also accepted |

`CH_TAGS_TABLE` and `CH_DATA_TABLE` remain accepted as fallbacks for
`CH_SERIES_TABLE` and `CH_SAMPLES_TABLE`. `SNUFFLE_LOG_SCHEMA_LAYOUT` remains
accepted as a fallback for `CH_LOG_SCHEMA_LAYOUT`.

### Query and ingestion behavior

| Variable | Default | Purpose |
| --- | --- | --- |
| `PROMQL_QUERY_TIMEOUT_SECONDS` | `30` | PromQL and LogQL query timeout in seconds |
| `PROMQL_LOOKBACK_DELTA` | `5m` | PromQL lookback limit for automatic selector windows and counter history; also the default instant query step |
| `PROMQL_MAX_SAMPLES` | `50000000` | Prometheus engine sample limit |
| `CH_MAX_SERIES` | `1000000` | Maximum matching series selected from ClickHouse. A query that matches this many fails with `series limit exceeded` (HTTP 422) instead of returning partial results |
| `CH_ID_CHUNK_SIZE` | `20000` | Series ID batch size for selective reads |
| `CH_AGGREGATE_MAX_THREADS` | `1` | ClickHouse `max_threads` for pushed-down instant aggregations; `0` leaves the ClickHouse default |
| `SNUFFLE_RANGE_PUSHDOWN` | `true` | Enable SQL range fast paths: native selectors, counter and basic over-time rollups, aggregations (including nested counts), scalar arithmetic, plain `or` unions, and outer `running_sum`; PostHog aggregate rollups are also supported. Unsupported expressions and native histogram data use the engine. `false` keeps every range query in the engine |
| `CH_RANGE_QUERY_MAX_THREADS` | `8` | ClickHouse `max_threads` for range pushdowns and PostHog-layout sample reads; `0` leaves the ClickHouse default |
| `CH_RANGE_PUSHDOWN_MAX_EXPANSION` | `512` | Maximum sample-to-step expansion for range pushdown (including lookback history for native queries); wider windows use the engine. A bare selector on the native path reads `step + 2×lookback` before each step, so with the default 5m lookback it uses the engine below a step of about 1.2s |
| `SNUFFLE_RANGE_CACHE_MAX_BYTES` | `536870912` (512 MiB) | Memory limit of the [range result cache](#range-result-cache) in bytes; `0` disables the cache |
| `SNUFFLE_RANGE_CACHE_OFFSET` | `5m` | Age below which the range result cache does not keep a step, because samples can still arrive |
| `SNUFFLE_RANGE_CACHE_TTL` | `1h` | Time after which a range result cache entry expires and every step is evaluated again |
| `REMOTE_WRITE_SAMPLE_INTERVAL` | `15s` | Timestamp bucket for float samples and histograms; `0` preserves timestamps |
| `SNUFFLE_SAMPLE_ATTRIBUTES` | layout-dependent | Store sample label maps on sample rows (`attributes_map_str` in `current`, `attributes` in `posthog`); false for `current`, true for `posthog` |
| `SNUFFLE_LOG_RETENTION` | `720h` | Expiry assigned to log rows received through Loki push |
| `SNUFFLE_METRICS_RETENTION` | `2160h` | Expiry assigned to PostHog metric rows received through remote write |
| `SNUFFLE_LOG_QUERY_MAX_ROWS` | `100000` | Maximum raw log rows read by a LogQL query |
| `SNUFFLE_LOG_QUERY_TOP_K_SETTING` | `true` | Send `query_plan_max_limit_for_top_k_optimization` with raw log queries so ClickHouse can stop at the limit; set `false` for a ClickHouse server too old to know the setting (it rejects the query as `UNKNOWN_SETTING`) |

### Tenancy and self-observability

| Variable | Default | Purpose |
| --- | --- | --- |
| `SNUFFLE_DEFAULT_TEAM_ID` | `0` | Tenant used when no path, header, or query tenant is provided |
| `SNUFFLE_TEAM_HEADER` | `X-Team-ID` | Tenant request header |
| `SNUFFLE_TEAM_QUERY_PARAM` | `team_id` | Tenant query parameter |
| `SNUFFLE_QUERY_TAGS_HEADER` | `X-PostHog-Query-Tags` | Request header with caller query tags for `log_comment`; empty ignores it |
| `SNUFFLE_SELF_SCRAPE_ENABLED` | `true` | Write Snuffle's own metrics into the configured metrics tables |
| `SNUFFLE_SELF_SCRAPE_INTERVAL` | `15s` | Self-scrape interval; `0` disables downstream writes while keeping `/metrics` |
| `SNUFFLE_SELF_SCRAPE_TEAM_ID` | default team | Tenant for self-scraped metrics |
| `SNUFFLE_SELF_SCRAPE_JOB` | `snuffle` | `job` label for self-scraped metrics |
| `SNUFFLE_SELF_SCRAPE_INSTANCE` | `<hostname>:<port>` | `instance` label for self-scraped metrics |

## Operations

| Endpoint | Purpose |
| --- | --- |
| `GET /-/healthy` | Ping ClickHouse with the request's credentials |
| `GET /-/ready` | Same ClickHouse readiness check |
| `GET /metrics` | Snuffle, Go runtime, and process metrics in Prometheus text format |
| `/debug/pprof/*` | Go profiles when `SNUFFLE_PPROF=true` |

Snuffle records request duration, result sizes, ClickHouse query and insert
latency, rows and bytes processed, in-flight work, remote storage traffic, and
self-scrape health. Failed PromQL requests include structured query metadata
to make backend and query-shape failures diagnosable.

`/metrics` and pprof do not access ClickHouse, so ClickHouse authentication
does not protect them. Restrict those endpoints at the network or proxy layer
when Snuffle is exposed outside a trusted environment.

## Development and performance

Run formatting checks, static analysis, and all unit tests with the race detector:

```bash
make lint
make test
```

The lint command disables the `stdmethods` check. The Prometheus iterator requires
`Seek(int64)`, which does not match the unrelated `io.Seeker` signature.

Run the Docker-backed integration suite for both metrics and logs layouts:

```bash
make integration-test
CH_SCHEMA_LAYOUT=posthog make integration-test
```

CI runs these checks on pull requests. The release workflow uses the same checks
before it builds release binaries. Integration tests use a fixed ClickHouse
version from `docker-compose.yml`. Set `CLICKHOUSE_IMAGE` to test another version.

The integration suite runs all package tests with the race detector. It also
tests metrics and Loki requests against ClickHouse, including tenant isolation.
Performance benchmarks remain separate because they need controlled hardware
and datasets.

Run repeatable metrics and logs regression benchmarks:

```bash
make perf-test
```

PostHog-compatible layouts and the focused autoresearch target are available
separately:

```bash
make perf-test-posthog
make autoresearch-snuffle-metrics
```

Benchmark results are regression signals, not production capacity claims.
Latency and throughput depend on hardware, ClickHouse settings, part sizes,
cardinality, query mix, and merge load. See [PERFORMANCE.md](PERFORMANCE.md) for
the datasets, comparison math, artifacts, and runbook.

## License

Snuffle is licensed under the [Apache License 2.0](LICENSE).
