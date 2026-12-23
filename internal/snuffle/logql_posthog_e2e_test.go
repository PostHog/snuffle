package snuffle

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestLogQLPostHogLayoutMatchesReferenceSQL runs LogQL metric queries against
// rows shaped like PostHog's JSON logs (body fields already parsed into
// attributes, namespace in resource attributes) and compares every series
// and point with a hand-written ClickHouse reference query.
func TestLogQLPostHogLayoutMatchesReferenceSQL(t *testing.T) {
	if os.Getenv("SNUFFLE_E2E") != "1" {
		t.Skip("set SNUFFLE_E2E=1 to run the ClickHouse e2e test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const teamID = 42
	cfg, client := newLogQLPostHogE2E(t, ctx)

	// 1200 rows, one every 3s over an hour. Most are JSON "committed" lines
	// in the target namespace; some are plain-text committed lines without
	// attributes, unrelated lines, or committed lines in another namespace.
	start := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	end := start.Add(time.Hour)
	if err := client.Exec(ctx, fmt.Sprintf(`INSERT INTO logs34 (team_id, original_expiry_timestamp, uuid, timestamp, observed_timestamp, body, severity_text, service_name, resource_attributes, attributes_map_str)
WITH
    number AS n,
    toDateTime64(%d, 6, 'UTC') + toIntervalSecond(n * 3) AS ts,
    if(n %% 4 = 3, 'other-namespace', 'warehouse-sources-load') AS ns,
    concat('ws-', toString(n %% 3)) AS service,
    multiIf(n %% 10 = 0, 'text', n %% 10 = 1, 'unrelated', 'json') AS kind,
    if(intDiv(n, 2) %% 2 = 0, 'enforce', 'observe') AS mode,
    toString(intDiv(n, 4) %% 3) AS mpp,
    toString(10 + (n * 37) %% 500) AS rewrite_ms,
    toString((n * 7) %% 5) AS partitions
SELECT %d, now() + toIntervalDay(30), toString(n), ts, ts,
    multiIf(
        kind = 'json', concat('{"msg":"deltalite write: committed","governor_mode":"', mode, '","governor_mpp":', mpp, ',"rewrite_ms":', rewrite_ms, ',"partitions_touched":', partitions, '}'),
        kind = 'text', concat('deltalite write: committed rewrite_ms=', rewrite_ms),
        'request handled'),
    if(n %% 13 = 0, 'warn', 'info'), service,
    map('k8s.namespace.name', ns, 'service.name', service),
    if(kind = 'json', map('msg__str', 'deltalite write: committed', 'governor_mode__str', mode, 'governor_mpp__str', mpp, 'rewrite_ms__str', rewrite_ms, 'partitions_touched__str', partitions), map())
FROM numbers(1200)`, start.Unix(), teamID)); err != nil {
		t.Fatalf("seed logs: %v", err)
	}

	mux := http.NewServeMux()
	newServer(cfg).routes(mux)
	api := httptest.NewServer(mux)
	defer api.Close()

	selector := `{k8s.namespace.name="warehouse-sources-load"} |= "deltalite write: committed"`
	where := fmt.Sprintf(`team_id = %d AND resource_attributes['k8s.namespace.name'] = 'warehouse-sources-load' AND body LIKE '%%deltalite write: committed%%'`, teamID)
	const attr = `attributes_map_str['%s__str']`
	// group label, evaluation timestamp (seconds) and value for a 5m window
	// evaluated every 5m: a line at ts belongs to the point ceil(ts/5m)*5m.
	reference := func(label, value, extraWhere string) string {
		return fmt.Sprintf(
			`SELECT toString(%s) AS label, intDiv(toInt64(toUnixTimestamp64Nano(timestamp)) + 299999999999, 300000000000) * 300 AS t, %s AS value FROM logs34 WHERE %s%s GROUP BY label, t HAVING t >= %d AND t <= %d`,
			label, value, where, extraWhere, start.Unix(), end.Unix(),
		)
	}
	for _, test := range []struct {
		name      string
		query     string
		groupBy   string
		reference string
	}{
		{
			name:      "count",
			query:     `sum(count_over_time(` + selector + ` [5m]))`,
			reference: reference("''", "toFloat64(count())", ""),
		},
		{
			name:      "count by attribute",
			query:     `sum by (governor_mpp) (count_over_time(` + selector + ` [5m]))`,
			groupBy:   "governor_mpp",
			reference: reference(fmt.Sprintf(attr, "governor_mpp"), "toFloat64(count())", ""),
		},
		{
			name:      "json parser keeps unparseable lines",
			query:     `sum(count_over_time(` + selector + ` | json [5m]))`,
			reference: reference("''", "toFloat64(count())", ""),
		},
		{
			name:      "json parser error filter",
			query:     `sum(count_over_time(` + selector + ` | json | __error__="" [5m]))`,
			reference: reference("''", "toFloat64(count())", " AND isValidJSON(body)"),
		},
		{
			name:      "string attribute filter",
			query:     `sum(count_over_time(` + selector + ` | governor_mode="enforce" [5m]))`,
			reference: reference("''", "toFloat64(count())", " AND "+fmt.Sprintf(attr, "governor_mode")+" = 'enforce'"),
		},
		{
			name:      "numeric attribute filter",
			query:     `sum(count_over_time(` + selector + ` | partitions_touched >= 2 [5m]))`,
			reference: reference("''", "toFloat64(count())", " AND toFloat64OrNull("+fmt.Sprintf(attr, "partitions_touched")+") >= 2"),
		},
		{
			name:      "numeric equality filter",
			query:     `sum(count_over_time(` + selector + ` | json | partitions_touched == 2 [5m]))`,
			reference: reference("''", "toFloat64(count())", " AND toFloat64OrNull("+fmt.Sprintf(attr, "partitions_touched")+") = 2"),
		},
		{
			name:      "unwrap quantile by service",
			query:     `quantile_over_time(0.5, ` + selector + ` | unwrap rewrite_ms [5m]) by (service_name)`,
			groupBy:   "service_name",
			reference: reference("service_name", "groupArray(toFloat64OrNull("+fmt.Sprintf(attr, "rewrite_ms")+"))", " AND "+fmt.Sprintf(attr, "rewrite_ms")+" != ''"),
		},
		{
			name:      "json unwrap avg by service",
			query:     `avg_over_time(` + selector + ` | json | unwrap rewrite_ms [5m]) by (service_name)`,
			groupBy:   "service_name",
			reference: reference("service_name", "toFloat64(assumeNotNull(avg(toFloat64OrNull("+fmt.Sprintf(attr, "rewrite_ms")+"))))", " AND "+fmt.Sprintf(attr, "rewrite_ms")+" != ''"),
		},
		{
			name:      "json filter unwrap quantile by service",
			query:     `quantile_over_time(0.5, ` + selector + ` | json | partitions_touched >= 2 | unwrap rewrite_ms [5m]) by (service_name)`,
			groupBy:   "service_name",
			reference: reference("service_name", "groupArray(toFloat64OrNull("+fmt.Sprintf(attr, "rewrite_ms")+"))", " AND toFloat64OrNull("+fmt.Sprintf(attr, "partitions_touched")+") >= 2"),
		},
		{
			// line_format has no SQL form, so this runs through the Go
			// evaluator, which must still see the resource-attribute matcher
			name:      "go fallback",
			query:     `sum(count_over_time(` + selector + ` | line_format "{{.msg}}" [5m]))`,
			reference: reference("''", "toFloat64(count())", ""),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			want := logQLReferenceSeries(t, ctx, client, test.reference, test.groupBy)
			if len(want) == 0 {
				t.Fatal("reference query returned no rows")
			}
			data := apiGetForTeam[queryDataDTO](t, api.URL, teamID, "/loki/api/v1/query_range", url.Values{
				"query": {test.query},
				"start": {strconv.FormatInt(start.Unix(), 10)},
				"end":   {strconv.FormatInt(end.Unix(), 10)},
				"step":  {"300"},
			})
			got := map[string]float64{}
			for _, series := range data.Result {
				for _, point := range series.Values {
					value, err := strconv.ParseFloat(sampleString(point), 64)
					if err != nil {
						t.Fatalf("parse sample %v: %v", point, err)
					}
					got[logQLReferenceKey(series.Metric, int64(point[0].(float64)))] = value
				}
			}
			assertLogQLSeriesEqual(t, got, want)
		})
	}

	t.Run("row cap is an error, not an empty result", func(t *testing.T) {
		capped := cfg
		capped.LogQueryMaxRows = 10
		mux := http.NewServeMux()
		newServer(capped).routes(mux)
		cappedAPI := httptest.NewServer(mux)
		defer cappedAPI.Close()
		resp, err := http.Get(fmt.Sprintf("%s/t/%d/loki/api/v1/query_range?%s", cappedAPI.URL, teamID, url.Values{
			"query": {`sum(count_over_time(` + selector + ` | line_format "{{.msg}}" [5m]))`},
			"start": {strconv.FormatInt(start.Unix(), 10)},
			"end":   {strconv.FormatInt(end.Unix(), 10)},
			"step":  {"300"},
		}.Encode()))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		var decoded struct {
			Status    string `json:"status"`
			ErrorType string `json:"errorType"`
		}
		if err := json.Unmarshal(body, &decoded); err != nil || resp.StatusCode == http.StatusOK || decoded.Status != "error" || decoded.ErrorType != "execution" {
			t.Fatalf("capped query status %d: %s", resp.StatusCode, body)
		}
	})
}

// TestLogQLPostHogAttributeLabelsInSQL covers ENG-043 and ENG-044: label
// filters and groupings on log attributes and on the event_name column run in
// ClickHouse, so an hour of one busy service (more lines than
// SNUFFLE_LOG_QUERY_MAX_ROWS) still answers, with the same numbers as a
// hand-written ClickHouse query.
func TestLogQLPostHogAttributeLabelsInSQL(t *testing.T) {
	if os.Getenv("SNUFFLE_E2E") != "1" {
		t.Skip("set SNUFFLE_E2E=1 to run the ClickHouse e2e test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	const teamID = 43
	cfg, client := newLogQLPostHogE2E(t, ctx)

	// 120k mcp-analytics-bridge lines over an hour (one every 30ms), plus
	// 12k lines of another service carrying the same attributes.
	start := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	end := start.Add(time.Hour)
	if err := client.Exec(ctx, fmt.Sprintf(`INSERT INTO logs34 (team_id, original_expiry_timestamp, uuid, timestamp, observed_timestamp, body, severity_text, service_name, resource_attributes, event_name, attributes_map_str)
WITH
    number AS n,
    n < 120000 AS bridge,
    toDateTime64(%d, 6, 'UTC') + toIntervalMillisecond(if(bridge, n * 30, (n - 120000) * 300)) AS ts,
    if(bridge, 'mcp-analytics-bridge', 'other-service') AS service,
    arrayElement(['claude-code', 'cursor', 'vscode', '', ''], (n %% 5) + 1) AS mcp_client,
    if(n %% 11 = 0, '', concat('sess-', toString(n %% 1009))) AS session
SELECT %d, now() + toIntervalDay(30), toString(n), ts, ts, 'tool call', 'info', service,
    map('service.name', service),
    if(n %% 3 = 0, 'mcp.session_start', 'mcp.tool_call'),
    mapFilter((k, v) -> v != '', map('mcp_client__str', mcp_client, 'mcp_session_id__str', session))
FROM numbers(132000)`, start.Unix(), teamID)); err != nil {
		t.Fatalf("seed logs: %v", err)
	}

	mux := http.NewServeMux()
	newServer(cfg).routes(mux)
	api := httptest.NewServer(mux)
	defer api.Close()

	const selector = `{service_name="mcp-analytics-bridge"}`
	where := fmt.Sprintf(`team_id = %d AND service_name = 'mcp-analytics-bridge'`, teamID)
	instantRef := func(label, value, extraWhere string) string {
		return fmt.Sprintf(
			`SELECT toString(%s) AS label, toInt64(%d) AS t, %s AS value FROM logs34 WHERE %s AND timestamp > toDateTime64(%d, 6, 'UTC') AND timestamp <= toDateTime64(%d, 6, 'UTC')%s GROUP BY label`,
			label, end.Unix(), value, where, start.Unix(), end.Unix(), extraWhere,
		)
	}
	for _, test := range []struct {
		name      string
		query     string
		groupBy   string
		reference string
	}{
		{
			name:      "sum by attribute",
			query:     `sum by (mcp_client) (count_over_time(` + selector + ` [1h]))`,
			groupBy:   "mcp_client",
			reference: instantRef("attributes_map_str['mcp_client__str']", "toFloat64(count())", ""),
		},
		{
			name:      "count of sum by attribute with filter",
			query:     `count(sum by (mcp_session_id) (count_over_time(` + selector + ` | mcp_session_id!="" [1h])))`,
			reference: instantRef("''", "toFloat64(uniqExact(attributes_map_str['mcp_session_id__str']))", " AND attributes_map_str['mcp_session_id__str'] != ''"),
		},
		{
			name:      "sum without over sum by",
			query:     `sum without (mcp_session_id) (sum by (mcp_client, mcp_session_id) (count_over_time(` + selector + ` [1h])))`,
			groupBy:   "mcp_client",
			reference: instantRef("attributes_map_str['mcp_client__str']", "toFloat64(count())", ""),
		},
		{
			name:      "max of sum by attribute",
			query:     `max(sum by (mcp_client) (count_over_time(` + selector + ` | mcp_client=~"c.*" [1h])))`,
			reference: fmt.Sprintf(`SELECT '' AS label, t, max(value) AS value FROM (%s) GROUP BY t`, instantRef("attributes_map_str['mcp_client__str']", "toFloat64(count())", " AND match(attributes_map_str['mcp_client__str'], '^(?:c.*)$')")),
		},
		{
			name:      "event_name label filter",
			query:     `sum(count_over_time(` + selector + ` | event_name="mcp.tool_call" [1h]))`,
			reference: instantRef("''", "toFloat64(count())", " AND event_name = 'mcp.tool_call'"),
		},
		{
			name:      "event_name stream matcher",
			query:     `sum(count_over_time({service_name="mcp-analytics-bridge", event_name="mcp.tool_call"} [1h]))`,
			reference: instantRef("''", "toFloat64(count())", " AND event_name = 'mcp.tool_call'"),
		},
		{
			name:      "sum by event_name",
			query:     `sum by (event_name) (count_over_time(` + selector + ` [1h]))`,
			groupBy:   "event_name",
			reference: instantRef("event_name", "toFloat64(count())", ""),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			want := logQLReferenceSeries(t, ctx, client, test.reference, test.groupBy)
			if len(want) == 0 {
				t.Fatal("reference query returned no rows")
			}
			data := apiGetForTeam[queryDataDTO](t, api.URL, teamID, "/loki/api/v1/query", url.Values{
				"query": {test.query},
				"time":  {strconv.FormatInt(end.Unix(), 10)},
			})
			got := map[string]float64{}
			for _, sample := range data.Result {
				value, err := strconv.ParseFloat(sampleString(sample.Value), 64)
				if err != nil {
					t.Fatalf("parse sample %v: %v", sample.Value, err)
				}
				got[logQLReferenceKey(sample.Metric, int64(sample.Value[0].(float64)))] = value
			}
			assertLogQLSeriesEqual(t, got, want)
		})
	}

	t.Run("count of sum by attribute over a range", func(t *testing.T) {
		want := logQLReferenceSeries(t, ctx, client, fmt.Sprintf(
			`SELECT '' AS label, intDiv(toInt64(toUnixTimestamp64Nano(timestamp)) + 299999999999, 300000000000) * 300 AS t, toFloat64(uniqExact(attributes_map_str['mcp_session_id__str'])) AS value FROM logs34 WHERE %s AND attributes_map_str['mcp_session_id__str'] != '' GROUP BY t HAVING t >= %d AND t <= %d`,
			where, start.Unix(), end.Unix(),
		), "")
		data := apiGetForTeam[queryDataDTO](t, api.URL, teamID, "/loki/api/v1/query_range", url.Values{
			"query": {`count(sum by (mcp_session_id) (count_over_time(` + selector + ` | mcp_session_id!="" [5m])))`},
			"start": {strconv.FormatInt(start.Unix(), 10)},
			"end":   {strconv.FormatInt(end.Unix(), 10)},
			"step":  {"300"},
		})
		got := map[string]float64{}
		for _, series := range data.Result {
			for _, point := range series.Values {
				value, err := strconv.ParseFloat(sampleString(point), 64)
				if err != nil {
					t.Fatalf("parse sample %v: %v", point, err)
				}
				got[logQLReferenceKey(series.Metric, int64(point[0].(float64)))] = value
			}
		}
		assertLogQLSeriesEqual(t, got, want)
	})

	t.Run("event_name label on raw log lines", func(t *testing.T) {
		data := apiGetForTeam[struct {
			Result []struct {
				Stream map[string]string `json:"stream"`
				Values [][]string        `json:"values"`
			} `json:"result"`
		}](t, api.URL, teamID, "/loki/api/v1/query_range", url.Values{
			"query": {selector + ` | event_name="mcp.session_start"`},
			"start": {strconv.FormatInt(start.Unix(), 10)},
			"end":   {strconv.FormatInt(end.Unix(), 10)},
			"limit": {"20"},
		})
		lines := 0
		for _, stream := range data.Result {
			if stream.Stream["event_name"] != "mcp.session_start" {
				t.Errorf("stream %v: want event_name=mcp.session_start", stream.Stream)
			}
			lines += len(stream.Values)
		}
		if lines != 20 {
			t.Fatalf("got %d lines, want 20", lines)
		}
	})
}

// TestLogQLSQLMatchesEngineOnTopKAndOuterAggregations runs metric queries
// that compile to SQL and compares every point with the Go engine over the
// same raw lines: a comparison on topk filters after ranking, and an outer
// aggregation without by () over a grouped range aggregation is one total.
func TestLogQLSQLMatchesEngineOnTopKAndOuterAggregations(t *testing.T) {
	if os.Getenv("SNUFFLE_E2E") != "1" {
		t.Skip("set SNUFFLE_E2E=1 to run the ClickHouse e2e test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const teamID = 44
	cfg, client := newLogQLPostHogE2E(t, ctx)
	cfg.TeamID = teamID

	// One line every 2s for an hour. Every 5m window holds 50/40/30/20/10
	// lines of pods p0..p4, so topk has no ties.
	start := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	end := start.Add(time.Hour)
	if err := client.Exec(ctx, fmt.Sprintf(`INSERT INTO logs34 (team_id, original_expiry_timestamp, uuid, timestamp, observed_timestamp, body, severity_text, service_name, resource_attributes, attributes_map_str)
WITH
    number AS n,
    toDateTime64(%d, 6, 'UTC') + toIntervalSecond(n * 2 + 1) AS ts,
    concat('p', toString(multiIf(n %% 15 < 5, 0, n %% 15 < 9, 1, n %% 15 < 12, 2, n %% 15 < 14, 3, 4))) AS pod
SELECT %d, now() + toIntervalDay(30), toString(n), ts, ts, 'handled', 'info', 'api',
    map('service.name', 'api'),
    map('pod__str', pod, 'x__str', toString(n %% 2), 'v__str', toString(n %% 7 + 1))
FROM numbers(1800)`, start.Unix(), teamID)); err != nil {
		t.Fatalf("seed logs: %v", err)
	}

	server := newServer(cfg)
	mux := http.NewServeMux()
	server.routes(mux)
	api := httptest.NewServer(mux)
	defer api.Close()

	const s = `{service_name="api"}`
	const counts = `sum by (pod) (count_over_time(` + s + ` [5m]))`
	step := 5 * time.Minute
	for _, query := range []string{
		`topk(2, ` + counts + `) < 45`,
		`count(topk(2, ` + counts + `) < 45)`,
		`bottomk(2, ` + counts + `) > 15`,
		`sum(count_over_time(` + s + ` [5m]))`,
		`max(` + counts + `)`,
		`sum(sum_over_time(` + s + ` | unwrap v [5m]) by (pod))`,
		`max(sum(sum_over_time(` + s + ` | unwrap v [5m]) by (pod)))`,
		`count(sum(sum_over_time(` + s + ` | unwrap v [5m]) by (pod)))`,
		`sum(avg_over_time(` + s + ` | unwrap v [5m]) by (pod))`,
		`sum by (pod) (max_over_time(` + s + ` | unwrap v [5m]) by (pod, x))`,
	} {
		t.Run(query, func(t *testing.T) {
			expr, err := parseLogQL(query)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := buildLogQLMetricSQLPlan(cfg, expr); !ok {
				t.Fatal("query does not compile to SQL")
			}
			fetchStart, fetchEnd := logQLMetricFetchBounds(expr, start.UnixNano(), end.UnixNano())
			rows, err := server.queryLogQLMetricRows(ctx, expr, fetchStart, fetchEnd)
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]float64{}
			for _, series := range evaluateLogQLRangeMetric(expr, rows, start.UnixNano(), end.UnixNano(), step) {
				for _, point := range series.Values {
					value, err := strconv.ParseFloat(point[1].(string), 64)
					if err != nil {
						t.Fatal(err)
					}
					want[logQLReferenceKey(series.Metric, int64(point[0].(float64)))] = value
				}
			}
			if len(want) == 0 {
				t.Fatal("engine returned no points")
			}
			data := apiGetForTeam[queryDataDTO](t, api.URL, teamID, "/loki/api/v1/query_range", url.Values{
				"query": {query},
				"start": {strconv.FormatInt(start.Unix(), 10)},
				"end":   {strconv.FormatInt(end.Unix(), 10)},
				"step":  {"300"},
			})
			got := map[string]float64{}
			for _, series := range data.Result {
				for _, point := range series.Values {
					value, err := strconv.ParseFloat(sampleString(point), 64)
					if err != nil {
						t.Fatal(err)
					}
					got[logQLReferenceKey(series.Metric, int64(point[0].(float64)))] = value
				}
			}
			assertLogQLSeriesEqual(t, got, want)
		})
	}
}

// newLogQLPostHogE2E creates a database with the PostHog logs schema, dropped
// when the test ends, and a config pointing at it.
func TestLogQLLineFilterUsesBodyIndex(t *testing.T) {
	if os.Getenv("SNUFFLE_E2E") != "1" {
		t.Skip("set SNUFFLE_E2E=1 to run the ClickHouse e2e test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	cfg, client := newLogQLPostHogE2E(t, ctx)
	cfg.TeamID = 42

	// Each insert is one part with its own body, so the parts left after index
	// analysis are the bodies that the index cannot rule out.
	if err := client.Exec(ctx, "SYSTEM STOP MERGES logs34"); err != nil {
		t.Fatalf("stop merges: %v", err)
	}
	start := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	for i, body := range []string{`Upstream Rejected 100%_done C:\new`, "connection refused", "request handled"} {
		if err := client.Exec(ctx, fmt.Sprintf(
			"INSERT INTO logs34 (team_id, original_expiry_timestamp, uuid, timestamp, observed_timestamp, body, service_name) SELECT 42, now() + toIntervalDay(30), toString(%d), toDateTime64(%d, 6, 'UTC'), now(), %s, 'api'",
			i, start.Unix(), sqlString(body),
		)); err != nil {
			t.Fatalf("seed logs: %v", err)
		}
	}

	for _, tt := range []struct {
		filter    string
		wantParts string
		wantRows  int
	}{
		{`|= "Upstream Rejected"`, "Parts: 1/3", 1},
		{`|= "100%_done"`, "Parts: 1/3", 1},
		{"|= `C:\\new`", "Parts: 1/3", 1},
		{`|= "Rejected" or "refused"`, "Parts: 2/3", 2},
		{`|= "upstream rejected"`, "Parts: 1/3", 0},
	} {
		t.Run(tt.filter, func(t *testing.T) {
			selector, err := parseLogQLSelector(`{service_name="api"} ` + tt.filter)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			sql := logQLSelectSQL(cfg, *selector, start.UnixNano(), start.Add(time.Hour).UnixNano(), 100, "backward")
			var plan []string
			if err := client.QueryRows(ctx, "EXPLAIN indexes = 1 "+sql, func(row clickHouseRow) error {
				var line string
				if err := row.Scan(&line); err != nil {
					return err
				}
				plan = append(plan, line)
				return nil
			}); err != nil {
				t.Fatalf("explain: %v", err)
			}
			_, index, found := strings.Cut(strings.Join(plan, "\n"), "idx_body_ngram3")
			if !found || !strings.Contains(index, tt.wantParts) {
				t.Fatalf("plan does not use idx_body_ngram3 with %q:\n%s", tt.wantParts, strings.Join(plan, "\n"))
			}
			rows, err := scanLogRows(ctx, client, sql)
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			if len(rows) != tt.wantRows {
				t.Fatalf("rows = %d, want %d", len(rows), tt.wantRows)
			}
		})
	}
}

func newLogQLPostHogE2E(t *testing.T, ctx context.Context) (Config, *ClickHouseClient) {
	t.Helper()
	dbName := fmt.Sprintf("snuffle_logql_posthog_%d", time.Now().UnixNano())
	rootCfg := ConfigFromEnv()
	rootCfg.CHAddr = getenv("SNUFFLE_E2E_CH_ADDR", "127.0.0.1:9000")
	rootCfg.CHDatabase = ""
	rootCfg.CHTimeout = 10 * time.Second
	rootClient := NewClickHouseClient(rootCfg)
	waitForClickHouse(t, ctx, rootClient)
	if err := rootClient.Exec(ctx, "CREATE DATABASE "+quoteIdent(dbName)); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_ = rootClient.Exec(cleanupCtx, "DROP DATABASE IF EXISTS "+quoteIdent(dbName)+" SYNC")
	})

	cfg := rootCfg
	cfg.CHDatabase = dbName
	cfg.LogSchemaLayout = string(logSchemaLayoutPostHog)
	cfg.LogsTable = "logs34"
	cfg.HTTPHost = "127.0.0.1"
	cfg.QueryTimeout = 15 * time.Second
	cfg.LogQueryMaxRows = 100000
	client := NewClickHouseClient(cfg)
	loadE2ESchema(t, ctx, client, filepath.Join(repoRoot(t), "scripts", "create_logs_posthog_schema.sql"))
	return cfg, client
}

// logQLReferenceSeries runs a reference query returning (label, t, value)
// rows, where value is a Float64 or, for quantiles, an Array(Float64) of the
// raw values to take the median of.
func logQLReferenceSeries(t *testing.T, ctx context.Context, client *ClickHouseClient, sql, groupBy string) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	quantile := strings.Contains(sql, "groupArray(")
	err := client.QueryRows(ctx, sql, func(row clickHouseRow) error {
		var label string
		var ts int64
		var value float64
		var values []float64
		dest := any(&value)
		if quantile {
			dest = &values
		}
		if err := row.Scan(&label, &ts, dest); err != nil {
			return err
		}
		labels := map[string]string{}
		if groupBy != "" && label != "" {
			labels[groupBy] = label
		}
		if quantile {
			value = logQLReferenceMedian(values)
		}
		out[logQLReferenceKey(labels, ts)] = value
		return nil
	})
	if err != nil {
		t.Fatalf("reference query %s: %v", sql, err)
	}
	return out
}

// logQLReferenceMedian is the Prometheus/Loki 0.5 quantile: linear
// interpolation between the two middle values.
func logQLReferenceMedian(values []float64) float64 {
	sort.Float64s(values)
	rank := 0.5 * float64(len(values)-1)
	lower := int(math.Floor(rank))
	upper := int(math.Ceil(rank))
	return values[lower] + (values[upper]-values[lower])*(rank-float64(lower))
}

func logQLReferenceKey(labels map[string]string, ts int64) string {
	return labelsKey(labels) + "@" + strconv.FormatInt(ts, 10)
}

func assertLogQLSeriesEqual(t *testing.T, got, want map[string]float64) {
	t.Helper()
	for key, wantValue := range want {
		gotValue, ok := got[key]
		if !ok {
			t.Errorf("missing point %s (want %v)", key, wantValue)
			continue
		}
		if math.Abs(gotValue-wantValue) > 1e-9*math.Max(1, math.Abs(wantValue)) {
			t.Errorf("point %s = %v, want %v", key, gotValue, wantValue)
		}
	}
	for key, gotValue := range got {
		if _, ok := want[key]; !ok {
			t.Errorf("unexpected point %s = %v", key, gotValue)
		}
	}
}
