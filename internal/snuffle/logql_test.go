package snuffle

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestParseLogQLLogSelectorWithPipeline(t *testing.T) {
	expr, err := parseLogQL(`{service_name="api", namespace=~"prod|staging"} |= "error" | json | status >= 500 | line_format "{{.method}} {{.path}}"`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	if expr.logSelector == nil {
		t.Fatal("expected log selector expression")
	}
	if len(expr.logSelector.matchers) != 2 {
		t.Fatalf("matchers = %d, want 2", len(expr.logSelector.matchers))
	}
	if len(expr.logSelector.stages) != 4 {
		t.Fatalf("stages = %d, want 4", len(expr.logSelector.stages))
	}
}

func TestParseLogQLMetricAggregation(t *testing.T) {
	expr, err := parseLogQL(`sum by (service_name) (rate({service_name=~"api|worker"} |= "level" [5m])) > 1`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	if expr.aggregation == nil || expr.aggregation.fn != "sum" {
		t.Fatalf("aggregation = %#v", expr.aggregation)
	}
	if expr.aggregation.grouping == nil || expr.aggregation.grouping.labels[0] != "service_name" {
		t.Fatalf("grouping = %#v", expr.aggregation.grouping)
	}
	if expr.comparison == nil || expr.comparison.op != ">" || expr.comparison.value != 1 {
		t.Fatalf("comparison = %#v", expr.comparison)
	}
	if expr.aggregation.expr.rangeAgg == nil || expr.aggregation.expr.rangeAgg.window != 5*time.Minute {
		t.Fatalf("range aggregation = %#v", expr.aggregation.expr.rangeAgg)
	}
}

func TestEvaluateLogQLVectorFunction(t *testing.T) {
	expr, err := parseLogQL(`vector(1)`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	if expr.vector == nil || *expr.vector != 1 {
		t.Fatalf("vector expression = %#v, want 1", expr.vector)
	}

	vector := evaluateLogQLInstantMetric(expr, nil, int64(time.Second))
	if len(vector) != 1 {
		t.Fatalf("vector length = %d, want 1: %#v", len(vector), vector)
	}
	if len(vector[0].Metric) != 0 || vector[0].Value[1].(string) != "1" {
		t.Fatalf("vector result = %#v, want unlabeled value 1", vector[0])
	}

	matrix := evaluateLogQLRangeMetric(expr, nil, 0, int64(2*time.Second), time.Second)
	if len(matrix) != 1 {
		t.Fatalf("matrix length = %d, want 1: %#v", len(matrix), matrix)
	}
	if len(matrix[0].Metric) != 0 || len(matrix[0].Values) != 3 {
		t.Fatalf("matrix result = %#v, want unlabeled 3-step series", matrix[0])
	}
	for _, value := range matrix[0].Values {
		if value[1].(string) != "1" {
			t.Fatalf("matrix value = %#v, want 1", value)
		}
	}
}

func TestLokiQueryVectorFunction(t *testing.T) {
	server := &Server{cfg: Config{QueryTimeout: time.Second}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?query=vector(1)", nil)
	rec := httptest.NewRecorder()

	server.handleLokiQuery(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"status":"success"`) || !strings.Contains(body, `"resultType":"vector"`) {
		t.Fatalf("unexpected body: %s", body)
	}
	if strings.Contains(body, "unsupported LogQL expression") {
		t.Fatalf("body still reports unsupported vector expression: %s", body)
	}
}

func TestLokiQueryGrafanaCompatibilityProbes(t *testing.T) {
	tests := []struct {
		name       string
		rangeMode  bool
		query      string
		resultType string
		want       string
	}{
		{"instant vector", false, `vector(1)`, "vector", `"1"`},
		{"instant vector arithmetic", false, `vector(1)+vector(1)`, "vector", `"2"`},
		{"instant vector aggregation", false, `sum(vector(0))`, "vector", `"0"`},
		{"instant label replace vector", false, `label_replace(vector(0), "probe", "grafana", "", ".*")`, "vector", `"probe":"grafana"`},
		{"instant vector bool comparison", false, `vector(1) == bool vector(0)`, "vector", `"0"`},
		{"range vector", true, `vector(1)`, "matrix", `"1"`},
		{"range vector arithmetic", true, `vector(1)+vector(1)`, "matrix", `"2"`},
		{"range label join vector", true, `label_join(vector(1), "probe", "/", "missing")`, "matrix", `"probe":""`},
	}
	server := &Server{cfg: Config{QueryTimeout: time.Second}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params := url.Values{"query": {tt.query}}
			handler := server.handleLokiQuery
			path := "/loki/api/v1/query"
			if tt.rangeMode {
				handler = server.handleLokiQueryRange
				path = "/loki/api/v1/query_range"
				params.Set("start", "1970-01-01T00:00:00Z")
				params.Set("end", "1970-01-01T00:00:02Z")
				params.Set("step", "1s")
			}
			req := httptest.NewRequest(http.MethodGet, path+"?"+params.Encode(), nil)
			rec := httptest.NewRecorder()

			handler(rec, req)

			resp := readLokiTestResponse(t, rec)
			if resp.Status != "success" || resp.Data.ResultType != tt.resultType {
				t.Fatalf("response = %#v, body %s", resp, rec.Body.String())
			}
			if !strings.Contains(string(resp.Data.Result), tt.want) {
				t.Fatalf("result = %s, want fragment %s", string(resp.Data.Result), tt.want)
			}
		})
	}
}

func TestParseLogQLCompatibilityCatalog(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{"selector matcher operators", `{service_name="api", namespace!="", pod=~"api-[0-9]+", trace_id!~"deadbeef"}`},
		{"raw string matcher and line filter", "{app=`api`} |= `error \"quoted\"`"},
		{"chained line filters", `{app="api"} != "health" |~ "status=(4|5)[0-9]{2}" !~ "debug"`},
		{"pattern line filters", `{app="api"} |> "<_> status=<status> <_>" !> "<_> debug <_>"`},
		{"json aliases and filters", `{app="api"} | json method="request.method", status="response.status" | status >= 500`},
		{"json default flattening and bool labels", `{app="api"} | json | response_status >= 500 or method="POST"`},
		{"logfmt duration and bytes filters", `{app="api"} | logfmt | status >= 500 and duration < 1s and bytes <= 2MiB`},
		{"regexp parser", `{app="api"} | regexp "method=(?P<method>[^ ]+) status=(?P<status>[0-9]+)" | method="GET"`},
		{"pattern parser", `{app="api"} | pattern "<method> <path> <status>" | status!="200"`},
		{"line and label formatting", `{app="api"} | json | line_format "{{.method}} {{.path}}" | label_format route=path, family="{{.status}}" | keep app, route, family`},
		{"constant and copied label formats", `{app="api"} | label_format fixed="prod", copied=app, templated="{{.app}}-{{.service_name}}" | drop templated`},
		{"millisecond range", `count_over_time({app="api"}[1ms])`},
		{"day and week range offset", `count_over_time({app="api"}[1d] offset 1w)`},
		{"rate with line filter offset", `rate({app="api"} |= "error" [30s] offset 1h)`},
		{"bytes over time", `bytes_over_time({app="api"} != "health" [5m])`},
		{"bytes rate", `bytes_rate({app="api"} |~ "GET|POST" [5m])`},
		{"sum over time unwrap", `sum_over_time({app="api"} | logfmt | unwrap value [5m]) by (app)`},
		{"avg over time unwrap value alias", `avg_over_time({app="api"} | logfmt | unwrap_value latency [5m]) without (instance)`},
		{"quantile over time", `quantile_over_time(0.95, {app="api"} | logfmt | unwrap duration [5m]) by (app)`},
		{"absent over time", `absent_over_time({app="api"}[5m])`},
		{"aggregation suffix grouping", `sum(count_over_time({app="api"}[5m])) by (app)`},
		{"aggregation prefix grouping", `sum by (app) (rate({app="api"}[5m]))`},
		{"aggregation without", `avg without (instance) (count_over_time({app="api"}[5m]))`},
		{"count aggregation", `count(count_over_time({app="api"}[5m]))`},
		{"stddev aggregation", `stddev by (app) (count_over_time({app="api"}[5m]))`},
		{"stdvar aggregation", `stdvar by (app) (count_over_time({app="api"}[5m]))`},
		{"topk", `topk(3, sum by (app) (rate({app=~"api|web"}[5m])))`},
		{"bottomk", `bottomk(3, sum by (app) (rate({app=~"api|web"}[5m])))`},
		{"label replace", `label_replace(sum by (app) (count_over_time({app="api"}[5m])), "service", "$1", "app", "(.*)")`},
		{"label join", `label_join(sum by (cluster, app) (count_over_time({app="api"}[5m])), "joined", "/", "cluster", "app")`},
		{"vector precedence", `vector(1) + vector(2) * vector(3)`},
		{"vector parentheses", `(vector(1) + vector(2)) * vector(3)`},
		{"binary on matching", `sum by (app) (count_over_time({app="api"}[5m])) / on (app) sum by (app) (count_over_time({app="api"} |= "ok" [5m]))`},
		{"binary ignoring group left", `sum by (app, instance) (count_over_time({app="api"}[5m])) / ignoring (instance) group_left (region) sum by (app, region) (count_over_time({app="api"}[5m]))`},
		{"set and", `sum by (app) (count_over_time({app="api"}[5m])) and on (app) sum by (app) (count_over_time({app="api"} |= "ok" [5m]))`},
		{"set or vector fallback", `sum by (app) (count_over_time({app="api"}[5m])) or vector(0)`},
		{"set unless", `sum by (app) (count_over_time({app="api"}[5m])) unless on (app) sum by (app) (count_over_time({app="api"} |= "ok" [5m]))`},
		{"bool comparison", `vector(1) > bool vector(0)`},
		{"aggregation comparison", `sum(count_over_time({app="api"}[5m])) >= 1`},
		{"modulo", `vector(5) % vector(2)`},
		{"power", `vector(2) ^ vector(3)`},
		{"raw regex line filter", "{app=\"api\"} |~ `(?i)error|warn`"},
		{"post unwrap error filter", `rate({app="api"} | json | unwrap value | __error__!~".*" | value >5 [5m])`},
		{"loki json array path", `{app="api"} | json first_server="servers[0]"`},
		{"loki json bracket key path", `{app="api"} | json api_key="request.headers[\"X-API-KEY\"]"`},
		{"loki comma label filters", `sum_over_time({app="api"} | json | foo>=5,bar<25ms | unwrap bytes(size) [5m])`},
		{"unwrap duration conversion", `avg_over_time({app="api"} | logfmt | unwrap duration(duration) [5m]) by (app)`},
		{"unwrap duration seconds conversion", `avg_over_time({app="api"} | logfmt | unwrap duration_seconds(duration) [5m]) by (app)`},
		{"unwrap bytes conversion", `sum_over_time({app="api"} | logfmt | unwrap bytes(size) [5m]) by (app)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseLogQL(tt.query); err != nil {
				t.Fatalf("parseLogQL returned error: %v", err)
			}
		})
	}
}

func TestParseLogQLKnownUnsupportedLokiCompatibilityGaps(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{"sort", `sort(sum by (app) (rate({app="api"}[5m])))`},
		{"sort desc", `sort_desc(sum by (app) (rate({app="api"}[5m])))`},
		{"approx topk", `approx_topk(3, sum by (app) (rate({app="api"}[5m])))`},
		{"rate counter", `rate_counter({app="api"} | unwrap value [5m])`},
		{"unpack parser", `sum(count_over_time({app="api"} | unpack | json [5m]))`},
		{"line filter ip matcher", `{app="api"} |= ip("127.0.0.1")`},
		{"parenthesized log range selector", `bytes_over_time(({app="api"} |= "error")[5m])`},
		{"negative offset", `count_over_time({app="api"}[5m] offset -1m)`},
		{"variants expression", `variants(count_over_time({app="api"}[5m])) of ({app="api"}[5m])`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseLogQL(tt.query); err == nil {
				t.Fatalf("parseLogQL unexpectedly accepted unsupported Loki query %q", tt.query)
			}
		})
	}
}

func TestEvaluateLogQLGrafanaProbeExpressions(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		wantLabels map[string]string
		wantValue  float64
		wantEmpty  bool
	}{
		{"vector", `vector(1)`, map[string]string{}, 1, false},
		{"vector arithmetic", `vector(1)+vector(1)`, map[string]string{}, 2, false},
		{"vector aggregation", `sum(vector(0))`, map[string]string{}, 0, false},
		{"label replace vector", `label_replace(vector(0), "probe", "grafana", "", ".*")`, map[string]string{"probe": "grafana"}, 0, false},
		{"label join vector", `label_join(label_replace(vector(2), "service", "api", "", ".*"), "joined", "/", "service", "missing")`, map[string]string{"service": "api", "joined": "api/"}, 2, false},
		{"bool comparison true", `vector(1) > bool vector(0)`, map[string]string{}, 1, false},
		{"bool comparison false", `vector(1) < bool vector(0)`, map[string]string{}, 0, false},
		{"filter comparison true", `vector(1) > vector(0)`, map[string]string{}, 1, false},
		{"filter comparison false", `vector(0) > vector(1)`, nil, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, err := parseLogQL(tt.query)
			if err != nil {
				t.Fatalf("parseLogQL returned error: %v", err)
			}
			samples := evaluateLogQLMetricAt(expr, nil, int64(time.Second))
			if tt.wantEmpty {
				if len(samples) != 0 {
					t.Fatalf("samples = %#v, want none", samples)
				}
				return
			}
			if len(samples) != 1 {
				t.Fatalf("samples = %d, want 1: %#v", len(samples), samples)
			}
			if labelsKey(samples[0].labels) != labelsKey(tt.wantLabels) {
				t.Fatalf("labels = %#v, want %#v", samples[0].labels, tt.wantLabels)
			}
			if math.Abs(samples[0].value-tt.wantValue) > 1e-9 {
				t.Fatalf("value = %v, want %v", samples[0].value, tt.wantValue)
			}
		})
	}
}

func TestParseLogQLReferenceQueriesFromGigapipeAndLoki(t *testing.T) {
	queries := []string{
		`{ foo = "bar" } | decolorize`,
		`{test_id="json"} | json sid="str_id" | sid >= 598`,
		`{test_id="json"} | json | str_id < 2 or str_id >= 598 and str_id > 0`,
		`{test_id="plain"} | regexp "^[^0-9]+(?P<e>[0-9]+)$"`,
		`{app="api"} |> "<_> status=<status> <_>" | status="500"`,
		`{app="api"} !> "<_> debug <_>" | keep app, status`,
		`count_over_time({test_id="json"} [1m] offset 1m)`,
		`sum by (test_id) (rate({test_id="plain"} |~ "2[0-9]$" [1s]))`,
		`sum_over_time({test_id="json"} | json | unwrap int_lbl [3s]) by (test_id, lbl_repl)`,
		`sum(sum_over_time({test_id="json"} | json | unwrap str_id [10s]) by (test_id, str_id)) by (test_id) > 1000`,
		`avg(count_over_time({ foo = "bar" }[5h])) by (bar,foo)`,
		`max without (bar) (count_over_time({ foo = "bar" }[5h]))`,
		`bottomk(30, sum by (foo) (rate({ foo = "bar" }[5h])))`,
		`label_replace(count_over_time({ foo = "bar" }[5h]), "bar", "$1", "foo", "(.*)")`,
		`label_join(sum by (service_name)(count_over_time({service_name=~"api-.+"}[1m])), "joined", "/", "service_name")`,
		`topk(10, sum by(name)(rate({region="us-east1"}[5m])))`,
		`vector(1)+vector(1)`,
		`rate({app="nginx"} | logfmt | org_id=3677 | unwrap Ingester_TotalReached[1m])`,
		`absent_over_time({app="nginx"} | json | remote_user="foo" [1m])`,
		`quantile_over_time(0.99, {app="nginx"} | logfmt | unwrap duration [5m]) by (app)`,
		`rate({region="us-east1"} | json | line_format "something else" | logfmt[5m])`,
	}
	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			if _, err := parseLogQL(query); err != nil {
				t.Fatalf("parseLogQL returned error: %v", err)
			}
		})
	}
}

func TestApplyLogQLPipelineReferenceStages(t *testing.T) {
	selector, err := parseLogQLSelector(`{app="api"} | json status_code="http.status", route="path" | status_code >= 500 and route="/checkout" | label_format family="{{.status_code}}" | line_format "{{.route}} {{.status_code}}" | keep app, family, route`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	rows := []logRow{
		{tsNS: 1000, line: `{"http":{"status":503},"path":"/checkout"}`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: 2000, line: `{"http":{"status":200},"path":"/checkout"}`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: 3000, line: `{"http":{"status":503},"path":"/health"}`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
	}

	got := applyLogQLSelector(rows, *selector)
	if len(got) != 1 {
		t.Fatalf("rows after selector = %d, want 1: %#v", len(got), got)
	}
	if got[0].line != "/checkout 503" {
		t.Fatalf("line = %q, want formatted checkout status", got[0].line)
	}
	if got[0].labels["app"] != "api" || got[0].labels["family"] != "503" || got[0].labels["route"] != "/checkout" {
		t.Fatalf("labels = %#v, want kept app/family/route labels", got[0].labels)
	}
	if got[0].labels["status_code"] != "" {
		t.Fatalf("status_code label should have been dropped: %#v", got[0].labels)
	}
}

func TestApplyLogQLJSONPathExtractionCompatibility(t *testing.T) {
	selector, err := parseLogQLSelector(`{app="api"} | json first_server="servers[0]", api_key="request.headers[\"X-API-KEY\"]", param="top.params[0].param", bracket_param="top.params[0][\"param\"]" | api_key!=""`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	rows := []logRow{{
		tsNS: 1000,
		line: `{
			"servers":["edge-a","edge-b"],
			"request":{"headers":{"X-API-KEY":"secret"}},
			"top":{"params":[{"param":"first"},{"param":"second"}]}
		}`,
		labels: map[string]string{"app": "api"},
		fields: map[string]string{},
	}}

	got := applyLogQLSelector(rows, *selector)
	if len(got) != 1 {
		t.Fatalf("rows after selector = %d, want 1: %#v", len(got), got)
	}
	labels := got[0].labels
	if labels["first_server"] != "edge-a" || labels["api_key"] != "secret" || labels["param"] != "first" || labels["bracket_param"] != "first" {
		t.Fatalf("labels = %#v, want Loki JSON path extractions", labels)
	}
}

func TestApplyLogQLCommaSeparatedLabelFiltersCompatibility(t *testing.T) {
	selector, err := parseLogQLSelector(`{app="api"} | json | foo>=5,bar<25ms,size>=1KiB`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	rows := []logRow{
		{tsNS: 1000, line: `{"foo":6,"bar":"10ms","size":"2KiB"}`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: 2000, line: `{"foo":4,"bar":"10ms","size":"2KiB"}`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: 3000, line: `{"foo":6,"bar":"30ms","size":"2KiB"}`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: 4000, line: `{"foo":6,"bar":"10ms","size":"512B"}`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
	}

	got := applyLogQLSelector(rows, *selector)
	if len(got) != 1 || got[0].tsNS != 1000 {
		t.Fatalf("rows after selector = %#v, want only first row", got)
	}
}

// ENG-022: Loki accepts parenthesised label filter expressions, and `and`
// binds tighter than `or`.
func TestApplyLogQLGroupedLabelFilters(t *testing.T) {
	row := func(ts int64, line string) logRow {
		return logRow{tsNS: ts, line: line, labels: map[string]string{"app": "api"}, fields: map[string]string{}}
	}
	rows := []logRow{
		row(1, `{"src":"cloudtrail.amazonaws.com","name":"StopLogging"}`),
		row(2, `{"src":"cloudtrail.amazonaws.com","name":"DeleteTrail"}`),
		row(3, `{"src":"cloudtrail.amazonaws.com","name":"CreateTrail"}`),
		row(4, `{"src":"s3.amazonaws.com","name":"DeleteTrail"}`),
	}
	for _, tt := range []struct {
		query string
		want  []int64
	}{
		{"{app=\"api\"} | json | src=`cloudtrail.amazonaws.com` and (name=`StopLogging` or name=`DeleteTrail`)", []int64{1, 2}},
		{`{app="api"} | json | (name="StopLogging" or name="DeleteTrail") and src="cloudtrail.amazonaws.com"`, []int64{1, 2}},
		{`{app="api"} | json | (status="500" or (name="DeleteTrail" and (src="s3.amazonaws.com")))`, []int64{4}},
		{`{app="api"} | json | name="StopLogging" or name="DeleteTrail" and src="s3.amazonaws.com"`, []int64{1, 4}},
		{`{app="api"} | json | name="CreateTrail" or name="StopLogging", src="cloudtrail.amazonaws.com"`, []int64{1, 3}},
		// Loki reads whitespace and "," as a conjunction that binds looser than "or".
		{`{app="api"} | json | src="s3.amazonaws.com" name="StopLogging" or name="DeleteTrail"`, []int64{4}},
		{`{app="api"} | json | src="s3.amazonaws.com", name="StopLogging" or name="DeleteTrail"`, []int64{4}},
		{`{app="api"} | json | src="s3.amazonaws.com" and name="StopLogging" or name="DeleteTrail"`, []int64{2, 4}},
	} {
		t.Run(tt.query, func(t *testing.T) {
			selector, err := parseLogQLSelector(tt.query)
			if err != nil {
				t.Fatalf("parseLogQLSelector returned error: %v", err)
			}
			in := make([]logRow, len(rows))
			copy(in, rows)
			for i := range in {
				in[i].fields = map[string]string{}
				in[i].labels = map[string]string{"app": "api"}
			}
			var got []int64
			for _, r := range applyLogQLSelector(in, *selector) {
				got = append(got, r.tsNS)
			}
			if fmt.Sprint(got) != fmt.Sprint(tt.want) {
				t.Fatalf("rows = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseLogQLRejectsUnbalancedLabelFilterGroups(t *testing.T) {
	for _, query := range []string{
		`{app="api"} | json | (a="1" or b="2"`,
		`{app="api"} | json | a="1" or b="2")`,
		`{app="api"} | json | ()`,
		`{app="api"} | json | a="1" and`,
		`{app="api"} | json | (a="1") b`,
	} {
		if _, err := parseLogQL(query); err == nil {
			t.Errorf("parseLogQL accepted %q", query)
		}
	}
}

func nestedLabelFilterQuery(depth int) string {
	return `{app="api"} | ` + strings.Repeat("(", depth) + `a="1"` + strings.Repeat(")", depth)
}

func TestParseLogQLLabelFilterNestingLimit(t *testing.T) {
	if _, err := parseLogQL(nestedLabelFilterQuery(maxLogQLLabelFilterDepth)); err != nil {
		t.Fatalf("parseLogQL rejected nesting at the limit: %v", err)
	}
	for _, depth := range []int{maxLogQLLabelFilterDepth + 1, 1_600_000} {
		_, err := parseLogQL(nestedLabelFilterQuery(depth))
		if err == nil || !strings.Contains(err.Error(), "nests parentheses deeper than") {
			t.Fatalf("depth %d: err = %v, want nesting limit error", depth, err)
		}
	}
}

func TestLexLogQLFilterStopsAtNestingLimit(t *testing.T) {
	deep := strings.Repeat("(", maxLogQLLabelFilterDepth+1) + `a="1"` + strings.Repeat(")", maxLogQLLabelFilterDepth+1)
	tokens, err := lexLogQLFilter(deep)
	if err == nil || !strings.Contains(err.Error(), "nests parentheses deeper than") {
		t.Fatalf("err = %v, want nesting limit error", err)
	}
	if len(tokens) != 0 {
		t.Fatalf("lexer returned %d tokens alongside the error", len(tokens))
	}
	// Sequential groups are not nested, so they stay under the limit.
	flat := strings.Repeat(`(a="1") or `, 1000) + `b="2"`
	if _, err := lexLogQLFilter(flat); err != nil {
		t.Fatalf("lexer rejected sequential groups: %v", err)
	}
}

func TestLokiQueryRejectsDeepLabelFilterNesting(t *testing.T) {
	server := &Server{cfg: Config{QueryTimeout: time.Second}}
	form := url.Values{"query": {nestedLabelFilterQuery(1_600_000)}}
	req := httptest.NewRequest(http.MethodPost, "/loki/api/v1/query", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()

	server.handleLokiQuery(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body %.200s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "nests parentheses deeper than") {
		t.Fatalf("body %.200s does not report the nesting limit", rec.Body.String())
	}
}

// Long ungrouped and/or chains stay flat, so evaluation and SQL translation do
// not recurse once per predicate.
func TestLogQLLongLabelFilterChainIsFlat(t *testing.T) {
	const n = 100_000
	preds := make([]string, n)
	for i := range preds {
		preds[i] = fmt.Sprintf(`a="%d"`, i)
	}
	expr, err := parseLogQLLabelFilterStage(strings.Join(preds, " or "))
	if err != nil {
		t.Fatal(err)
	}
	if expr.op != "or" || len(expr.children) != n {
		t.Fatalf("op = %q with %d children, want flat or of %d", expr.op, len(expr.children), n)
	}
	row := logRow{labels: map[string]string{"a": fmt.Sprint(n - 1)}, fields: map[string]string{}}
	if !expr.matches(&row) {
		t.Fatal("last predicate in the chain did not match")
	}
	if _, ok := logQLSQLLabelFilterExprCondition(Config{LogSchemaLayout: string(logSchemaLayoutPostHog)}, expr, logQLSQLParser{}); !ok {
		t.Fatal("flat chain was not translated to SQL")
	}
}

func TestLogQLSQLOuterAggregationPlans(t *testing.T) {
	cfg := Config{LogSchemaLayout: string(logSchemaLayoutPostHog)}
	for query, want := range map[string][]string{
		`count(sum by (mcp_session_id) (count_over_time({service_name="x"} | mcp_session_id!="" [1h])))`: {},
		`sum without (b) (sum by (a, b) (count_over_time({service_name="x"} [1h])))`:                     {"a"},
		`max by (a, c) (sum by (a, b) (rate({service_name="x"} [1h]))) > 1`:                              {"a"},
		`avg(count by (a) (sum by (a, b) (count_over_time({service_name="x"} [1h]))))`:                   {},
	} {
		expr, err := parseLogQL(query)
		if err != nil {
			t.Fatal(err)
		}
		plan, ok := buildLogQLMetricSQLPlan(cfg, expr)
		if !ok {
			t.Fatalf("%s was not pushed to SQL", query)
		}
		if got := plan.resultLabels(); strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("%s labels = %v, want %v", query, got, want)
		}
	}
	for _, query := range []string{
		// topk would run before the outer aggregation in SQL
		`topk(3, count by (a) (sum by (a, b) (count_over_time({service_name="x"} [1h]))))`,
		// the inner pipeline has no SQL form
		`count(sum by (a) (count_over_time({service_name="x"} | line_format "{{.a}}" [1h])))`,
		// avg per stream, then sum by pod: SQL would average across a pod's streams
		`max(sum by (pod) (avg_over_time({service_name="x"} | json | unwrap latency [5m])))`,
		`sum by (pod) (avg_over_time({service_name="x"} | json | unwrap latency [5m]))`,
	} {
		expr, err := parseLogQL(query)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := buildLogQLMetricSQLPlan(cfg, expr); ok {
			t.Errorf("%s was pushed to SQL", query)
		}
	}
}

func TestLogQLSQLSumOverMatchingInnerGrouping(t *testing.T) {
	cfg := Config{LogSchemaLayout: string(logSchemaLayoutPostHog)}
	// the inner by (pod) leaves one series per pod, so the outer sum by (pod)
	// is the identity and SQL's per-group average matches Loki
	expr, err := parseLogQL(`sum by (pod) (avg_over_time({service_name="x"} | json | unwrap latency [5m]) by (pod))`)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := buildLogQLMetricSQLPlan(cfg, expr); !ok {
		t.Fatal("sum by over avg_over_time with the same inner grouping was not pushed to SQL")
	}
}

func TestLogQLPostHogEventNameLabel(t *testing.T) {
	cfg := Config{LogSchemaLayout: string(logSchemaLayoutPostHog)}
	if got := logQLStreamLabelValueExpr(cfg, "event_name"); !strings.HasPrefix(got, "if(event_name != '', event_name, ") {
		t.Fatalf("event_name label reads %s, want the event_name column first", got)
	}
}

func TestLogQLSQLGroupedLabelFilters(t *testing.T) {
	cfg := Config{LogSchemaLayout: string(logSchemaLayoutPostHog)}
	expr, err := parseLogQL(`sum(count_over_time({k8s.namespace.name="ns"} | a="1" and (b="2" or c="3") [5m]))`)
	if err != nil {
		t.Fatal(err)
	}
	plan, ok := buildLogQLMetricSQLPlan(cfg, expr)
	if !ok {
		t.Fatal("grouped label filters were not pushed to SQL")
	}
	sql := strings.Join(plan.selectorFilters, " ")
	leaf := func(name, value string) string {
		cond, ok := logQLSQLLabelFilterCondition(cfg, logQLLabelFilter{name: name, op: "=", value: value}, logQLSQLParser{})
		if !ok {
			t.Fatalf("no SQL for %s=%q", name, value)
		}
		return cond
	}
	want := "(" + leaf("a", "1") + " AND (" + leaf("b", "2") + " OR " + leaf("c", "3") + "))"
	if !strings.Contains(sql, want) {
		t.Fatalf("SQL %s does not contain %s", sql, want)
	}
}

func TestEvaluateLogQLUnwrapConversionFunctions(t *testing.T) {
	rows := []logRow{
		{tsNS: int64(10 * time.Second), line: `duration=250ms size=1.5KiB`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: int64(20 * time.Second), line: `duration=750ms size=512B`, labels: map[string]string{"app": "api"}, fields: map[string]string{}},
	}
	tests := []struct {
		name  string
		query string
		want  float64
	}{
		{"duration", `sum_over_time({app="api"} | logfmt | unwrap duration(duration) [1m]) by (app)`, 1},
		{"duration seconds", `sum_over_time({app="api"} | logfmt | unwrap duration_seconds(duration) [1m]) by (app)`, 1},
		{"bytes", `sum_over_time({app="api"} | logfmt | unwrap bytes(size) [1m]) by (app)`, 2048},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, err := parseLogQL(tt.query)
			if err != nil {
				t.Fatalf("parseLogQL returned error: %v", err)
			}
			samples := evaluateLogQLMetricAt(expr, rows, int64(time.Minute))
			if len(samples) != 1 {
				t.Fatalf("samples = %d, want 1: %#v", len(samples), samples)
			}
			if math.Abs(samples[0].value-tt.want) > 1e-9 {
				t.Fatalf("value = %v, want %v", samples[0].value, tt.want)
			}
		})
	}
}

func TestApplyLogQLRegexpAndPatternReferenceStages(t *testing.T) {
	regexpSelector, err := parseLogQLSelector(`{app="api"} | regexp "^[^0-9]+(?P<code>[0-9]+)$" | code >= 100`)
	if err != nil {
		t.Fatalf("parseLogQLSelector regexp returned error: %v", err)
	}
	regexpRows := []logRow{
		{tsNS: 1000, line: "abc123", labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: 2000, line: "abc099", labels: map[string]string{"app": "api"}, fields: map[string]string{}},
	}
	regexpGot := applyLogQLSelector(regexpRows, *regexpSelector)
	if len(regexpGot) != 1 || regexpGot[0].labels["code"] != "123" {
		t.Fatalf("regexp rows = %#v, want only code 123", regexpGot)
	}

	patternSelector, err := parseLogQLSelector(`{app="api"} |> "<_> (204) <_>" | pattern "<_> msg=\"<method> <path> (<status>) <duration>\""`)
	if err != nil {
		t.Fatalf("parseLogQLSelector pattern returned error: %v", err)
	}
	patternRows := []logRow{{
		tsNS:   1000,
		line:   `level=debug ts=2021-05-19T07:54:26Z msg="POST /loki/api/v1/push (204) 1.238734ms"`,
		labels: map[string]string{"app": "api"},
		fields: map[string]string{},
	}}
	patternGot := applyLogQLSelector(patternRows, *patternSelector)
	if len(patternGot) != 1 {
		t.Fatalf("pattern rows = %d, want 1: %#v", len(patternGot), patternGot)
	}
	if patternGot[0].labels["method"] != "POST" || patternGot[0].labels["path"] != "/loki/api/v1/push" || patternGot[0].labels["status"] != "204" {
		t.Fatalf("pattern labels = %#v", patternGot[0].labels)
	}
}

func TestLogQLSelectSQLUsesLogsSchema(t *testing.T) {
	cfg := Config{
		CHDatabase:      "posthog",
		LogSchemaLayout: "posthog",
		LogsTable:       "logs34",
		LogQueryMaxRows: 1000,
	}
	selector, err := parseLogQLSelector(`{service_name="checkout", level=~"error|warn", trace_id!="abc"} |= "failed"`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	sql := logQLSelectSQL(cfg, *selector, 1000, 2000, 50, "backward")
	for _, want := range []string{
		"`posthog`.`logs34`",
		"team_id = 0",
		"timestamp >= fromUnixTimestamp64Nano(1000, 'UTC')",
		"time_bucket >= toStartOfDay(fromUnixTimestamp64Nano(1000, 'UTC'))",
		"service_name = 'checkout'",
		"match(severity_text, '^(?:error|warn)$')",
		"trace_id != 'abc'",
		"position(body, 'failed') > 0",
		"ORDER BY timestamp DESC, observed_timestamp DESC LIMIT 50 SETTINGS query_plan_max_limit_for_top_k_optimization = 10000",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("SQL %q does not contain %q", sql, want)
		}
	}
}

// ENG-023: Loki 3 accepts any-of line filters, `|= "a" or "b"`. A negative
// filter with alternatives drops lines that contain any of them.
func TestApplyLogQLLineFilterAlternatives(t *testing.T) {
	rows := []logRow{
		{tsNS: 1, line: "goroutine panic here"},
		{tsNS: 2, line: "panic: runtime error"},
		{tsNS: 3, line: "level=error msg=boom"},
		{tsNS: 4, line: "level=info msg=ok"},
	}
	for _, tt := range []struct {
		query string
		want  []int64
	}{
		{`{k8s.namespace.name=~"ns"} |= " panic " or "panic:" or "level=error"`, []int64{1, 2, 3}},
		{"{app=\"api\"} |= `panic:` or `level=info`", []int64{2, 4}},
		{`{app="api"} |~ "pan.c:" or "msg=o."`, []int64{2, 4}},
		{`{app="api"} != "panic" or "level=info"`, []int64{3}},
		{`{app="api"} !~ "panic" or "info"`, []int64{3}},
		{`{app="api"} |= "level=" or "panic:" != "info"`, []int64{2, 3}},
		{`{app="api"} |= "level=" or "runtime" | logfmt | level="error"`, []int64{3}},
	} {
		t.Run(tt.query, func(t *testing.T) {
			selector, err := parseLogQLSelector(tt.query)
			if err != nil {
				t.Fatalf("parseLogQLSelector returned error: %v", err)
			}
			in := make([]logRow, len(rows))
			for i, r := range rows {
				in[i] = logRow{tsNS: r.tsNS, line: r.line, labels: map[string]string{"app": "api", "k8s.namespace.name": "ns"}, fields: map[string]string{}}
			}
			var got []int64
			for _, r := range applyLogQLSelector(in, *selector) {
				got = append(got, r.tsNS)
			}
			if fmt.Sprint(got) != fmt.Sprint(tt.want) {
				t.Fatalf("rows = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestLogQLLineFilterAlternativesSQL(t *testing.T) {
	cfg := Config{CHDatabase: "posthog", LogSchemaLayout: "posthog", LogsTable: "logs34", LogQueryMaxRows: 1000}
	for _, tt := range []struct {
		query string
		want  string
	}{
		{`{app="api"} |= "a" or "b"`, "(position(body, 'a') > 0 OR position(body, 'b') > 0)"},
		{`{app="api"} != "a" or "b"`, "(position(body, 'a') = 0 AND position(body, 'b') = 0)"},
	} {
		selector, err := parseLogQLSelector(tt.query)
		if err != nil {
			t.Fatalf("parseLogQLSelector(%q) returned error: %v", tt.query, err)
		}
		if sql := logQLSelectSQL(cfg, *selector, 1000, 2000, 50, "backward"); !strings.Contains(sql, tt.want) {
			t.Fatalf("SQL %q does not contain %q", sql, tt.want)
		}
	}
	expr, err := parseLogQL(`sum(count_over_time({app="api"} |= "a" or "b" [5m]))`)
	if err != nil {
		t.Fatal(err)
	}
	plan, ok := buildLogQLMetricSQLPlan(cfg, expr)
	if !ok {
		t.Fatal("line filter alternatives were not pushed to SQL")
	}
	if sql := strings.Join(plan.selectorFilters, " "); !strings.Contains(sql, "(position(body, 'a') > 0 OR position(body, 'b') > 0)") {
		t.Fatalf("metric SQL %s lacks the alternatives", sql)
	}

	one, _ := parseLogQLSelector(`{app="api"} |= "a"`)
	two, _ := parseLogQLSelector(`{app="api"} |= "a" or "b"`)
	if logQLSelectorKey(*one) == logQLSelectorKey(*two) {
		t.Fatal("selectors with and without alternatives share a fetch key")
	}
	joined, _ := parseLogQLSelector("{app=\"api\"} |= \"a\\x01b\"")
	if logQLSelectorKey(*joined) == logQLSelectorKey(*two) {
		t.Fatal("a value containing the separator collides with alternatives")
	}
}

func TestParseLogQLRejectsDanglingLineFilterOr(t *testing.T) {
	for _, query := range []string{
		`{app="api"} |= "a" or`,
		`{app="api"} |= "a" or | json`,
	} {
		if _, err := parseLogQL(query); err == nil {
			t.Errorf("parseLogQL accepted %q", query)
		}
	}
}

func TestLogQLLineFilterConditionHintsBodyIndex(t *testing.T) {
	for _, tt := range []struct {
		name  string
		query string
		want  string
	}{
		{"lowercases ASCII only, as ClickHouse lower does", `|= "Échec Paiement"`, `position(body, 'Échec Paiement') > 0 AND indexHint(lower(body) LIKE '%Échec paiement%')`},
		{"escapes LIKE wildcards", "|= `100%_a\\b`", `position(body, '100%_a\\b') > 0 AND indexHint(lower(body) LIKE '%100\\%\\_a\\\\b%')`},
		{"hints every alternative", `|= "timeout" or "refused"`, `(position(body, 'timeout') > 0 OR position(body, 'refused') > 0) AND indexHint(lower(body) LIKE '%timeout%' OR lower(body) LIKE '%refused%')`},
		{"no hint when an alternative is too short", `|= "timeout" or "ab"`, `(position(body, 'timeout') > 0 OR position(body, 'ab') > 0)`},
		{"no hint for a negative filter", `!= "timeout"`, `position(body, 'timeout') = 0`},
		{"no hint for a regex", `|~ "time.*out"`, `match(body, 'time.*out')`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			selector, err := parseLogQLSelector(`{app="api"} ` + tt.query)
			if err != nil {
				t.Fatalf("parseLogQLSelector returned error: %v", err)
			}
			if got := logQLLineFilterCondition(*selector.stages[0].lineFilter); got != tt.want {
				t.Fatalf("condition = %s\nwant        %s", got, tt.want)
			}
		})
	}
}

func TestLogQLSelectSQLUsesSnuffleLogsSchema(t *testing.T) {
	cfg := Config{
		CHDatabase:      "snuffle",
		LogSchemaLayout: "snuffle",
		LogsTable:       "logs",
		LogStreamsTable: "log_streams",
		LogQueryMaxRows: 1000,
	}
	selector, err := parseLogQLSelector(`{service_name="checkout", level=~"error|warn", trace_id!="abc"} |= "failed"`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	sql := logQLSelectSQL(cfg, *selector, 1000, 2000, 50, "backward")
	for _, want := range []string{
		"`snuffle`.`logs` AS logs ALL INNER JOIN (SELECT team_id, stream_id, labels, resource_attributes, service_name, severity_text FROM `snuffle`.`log_streams` FINAL) AS streams USING (team_id, stream_id) SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0",
		"streams.service_name AS stream_service_name",
		"streams.severity_text AS stream_severity_text",
		"team_id = 0",
		"timestamp >= fromUnixTimestamp64Nano(1000, 'UTC')",
		"stream_service_name != ''",
		"stream_severity_text != ''",
		"mapContains(labels, 'trace_id')",
		"position(body, 'failed') > 0",
		"ORDER BY timestamp DESC, observed_ns DESC LIMIT 50 SETTINGS query_plan_max_limit_for_top_k_optimization = 10000",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("SQL %q does not contain %q", sql, want)
		}
	}
	if strings.Contains(sql, "stream_id IN") {
		t.Fatalf("SQL %q should use sorted stream join instead of stream_id IN pruning", sql)
	}
}

func TestLogQLMetricSQLPlanSupportsTopKComparisonBytesAndUnwrap(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		wantTopK   bool
		wantCmp    bool
		wantUnwrap bool
	}{
		{
			name:     "topk grouped rate",
			query:    `topk(5, sum by (service_name) (rate({app="api"}[5m])))`,
			wantTopK: true,
		},
		{
			name:    "comparison grouped count",
			query:   `sum by (service_name) (count_over_time({app="api"}[5m])) > 10`,
			wantCmp: true,
		},
		{
			name:  "bytes grouped",
			query: `sum by (format) (bytes_over_time({app="api"}[5m]))`,
		},
		{
			name:       "logfmt duration unwrap",
			query:      `sum_over_time({app="api",format="logfmt"} | logfmt | unwrap duration(duration) [5m]) by (service_name)`,
			wantUnwrap: true,
		},
		{
			name:       "json filtered unwrap",
			query:      `sum_over_time({app="api",format="json"} | json | status >= 500 | unwrap duration [5m]) by (service_name)`,
			wantUnwrap: true,
		},
		{
			name:       "regexp duration unwrap",
			query:      `sum_over_time({app="api"} | regexp "duration=(?P<duration>[0-9]+ms)" | unwrap duration(duration) [5m]) by (service_name)`,
			wantUnwrap: true,
		},
		{
			name:       "pattern bytes unwrap",
			query:      `sum_over_time({app="api"} | pattern "<_> size=<size> <_>" | unwrap bytes(size) [5m]) by (service_name)`,
			wantUnwrap: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, err := parseLogQL(tt.query)
			if err != nil {
				t.Fatalf("parseLogQL returned error: %v", err)
			}
			plan, ok := buildLogQLMetricSQLPlan(Config{}, expr)
			if !ok || plan == nil {
				t.Fatalf("buildLogQLMetricSQLPlan did not accept %q", tt.query)
			}
			if plan.hasTopK != tt.wantTopK {
				t.Fatalf("hasTopK = %v, want %v", plan.hasTopK, tt.wantTopK)
			}
			if (plan.comparison != nil) != tt.wantCmp {
				t.Fatalf("comparison = %#v, want present %v", plan.comparison, tt.wantCmp)
			}
			if (plan.unwrapValueExpr != "") != tt.wantUnwrap {
				t.Fatalf("unwrapValueExpr = %q, want present %v", plan.unwrapValueExpr, tt.wantUnwrap)
			}
		})
	}
}

func TestLogQLMetricSQLPlanPushesRegexpAndPatternParsers(t *testing.T) {
	tests := []struct {
		name  string
		query string
		label string
	}{
		{
			name:  "regexp",
			query: `sum_over_time({app="api"} | regexp "duration=(?P<duration>[0-9]+ms)" | unwrap duration(duration) [5m]) by (service_name)`,
			label: "duration",
		},
		{
			name:  "pattern",
			query: `sum_over_time({app="api"} | pattern "<_> size=<size> <_>" | unwrap bytes(size) [5m]) by (service_name)`,
			label: "size",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, err := parseLogQL(tt.query)
			if err != nil {
				t.Fatalf("parseLogQL returned error: %v", err)
			}
			plan, ok := buildLogQLMetricSQLPlan(Config{}, expr)
			if !ok {
				t.Fatalf("buildLogQLMetricSQLPlan returned false")
			}
			if !strings.Contains(plan.unwrapValueExpr, "extractGroups(body") {
				t.Fatalf("unwrapValueExpr = %q, want extractGroups pushdown", plan.unwrapValueExpr)
			}
			if !strings.Contains(plan.unwrapValueExpr, tt.label) {
				t.Fatalf("unwrapValueExpr = %q, want parser expression for %s", plan.unwrapValueExpr, tt.label)
			}
		})
	}
}

func TestLogQLMetricBucketSQLSafeIncludesBytes(t *testing.T) {
	expr, err := parseLogQL(`sum by (format) (bytes_over_time({app="api"}[5m]))`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	plan, ok := buildLogQLMetricSQLPlan(Config{}, expr)
	if !ok || plan == nil {
		t.Fatal("bytes_over_time should build a SQL plan")
	}
	if !logQLMetricBucketSQLSafe(plan, time.Minute) {
		t.Fatal("bytes_over_time with window divisible by step should use bucket SQL")
	}
}

func TestLogStreamResultMarshalMatchesStdlib(t *testing.T) {
	type plainStreamResult struct {
		Stream map[string]string `json:"stream"`
		Values [][]string        `json:"values"`
	}
	cases := []logStreamResult{
		{
			Stream: map[string]string{"app": "x", "weird": "quote \" back \\ slash"},
			Values: [][]string{
				{"123", "line with <html> & entities"},
				{"456", "ctrl \x01 tab\t nl\n cr\r sep  "},
			},
		},
		{Stream: nil, Values: nil},
		{Stream: map[string]string{}, Values: [][]string{}},
		{
			Stream: map[string]string{"k": "invalid \xff utf8"},
			Values: [][]string{{"1", string([]byte{0xC3, 0x28})}, nil},
		},
	}
	for i, r := range cases {
		got, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("case %d: Marshal returned error: %v", i, err)
		}
		want, err := json.Marshal(plainStreamResult{Stream: r.Stream, Values: r.Values})
		if err != nil {
			t.Fatalf("case %d: stdlib Marshal returned error: %v", i, err)
		}
		if string(got) != string(want) {
			t.Fatalf("case %d:\ngot  %s\nwant %s", i, got, want)
		}
	}
}

func TestWriteLokiStreamsResponseMatchesWriteJSON(t *testing.T) {
	streams := []logStreamResult{
		{
			Stream: map[string]string{"app": "x", "html": "<b>&amp;</b>", "quote": "a\"b\\c"},
			Values: [][]string{
				{"1780272000000000000", "line with <html> & stuff\nnewline\ttab"},
				{"1780272001000000000", "plain"},
			},
		},
		{
			Stream: map[string]string{"app": "y"},
			Values: [][]string{{"42", "ctrl \x02 and invalid \xff utf8"}},
		},
	}
	data := lokiQueryData{ResultType: "streams", Result: streams, Stats: lokiEmptyStats()}

	direct := httptest.NewRecorder()
	if !writeLokiStreamsResponse(direct, data, streams) {
		t.Fatal("writeLokiStreamsResponse returned false")
	}
	std := httptest.NewRecorder()
	writeJSON(std, http.StatusOK, lokiResponse{Status: "success", Data: data})

	if direct.Code != std.Code {
		t.Fatalf("status = %d, want %d", direct.Code, std.Code)
	}
	if got, want := direct.Body.String(), std.Body.String(); got != want {
		t.Fatalf("direct response differs from encoding/json:\ngot  %q\nwant %q", got, want)
	}
	if got, want := direct.Header().Get("Content-Type"), std.Header().Get("Content-Type"); got != want {
		t.Fatalf("content type = %q, want %q", got, want)
	}
}

func TestLogQLUnwrapMetricBucketSQLSafeFunctions(t *testing.T) {
	tests := []struct {
		fn   string
		safe bool
	}{
		{fn: "sum_over_time", safe: true},
		{fn: "avg_over_time", safe: true},
		{fn: "min_over_time", safe: true},
		{fn: "max_over_time", safe: true},
		{fn: "stdvar_over_time", safe: true},
		{fn: "stddev_over_time", safe: true},
		{fn: "first_over_time", safe: false},
		{fn: "last_over_time", safe: false},
	}
	for _, tt := range tests {
		t.Run(tt.fn, func(t *testing.T) {
			query := fmt.Sprintf(`%s({app="api"} | json | unwrap duration [5m]) by (service_name)`, tt.fn)
			expr, err := parseLogQL(query)
			if err != nil {
				t.Fatalf("parseLogQL returned error: %v", err)
			}
			plan, ok := buildLogQLMetricSQLPlan(Config{}, expr)
			if !ok || plan == nil {
				t.Fatalf("buildLogQLMetricSQLPlan returned false for %s", tt.fn)
			}
			if got := logQLUnwrapMetricBucketSQLSafe(plan, time.Minute); got != tt.safe {
				t.Fatalf("logQLUnwrapMetricBucketSQLSafe(%s) = %v, want %v", tt.fn, got, tt.safe)
			}
			if logQLUnwrapMetricBucketSQLSafe(plan, 7*time.Second) {
				t.Fatalf("window not divisible by step should not be bucket safe for %s", tt.fn)
			}
		})
	}
}

func TestLogQLMetricSnuffleStatsSQLSafe(t *testing.T) {
	cfg := Config{
		LogSchemaLayout:     "snuffle",
		LogStreamsTable:     "log_streams",
		LogStreamStatsTable: "log_stream_stats",
	}
	expr, err := parseLogQL(`sum by (service_name) (count_over_time({app="api"}[5m]))`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	plan, ok := buildLogQLMetricSQLPlan(cfg, expr)
	if !ok || plan == nil {
		t.Fatalf("buildLogQLMetricSQLPlan did not accept stats-safe query")
	}
	if !logQLMetricSnuffleStatsSQLSafe(cfg, plan, time.Minute) {
		t.Fatalf("expected stream stats path for pure stream selector")
	}

	lineExpr, err := parseLogQL(`sum by (service_name) (count_over_time({app="api"} |= "error" [5m]))`)
	if err != nil {
		t.Fatalf("parseLogQL line filter returned error: %v", err)
	}
	linePlan, ok := buildLogQLMetricSQLPlan(cfg, lineExpr)
	if !ok || linePlan == nil {
		t.Fatalf("buildLogQLMetricSQLPlan did not accept line-filter query")
	}
	if logQLMetricSnuffleStatsSQLSafe(cfg, linePlan, time.Minute) {
		t.Fatalf("line-filter query must read raw log bodies, not stream stats")
	}

	traceExpr, err := parseLogQL(`sum by (trace_id) (count_over_time({app="api"}[5m]))`)
	if err != nil {
		t.Fatalf("parseLogQL trace query returned error: %v", err)
	}
	tracePlan, ok := buildLogQLMetricSQLPlan(cfg, traceExpr)
	if !ok || tracePlan == nil {
		t.Fatalf("buildLogQLMetricSQLPlan did not accept trace grouping query")
	}
	if logQLMetricSnuffleStatsSQLSafe(cfg, tracePlan, time.Minute) {
		t.Fatalf("trace/span labels can be per-entry fields and must not use stream stats")
	}

	statsSQL := logQLSnuffleStatsTableSQL(Config{
		CHDatabase:          "snuffle",
		LogSchemaLayout:     "snuffle",
		LogStreamsTable:     "log_streams",
		LogStreamStatsTable: "log_stream_stats",
	})
	for _, want := range []string{
		"`snuffle`.`log_stream_stats` AS stats ALL INNER JOIN (SELECT team_id, stream_id, labels, resource_attributes, service_name, severity_text FROM `snuffle`.`log_streams` FINAL) AS streams USING (team_id, stream_id)",
		"SETTINGS join_algorithm = 'full_sorting_merge', max_rows_in_set_to_optimize_join = 0",
	} {
		if !strings.Contains(statsSQL, want) {
			t.Fatalf("stats SQL %q does not contain %q", statsSQL, want)
		}
	}
}

func TestLogQLMetricSnuffleStatsIndexHandlesAliasesAndEmptyMatchers(t *testing.T) {
	cfg := Config{
		CHDatabase:           "snuffle",
		LogSchemaLayout:      "snuffle",
		LogStreamsTable:      "log_streams",
		LogStreamLabelsTable: "log_stream_labels",
		LogStreamStatsTable:  "log_stream_stats",
	}

	aliasExpr, err := parseLogQL(`sum(count_over_time({severity="error"}[5m]))`)
	if err != nil {
		t.Fatalf("parseLogQL alias query returned error: %v", err)
	}
	aliasPlan, ok := buildLogQLMetricSQLPlan(cfg, aliasExpr)
	if !ok || aliasPlan == nil {
		t.Fatalf("buildLogQLMetricSQLPlan did not accept alias query")
	}
	if got := logQLSnuffleStatsLabelIndexJoinCount(cfg, aliasPlan); got != 1 {
		t.Fatalf("severity alias index join count = %d, want 1", got)
	}
	aliasSQL := logQLSnuffleStatsIndexedTableSQL(cfg, aliasPlan)
	if !strings.Contains(aliasSQL, "label_name IN ('level', 'severity_text', 'detected_level')") {
		t.Fatalf("alias SQL %q should use severity label aliases", aliasSQL)
	}
	if strings.Contains(aliasSQL, "label_name = 'severity'") {
		t.Fatalf("alias SQL %q should not require a physical severity label", aliasSQL)
	}

	emptyExpr, err := parseLogQL(`sum(count_over_time({app=""}[5m]))`)
	if err != nil {
		t.Fatalf("parseLogQL empty matcher query returned error: %v", err)
	}
	emptyPlan, ok := buildLogQLMetricSQLPlan(cfg, emptyExpr)
	if !ok || emptyPlan == nil {
		t.Fatalf("buildLogQLMetricSQLPlan did not accept empty matcher query")
	}
	if !logQLMetricSnuffleStatsSQLSafe(cfg, emptyPlan, time.Minute) {
		t.Fatalf("empty matcher can still use stream stats without the label index")
	}
	if got := logQLSnuffleStatsLabelIndexJoinCount(cfg, emptyPlan); got != 0 {
		t.Fatalf("empty exact matcher index join count = %d, want 0", got)
	}
}

func TestLogQLLabelMatcherMatchesCoreAliases(t *testing.T) {
	labels := map[string]string{
		"service_name":  "checkout",
		"severity_text": "error",
	}

	tests := []logQLLabelMatcher{
		{name: "service.name", op: "=", value: "checkout"},
		{name: "severity", op: "=", value: "error"},
		{name: "level", op: "=", value: "error"},
		{name: "detected_level", op: "=", value: "error"},
	}
	for _, matcher := range tests {
		if !matcher.matches(labels) {
			t.Fatalf("matcher %#v should match labels %#v", matcher, labels)
		}
	}
}

func TestApplyLogQLPipelineParsersAndFilters(t *testing.T) {
	selector, err := parseLogQLSelector(`{service_name="api"} | json | status >= 500 | line_format "{{.method}} {{.path}}" | label_format route=path`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	rows := []logRow{{
		tsNS:   1000,
		line:   `{"method":"GET","path":"/checkout","status":503}`,
		labels: map[string]string{"service_name": "api"},
		fields: map[string]string{},
	}}
	got := applyLogQLSelector(rows, *selector)
	if len(got) != 1 {
		t.Fatalf("rows after selector = %d, want 1", len(got))
	}
	if got[0].line != "GET /checkout" {
		t.Fatalf("formatted line = %q", got[0].line)
	}
	if got[0].labels["route"] != "/checkout" {
		t.Fatalf("route label = %q", got[0].labels["route"])
	}
}

func TestApplyLogQLPipelineErrorsKeepDecolorizeAndPatternNot(t *testing.T) {
	selector, err := parseLogQLSelector(`{service_name="api"} !> "<_> debug <_>" | decolorize | json | __error__="" | keep service_name, method`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	rows := []logRow{
		{tsNS: 1000, line: "\x1b[31m{\"method\":\"GET\",\"status\":200}\x1b[0m", labels: map[string]string{"service_name": "api", "pod": "a"}, fields: map[string]string{}},
		{tsNS: 2000, line: "x debug y", labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: 3000, line: "{bad json", labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
	}
	got := applyLogQLSelector(rows, *selector)
	if len(got) != 1 {
		t.Fatalf("rows after selector = %d, want 1: %#v", len(got), got)
	}
	if got[0].line != `{"method":"GET","status":200}` {
		t.Fatalf("line = %q", got[0].line)
	}
	if got[0].labels["method"] != "GET" || got[0].labels["pod"] != "" {
		t.Fatalf("labels = %#v", got[0].labels)
	}
}

func TestLogQLLabelFiltersSupportDurationAndBytes(t *testing.T) {
	selector, err := parseLogQLSelector(`{service_name="api"} | logfmt | duration >= 500ms and bytes < 2KiB`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	rows := []logRow{
		{tsNS: 1000, line: `duration=750ms bytes=1024`, labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: 2000, line: `duration=100ms bytes=1024`, labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: 3000, line: `duration=750ms bytes=4096`, labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
	}
	got := applyLogQLSelector(rows, *selector)
	if len(got) != 1 || got[0].tsNS != 1000 {
		t.Fatalf("rows after selector = %#v, want only first row", got)
	}
}

func TestParseFlatJSONFieldsFlattensNestedObjects(t *testing.T) {
	fields := parseFlatJSONFields(`{"http":{"method":"GET","status":200},"path":"/x"}`, "")
	if fields["http_method"] != "GET" || fields["http_status"] != "200" || fields["path"] != "/x" {
		t.Fatalf("fields = %#v", fields)
	}
}

func TestEvaluateLogQLRangeMetric(t *testing.T) {
	expr, err := parseLogQL(`sum by (service_name) (count_over_time({service_name=~"api|worker"}[1m]))`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	rows := []logRow{
		{tsNS: int64(10 * time.Second), line: "a", labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: int64(20 * time.Second), line: "b", labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: int64(20 * time.Second), line: "c", labels: map[string]string{"service_name": "worker"}, fields: map[string]string{}},
	}
	vector := evaluateLogQLInstantMetric(expr, rows, int64(time.Minute))
	if len(vector) != 2 {
		t.Fatalf("vector length = %d, want 2: %#v", len(vector), vector)
	}
	values := map[string]string{}
	for _, sample := range vector {
		values[sample.Metric["service_name"]] = sample.Value[1].(string)
	}
	if values["api"] != "2" || values["worker"] != "1" {
		t.Fatalf("values = %#v", values)
	}
}

func TestEvaluateLogQLLabelReplaceAndJoin(t *testing.T) {
	expr, err := parseLogQL(`label_join(label_replace(sum by (service_name) (count_over_time({service_name=~"api-.+"}[1m])), "cluster", "$1", "service_name", "api-(.+)"), "joined", "/", "cluster", "service_name")`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	rows := []logRow{
		{tsNS: int64(10 * time.Second), line: "a", labels: map[string]string{"service_name": "api-east"}, fields: map[string]string{}},
	}
	vector := evaluateLogQLInstantMetric(expr, rows, int64(time.Minute))
	if len(vector) != 1 {
		t.Fatalf("vector length = %d, want 1: %#v", len(vector), vector)
	}
	if vector[0].Metric["cluster"] != "east" || vector[0].Metric["joined"] != "east/api-east" {
		t.Fatalf("metric labels = %#v", vector[0].Metric)
	}
}

func TestEvaluateLogQLBinaryArithmeticAndMatching(t *testing.T) {
	expr, err := parseLogQL(`sum by (service_name) (count_over_time({service_name=~"api|worker"}[1m])) / on (service_name) sum by (service_name) (count_over_time({service_name=~"api|worker"} |= "ok" [1m]))`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	rows := []logRow{
		{tsNS: int64(10 * time.Second), line: "ok", labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: int64(20 * time.Second), line: "bad", labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: int64(30 * time.Second), line: "ok", labels: map[string]string{"service_name": "worker"}, fields: map[string]string{}},
	}
	vector := evaluateLogQLInstantMetric(expr, rows, int64(time.Minute))
	values := map[string]string{}
	for _, sample := range vector {
		values[sample.Metric["service_name"]] = sample.Value[1].(string)
	}
	if values["api"] != "2" || values["worker"] != "1" {
		t.Fatalf("values = %#v", values)
	}
}

func TestEvaluateLogQLBinaryMatchingAndVectorFallbacks(t *testing.T) {
	rows := []logRow{
		{tsNS: int64(10 * time.Second), line: "ok", labels: map[string]string{"env": "prod", "app": "api", "instance": "a", "region": "us"}, fields: map[string]string{}},
		{tsNS: int64(20 * time.Second), line: "fail", labels: map[string]string{"env": "prod", "app": "api", "instance": "b", "region": "us"}, fields: map[string]string{}},
	}

	groupLeftExpr, err := parseLogQL(`sum by (app, instance) (count_over_time({env="prod"}[1m])) / on (app) group_left (region) sum by (app, region) (count_over_time({env="prod"} |= "ok" [1m]))`)
	if err != nil {
		t.Fatalf("parse group_left returned error: %v", err)
	}
	groupLeft := evaluateLogQLInstantMetric(groupLeftExpr, rows, int64(time.Minute))
	if len(groupLeft) != 2 {
		t.Fatalf("group_left samples = %d, want 2: %#v", len(groupLeft), groupLeft)
	}
	for _, sample := range groupLeft {
		if sample.Metric["app"] != "api" || sample.Metric["region"] != "us" || sample.Value[1].(string) != "1" {
			t.Fatalf("group_left sample = %#v", sample)
		}
	}

	fallbackExpr, err := parseLogQL(`sum by (app) (count_over_time({app="missing"}[1m])) or vector(0)`)
	if err != nil {
		t.Fatalf("parse vector fallback returned error: %v", err)
	}
	fallback := evaluateLogQLInstantMetric(fallbackExpr, rows, int64(time.Minute))
	if len(fallback) != 1 || len(fallback[0].Metric) != 0 || fallback[0].Value[1].(string) != "0" {
		t.Fatalf("fallback = %#v, want unlabeled vector(0)", fallback)
	}
}

func TestEvaluateLogQLQuantileOverTime(t *testing.T) {
	expr, err := parseLogQL(`quantile_over_time(0.5, {service_name="api"} | json | unwrap duration [1m]) by (service_name)`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	rows := []logRow{
		{tsNS: int64(10 * time.Second), line: `{"duration":1}`, labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: int64(20 * time.Second), line: `{"duration":5}`, labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
		{tsNS: int64(30 * time.Second), line: `{"duration":9}`, labels: map[string]string{"service_name": "api"}, fields: map[string]string{}},
	}
	vector := evaluateLogQLInstantMetric(expr, rows, int64(time.Minute))
	if len(vector) != 1 {
		t.Fatalf("vector length = %d, want 1: %#v", len(vector), vector)
	}
	if vector[0].Value[1].(string) != "5" {
		t.Fatalf("quantile value = %v, want 5", vector[0].Value[1])
	}
}

func TestEvaluateLogQLRangeAggregationFunctions(t *testing.T) {
	rows := []logRow{
		{tsNS: int64(10 * time.Second), line: "value=2", labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: int64(20 * time.Second), line: "value=4", labels: map[string]string{"app": "api"}, fields: map[string]string{}},
		{tsNS: int64(30 * time.Second), line: "value=8", labels: map[string]string{"app": "api"}, fields: map[string]string{}},
	}
	tests := []struct {
		name  string
		query string
		want  float64
	}{
		{"sum", `sum_over_time({app="api"} | logfmt | unwrap value [1m]) by (app)`, 14},
		{"avg", `avg_over_time({app="api"} | logfmt | unwrap value [1m]) by (app)`, 14.0 / 3.0},
		{"min", `min_over_time({app="api"} | logfmt | unwrap value [1m]) by (app)`, 2},
		{"max", `max_over_time({app="api"} | logfmt | unwrap value [1m]) by (app)`, 8},
		{"first", `first_over_time({app="api"} | logfmt | unwrap value [1m]) by (app)`, 2},
		{"last", `last_over_time({app="api"} | logfmt | unwrap value [1m]) by (app)`, 8},
		{"stdvar", `stdvar_over_time({app="api"} | logfmt | unwrap value [1m]) by (app)`, 56.0 / 9.0},
		{"stddev", `stddev_over_time({app="api"} | logfmt | unwrap value [1m]) by (app)`, math.Sqrt(56.0 / 9.0)},
		{"quantile", `quantile_over_time(0.5, {app="api"} | logfmt | unwrap value [1m]) by (app)`, 4},
		{"count", `count_over_time({app="api"}[1m])`, 3},
		{"rate", `rate({app="api"}[1m])`, 3.0 / 60.0},
		{"bytes", `bytes_over_time({app="api"}[1m])`, float64(len("value=2") + len("value=4") + len("value=8"))},
		{"bytes_rate", `bytes_rate({app="api"}[1m])`, float64(len("value=2")+len("value=4")+len("value=8")) / 60.0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, err := parseLogQL(tt.query)
			if err != nil {
				t.Fatalf("parseLogQL returned error: %v", err)
			}
			samples := evaluateLogQLMetricAt(expr, rows, int64(time.Minute))
			if len(samples) != 1 {
				t.Fatalf("samples = %d, want 1: %#v", len(samples), samples)
			}
			if math.Abs(samples[0].value-tt.want) > 1e-9 {
				t.Fatalf("value = %v, want %v", samples[0].value, tt.want)
			}
		})
	}
}

func TestEvaluateLogQLAbsentOverTime(t *testing.T) {
	expr, err := parseLogQL(`absent_over_time({app="missing"}[1m])`)
	if err != nil {
		t.Fatalf("parseLogQL returned error: %v", err)
	}
	samples := evaluateLogQLMetricAt(expr, []logRow{
		{tsNS: int64(10 * time.Second), line: "a", labels: map[string]string{"app": "api"}, fields: map[string]string{}},
	}, int64(time.Minute))
	if len(samples) != 1 || len(samples[0].labels) != 0 || samples[0].value != 1 {
		t.Fatalf("absent samples = %#v, want unlabeled value 1", samples)
	}
}

func TestEvaluateLogQLGroupingTopBottomAndSetOperators(t *testing.T) {
	rows := []logRow{
		{tsNS: int64(10 * time.Second), line: "ok", labels: map[string]string{"app": "api", "service_name": "checkout", "instance": "a"}, fields: map[string]string{}},
		{tsNS: int64(20 * time.Second), line: "ok", labels: map[string]string{"app": "api", "service_name": "checkout", "instance": "b"}, fields: map[string]string{}},
		{tsNS: int64(30 * time.Second), line: "fail", labels: map[string]string{"app": "api", "service_name": "billing", "instance": "c"}, fields: map[string]string{}},
	}

	topExpr, err := parseLogQL(`topk(1, sum by (service_name) (count_over_time({app="api"}[1m])))`)
	if err != nil {
		t.Fatalf("parse topk returned error: %v", err)
	}
	top := evaluateLogQLInstantMetric(topExpr, rows, int64(time.Minute))
	if len(top) != 1 || top[0].Metric["service_name"] != "checkout" || top[0].Value[1].(string) != "2" {
		t.Fatalf("topk = %#v, want checkout value 2", top)
	}

	bottomExpr, err := parseLogQL(`bottomk(1, sum by (service_name) (count_over_time({app="api"}[1m])))`)
	if err != nil {
		t.Fatalf("parse bottomk returned error: %v", err)
	}
	bottom := evaluateLogQLInstantMetric(bottomExpr, rows, int64(time.Minute))
	if len(bottom) != 1 || bottom[0].Metric["service_name"] != "billing" || bottom[0].Value[1].(string) != "1" {
		t.Fatalf("bottomk = %#v, want billing value 1", bottom)
	}

	withoutExpr, err := parseLogQL(`sum without (instance) (count_over_time({app="api"}[1m]))`)
	if err != nil {
		t.Fatalf("parse without returned error: %v", err)
	}
	without := evaluateLogQLInstantMetric(withoutExpr, rows, int64(time.Minute))
	withoutValues := logMetricValuesByLabel(without, "service_name")
	if withoutValues["checkout"] != "2" || withoutValues["billing"] != "1" {
		t.Fatalf("without values = %#v", withoutValues)
	}
	for _, sample := range without {
		if _, ok := sample.Metric["instance"]; ok {
			t.Fatalf("instance label leaked through without grouping: %#v", sample.Metric)
		}
	}

	unlessExpr, err := parseLogQL(`sum by (service_name) (count_over_time({app="api"}[1m])) unless on (service_name) sum by (service_name) (count_over_time({app="api"} |= "ok" [1m]))`)
	if err != nil {
		t.Fatalf("parse unless returned error: %v", err)
	}
	unless := evaluateLogQLInstantMetric(unlessExpr, rows, int64(time.Minute))
	if len(unless) != 1 || unless[0].Metric["service_name"] != "billing" || unless[0].Value[1].(string) != "1" {
		t.Fatalf("unless = %#v, want only billing", unless)
	}
}

func logMetricValuesByLabel(samples []logMetricVectorResult, label string) map[string]string {
	out := map[string]string{}
	for _, sample := range samples {
		out[sample.Metric[label]] = sample.Value[1].(string)
	}
	return out
}

func TestFinalizeLogQLRowsAfterSQLFilterKeepsCompactResourceMatcherRows(t *testing.T) {
	selector, err := parseLogQLSelector(`{host.hostname="dev-us-iad-ch-1a"}`)
	if err != nil {
		t.Fatalf("parseLogQLSelector returned error: %v", err)
	}
	compactRows := []logRow{{
		tsNS:         1000,
		observedNS:   1001,
		line:         "matched in SQL using resource_attributes['host.hostname']",
		labels:       map[string]string{"service_name": "api"},
		streamLabels: map[string]string{"service_name": "api"},
		fields:       map[string]string{"service_name": "api"},
	}}

	filtered := finalizeLogQLRowsAfterSQLFilter(append([]logRow(nil), compactRows...), *selector, false)
	if len(filtered) != 0 {
		t.Fatalf("non-pushed selector filtering should still reject compact rows without host.hostname: %#v", filtered)
	}

	got := finalizeLogQLRowsAfterSQLFilter(append([]logRow(nil), compactRows...), *selector, true)
	if len(got) != 1 {
		t.Fatalf("fully pushed compact rows = %d, want 1: %#v", len(got), got)
	}
	if got[0].labels["host.hostname"] != "dev-us-iad-ch-1a" || got[0].fields["host.hostname"] != "dev-us-iad-ch-1a" {
		t.Fatalf("labels=%#v fields=%#v, want exact matcher annotation", got[0].labels, got[0].fields)
	}

	streams := logStreamResults(got, 1000, "backward")
	if len(streams) != 1 || streams[0].Stream["host.hostname"] != "dev-us-iad-ch-1a" || len(streams[0].Values) != 1 {
		t.Fatalf("streams = %#v, want one stream containing host.hostname and one log line", streams)
	}
}

type lokiTestResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string          `json:"resultType"`
		Result     json.RawMessage `json:"result"`
	} `json:"data"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

func readLokiTestResponse(t *testing.T, rec *httptest.ResponseRecorder) lokiTestResponse {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var resp lokiTestResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid Loki JSON response %q: %v", rec.Body.String(), err)
	}
	if resp.ErrorType != "" || resp.Error != "" {
		t.Fatalf("unexpected Loki error response: %#v", resp)
	}
	return resp
}

func TestLokiPushJSONRows(t *testing.T) {
	server := &Server{cfg: Config{TeamID: 42, LogRetention: time.Hour}}
	req := lokiPushRequest{Streams: []lokiPushStream{{
		Stream: map[string]string{"service_name": "api", "level": "error"},
		Values: [][]any{{"1700000000000000000", "failed request", map[string]any{"trace_id": "abc", "resource_host.name": "host-1"}}},
	}}}
	rows, err := server.rowsFromLokiPushRequest(req)
	if err != nil {
		t.Fatalf("rowsFromLokiPushRequest returned error: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if row.teamID != 42 || row.serviceName != "api" || row.severityText != "error" || row.traceID != "abc" {
		t.Fatalf("unexpected row: %#v", row)
	}
	if row.resourceAttributes["host.name"] != "host-1" {
		t.Fatalf("resource attrs = %#v", row.resourceAttributes)
	}
	if row.attributes[legacyLokiStreamLabelsAttributeKey] != "" {
		t.Fatalf("stream label marker should not be serialized: %#v", row.attributes)
	}
	if row.attributes["trace_id__str"] != "abc" || row.attributes["detected_level__str"] != "error" {
		t.Fatalf("labels/metadata should be direct attributes: %#v", row.attributes)
	}
	labels, streamLabels, fields := labelsAndFieldsFromLogColumns(row.serviceName, row.severityText, row.traceID, row.spanID, row.resourceAttributes, row.attributes)
	if labels["level"] != "error" || labels["service_name"] != "api" {
		t.Fatalf("stream labels = %#v", labels)
	}
	if streamLabels["level"] != "error" || streamLabels["service_name"] != "api" {
		t.Fatalf("stream labels = %#v", streamLabels)
	}
	if streamLabels["trace_id"] != "abc" {
		t.Fatalf("metadata trace_id should be represented as a direct attribute label: %#v", streamLabels)
	}
	if _, ok := streamLabels["host.name"]; ok {
		t.Fatalf("structured metadata leaked into selector labels: %#v", streamLabels)
	}
	if fields["host.name"] != "host-1" || fields["trace_id"] != "abc" {
		t.Fatalf("fields = %#v", fields)
	}
}

func TestLogQLUnwrapSQLKeepsRegexOutOfCaptureIndexes(t *testing.T) {
	pattern := `(?P<v>[0-9]+) or 1=1 --`
	for _, tt := range []struct {
		name   string
		query  string
		wantOK bool
	}{
		{"unwrap __regex", `sum_over_time({app="api"} | regexp "` + pattern + `" | unwrap __regex [1m])`, false},
		{"filter __regex", `sum_over_time({app="api"} | regexp "` + pattern + `" | __regex="x" | unwrap v [1m])`, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			expr, err := parseLogQL(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			valueExpr, filters, ok := buildLogQLUnwrapMetricSQL(Config{}, expr.rangeAgg)
			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tt.wantOK)
			}
			sql := valueExpr + " " + strings.Join(filters, " ")
			if strings.Count(sql, pattern) != strings.Count(sql, sqlString(pattern)) {
				t.Fatalf("regexp reached SQL unquoted: %s", sql)
			}
		})
	}
}

func TestLokiQueryRangeRejectsTooManyPoints(t *testing.T) {
	server := &Server{cfg: Config{QueryTimeout: time.Second}}
	for _, tt := range []struct {
		name, start, end, step string
	}{
		{"tiny step", "0", "1000000000000", "1ms"},
		{"end wraps int64", "9223372036854775000", "9223372036854775807", "1m"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			params := url.Values{"query": {"1"}, "start": {tt.start}, "end": {tt.end}, "step": {tt.step}}
			rec := httptest.NewRecorder()
			server.handleLokiQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
			}
		})
	}
	if got := logQLRangePoints(math.MinInt64, math.MaxInt64, math.MaxInt64); got != 3 {
		t.Fatalf("logQLRangePoints across full int64 range = %d, want 3", got)
	}
}

func TestParseLogQLRejectsLoneBangInLabelFilter(t *testing.T) {
	if _, err := parseLogQL(`{app="api"} | json | !x="1"`); err == nil {
		t.Fatal("parseLogQL accepted a lone '!' in a label filter")
	}
}

func TestLogQLPostHogMetricSQLPlanPushesPipelines(t *testing.T) {
	cfg := Config{LogSchemaLayout: string(logSchemaLayoutPostHog)}
	s := `{k8s.namespace.name="ns"} |= "committed"`
	for _, tt := range []struct {
		query  string
		wantOK bool
		want   string
	}{
		{`sum by (governor_mpp) (count_over_time(` + s + ` [5m]))`, true, ""},
		{`sum(count_over_time(` + s + ` | json [5m]))`, true, ""},
		{`sum(count_over_time(` + s + ` | json | __error__="" [5m]))`, true, "isValidJSON(body)"},
		{`sum(count_over_time(` + s + ` | governor_mode="enforce" [5m]))`, true, "attributes_map_str['governor_mode__str']"},
		{`sum(rate(` + s + ` | partitions_touched >= 2 [5m]))`, true, "toFloat64OrNull("},
		{`sum(count_over_time(` + s + ` | partitions_touched == 2 [5m]))`, true, ") = 2"},
		{`quantile_over_time(0.5, ` + s + ` | json | partitions_touched >= 2 | unwrap rewrite_ms [5m]) by (service_name)`, true, "if(attributes_map_str['rewrite_ms__str'] != ''"},
		{`sum(count_over_time(` + s + ` | line_format "{{.msg}}" [5m]))`, false, ""},
		{`sum(count_over_time(` + s + ` | json | unwrap rewrite_ms [5m]))`, false, ""},
	} {
		t.Run(tt.query, func(t *testing.T) {
			expr, err := parseLogQL(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			plan, ok := buildLogQLMetricSQLPlan(cfg, expr)
			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tt.wantOK)
			}
			if !ok {
				return
			}
			sql := plan.unwrapValueExpr + " " + strings.Join(plan.selectorFilters, " ") + " " + strings.Join(plan.groupExprs, " ")
			for _, matcher := range plan.rangeAgg.selector.matchers {
				sql += " " + logQLMetricMatcherCondition(cfg, matcher)
			}
			if !strings.Contains(sql, tt.want) {
				t.Fatalf("SQL %s does not contain %q", sql, tt.want)
			}
			if strings.Contains(sql, "mapContains(") {
				t.Fatalf("SQL decodes whole attribute maps: %s", sql)
			}
		})
	}
}

func TestEvaluateLogQLMatchesResourceAttributesAndHalfOpenWindows(t *testing.T) {
	expr, err := parseLogQL(`sum(count_over_time({k8s.namespace.name="ns"} | line_format "{{.msg}}" [1m]))`)
	if err != nil {
		t.Fatal(err)
	}
	labels, streamLabels, fields := labelsAndFieldsFromLogColumns("svc", "info", "", "", map[string]string{"k8s.namespace.name": "ns"}, map[string]string{"msg__str": "hi"})
	row := logRow{line: "hi", labels: labels, streamLabels: streamLabels, fields: fields}
	rows := []logRow{row, row, row}
	rows[0].tsNS = int64(time.Minute) // on the boundary: belongs to the window ending at 1m only
	rows[1].tsNS = int64(90 * time.Second)
	rows[2].tsNS = int64(2 * time.Minute)
	got := evaluateLogQLRangeMetric(expr, rows, int64(time.Minute), int64(2*time.Minute), time.Minute)
	if len(got) != 1 || len(got[0].Values) != 2 || got[0].Values[0][1] != "1" || got[0].Values[1][1] != "2" {
		t.Fatalf("result = %#v, want 1 at 1m and 2 at 2m", got)
	}
}

func TestLogQLWindowFanoutSQLCapsRepeatsAtPointCount(t *testing.T) {
	// one evaluation point with a 5m window at a 1us step: window/step is
	// 300M, but a row can only ever reach the single point
	sql := logQLWindowFanoutSQL("(SELECT 1)", 5*time.Minute/time.Microsecond, 0, 0, time.Microsecond)
	if !strings.Contains(sql, "range(toUInt64(1))") {
		t.Fatalf("fanout not capped at the point count: %s", sql)
	}
	sql = logQLWindowFanoutSQL("(SELECT 1)", 5, 0, int64(time.Hour), time.Minute)
	if !strings.Contains(sql, "range(toUInt64(5))") {
		t.Fatalf("fanout = %s, want window/step when under the point count", sql)
	}
}

func TestLogQLSQLPlanForSumOverRangeAggregations(t *testing.T) {
	tests := []struct {
		query      string
		wantPlan   bool
		wantOuters int
		wantTopK   bool
	}{
		// distributive, outer labels within the range grouping: one pass
		{`sum by (pod) (sum_over_time({app="x"} | json | unwrap v [5m]) by (pod))`, true, 0, false},
		{`sum(count_over_time({app="x"} [5m]) by (pod))`, true, 0, false},
		{`topk(2, sum by (pod) (sum_over_time({app="x"} | json | unwrap v [5m]) by (pod)))`, true, 0, true},
		// outer labels outside the range grouping: per-series stage first
		{`sum by (x) (sum_over_time({app="x"} | json | unwrap v [5m]) by (pod))`, true, 1, false},
		// non-distributive and grouped: per-series stage first
		{`sum(avg_over_time({app="x"} | json | unwrap v [5m]) by (pod))`, true, 1, false},
		// non-distributive and ungrouped: the engine evaluates it per stream
		{`sum by (pod) (avg_over_time({app="x"} | json | unwrap v [5m]))`, false, 0, false},
		{`sum(max_over_time({app="x"} | json | unwrap v [5m]))`, false, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			expr, err := parseLogQL(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			plan, ok := buildLogQLMetricSQLPlan(Config{}, expr)
			if ok != tt.wantPlan {
				t.Fatalf("plan ok = %v, want %v", ok, tt.wantPlan)
			}
			if !ok {
				return
			}
			if len(plan.outer) != tt.wantOuters || plan.hasTopK != tt.wantTopK {
				t.Fatalf("outer stages = %d, topk = %v; want %d, %v", len(plan.outer), plan.hasTopK, tt.wantOuters, tt.wantTopK)
			}
		})
	}
}

func TestLogQLRawOrderLimitOmitsTopKSettingWhenDisabled(t *testing.T) {
	on := logQLRawOrderLimitSQL(Config{}, "observed_ns", "DESC", 50)
	if want := "ORDER BY timestamp DESC, observed_ns DESC LIMIT 50 SETTINGS query_plan_max_limit_for_top_k_optimization = 10000"; on != want {
		t.Fatalf("got %q, want %q", on, want)
	}
	off := logQLRawOrderLimitSQL(Config{LogQueryNoTopKSetting: true}, "observed_ns", "DESC", 50)
	if want := "ORDER BY timestamp DESC, observed_ns DESC LIMIT 50"; off != want {
		t.Fatalf("got %q, want %q", off, want)
	}
}
