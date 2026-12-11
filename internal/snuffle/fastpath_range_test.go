package snuffle

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func rangeTestConfig() Config {
	return Config{
		SchemaLayout:      "posthog",
		CHDatabase:        "test",
		SamplesTable:      "metrics4_samples",
		SeriesTable:       "metrics4_series",
		MaxSeries:         100,
		TeamID:            42,
		LookbackDelta:     5 * time.Minute,
		RangePushdown:     true,
		RangeQueryThreads: 4,
	}
}

// preparedRangeAggregate rewrites a query in the same way as handleQueryRange.
// It returns the aggregate that the pushdown inspects.
func preparedRangeAggregate(t *testing.T, query string, step time.Duration) *parser.AggregateExpr {
	t.Helper()
	start := time.UnixMilli(1_700_000_000_000)
	prepared, err := prepareMetricsQLQuery(query, step, 5*time.Minute, start, start.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	expr, err := parser.NewParser(parser.Options{}).ParseExpr(prepared.query)
	if err != nil {
		t.Fatalf("parse %q: %v", prepared.query, err)
	}
	aggregate, ok := expr.(*parser.AggregateExpr)
	if !ok {
		t.Fatalf("%q is not an aggregate: %T", prepared.query, expr)
	}
	return aggregate
}

func TestParseRangeRollupCallAcceptsCountersAndSelectors(t *testing.T) {
	for _, tc := range []struct {
		query  string
		name   string
		window int64
		matrix int64
	}{
		{`sum(increase(http_requests_total[1m])) by (code)`, "increase", 60_000, 360_000},
		{`max(rate(http_requests_total{job="api"}[5m]))`, "rate", 300_000, 600_000},
		{`avg(irate(http_requests_total[30s])) by (code)`, "irate", 30_000, 330_000},
		{`min(delta(http_requests_total[2m]))`, "delta", 120_000, 420_000},
		{`count(idelta(http_requests_total[1m]))`, "idelta", 60_000, 360_000},
		{`sum(increase(http_requests_total))`, "increase", 60_000, 360_000},
		{`sum(http_requests_total) by (code)`, "default_rollup", 0, 660_000},
	} {
		aggregate := preparedRangeAggregate(t, tc.query, time.Minute)
		call, ok := parseRangeRollupCall(aggregate.Expr, time.Minute, 5*time.Minute)
		if !ok {
			t.Fatalf("%s: not accepted", tc.query)
		}
		if call.name != tc.name || call.window != tc.window || call.matrix != tc.matrix || call.step != 60_000 || call.lookback != 300_000 {
			t.Fatalf("%s: call = %+v", tc.query, call)
		}
		if call.selector == nil || call.selector.Name != "http_requests_total" {
			t.Fatalf("%s: selector = %v", tc.query, call.selector)
		}
	}
}

func TestParseRangeRollupCallRejectsUnsupportedShapes(t *testing.T) {
	for _, query := range []string{
		// The engine calculates a missing rate window from each step's sample interval.
		`sum(rate(http_requests_total))`,
		`sum(increase(http_requests_total[1m] @ 1700000000))`,
		`sum(increase(http_requests_total[1m]) * 2)`,
		`sum(abs(http_requests_total))`,
		`sum(sum_over_time(http_requests_total[1m]))`,
	} {
		aggregate := preparedRangeAggregate(t, query, time.Minute)
		if _, ok := parseRangeRollupCall(aggregate.Expr, time.Minute, 5*time.Minute); ok {
			t.Fatalf("%s: accepted", query)
		}
	}
	// The parser rejects a step or lookback that differs from the rewritten request.
	aggregate := preparedRangeAggregate(t, `sum(increase(http_requests_total[1m]))`, time.Minute)
	if _, ok := parseRangeRollupCall(aggregate.Expr, 30*time.Second, 5*time.Minute); ok {
		t.Fatal("accepted a call rewritten for another step")
	}
	if _, ok := parseRangeRollupCall(aggregate.Expr, time.Minute, time.Minute); ok {
		t.Fatal("accepted a call rewritten for another lookback")
	}
}

func TestRangeRollupCallExpansion(t *testing.T) {
	counter := rangeRollupCall{name: "rate", window: 300_000, step: 60_000, lookback: 300_000, matrix: 600_000}
	if got := counter.expansion(); got != 6 {
		t.Fatalf("rate[5m] at 1m expands to %d steps, want 6", got)
	}
	selector := rangeRollupCall{name: "default_rollup", step: 60_000, lookback: 300_000, matrix: 360_000}
	if got := selector.expansion(); got != 7 {
		t.Fatalf("selector at 1m expands to %d steps, want 7", got)
	}
}

func rangeTestSQL(t *testing.T, query string, step time.Duration) string {
	t.Helper()
	cfg := rangeTestConfig()
	aggregate := preparedRangeAggregate(t, query, step)
	call, ok := parseRangeRollupCall(aggregate.Expr, step, cfg.LookbackDelta)
	if !ok {
		t.Fatalf("%s: not accepted", query)
	}
	aggSQL, ok := aggregateSQL(aggregate, "rollup_value")
	if !ok {
		t.Fatalf("%s: aggregate not supported", query)
	}
	start := int64(1_700_000_000_000)
	plan := newPostHogQueryPlanWithHistory(cfg, call.selector.LabelMatchers, aggregate.Grouping, start-call.matrix, start-call.matrix-call.intervalHistory(), start+3_600_000, len(aggregate.Grouping) > 0)
	keepNaN := aggregate.Op == parser.SUM && call.windowTotal()
	return rangeRollupSQL(cfg, plan, call, start, start, 61, aggSQL, keepNaN)
}

func TestRangeRollupSQLSumsIncreaseFromRunningSums(t *testing.T) {
	sql := rangeTestSQL(t, `sum(increase(http_requests_total[1m])) by (code)`, time.Minute)
	for _, want := range []string{
		"WITH selected_series AS (",
		"`test`.`metrics4_series`",
		"time_bucket >= toStartOfHour(fromUnixTimestamp64Milli(1699999640000, 'UTC'))",
		"metric_name = 'http_requests_total'",
		"reinterpretAsUInt64(p.2) != 9218868437227405314",
		"arraySort(x -> x.1, groupArrayArray(pts_part)) AS pts",
		"toFloat64(if(v >= pv, v - pv, if((pv - v) * 8 < pv, 0, v)))",
		// The window starts one window before each step.
		"ceil((ts - 1699999940000) / 60000)",
		// The previous sample must be inside the matrix. Without it the first
		// sample of the window starts from the zero baseline.
		"arrayMap((k, F) -> toUInt8(F.1 >= 1 AND F.2 > (1700000000000 + (toInt64(k) - 1) * 60000) - 360000), range(1, 62), lo) AS has_prev",
		// The window sum starts at the first sample with a previous sample and at the second sample without one.
		"arrayReduceInRanges('sum', arrayMap((H, F, p) -> (toUInt32(F.1 + 2 - p), toUInt32(if(H.1 > F.1, H.1 - F.1 - 1 + p, 0))), hi, lo, has_prev), diffs) AS window_sums",
		"arrayMap((k, H, F, p, s) -> if(H.1 <= F.1, NULL, if(p, s, s + F.3)), range(1, 62), hi, lo, has_prev, window_sums)",
		"ARRAY JOIN r AS step_value, arrayEnumerate(r) AS idx WHERE isNotNull(step_value)",
		"sum(rollup_value) AS value",
		"INNER JOIN selected_series USING series_id GROUP BY `__group_0`, idx ORDER BY `__group_0`, idx",
		"SETTINGS short_circuit_function_evaluation = 'disable', max_threads = 4, max_block_size = 15151",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("SQL does not contain %q:\n%s", want, sql)
		}
	}
	// increase does not use the sample interval, a sum of it keeps a NaN
	// sample, and no stage has a row for each sample and step.
	for _, notWant := range []string{"sample_window", "quantileExactInclusiveOrDefault", "isNaN(x)", "ARRAY JOIN range(", "arrayCumSum"} {
		if strings.Contains(sql, notWant) {
			t.Fatalf("SQL contains %q:\n%s", notWant, sql)
		}
	}
}

func TestRangeRollupSQLRatePerSeries(t *testing.T) {
	sql := rangeTestSQL(t, `max(rate(http_requests_total{job="api"}[5m])) by (code)`, time.Minute)
	for _, want := range []string{
		// Series are selected from the matrix. Samples reach back one more
		// window, so the first sample in each window has its interval estimate.
		"time_bucket >= toStartOfHour(fromUnixTimestamp64Milli(1699999400000, 'UTC'))",
		"p.1 >= 1699999100000 AND",
		// Only a sample after a gap above the smallest max_prev gets an estimate.
		"multiIf(arrayMin(arrayPopFront(arrayDifference(tss))) <= 2000, 6000, arrayMin(arrayPopFront(arrayDifference(tss))) <= 4000, 8000, ",
		"arrayMap(gap -> gap > min_window, arrayDifference(tss)) AS estimated",
		"arrayWithConstant(not_read, toInt64(300000))",
		// hi is on the step grid and lo on the grid of the window starts.
		"ceil((ts - 1700000000000) / 60000)",
		"ceil((ts - 1699999700000) / 60000)",
		"arrayShiftLeft(sample_window, 1)",
		"toUInt8(F.1 >= 1 AND F.2 > (1700000000000 + (toInt64(k) - 1) * 60000) - 600000 AND F.2 > (1700000000000 + (toInt64(k) - 1) * 60000) - 300000 - F.4)",
		"arrayMap((k, H, F, p, s) -> if(H.1 <= F.1, NULL, if(p, if(H.2 - F.2 <= 0, NULL, s / ((H.2 - F.2) / 1000)), if(H.1 - F.1 < 2 OR H.2 - F.3 <= 0, NULL, s / ((H.2 - F.3) / 1000)))), ",
		"arrayMap(x -> if(isNaN(x), NULL, x), ",
		"max(rollup_value) AS value",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("SQL does not contain %q:\n%s", want, sql)
		}
	}
	if strings.Contains(sql, "abs(v) < 10") {
		t.Fatalf("rate must start from the first sample, not the zero baseline heuristic:\n%s", sql)
	}
}

func TestRangeRollupSQLSelectorKeepsStaleMarkersAndAutoWindow(t *testing.T) {
	sql := rangeTestSQL(t, `avg(http_requests_total)`, 30*time.Second)
	for _, want := range []string{
		// Each sample estimates its interval from the samples in the matrix before it.
		"(p1 > p0 - 630000) + (p2 > p0 - 630000)",
		"(p20 > p0 - 630000)",
		// The matrix (step and two lookbacks) plus the span of a sample (step and one lookback).
		"p.1 >= 1699999040000 AND",
		"arrayShiftRight(read_tss, 20)",
		// A sample gets an estimate when a step is at least one step after it and before the next sample.
		"arrayMap((ts, next_ts) -> 1700000000000 + toInt64(ceil((ts + 30000 - 1700000000000) / 30000)) * 30000 < next_ts, tss, arrayShiftLeft(tss, 1, toInt64(9223372036854775807))) AS estimated",
		"greatest(toInt64(arrayFirstIndex(e -> e, estimated)) - 21, 0)) AS not_read",
		"arrayReduceInRanges('quantileExactInclusiveOrDefault(0.6)', arrayMap((i, c) -> (toUInt32(i - least(c, i - 1) + 1), toUInt32(least(c, i - 1))), arrayEnumerate(read_tss), interval_counts), arrayDifference(read_tss))",
		"arrayMap((e, gap) -> if(e, toInt64(least(greatest(30000, least(if(gap <= 0, toInt64(30000), ",
		"toInt64(30000)), read_estimated, sample_gaps)",
		// The latest sample applies for the span, within its own window, unless it is a stale marker.
		"arrayMap((k, H) -> if(H.1 >= 1 AND (1700000000000 + (toInt64(k) - 1) * 30000) - H.2 < 330000 AND (1700000000000 + (toInt64(k) - 1) * 30000) - H.2 < H.4 AND reinterpretAsUInt64(H.3) != 9218868437227405314, H.3, NULL), range(1, 62), hi)",
		"avg(rollup_value) AS value",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("SQL does not contain %q:\n%s", want, sql)
		}
	}
	if strings.Contains(sql, "reinterpretAsUInt64(value)") {
		t.Fatalf("the selector scan must keep stale markers so they can end a series:\n%s", sql)
	}
	if strings.Contains(sql, "selected_series") {
		t.Fatalf("a bare metric name without grouping must not read the series table:\n%s", sql)
	}
}

func TestRangeGridSQLRepeatsEachSampleToTheNextSample(t *testing.T) {
	got := rangeGridSQL(1000, 60, 5, []rangeGridField{{"arrayEnumerate(tss)", "toUInt32(0)"}, {"vs", "toFloat64(0)"}})
	first := "arrayMap(ts -> toUInt32(least(greatest(toInt64(ceil((ts - 1000) / 60)) + 1, 1), 6)), tss)"
	want := "arrayConcat(arrayWithConstant(if(empty(tss), 5, " + first + "[1] - 1), (toUInt32(0), toFloat64(0))), " +
		"arrayFlatten(arrayMap((from_pos, to_pos, f0, f1) -> arrayWithConstant(to_pos - from_pos, (f0, f1)), " +
		first + ", arrayShiftLeft(" + first + ", 1, toUInt32(6)), arrayEnumerate(tss), vs)))"
	if got != want {
		t.Fatalf("grid SQL:\n got %s\nwant %s", got, want)
	}
	// A single field is repeated, so that the element is a tuple.
	if got := rangeGridSQL(1000, 60, 5, []rangeGridField{{"arrayEnumerate(tss)", "toUInt32(0)"}}); !strings.Contains(got, "(from_pos, to_pos, f0, f1) -> arrayWithConstant(to_pos - from_pos, (f0, f1))") || !strings.Contains(got, "arrayEnumerate(tss), arrayEnumerate(tss))))") {
		t.Fatalf("single-field grid SQL: %s", got)
	}
}

func TestRangeRollupSQLPerFunctionValue(t *testing.T) {
	step := "(1700000000000 + (toInt64(k) - 1) * 60000)"
	usesPrev := "(H.1 - F.1 >= 2 OR (F.1 >= 1 AND F.2 > " + step + " - 600000 AND F.2 > " + step + " - 300000 - F.3))"
	for query, want := range map[string]string{
		`sum(irate(http_requests_total[5m]))`:  "if(" + usesPrev + " AND H.1 >= 2 AND H.2 - H.4 > 0, H.3 / ((H.2 - H.4) / 1000), NULL)",
		`sum(idelta(http_requests_total[5m]))`: "if(" + usesPrev + ", H.3, H.5)",
		`sum(delta(http_requests_total[5m]))`:  "toUInt8(F.1 >= 1 AND F.2 > " + step + " - 600000)",
	} {
		if sql := rangeTestSQL(t, query, time.Minute); !strings.Contains(sql, want) {
			t.Fatalf("%s: SQL does not contain %q:\n%s", query, want, sql)
		}
	}
	// delta removes no counter reset, and no rollup keeps a running sum over the series.
	if sql := rangeTestSQL(t, `sum(delta(http_requests_total[5m]))`, time.Minute); !strings.Contains(sql, "toFloat64(v - pv)") || strings.Contains(sql, "arrayCumSum") {
		t.Fatalf("delta must add the plain differences of each window:\n%s", sql)
	}
}

func TestRangeRollupBlockRows(t *testing.T) {
	for _, tc := range []struct{ points, rangeMillis, want int64 }{
		{1, 0, 65409},
		{61, 3_960_000, 15151},
		{1440, 86_400_000, 694},
		{11000, 0, 363},
		{100000, 0, 64},
	} {
		if got := rangeRollupBlockRows(tc.points, tc.rangeMillis); got != tc.want {
			t.Fatalf("%d points over %d ms = %d rows, want %d", tc.points, tc.rangeMillis, got, tc.want)
		}
	}
}

// The margin of an interval just above a threshold is below the margin of the
// threshold, so the floor must not exceed it.
func TestMetricsQLSampleIntervalMarginFloorSQLThresholds(t *testing.T) {
	sql := metricsQLSampleIntervalMarginFloorSQL("i")
	for _, want := range []string{"least(multiIf(i <= 2000, i * 5,", "multiIf(i <= 2000, 6000, i <= 4000, 8000, i <= 8000, 12000, i <= 16000, 20000, i <= 32000, 36000, "} {
		if !strings.Contains(sql, want) {
			t.Fatalf("margin floor SQL %q lacks %q", sql, want)
		}
	}
}

func TestMetricsQLSampleIntervalMarginSQLThresholds(t *testing.T) {
	sql := metricsQLSampleIntervalMarginSQL("i")
	for _, want := range []string{"i <= 2000, i * 5", "i <= 4000, i * 3", "i <= 8000, i * 2", "i <= 16000, i + intDiv(i, 2)", "i <= 32000, i + intDiv(i, 4)", "i + intDiv(i, 8))"} {
		if !strings.Contains(sql, want) {
			t.Fatalf("margin SQL %q lacks %q", sql, want)
		}
	}
}

func TestDecodeDeltaSamples(t *testing.T) {
	samples, err := decodeDeltaSamples(1000, []int64{0, 1000, 1000}, []float64{1.5, math.NaN(), 3}, []samplePoint{{t: 500, v: 0}})
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 4 || samples[0].t != 500 || samples[1].t != 1000 || samples[1].v != 1.5 || !math.IsNaN(samples[2].v) || samples[3].t != 3000 || samples[3].v != 3 {
		t.Fatalf("samples = %+v", samples)
	}
	if _, err := decodeDeltaSamples(1000, []int64{0, 1000}, []float64{1}, nil); err == nil {
		t.Fatal("mismatched arrays decoded")
	}
	if samples, err := decodeDeltaSamples(0, nil, nil, nil); err != nil || len(samples) != 0 {
		t.Fatalf("empty arrays: %v, %v", samples, err)
	}
}

func TestFloatSeriesIteratorSortsAndSeeks(t *testing.T) {
	meta := &seriesMeta{samples: []samplePoint{{t: 3000, v: 3}, {t: 1000, v: 1}, {t: 2000, v: 2}}}
	it := meta.Iterator(nil)
	if _, ok := it.(*floatSampleIterator); !ok {
		t.Fatalf("iterator = %T, want floatSampleIterator", it)
	}
	if meta.samples[0].t != 1000 || meta.samples[2].t != 3000 {
		t.Fatalf("samples not sorted in place: %+v", meta.samples)
	}
	if typ := it.Seek(1500); typ != chunkenc.ValFloat {
		t.Fatalf("Seek(1500) = %v", typ)
	}
	if ts, v := it.At(); ts != 2000 || v != 2 {
		t.Fatalf("At() = %d, %v", ts, v)
	}
	if typ := it.Seek(1500); typ != chunkenc.ValFloat || it.AtT() != 2000 {
		t.Fatalf("Seek backwards moved the iterator: %v %d", typ, it.AtT())
	}
	if typ := it.Next(); typ != chunkenc.ValFloat || it.AtT() != 3000 {
		t.Fatalf("Next() = %v at %d", typ, it.AtT())
	}
	if typ := it.Next(); typ != chunkenc.ValNone {
		t.Fatalf("Next() past the end = %v", typ)
	}
	if typ := it.Seek(5000); typ != chunkenc.ValNone {
		t.Fatalf("Seek past the end = %v", typ)
	}
	if _, h := it.AtHistogram(nil); h != nil {
		t.Fatal("float iterator returned a histogram")
	}
}

func TestParseRangeRollupCallAcceptsSelectorOffset(t *testing.T) {
	aggregate := preparedRangeAggregate(t, `sum(increase(http_requests_total[1m] offset 5m)) by (code)`, time.Minute)
	call, ok := parseRangeRollupCall(aggregate.Expr, time.Minute, 5*time.Minute)
	if !ok {
		t.Fatal("selector offset not accepted")
	}
	if call.offset != 300_000 || call.window != 60_000 || call.matrix != 360_000 {
		t.Fatalf("call = %+v", call)
	}
	aggregate = preparedRangeAggregate(t, `sum(rate(http_requests_total[1m] offset -1h))`, time.Minute)
	call, ok = parseRangeRollupCall(aggregate.Expr, time.Minute, 5*time.Minute)
	if !ok || call.offset != -3_600_000 {
		t.Fatalf("negative offset: ok=%v call=%+v", ok, call)
	}
}

func TestParseRangeOffsetSubquery(t *testing.T) {
	start := time.UnixMilli(1_700_000_000_000)
	parse := func(query string, step time.Duration) parser.Expr {
		t.Helper()
		prepared, err := prepareMetricsQLQuery(query, step, 5*time.Minute, start, start.Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		expr, err := parser.NewParser(parser.Options{}).ParseExpr(prepared.query)
		if err != nil {
			t.Fatalf("parse %q: %v", prepared.query, err)
		}
		return expr
	}
	subquery, ok := parseRangeOffsetSubquery(parse(`sum(increase(http_requests_total[15m])) offset 24h`, time.Minute), time.Minute, 5*time.Minute)
	if !ok || subquery.offset != 86_400_000 || subquery.matrix != 360_000 || subquery.aggregate == nil || subquery.aggregate.Op != parser.SUM {
		t.Fatalf("aggregate offset: ok=%v subquery=%+v", ok, subquery)
	}
	if _, ok := parseRangeRollupCall(subquery.aggregate.Expr, time.Minute, 5*time.Minute); !ok {
		t.Fatal("inner call not accepted")
	}
	for _, query := range []string{
		`sum(increase(http_requests_total[15m]))`,
		`sum(increase(http_requests_total[15m] offset 5m))`,
		`max_over_time((sum(increase(http_requests_total[30s])) offset 24h)[30s:15s])`,
		`sum(increase(http_requests_total[15m])) @ 1700000000 offset 24h`,
	} {
		if _, ok := parseRangeOffsetSubquery(parse(query, time.Minute), time.Minute, 5*time.Minute); ok {
			t.Fatalf("%s: accepted as offset subquery", query)
		}
	}
	if _, ok := parseRangeOffsetSubquery(parse(`sum(increase(http_requests_total[15m])) offset 24h`, time.Minute), 30*time.Second, 5*time.Minute); ok {
		t.Fatal("accepted a subquery rewritten for another step")
	}
}

func TestRangeRollupSQLReportsOutputStart(t *testing.T) {
	cfg := rangeTestConfig()
	aggregate := preparedRangeAggregate(t, `sum(rate(http_requests_total[1m] offset 1h)) by (code)`, time.Minute)
	call, ok := parseRangeRollupCall(aggregate.Expr, time.Minute, cfg.LookbackDelta)
	if !ok {
		t.Fatal("not accepted")
	}
	aggSQL, _ := aggregateSQL(aggregate, "rollup_value")
	output := int64(1_700_000_000_000)
	eval := output - call.offset
	plan := newPostHogQueryPlan(cfg, call.selector.LabelMatchers, aggregate.Grouping, eval-call.matrix, eval+3_600_000, true)
	sql := rangeRollupSQL(cfg, plan, call, eval, output, 61, aggSQL, false)
	for _, want := range []string{
		"toInt64(1700000000000) + (toInt64(idx) - 1) * 60000 AS ts",
		"ceil((ts - 1699996400000) / 60000)",
		chTimeMillis(eval - call.matrix),
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("SQL %q does not contain %q", sql, want)
		}
	}
}

func TestRangeOffsetSubqueryRollupReadsLatestGridPoint(t *testing.T) {
	step := int64(60_000)
	gridStart := int64(1_700_000_000_000)
	var grid []samplePoint
	for i := int64(0); i < 10; i++ {
		if i == 5 || i == 6 {
			continue
		}
		grid = append(grid, samplePoint{t: gridStart + i*step, v: float64(i)})
	}
	groups := []rangeAggregateGroup{{metric: map[string]string{"code": "200"}, points: grid}}
	offset := int64(3_600_000)
	start := gridStart + offset + 2*step
	end := start + 7*step
	out := rangeOffsetSubqueryRollup(groups, rangeOffsetSubquery{offset: offset, matrix: 360_000}, start, end, step, 300_000)
	if len(out) != 1 {
		t.Fatalf("groups = %d", len(out))
	}
	want := map[int64]float64{0: 2, 1: 3, 2: 4, 3: 4, 5: 7, 6: 8, 7: 9}
	if len(out[0].points) != len(want) {
		t.Fatalf("points = %v", out[0].points)
	}
	for _, point := range out[0].points {
		index := (point.t - start) / step
		if value, ok := want[index]; !ok || value != point.v {
			t.Fatalf("step %d: got %v, want %v", index, point.v, value)
		}
	}
}
