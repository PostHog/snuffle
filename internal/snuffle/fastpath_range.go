package snuffle

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

// Range pushdown evaluates `agg by (...) (F(selector[w]))` for PostHog in one ClickHouse query.
// At each step, ClickHouse calculates rollups and aggregates across series.
// It returns one row per group and step instead of each raw sample.
// The Prometheus engine evaluates all other query shapes.

// maxRangePushdownPoints is the Prometheus engine limit for points in one series.
// The engine returns its own error for larger ranges.
const maxRangePushdownPoints = 11000

// rangePushdownSentinel represents a missing previous sample.
// Its value is before all valid timestamps.
// The value makes recency checks false and prevents overflow.
const rangePushdownSentinel = "toInt64(-4000000000000000000)"

// rangeRollupCall contains one MetricsQL counter rollup or default rollup.
// prepareMetricsQLQuery rewrites the rollup before this type stores it.
// The type stores the function name, the selector in the matrix, and durations in milliseconds.
// The function name does not include the internal prefix.
type rangeRollupCall struct {
	name     string
	selector *parser.VectorSelector
	window   int64 // Zero selects the MetricsQL automatic window.
	step     int64
	lookback int64
	matrix   int64 // History before each step: window plus lookback, or step plus two lookbacks for a bare selector.
	offset   int64 // Selector offset: samples are read this long before each step.
}

// rangeOffsetSubquery is the form prepareMetricsQLQuery gives an offset on an
// aggregate: `default_rollup((agg ...)[step+lookback:step] offset d)`. The
// engine evaluates the aggregate on the step grid aligned to the epoch, then
// reads the latest aggregate point before each shifted step.
type rangeOffsetSubquery struct {
	aggregate *parser.AggregateExpr
	offset    int64
	matrix    int64
}

// counter reports whether this rollup removes counter resets.
func (c rangeRollupCall) counter() bool {
	return c.name == "increase" || c.name == "rate" || c.name == "irate"
}

// windowTotal reports whether this rollup sums the complete window.
// increase and delta start from zero if no valid previous sample exists.
// These functions accept any previous sample in the matrix.
func (c rangeRollupCall) windowTotal() bool {
	return c.name == "increase" || c.name == "delta"
}

var rangePushdownFunctions = map[string]bool{
	"increase":       true,
	"delta":          true,
	"rate":           true,
	"irate":          true,
	"idelta":         true,
	"default_rollup": true,
}

func (s *Server) tryFastRangeQuery(ctx context.Context, prepared metricsQLQuery, start, end time.Time, step time.Duration) (queryData, bool, error) {
	groups, ok, err := s.tryFastRangeGroups(ctx, prepared, start, end, step)
	if !ok || err != nil {
		return queryData{}, ok, err
	}
	return queryData{ResultType: string(parser.ValueTypeMatrix), Result: rangeAggregateSampleResults(groups)}, true, nil
}

func (s *Server) tryFastRangeGroups(ctx context.Context, prepared metricsQLQuery, start, end time.Time, step time.Duration) ([]rangeAggregateGroup, bool, error) {
	if !s.cfg.RangePushdown {
		return nil, false, nil
	}
	if !s.cfg.postHogSchemaLayout() {
		return s.tryNativeRangeGroups(ctx, prepared, start, end, step)
	}
	if prepared.runningSum {
		return nil, false, nil
	}
	expr, err := s.parser.ParseExpr(prepared.query)
	if err != nil {
		return nil, false, nil
	}
	subquery, isSubquery := parseRangeOffsetSubquery(expr, step, s.cfg.LookbackDelta)
	aggregate, ok := unparenExpr(expr).(*parser.AggregateExpr)
	if isSubquery {
		aggregate, ok = subquery.aggregate, true
	}
	if !ok || aggregate.Without || !postHogGroupingSupported(aggregate.Grouping) {
		return nil, false, nil
	}
	aggSQL, ok := aggregateSQL(aggregate, "rollup_value")
	if !ok {
		return nil, false, nil
	}
	call, ok := parseRangeRollupCall(aggregate.Expr, step, s.cfg.LookbackDelta)
	if !ok || !postHogMatchersPushdownSafe(call.selector.LabelMatchers) {
		return nil, false, nil
	}
	// Every rollup but a bare selector drops the metric name, so grouping by
	// __name__ makes one group; the pushdown would group by the stored name.
	if call.name != "default_rollup" && slices.Contains(aggregate.Grouping, labels.MetricName) {
		return nil, false, nil
	}
	// The grid holds the step times the aggregate is evaluated at. An offset
	// subquery evaluates it on the epoch-aligned grid that covers every
	// shifted step and its matrix, as the engine does for subqueries.
	gridStart, gridEnd := start.UnixMilli(), end.UnixMilli()
	if isSubquery {
		gridEnd -= subquery.offset
		first := start.UnixMilli() - subquery.offset - subquery.matrix
		gridStart = call.step * (first / call.step)
		if gridStart <= first {
			gridStart += call.step
		}
	}
	points := (gridEnd-gridStart)/call.step + 1
	if points <= 0 || points > maxRangePushdownPoints || call.expansion() > int64(s.cfg.RangePushdownMaxExpansion) {
		return nil, false, nil
	}
	evalStart := gridStart - call.offset
	// Series are selected, and histograms looked for, from the first matrix
	// as before; only the samples reach back intervalHistory further.
	mint := evalStart - call.matrix
	sampleMint := mint - call.intervalHistory()
	maxt := evalStart + (points-1)*call.step
	virtual, err := s.postHogSelectsHistogram(ctx, mint, maxt, call.selector.LabelMatchers)
	if err != nil {
		return nil, false, err
	}
	if virtual {
		if aggregate.Op == parser.COUNT && len(aggregate.Grouping) == 0 && call.name == "default_rollup" && !isSubquery {
			return s.countHistogramBuckets(ctx, call, mint, maxt, evalStart, points)
		}
		return nil, false, nil
	}
	if call.name != "default_rollup" {
		delta, err := s.postHogSelectsDelta(ctx, mint, maxt, call.selector.LabelMatchers)
		if err != nil {
			return nil, false, err
		}
		if delta {
			return nil, false, nil
		}
	}
	plan := newPostHogQueryPlanWithHistory(s.cfg, call.selector.LabelMatchers, aggregate.Grouping, mint, sampleMint, maxt, len(aggregate.Grouping) > 0)
	// A sum of increase or delta adds each contribution, a NaN sample included.
	keepNaN := aggregate.Op == parser.SUM && call.windowTotal()
	sql := rangeRollupSQL(s.cfg, plan, call, evalStart, gridStart, points, aggSQL, keepNaN)
	groups, err := s.queryRangeAggregateGroups(ctx, sql, aggregate.Grouping)
	if err != nil {
		return nil, true, err
	}
	if isSubquery {
		groups = rangeOffsetSubqueryRollup(groups, subquery, start.UnixMilli(), end.UnixMilli(), call.step, s.cfg.LookbackDelta.Milliseconds())
	}
	return groups, true, nil
}

// parseRangeOffsetSubquery accepts the rewritten form of `agg(...) offset d`:
// the internal default_rollup over a subquery whose step is the request step
// and whose range is the step plus the lookback.
func parseRangeOffsetSubquery(expr parser.Expr, step, lookback time.Duration) (rangeOffsetSubquery, bool) {
	call, ok := unparenExpr(expr).(*parser.Call)
	if !ok || call.Func == nil || call.Func.Name != metricsQLDefaultRollupName || len(call.Args) != 5 {
		return rangeOffsetSubquery{}, false
	}
	want := [4]int64{0, step.Milliseconds(), lookback.Milliseconds(), 0}
	for index, arg := range call.Args[1:] {
		number, ok := arg.(*parser.NumberLiteral)
		if !ok || number.Val != float64(want[index]) {
			return rangeOffsetSubquery{}, false
		}
	}
	subquery, ok := call.Args[0].(*parser.SubqueryExpr)
	if !ok || subquery.OriginalOffset == 0 || subquery.Offset != 0 || subquery.Timestamp != nil || subquery.StartOrEnd != 0 {
		return rangeOffsetSubquery{}, false
	}
	if subquery.Step != step || subquery.Range != step+lookback {
		return rangeOffsetSubquery{}, false
	}
	aggregate, ok := unparenExpr(subquery.Expr).(*parser.AggregateExpr)
	if !ok {
		return rangeOffsetSubquery{}, false
	}
	return rangeOffsetSubquery{aggregate: aggregate, offset: subquery.OriginalOffset.Milliseconds(), matrix: subquery.Range.Milliseconds()}, true
}

// rangeOffsetSubqueryRollup applies the outer default_rollup of an offset
// subquery: at each request step it reads the latest aggregate point on the
// grid within the MetricsQL window before the shifted step, as metricsQLRollup
// does with window 0.
func rangeOffsetSubqueryRollup(groups []rangeAggregateGroup, subquery rangeOffsetSubquery, startMillis, endMillis, step, lookback int64) []rangeAggregateGroup {
	out := make([]rangeAggregateGroup, 0, len(groups))
	var window []promql.FPoint
	for _, group := range groups {
		result := rangeAggregateGroup{metric: group.metric, points: make([]samplePoint, 0, (endMillis-startMillis)/step+1)}
		first, last := 0, 0
		for ts := startMillis; ts <= endMillis; ts += step {
			end := ts - subquery.offset
			for first < len(group.points) && group.points[first].t <= end-subquery.matrix {
				first++
			}
			if last < first {
				last = first
			}
			for last < len(group.points) && group.points[last].t <= end {
				last++
			}
			window = window[:0]
			for _, point := range group.points[first:last] {
				window = append(window, promql.FPoint{T: point.t, F: point.v})
			}
			if len(window) == 0 {
				continue
			}
			maxPrev := min(metricsQLSampleInterval(window, step), lookback)
			width := min(max(step, maxPrev), lookback)
			latest := window[len(window)-1]
			if latest.T <= end-width || math.IsNaN(latest.F) {
				continue
			}
			result.points = append(result.points, samplePoint{t: ts, v: latest.F})
		}
		if len(result.points) > 0 {
			out = append(out, result)
		}
	}
	return out
}

// bareSelector reports whether this is the default_rollup of a bare selector.
// Its matrix holds a second lookback of history for the sample interval only.
func (c rangeRollupCall) bareSelector() bool {
	return c.name == "default_rollup" && c.window == 0
}

// span returns how long after its timestamp a sample can apply to a step.
func (c rangeRollupCall) span() int64 {
	switch {
	case c.bareSelector():
		return c.step + c.lookback
	case c.name == "default_rollup":
		return c.matrix
	}
	return c.window
}

// intervalHistory returns how much further back than the matrix the samples
// must reach so that every sample a step reads has its sample interval
// estimate: a sample applies to steps up to span after it, and its estimate
// reads the samples in the matrix before it. It is zero when the rollup does
// not use the estimate.
func (c rangeRollupCall) intervalHistory() int64 {
	if c.bareSelector() || c.name == "rate" || c.name == "irate" || c.name == "idelta" {
		return c.span()
	}
	return 0
}

// expansion returns the maximum number of steps that can use one sample.
func (c rangeRollupCall) expansion() int64 {
	return (c.span()+c.step-1)/c.step + 1
}

// parseRangeRollupCall parses this rewritten form:
// `__snuffle_F(selector[matrix], window, step, lookback, 0)`.
// It requires the request step and lookback.
// It rejects selectors that have an @ modifier.
// A selector offset shifts the samples read for every step.
// Only default_rollup accepts a missing window.
func parseRangeRollupCall(expr parser.Expr, step, lookback time.Duration) (rangeRollupCall, bool) {
	call, ok := unparenExpr(expr).(*parser.Call)
	if !ok || call.Func == nil || len(call.Args) != 5 {
		return rangeRollupCall{}, false
	}
	// The engine registers the internal default_rollup as last_over_time.
	name := strings.TrimPrefix(call.Func.Name, metricsQLInternalPrefix)
	if call.Func.Name == metricsQLDefaultRollupName {
		name = "default_rollup"
	}
	if !rangePushdownFunctions[name] {
		return rangeRollupCall{}, false
	}
	var numbers [4]int64
	for index, arg := range call.Args[1:] {
		number, ok := arg.(*parser.NumberLiteral)
		if !ok || math.IsNaN(number.Val) || number.Val < 0 || number.Val >= float64(math.MaxInt64) || number.Val != math.Trunc(number.Val) {
			return rangeRollupCall{}, false
		}
		numbers[index] = int64(number.Val)
	}
	out := rangeRollupCall{name: name, window: numbers[0], step: numbers[1], lookback: numbers[2]}
	if numbers[3] != 0 || out.step != step.Milliseconds() || out.lookback != lookback.Milliseconds() || out.step <= 0 || out.lookback <= 0 {
		return rangeRollupCall{}, false
	}
	// The engine handles counters that have no explicit window.
	// It calculates each window from the sample interval at that step.
	if out.window == 0 && name != "default_rollup" {
		return rangeRollupCall{}, false
	}
	matrix, ok := call.Args[0].(*parser.MatrixSelector)
	if !ok {
		return rangeRollupCall{}, false
	}
	out.matrix = matrix.Range.Milliseconds()
	want := out.window + out.lookback
	if out.bareSelector() {
		want = defaultRollupHistory(step, lookback).Milliseconds()
	}
	if out.matrix != want {
		return rangeRollupCall{}, false
	}
	selector, ok := matrix.VectorSelector.(*parser.VectorSelector)
	if !ok || selector.Offset != 0 || selector.Timestamp != nil || selector.StartOrEnd != 0 || selector.Anchored || selector.Smoothed {
		return rangeRollupCall{}, false
	}
	out.selector = selector
	out.offset = selector.OriginalOffset.Milliseconds()
	return out, true
}

// rangeRollupSQL builds the ClickHouse pushdown query.
// Steps are evaluated from evalStartMillis and reported from outputStartMillis.
// The two differ by the selector offset.
//
// The query keeps one row for each series from the first stage to the last
// aggregation. A value for each step is an array element, not a row. Rows for
// each sample and step would cost a hash aggregation over window/step times
// the samples.
// Read the query from the inner stage to the outer stage. Each stage is a
// subquery of its own, so a later stage reads the arrays of an earlier stage
// as columns. ClickHouse expands an alias of the same SELECT at each
// reference, and the analysis of the nested copies costs more than the query.
//
//  1. samples reads samples from [start - matrix - intervalHistory, end].
//     It removes stale markers for counters but keeps them for default_rollup.
//  2. sorted and arrays sort each series into a timestamp and a value array.
//  3. The interval stages estimate the interval of each sample as
//     metricsQLSampleInterval does for the samples in the matrix that ends at
//     the sample. The engine estimates it for the matrix that ends at the
//     step instead, so irregular series can produce different results. Either
//     way the estimate does not depend on where the request range starts or
//     ends.
//  4. derived calculates the values a rollup reads from a sample: the
//     difference to the previous sample, without counter resets for a counter,
//     and the zero baseline of increase and delta.
//  5. grids holds, for each step, the latest sample at or before the step
//     (hi) and the latest sample at or before the window start (lo). The
//     sample after lo is the first sample in the window, and lo itself is the
//     previous sample that MetricsQL may use.
//  6. rollups calculates one value for each series and step from hi and lo.
//     NULL represents no point, as it does in metricsQLValue.
//  7. values makes a row for each series and step that has a value, and the
//     final stage aggregates the rows of each group and step.
//
// keepNaN keeps a NaN rollup value. A sum of increase or delta adds a NaN
// sample into the sum. Every other aggregate ignores the series at that step.
func rangeRollupSQL(cfg Config, plan *postHogQueryPlan, call rangeRollupCall, evalStartMillis, outputStartMillis, points int64, aggSQL string, keepNaN bool) string {
	start := strconv.FormatInt(evalStartMillis, 10)
	step := strconv.FormatInt(call.step, 10)
	lookback := strconv.FormatInt(call.lookback, 10)
	matrix := strconv.FormatInt(call.matrix, 10)
	defaultRollup := call.name == "default_rollup"
	stage := func(selects, from string) string {
		return "SELECT " + selects + " FROM (" + from + ")"
	}

	samples := fmt.Sprintf(
		"SELECT series_fingerprint AS series_id, %s AS pts_part FROM %s WHERE %s",
		postHogPointsSQL(plan.mint, plan.maxt, !defaultRollup),
		postHogSamplesTable(cfg),
		strings.Join(plan.sampleRowWhere(), " AND "),
	)
	sorted := "SELECT series_id, arraySort(x -> x.1, groupArrayArray(pts_part)) AS pts FROM (" + samples + ") GROUP BY series_id HAVING notEmpty(pts)"
	arrays := stage("series_id, arrayMap(p -> p.1, pts) AS tss, arrayMap(p -> p.2, pts) AS vs", sorted)

	// Each sample of a rollup that uses the sample interval gets its own
	// estimate in sample_window: a bare selector its window, and rate, irate
	// and idelta the max_prev that a previous sample must be within. Only the
	// samples that can use the estimate get one, and the others get a value
	// that gives the same result.
	if call.intervalHistory() > 0 {
		var unused int64
		if !defaultRollup {
			// The previous sample is within max_prev of the window start when
			// its gap to the first sample of the window is at most max_prev.
			// An estimate is at least the smallest gap of the series, so
			// max_prev is at least min_window. A sample after a gap of at most
			// min_window uses its previous sample whatever its estimate is,
			// and the lookback gives the same result.
			unused = call.lookback
			arrays = stage(fmt.Sprintf("series_id, tss, vs, least(%s, %s) AS min_window", metricsQLSampleIntervalMarginFloorSQL("arrayMin(arrayPopFront(arrayDifference(tss)))"), lookback), arrays)
			arrays = stage("series_id, tss, vs, arrayMap(gap -> gap > min_window, arrayDifference(tss)) AS estimated", arrays)
		} else {
			// A bare selector uses its window only at a step at least one step
			// after its sample and before the next sample. The last sample has
			// no next sample. Any other sample applies for less than a step,
			// and every window is at least a step.
			unused = min(call.step, call.lookback)
			arrays = stage(fmt.Sprintf(
				"series_id, tss, vs, arrayMap((ts, next_ts) -> %[1]s + toInt64(ceil((ts + %[2]s - %[1]s) / %[2]s)) * %[2]s < next_ts, tss, arrayShiftLeft(tss, 1, toInt64(9223372036854775807))) AS estimated",
				start, step,
			), arrays)
		}
		// An estimate reads at most 20 intervals, so the samples more than
		// 20 before the first estimated sample are not read.
		arrays = stage("series_id, tss, vs, estimated, if(arrayFirstIndex(e -> e, estimated) = 0, toInt64(length(tss)), greatest(toInt64(arrayFirstIndex(e -> e, estimated)) - 21, 0)) AS not_read", arrays)
		arrays = stage("series_id, tss, vs, not_read, arraySlice(estimated, not_read + 1) AS read_estimated, arraySlice(tss, not_read + 1) AS read_tss", arrays)
		arrays = stage("series_id, tss, vs, not_read, read_estimated, read_tss, arrayMap((e, c) -> if(e, c, toUInt32(0)), read_estimated, "+sampleIntervalCountsSQL("read_tss", call.matrix)+") AS interval_counts", arrays)
		arrays = stage("series_id, tss, vs, not_read, read_estimated, "+sampleIntervalsSQL("read_tss", "interval_counts")+" AS sample_gaps", arrays)
		window := fmt.Sprintf("least(if(gap <= 0, toInt64(%s), %s), %s)", step, metricsQLSampleIntervalMarginSQL("gap"), lookback)
		if defaultRollup {
			window = fmt.Sprintf("toInt64(least(greatest(%s, %s), %s))", step, window, lookback)
		}
		arrays = stage(fmt.Sprintf(
			"series_id, tss, vs, arrayConcat(arrayWithConstant(not_read, toInt64(%[2]d)), arrayMap((e, gap) -> if(e, %[1]s, toInt64(%[2]d)), read_estimated, sample_gaps)) AS sample_window",
			window, unused,
		), arrays)
	}

	// hi and lo list the values of a sample that the rollup reads at a step.
	// The first field is the position of the sample in the series, or zero
	// when no sample is at or before the grid time.
	// ClickHouse can evaluate a stage for a series that the sorted stage
	// removes, so each expression must accept an empty series. The shifts keep
	// the length of an array, which arrayPushBack(arrayPopFront()) does not.
	next := func(array string) string {
		return "arrayShiftLeft(" + array + ", 1)"
	}
	position := rangeGridField{"arrayEnumerate(tss)", "toUInt32(0)"}
	timestamp := rangeGridField{"tss", "toInt64(0)"}
	// The previous sample must be inside the matrix. rate, irate and idelta
	// also require it to be within the estimated interval of the window start.
	// VictoriaMetrics uses the same rules.
	tStep := "(" + start + " + (toInt64(k) - 1) * " + step + ")"
	hasPrev := "F.1 >= 1 AND F.2 > " + tStep + " - " + matrix
	window := strconv.FormatInt(call.window, 10)
	// value is the rollup at a step that has a sample in its window. p tells
	// whether the first sample of the window has a valid previous sample, and
	// s is the sum of the differences in the window: from the first sample
	// with p, and from the second sample without it.
	var derived, value string
	var hi, lo []rangeGridField
	windowSums := false
	diff := "v - pv"
	if call.counter() {
		// MetricsQL treats a drop below one eighth of the previous value as a partial reset.
		diff = "if(v >= pv, v - pv, if((pv - v) * 8 < pv, 0, v))"
	}
	diffs := "arrayMap((v, pv) -> toFloat64(" + diff + "), vs, arrayShiftRight(vs, 1)) AS diffs"
	switch call.name {
	case "increase", "delta":
		// Without a valid previous sample, increase and delta start at zero when the value appears to start a new counter:
		// it is below ten times the step to the next sample, even one after the window, as in VictoriaMetrics.
		derived = "series_id, tss, " + diffs + ", arrayMap((v, nv) -> if(abs(v) < 10 * (abs(nv - v) + 1), v, 0), vs, arrayShiftLeft(vs, 1, vs[-1])) AS firsts"
		windowSums = true
		hi = []rangeGridField{position}
		lo = []rangeGridField{position, timestamp, {next("firsts"), "firsts[1]"}}
		value = "if(p, s, s + F.3)"
	case "rate":
		derived = "series_id, tss, sample_window, " + diffs
		windowSums = true
		hi = []rangeGridField{position, timestamp}
		lo = []rangeGridField{position, timestamp, {next("tss"), "tss[1]"}, {next("sample_window"), "sample_window[1]"}}
		hasPrev += " AND F.2 > " + tStep + " - " + window + " - F.4"
		// rate starts at the first sample of the window without a valid previous sample.
		value = "if(p, if(H.2 - F.2 <= 0, NULL, s / ((H.2 - F.2) / 1000)), if(H.1 - F.1 < 2 OR H.2 - F.3 <= 0, NULL, s / ((H.2 - F.3) / 1000)))"
	case "irate", "idelta":
		derived = "series_id, tss, vs, sample_window, " + diffs
		hi = []rangeGridField{position, timestamp, {"diffs", "toFloat64(0)"}, {"arrayShiftRight(tss, 1)", "toInt64(0)"}, {"vs", "toFloat64(0)"}}
		lo = []rangeGridField{position, timestamp, {next("sample_window"), "sample_window[1]"}}
		usesPrev := "(H.1 - F.1 >= 2 OR (" + hasPrev + " AND F.2 > " + tStep + " - " + window + " - F.3))"
		if call.name == "irate" {
			value = "if(" + usesPrev + " AND H.1 >= 2 AND H.2 - H.4 > 0, H.3 / ((H.2 - H.4) / 1000), NULL)"
		} else {
			value = "if(" + usesPrev + ", H.3, H.5)"
		}
	default:
		// This branch returns the last sample unless it is stale or too old.
		sampleWindow := rangeGridField{"sample_window", "toInt64(0)"}
		derived = "series_id, tss, vs, sample_window"
		if !call.bareSelector() {
			sampleWindow = rangeGridField{"arrayWithConstant(length(tss), toInt64(" + window + "))", "toInt64(0)"}
			derived = "series_id, tss, vs"
		}
		hi = []rangeGridField{position, timestamp, {"vs", "toFloat64(0)"}, sampleWindow}
		value = fmt.Sprintf("if(H.1 >= 1 AND %[1]s - H.2 < %[2]d AND %[1]s - H.2 < H.4 AND %[3]s, H.3, NULL)", tStep, call.span(), nonStaleSampleSQL("H.3"))
	}

	steps := "range(1, " + strconv.FormatInt(points+1, 10) + ")"
	derivedStage := stage(derived, arrays)
	hiGrid := rangeGridSQL(evalStartMillis, call.step, points, hi) + " AS hi"
	// A sample is in the window of a step when it is after the window start.
	loGrid := rangeGridSQL(evalStartMillis-call.window, call.step, points, lo) + " AS lo"
	var grids, rollup string
	switch {
	case windowSums:
		// The differences of a window are added for each step. A running sum
		// over the series would lose a small difference after a large one and
		// would keep a NaN for every later step.
		grids = stage("series_id, diffs, "+hiGrid+", "+loGrid, derivedStage)
		grids = stage("series_id, diffs, hi, lo, arrayMap((k, F) -> toUInt8("+hasPrev+"), "+steps+", lo) AS has_prev", grids)
		grids = stage("series_id, hi, lo, has_prev, arrayReduceInRanges('sum', arrayMap((H, F, p) -> (toUInt32(F.1 + 2 - p), toUInt32(if(H.1 > F.1, H.1 - F.1 - 1 + p, 0))), hi, lo, has_prev), diffs) AS window_sums", grids)
		rollup = "arrayMap((k, H, F, p, s) -> if(H.1 <= F.1, NULL, " + value + "), " + steps + ", hi, lo, has_prev, window_sums)"
	case len(lo) > 0:
		grids = stage("series_id, "+hiGrid+", "+loGrid, derivedStage)
		rollup = "arrayMap((k, H, F) -> if(H.1 <= F.1, NULL, " + value + "), " + steps + ", hi, lo)"
	default:
		grids = stage("series_id, "+hiGrid, derivedStage)
		rollup = "arrayMap((k, H) -> " + value + ", " + steps + ", hi)"
	}
	if !keepNaN {
		rollup = "arrayMap(x -> if(isNaN(x), NULL, x), " + rollup + ")"
	}
	rollups := stage("series_id, "+rollup+" AS r", grids)
	// A row for each series and step that has a value. The aggregation of a
	// group then holds a state for these rows only, not for every step of
	// every group.
	values := "SELECT series_id, idx, assumeNotNull(step_value) AS rollup_value FROM (" + rollups + ") ARRAY JOIN r AS step_value, arrayEnumerate(r) AS idx WHERE isNotNull(step_value)"

	groupBy := plan.groupAliases()
	selectParts := append(append([]string{}, groupBy...), "toInt64("+strconv.FormatInt(outputStartMillis, 10)+") + (toInt64(idx) - 1) * "+step+" AS ts", aggSQL+" AS value")
	groupByParts := strings.Join(append(append([]string{}, groupBy...), "idx"), ", ")
	sql := fmt.Sprintf("SELECT %s FROM %s GROUP BY %s ORDER BY %s", strings.Join(selectParts, ", "), plan.joinSeries(values), groupByParts, groupByParts)
	return withRangePushdownSettings(plan.withSelectedSeries(sql), cfg.RangeQueryThreads) + ", max_block_size = " + strconv.FormatInt(rangeRollupBlockRows(points, plan.maxt-plan.mint), 10)
}

// rangeGridField is one value of a sample in a grid: the array that holds it
// for each sample, and the value at a grid time before the first sample.
type rangeGridField struct {
	array string
	zero  string
}

// rangeGridSQL returns an array with one element for each of the points grid
// times origin, origin+step, ...: the fields of the latest sample of the
// sorted array tss at or before that time, as a tuple when there are several.
// A sample is repeated for the grid times from its own time to the time of the
// next sample, so the cost grows with the samples plus the points, not with
// their product.
func rangeGridSQL(origin, step, points int64, fields []rangeGridField) string {
	// first is the first grid position at or after each sample.
	first := fmt.Sprintf("arrayMap(ts -> toUInt32(least(greatest(toInt64(ceil((ts - %d) / %d)) + 1, 1), %d)), tss)", origin, step, points+1)
	params, arrays, zeros := make([]string, len(fields)), make([]string, len(fields)), make([]string, len(fields))
	for i, field := range fields {
		params[i] = "f" + strconv.Itoa(i)
		arrays[i] = field.array
		zeros[i] = field.zero
	}
	// ClickHouse has no tuple of one element that H.1 can read, so a single
	// field gets a second one.
	if len(fields) == 1 {
		params, arrays, zeros = append(params, "f1"), append(arrays, arrays[0]), append(zeros, zeros[0])
	}
	// A series without samples has no sample at any grid time.
	return fmt.Sprintf(
		"arrayConcat(arrayWithConstant(if(empty(tss), %[4]d, %[1]s[1] - 1), (%[2]s)), arrayFlatten(arrayMap((from_pos, to_pos, %[3]s) -> arrayWithConstant(to_pos - from_pos, (%[3]s)), %[1]s, arrayShiftLeft(%[1]s, 1, toUInt32(%[5]d)), %[6]s)))",
		first, strings.Join(zeros, ", "), strings.Join(params, ", "), points, points+1, strings.Join(arrays, ", "),
	)
}

// rangeRollupBlockRows returns how many series one block holds after the
// samples are sorted. A stage holds arrays with an element for each sample or
// for each point of a series, so the block size bounds the memory of a stage.
// A series is assumed to have a sample each 15 seconds at most.
func rangeRollupBlockRows(points, rangeMillis int64) int64 {
	const elements = 4_000_000
	return min(max(elements/max(points, rangeMillis/15_000, 1), 64), 65409)
}

// withRangePushdownSettings adds the ClickHouse query settings.
// ClickHouse can evaluate the expression tree of each lazy `if` branch more than once.
// This behavior made these queries several times slower.
func withRangePushdownSettings(sql string, maxThreads int) string {
	settings := "short_circuit_function_evaluation = 'disable'"
	if maxThreads > 0 {
		settings += ", max_threads = " + strconv.Itoa(maxThreads)
	}
	return sql + " SETTINGS " + settings
}

// sampleIntervalCountsSQL returns, for each sample in the sorted Int64 array
// tss, how many of the last 20 intervals before it are between samples in
// (ts - history, ts]. Each interval reads a copy of tss shifted by its
// distance, because a lambda that read tss itself would copy the array once
// per sample.
func sampleIntervalCountsSQL(tss string, history int64) string {
	params, shifted, inside := []string{"p0"}, []string{tss}, []string{}
	for k := 1; k <= 20; k++ {
		params = append(params, fmt.Sprintf("p%d", k))
		shifted = append(shifted, fmt.Sprintf("arrayShiftRight(%s, %d)", tss, k))
		inside = append(inside, fmt.Sprintf("(p%d > p0 - %d)", k, history))
	}
	return fmt.Sprintf("arrayMap((%s) -> toUInt32(%s), %s)", strings.Join(params, ", "), strings.Join(inside, " + "), strings.Join(shifted, ", "))
}

// sampleIntervalsSQL returns the interval of each sample in the sorted Int64
// array tss before the margin: the 0.6 quantile of its last counts intervals,
// or 0 without an interval. With the counts of sampleIntervalCountsSQL this is
// metricsQLSampleInterval for the matrix that ends at the sample.
func sampleIntervalsSQL(tss, counts string) string {
	return fmt.Sprintf(
		"arrayMap(x -> toInt64(floor(x)), arrayReduceInRanges('quantileExactInclusiveOrDefault(0.6)', arrayMap((i, c) -> (toUInt32(i - least(c, i - 1) + 1), toUInt32(least(c, i - 1))), arrayEnumerate(%[1]s), %[2]s), arrayDifference(%[1]s)))",
		tss, counts,
	)
}

// metricsQLSampleIntervalMarginSQL implements the metricsQLSampleInterval margin table.
// It accepts an Int64 interval in milliseconds.
func metricsQLSampleIntervalMarginSQL(interval string) string {
	i := interval
	return fmt.Sprintf(
		"multiIf(%[1]s <= 2000, %[1]s * 5, %[1]s <= 4000, %[1]s * 3, %[1]s <= 8000, %[1]s * 2, %[1]s <= 16000, %[1]s + intDiv(%[1]s, 2), %[1]s <= 32000, %[1]s + intDiv(%[1]s, 4), %[1]s + intDiv(%[1]s, 8))",
		i,
	)
}

// metricsQLSampleIntervalMarginFloorSQL returns a value that is at most the
// margin of every interval from the given Int64 interval up. The margin table
// is not monotonic: an interval just above a threshold has a smaller margin
// than the threshold itself, so the margin of the smallest interval is not a
// lower bound.
func metricsQLSampleIntervalMarginFloorSQL(interval string) string {
	i := interval
	return fmt.Sprintf(
		"least(%[2]s, multiIf(%[1]s <= 2000, 6000, %[1]s <= 4000, 8000, %[1]s <= 8000, 12000, %[1]s <= 16000, 20000, %[1]s <= 32000, 36000, %[2]s))",
		i, metricsQLSampleIntervalMarginSQL(i),
	)
}

type rangeAggregateGroup struct {
	metric map[string]string
	points []samplePoint
}

// queryRangeAggregateGroups converts ordered rows into one group for each label set.
func (s *Server) queryRangeAggregateGroups(ctx context.Context, sql string, grouping []string) ([]rangeAggregateGroup, error) {
	groups := make([]rangeAggregateGroup, 0, 64)
	lastKey := ""
	err := s.client.QueryRows(ctx, sql, func(row clickHouseRow) error {
		groupValues := make([]string, len(grouping))
		var ts int64
		var value float64
		dest := make([]any, 0, len(groupValues)+2)
		for i := range groupValues {
			dest = append(dest, &groupValues[i])
		}
		dest = append(dest, &ts, &value)
		if err := row.Scan(dest...); err != nil {
			return err
		}
		metric, key := groupingMetricAndKeyValues(groupValues, grouping)
		if len(groups) == 0 || key != lastKey {
			groups = append(groups, rangeAggregateGroup{metric: metric, points: make([]samplePoint, 0, 128)})
			lastKey = key
		}
		last := &groups[len(groups)-1]
		last.points = append(last.points, samplePoint{t: ts, v: value})
		return nil
	})
	return groups, err
}

func rangeAggregateSampleResults(groups []rangeAggregateGroup) []sampleResult {
	results := make([]sampleResult, 0, len(groups))
	for _, group := range groups {
		values := make([][]any, 0, len(group.points))
		for _, point := range group.points {
			values = append(values, []any{float64(point.t) / 1000, formatSample(point.v)})
		}
		results = append(results, sampleResult{Metric: group.metric, Values: values})
	}
	return results
}

// postHogSelectsDelta reports whether the selector can read a series with
// delta temporality in the window. Counter functions read such a series as
// window sums (see metricsQLRollup), which the range pushdown does not compute.
func (s *Server) postHogSelectsDelta(ctx context.Context, mint, maxt int64, matchers []*labels.Matcher) (bool, error) {
	where := append(postHogSeriesFilters(s.cfg, matchers, mint, maxt), "aggregation_temporality = 'delta'")
	found := false
	err := s.client.QueryRows(ctx, fmt.Sprintf("SELECT 1 FROM %s WHERE %s LIMIT 1", postHogSeriesTable(s.cfg), strings.Join(where, " AND ")), func(clickHouseRow) error {
		found = true
		return nil
	})
	return found, err
}
