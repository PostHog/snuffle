package snuffle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
)

// Native range queries keep the engine's per-step windows. Expanding samples
// into their windows lets ClickHouse return evaluated points, not raw samples.
// ponytail: window expansion is bounded by CH_RANGE_PUSHDOWN_MAX_EXPANSION;
// use a sliding-window implementation if large window/step ratios matter.
type nativeRangePlan struct {
	cfg              Config
	start, end, step int64
	ctes, checks     []string
	// plainCTEs plans without MATERIALIZED CTEs, for servers that reject them.
	plainCTEs bool
}

func (p *nativeRangePlan) add(sql string) string {
	name := fmt.Sprintf("native_range_%d", len(p.ctes))
	p.ctes = append(p.ctes, name+" AS ("+sql+")")
	return name
}

// addMaterialized adds a CTE that ClickHouse evaluates once, however many
// times the plan reads it, rather than inlining it at every reference.
func (p *nativeRangePlan) addMaterialized(sql string) string {
	if p.plainCTEs {
		return p.add(sql)
	}
	name := fmt.Sprintf("native_range_%d", len(p.ctes))
	p.ctes = append(p.ctes, name+" AS MATERIALIZED ("+sql+")")
	return name
}

// nativeRangeSettings lets the plan's materialized CTEs run once. An IN set of
// many series ids cannot prune the samples or label index primary keys, where
// id follows the metric and time columns, and matching it against the key
// costs seconds; small sets still prune.
const nativeRangeSettings = "enable_materialized_cte = 1, use_index_for_in_with_subqueries_max_values = 10000"

// activeSeriesSelectionSQL selects the series of one metric that have data in
// [mint, maxt] and match any matcher set. It starts from the series with data,
// not from the label index: labels that churn, such as pods or agents, give a
// metric many more indexed series than are alive in one window. The matchers
// apply to labels_json, where a missing label reads as "" as in Prometheus.
func activeSeriesSelectionSQL(cfg Config, metric string, matcherSets [][]*labels.Matcher, mint, maxt int64) (string, bool) {
	active, ok := activeSeriesIDsForMetricsSQL(cfg, []string{metric}, mint, maxt)
	if !ok {
		return "", false
	}
	var branches []string
	for _, matchers := range matcherSets {
		if !matchersPushdownSafe(matchers) || exactMetricName(matchers) != metric {
			return "", false
		}
		var conditions []string
		matches := true
		for _, m := range matchers {
			if matcherIsNoop(m) {
				continue
			}
			if m.Name == labels.MetricName {
				// The metric is fixed, so a name matcher is true or false.
				matches = matches && m.Matches(metric)
				continue
			}
			conditions = append(conditions, labelsJSONMatcherCondition("series_labels_json", m))
		}
		switch {
		case !matches:
		case len(conditions) == 0:
			branches = append(branches, "1")
		default:
			branches = append(branches, "("+strings.Join(conditions, " AND ")+")")
		}
	}
	if len(branches) == 0 {
		branches = []string{"0"}
	}
	return fmt.Sprintf(
		"SELECT id, series_metric_name AS metric_name, series_labels_json AS labels_json FROM (SELECT id, any(metric_name) AS series_metric_name, any(labels_json) AS series_labels_json FROM %s WHERE %s AND metric_name = %s AND id IN (%s) GROUP BY id) WHERE %s",
		tableName(cfg.CHDatabase, cfg.SeriesTable), teamFilter(cfg), sqlString(metric), active, strings.Join(branches, " OR "),
	), true
}

func labelsJSONMatcherCondition(column string, m *labels.Matcher) string {
	value := "JSONExtractString(" + column + ", " + sqlString(m.Name) + ")"
	switch m.Type {
	case labels.MatchEqual:
		return value + " = " + sqlString(m.Value)
	case labels.MatchNotEqual:
		return value + " != " + sqlString(m.Value)
	case labels.MatchRegexp:
		return regexMatcherCondition(value, m, false)
	default:
		return regexMatcherCondition(value, m, true)
	}
}

// tryNativeRangeGroups plans with materialized CTEs. A server that predates
// them rejects the statement while parsing it (UNKNOWN_SETTING or a syntax
// error), so the plan is rerun once with plain CTEs and without the setting.
func (s *Server) tryNativeRangeGroups(ctx context.Context, prepared metricsQLQuery, start, end time.Time, step time.Duration) ([]rangeAggregateGroup, bool, error) {
	groups, ok, err := s.tryNativeRangeGroupsPlan(ctx, prepared, start, end, step, false)
	var exception *clickhouse.Exception
	if err != nil && errors.As(err, &exception) && (exception.Code == clickHouseUnknownSetting || exception.Code == clickHouseSyntaxError) {
		return s.tryNativeRangeGroupsPlan(ctx, prepared, start, end, step, true)
	}
	return groups, ok, err
}

func (s *Server) tryNativeRangeGroupsPlan(ctx context.Context, prepared metricsQLQuery, start, end time.Time, step time.Duration, plainCTEs bool) ([]rangeAggregateGroup, bool, error) {
	if step.Milliseconds() <= 0 || end.Before(start) || (end.UnixMilli()-start.UnixMilli())/step.Milliseconds()+1 > maxRangePushdownPoints {
		return nil, false, nil
	}
	expr, err := s.parser.ParseExpr(prepared.query)
	if err != nil {
		return nil, false, nil
	}
	p := nativeRangePlan{cfg: s.cfg, start: start.UnixMilli(), end: end.UnixMilli(), step: step.Milliseconds(), plainCTEs: plainCTEs}
	subquery, offset := parseRangeOffsetSubquery(expr, step, s.cfg.LookbackDelta)
	if offset {
		p.end -= subquery.offset
		first := p.start - subquery.offset - subquery.matrix
		p.start = p.step * (first / p.step)
		if p.start <= first {
			p.start += p.step
		}
		expr = subquery.aggregate
	}
	source, ok := p.expression(expr)
	if !ok {
		return nil, false, nil
	}
	sql := "SELECT toJSONString(mapFromArrays(arrayMap(x -> x.1, metric), arrayMap(x -> x.2, metric))) AS labels, ts, value, toUInt8(0) AS status FROM " + source
	for _, check := range p.checks {
		sql += " UNION ALL " + check
	}
	sql = "WITH " + strings.Join(p.ctes, ", ") + " SELECT * FROM (" + sql + ") ORDER BY labels, ts"
	if plainCTEs {
		sql = withRangePushdownSettings(sql, s.cfg.RangeQueryThreads)
	} else {
		sql = withRangePushdownSettings(sql, s.cfg.RangeQueryThreads, nativeRangeSettings)
	}
	var groups []rangeAggregateGroup
	lastKey := ""
	histograms := false
	err = s.client.QueryRows(ctx, sql, func(row clickHouseRow) error {
		var key string
		var ts int64
		var value float64
		var status uint8
		if err := row.Scan(&key, &ts, &value, &status); err != nil {
			return err
		}
		switch status {
		case 1:
			histograms = true
			return nil
		case 2:
			return fmt.Errorf("series limit exceeded (%d); tighten matchers or increase CH_MAX_SERIES", s.cfg.MaxSeries)
		}
		if math.IsNaN(value) {
			return nil
		}
		if len(groups) == 0 || key != lastKey {
			var metric map[string]string
			if err := json.Unmarshal([]byte(key), &metric); err != nil {
				return err
			}
			groups = append(groups, rangeAggregateGroup{metric: metric})
			lastKey = key
		}
		points := groups[len(groups)-1].points
		if len(points) > 0 && points[len(points)-1].t == ts {
			return fmt.Errorf("vector cannot contain metrics with the same labelset")
		}
		groups[len(groups)-1].points = append(groups[len(groups)-1].points, samplePoint{t: ts, v: value})
		return nil
	})
	if err != nil {
		return nil, true, err
	}
	// Native histogram functions have separate Prometheus semantics. The same
	// SQL statement checks for matching histogram data before accepting floats.
	if histograms {
		return nil, false, nil
	}
	if offset {
		groups = rangeOffsetSubqueryRollup(groups, subquery, start.UnixMilli(), end.UnixMilli(), p.step, s.cfg.LookbackDelta.Milliseconds())
	}
	if prepared.runningSum {
		for i := range groups {
			var sum float64
			for j := range groups[i].points {
				sum += groups[i].points[j].v
				groups[i].points[j].v = sum
			}
		}
	}
	return groups, true, nil
}

// Each expression returns sorted label tuples, an output timestamp and a value.
// Keeping this shape through nested aggregates also handles count(count(...)).
func (p *nativeRangePlan) expression(expr parser.Expr) (string, bool) {
	switch e := unparenExpr(expr).(type) {
	case *parser.AggregateExpr:
		aggregate, ok := aggregateSQL(e, "value")
		if !ok {
			return "", false
		}
		names := make([]string, len(e.Grouping))
		for i, name := range e.Grouping {
			names[i] = sqlString(name)
		}
		predicate := "has([" + strings.Join(names, ",") + "], x.1)"
		if e.Without {
			predicate = "NOT " + predicate + " AND x.1 != '__name__'"
		}
		var series seriesValues
		var bySeries bool
		if call, isCall := unparenExpr(e.Expr).(*parser.Call); isCall && e.Op == parser.SUM && (call.Func.Name == metricsQLInternalPrefix+"increase" || call.Func.Name == metricsQLInternalPrefix+"delta") {
			if series, bySeries = p.rollupSeries(call, nil, true); !bySeries {
				return "", false
			}
		} else {
			series, bySeries = p.series(e.Expr)
		}
		var grouped, groups string
		if bySeries {
			// Group series ids by an integer per label group, computed once
			// from the selection, rather than hashing every row's labels.
			metric := "metric"
			if series.dropName {
				metric = "arrayFilter(x -> x.1 != '__name__', metric)"
			}
			groups = p.addMaterialized("SELECT id, group_labels, dense_rank() OVER (ORDER BY group_labels) AS group_id FROM (SELECT id, arrayFilter(x -> " + predicate + ", " + metric + ") AS group_labels FROM " + series.selected + ")")
			grouped = "SELECT group_id AS grouped_metric, ts, value FROM (SELECT id, ts, value FROM " + series.values + " WHERE NOT isNaN(value)) AS series_values INNER JOIN " + groups + " USING id"
		} else {
			source, ok := p.expression(e.Expr)
			if !ok {
				return "", false
			}
			grouped = "SELECT arrayFilter(x -> " + predicate + ", metric) AS grouped_metric, ts, value FROM " + source
		}
		var aggregated string
		if e.Op == parser.QUANTILE {
			q, _ := finiteNumber(e.Param)
			// Prometheus sorts NaNs first and interpolates even at an exact
			// rank. ClickHouse's quantile aggregates discard NaNs instead.
			aggregated = p.add(fmt.Sprintf("SELECT metric, ts, vals[lo]*(1-weight)+vals[hi]*weight AS value FROM (SELECT grouped_metric AS metric, ts, arraySort(x -> (NOT isNaN(x),x),groupArray(value)) AS vals, %s*(length(vals)-1) AS rank, toUInt64(floor(rank))+1 AS lo, least(lo+1,length(vals)) AS hi, rank-floor(rank) AS weight FROM (%s) GROUP BY grouped_metric, ts)", strconv.FormatFloat(q, 'g', -1, 64), grouped))
		} else {
			aggregated = p.add("SELECT grouped_metric AS metric, ts, " + aggregate + " AS value FROM (" + grouped + ") GROUP BY grouped_metric, ts")
		}
		if !bySeries {
			return aggregated, true
		}
		return p.add("SELECT group_labels AS metric, ts, value FROM " + aggregated + " AS aggregated INNER JOIN (SELECT group_id, any(group_labels) AS group_labels FROM " + groups + " GROUP BY group_id) AS labelled ON aggregated.metric = labelled.group_id"), true
	case *parser.BinaryExpr:
		if e.Op == parser.LOR {
			return p.union(e)
		}
		if !scalarArithmeticOperator(e.Op) {
			return "", false
		}
		scalar, ok := finiteNumber(e.RHS)
		child := e.LHS
		scalarLeft := false
		if !ok {
			scalar, ok = finiteNumber(e.LHS)
			child = e.RHS
			scalarLeft = true
		}
		if !ok {
			return "", false
		}
		source, ok := p.expression(child)
		if !ok {
			return "", false
		}
		value := scalarTransform{}.append(e.Op, scalar, scalarLeft).apply("value")
		// 0/0 is NaN, which MetricsQL aggregations and `or` skip.
		return p.add("SELECT metric, ts, value FROM (SELECT arrayFilter(x -> x.1 != '__name__', metric) AS metric, ts, " + value + " AS value FROM " + source + ") WHERE NOT isNaN(value)"), true
	case *parser.Call:
		return p.rollup(e, false)
	}
	return "", false
}

// Flatten unions so a long dashboard selector list does not duplicate the
// complete left-hand SQL subtree at every branch. Keep every left-hand series
// and suppress right-hand matches using PromQL's signature (without __name__).
func (p *nativeRangePlan) union(expr parser.Expr) (string, bool) {
	leaves, ok := unionLeaves(expr)
	if !ok {
		return "", false
	}
	if series, ok := p.mergedUnion(leaves); ok {
		return p.labelled(series), true
	}
	branches := make([]string, 0, len(leaves))
	for _, leaf := range leaves {
		source, ok := p.expression(leaf)
		if !ok {
			return "", false
		}
		branches = append(branches, fmt.Sprintf("SELECT metric, ts, value, %d AS priority FROM %s", len(branches), source))
	}
	return p.add("SELECT metric, ts, value FROM (SELECT *, min(priority) OVER (PARTITION BY arrayFilter(x -> x.1 != '__name__', metric), ts) AS chosen FROM (" + strings.Join(branches, " UNION ALL ") + ")) WHERE priority = chosen"), true
}

// unionLeaves flattens a chain of plain `or` into its distinct operands.
func unionLeaves(expr parser.Expr) ([]parser.Expr, bool) {
	var leaves []parser.Expr
	seen := make(map[string]bool)
	var collect func(parser.Expr) bool
	collect = func(expr parser.Expr) bool {
		if e, ok := unparenExpr(expr).(*parser.BinaryExpr); ok && e.Op == parser.LOR {
			if e.VectorMatching == nil || e.VectorMatching.On || len(e.VectorMatching.MatchingLabels) != 0 {
				return false
			}
			return collect(e.LHS) && collect(e.RHS)
		}
		key := expr.String()
		if seen[key] {
			return true
		}
		if len(leaves) >= maxAggregateUnionSelectors {
			return false
		}
		seen[key] = true
		leaves = append(leaves, expr)
		return true
	}
	return leaves, collect(expr)
}

// seriesValues is a rollup's value per series id and step, before its labels
// are attached. values has id, ts and value, and may hold NaN; selected has
// id and the series' sorted labels.
type seriesValues struct {
	values, selected string
	// dropName records scalar arithmetic, which removes __name__.
	dropName bool
}

// labelled attaches each series' labels to its values.
func (p *nativeRangePlan) labelled(s seriesValues) string {
	metric := "metric"
	if s.dropName {
		metric = "arrayFilter(x -> x.1 != '__name__', metric) AS metric"
	}
	// 0/0 is NaN, which MetricsQL aggregations and `or` skip.
	return p.add("SELECT " + metric + ", ts, value FROM " + s.values + " INNER JOIN " + s.selected + " USING id WHERE NOT isNaN(value)")
}

// series plans expr as values per series id when it is a rollup, scalar
// arithmetic over one, or a merged union of them.
func (p *nativeRangePlan) series(expr parser.Expr) (seriesValues, bool) {
	if e, ok := unparenExpr(expr).(*parser.BinaryExpr); ok && e.Op == parser.LOR {
		leaves, ok := unionLeaves(e)
		if !ok {
			return seriesValues{}, false
		}
		return p.mergedUnion(leaves)
	}
	call, transform, ok := scalarArithmeticOverCall(expr)
	if !ok {
		return seriesValues{}, false
	}
	series, ok := p.rollupSeries(call, nil, false)
	if !ok {
		return seriesValues{}, false
	}
	return p.transformed(series, transform), true
}

func (p *nativeRangePlan) transformed(s seriesValues, transform scalarTransform) seriesValues {
	if transform.identity() {
		return s
	}
	s.values = p.add("SELECT id, ts, " + transform.apply("value") + " AS value FROM " + s.values)
	s.dropName = true
	return s
}

// mergedUnion plans a union whose branches apply the same rollup and scalar
// arithmetic to one metric and differ only in label matchers, as dashboards
// write `f(m{a="x"}[w]) or f(m{a="y"}[w]) or ...`. One series selection over
// every branch's matchers feeds one rollup, so the samples scan and window
// expansion run once rather than once per branch. A series that several
// branches select has the same value in each, and distinct series of one
// metric have distinct labels, so `or` has nothing to suppress.
func (p *nativeRangePlan) mergedUnion(leaves []parser.Expr) (seriesValues, bool) {
	if len(leaves) < 2 {
		return seriesValues{}, false
	}
	var first *parser.Call
	var transform scalarTransform
	var key, metric string
	selectors := make([]*parser.VectorSelector, 0, len(leaves))
	for _, leaf := range leaves {
		call, leafTransform, ok := scalarArithmeticOverCall(leaf)
		if !ok {
			return seriesValues{}, false
		}
		selector, leafKey, ok := rollupCallShape(call)
		if !ok {
			return seriesValues{}, false
		}
		leafMetric := exactMetricName(selector.LabelMatchers)
		if leafMetric == "" {
			return seriesValues{}, false
		}
		if first == nil {
			first, transform, key, metric = call, leafTransform, leafKey, leafMetric
		} else if leafKey != key || leafMetric != metric || leafTransform.signature() != transform.signature() {
			return seriesValues{}, false
		}
		selectors = append(selectors, selector)
	}
	series, ok := p.rollupSeries(first, selectors, false)
	if !ok {
		return seriesValues{}, false
	}
	return p.transformed(series, transform), true
}

// scalarArithmeticOverCall unwraps `call op scalar` and `scalar op call`
// layers, innermost first, as expression applies them.
func scalarArithmeticOverCall(expr parser.Expr) (*parser.Call, scalarTransform, bool) {
	switch e := unparenExpr(expr).(type) {
	case *parser.Call:
		return e, scalarTransform{}, true
	case *parser.BinaryExpr:
		if !scalarArithmeticOperator(e.Op) {
			return nil, scalarTransform{}, false
		}
		scalar, ok := finiteNumber(e.RHS)
		child, scalarLeft := e.LHS, false
		if !ok {
			scalar, ok = finiteNumber(e.LHS)
			child, scalarLeft = e.RHS, true
		}
		if !ok {
			return nil, scalarTransform{}, false
		}
		call, transform, ok := scalarArithmeticOverCall(child)
		if !ok {
			return nil, scalarTransform{}, false
		}
		return call, transform.append(e.Op, scalar, scalarLeft), true
	}
	return nil, scalarTransform{}, false
}

// rollupCallShape returns a range function's selector and a key that is equal
// for two calls exactly when they differ only in the selector's label matchers.
func rollupCallShape(call *parser.Call) (*parser.VectorSelector, string, bool) {
	if call.Func == nil || len(call.Args) == 0 {
		return nil, "", false
	}
	matrix, ok := call.Args[0].(*parser.MatrixSelector)
	if !ok {
		return nil, "", false
	}
	selector, ok := matrix.VectorSelector.(*parser.VectorSelector)
	if !ok {
		return nil, "", false
	}
	shapeSelector := *selector
	shapeSelector.Name = ""
	shapeSelector.LabelMatchers = nil
	shapeMatrix := *matrix
	shapeMatrix.VectorSelector = &shapeSelector
	shapeCall := *call
	shapeCall.Args = append(parser.Expressions{&shapeMatrix}, call.Args[1:]...)
	return selector, shapeCall.String(), true
}

func (p *nativeRangePlan) rollup(expr *parser.Call, sumContributions bool) (string, bool) {
	series, ok := p.rollupSeries(expr, nil, sumContributions)
	if !ok {
		return "", false
	}
	return p.labelled(series), true
}

// rollupSeries evaluates expr over the series any of selectors match. The
// selectors share expr's metric name and differ only in label matchers; nil
// means expr's own selector.
func (p *nativeRangePlan) rollupSeries(expr *parser.Call, selectors []*parser.VectorSelector, sumContributions bool) (seriesValues, bool) {
	call, ok := parseRangeRollupCall(expr, time.Duration(p.step)*time.Millisecond, p.cfg.LookbackDelta)
	if !ok && expr.Func.Name == metricsQLInternalPrefix+"rate" && len(expr.Args) == 5 {
		if window, zero := expr.Args[1].(*parser.NumberLiteral); zero && window.Val == 0 {
			explicit := *expr
			explicit.Args = append(parser.Expressions(nil), expr.Args...)
			explicit.Args[1] = &parser.NumberLiteral{Val: float64(p.step)}
			call, ok = parseRangeRollupCall(&explicit, time.Duration(p.step)*time.Millisecond, p.cfg.LookbackDelta)
			call.window = 0
		}
	}
	if !ok {
		// Ordinary PromQL range functions retain their explicit matrix window.
		if len(expr.Args) != 1 {
			return seriesValues{}, false
		}
		switch expr.Func.Name {
		case "sum_over_time", "avg_over_time", "min_over_time", "max_over_time", "count_over_time", "last_over_time", "present_over_time":
		default:
			return seriesValues{}, false
		}
		matrix, ok := expr.Args[0].(*parser.MatrixSelector)
		if !ok {
			return seriesValues{}, false
		}
		selector, ok := matrix.VectorSelector.(*parser.VectorSelector)
		if !ok || selector.Timestamp != nil || selector.StartOrEnd != 0 || selector.Anchored || selector.Smoothed {
			return seriesValues{}, false
		}
		call = rangeRollupCall{name: expr.Func.Name, selector: selector, window: matrix.Range.Milliseconds(), matrix: matrix.Range.Milliseconds(), step: p.step, lookback: p.cfg.LookbackDelta.Milliseconds(), offset: selector.OriginalOffset.Milliseconds()}
	}
	// Every step's points must cover the whole matrix: a bare selector's sample
	// interval comes from its second lookback. With the default 5m lookback and
	// limit, bare selectors therefore use the engine below a step of about 1.2s.
	if (call.matrix+p.step-1)/p.step+1 > int64(p.cfg.RangePushdownMaxExpansion) {
		return seriesValues{}, false
	}
	mint, maxt := p.start-call.offset-call.matrix, p.end-call.offset
	selectParts := []string{"id", "metric_name", "labels_json"}
	sampleMatchers := call.selector.LabelMatchers
	if len(selectors) == 0 {
		selectors = []*parser.VectorSelector{call.selector}
	}
	matcherSets := make([][]*labels.Matcher, len(selectors))
	for i, selector := range selectors {
		matcherSets[i] = selector.LabelMatchers
	}
	var selected string
	// The active-series scan reads every sample of the metric in the window, so
	// it only pays off for a union of selectors, where most series match. A
	// single selector keeps the series-table selection, which prunes by label.
	if metricName := exactMetricName(call.selector.LabelMatchers); metricName != "" && len(selectors) > 1 {
		selected, ok = activeSeriesSelectionSQL(p.cfg, metricName, matcherSets, mint, maxt)
	} else {
		ok = false
	}
	if ok {
		// The series selection applies every selector's label matchers.
		sampleMatchers = []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, exactMetricName(call.selector.LabelMatchers))}
	} else if len(selectors) > 1 {
		windows := make([]selectorWindow, len(selectors))
		for i := range windows {
			windows[i] = selectorWindow{mint: mint, maxt: maxt}
		}
		selected, ok = selectedSeriesUnionSQL(p.cfg, selectors, windows, selectParts)
		// Every selector names the same metric; the series selection applies
		// the rest of each selector's matchers.
		sampleMatchers = []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, exactMetricName(call.selector.LabelMatchers))}
	} else {
		selected, ok = selectedSeriesSQL(p.cfg, call.selector.LabelMatchers, mint, maxt, selectParts)
	}
	if !ok {
		return seriesValues{}, false
	}
	metric := "JSONExtractKeysAndValues(labels_json, 'String')"
	if call.name == "default_rollup" || call.name == "last_over_time" {
		metric = "arrayConcat(" + metric + ", [('__name__', toString(metric_name))])"
	}
	// The samples filter, the label join and the series-limit and histogram
	// checks all read the selection: materialize it so it runs once.
	selected = p.addMaterialized("SELECT id, arraySort(" + metric + ") AS metric FROM (" + selected + fmt.Sprintf(" LIMIT %d", p.cfg.MaxSeries) + ")")
	p.checks = append(p.checks, fmt.Sprintf("SELECT '' AS labels, toInt64(0) AS ts, toFloat64(0) AS value, toUInt8(2) AS status FROM %s HAVING count() >= %d", selected, p.cfg.MaxSeries))
	where := sampleBaseFilters(p.cfg, sampleMatchers, mint, maxt)
	where = append(where, "id IN (SELECT id FROM "+selected+")")
	if p.cfg.HistogramsTable != "" {
		p.checks = append(p.checks, "SELECT '' AS labels, toInt64(0) AS ts, toFloat64(0) AS value, toUInt8(1) AS status FROM (SELECT 1 FROM "+tableName(p.cfg.CHDatabase, p.cfg.HistogramsTable)+" WHERE "+strings.Join(where, " AND ")+" LIMIT 1)")
	}
	if call.name != "default_rollup" {
		where = append(where, nonStaleSampleSQL("value"))
	}
	samples := p.add("SELECT id, toUnixTimestamp64Milli(timestamp) AS sample_ts, value AS sample_value FROM " + tableName(p.cfg.CHDatabase, p.cfg.SamplesTable) + " WHERE " + strings.Join(where, " AND "))
	var values string
	if call.windowTotal() {
		values = p.totalRollup(samples, call, sumContributions)
	} else if call.name == "default_rollup" {
		values = p.lastSampleRollup(samples, call)
	} else {
		values = p.windowRollup(samples, call)
	}
	return seriesValues{values: values, selected: selected}, true
}

func (p *nativeRangePlan) windowRollup(samples string, call rangeRollupCall) string {
	points := (p.end-p.start)/p.step + 1
	expanded := p.add(fmt.Sprintf("SELECT *, toInt64(%d) + toInt64(idx)*%d AS ts FROM %s ARRAY JOIN range(toUInt64(greatest(0, ceil((sample_ts + %d - %d) / %d))), toUInt64(greatest(0, least(%d, ceil((sample_ts + %d + %d - %d) / %d))))) AS idx", p.start, p.step, samples, call.offset, p.start, p.step, points, call.offset, call.matrix, p.start, p.step))
	sample := "(sample_ts, sample_value)"
	if call.windowTotal() {
		// totalRollup's samples carry their next sample's value.
		sample = "(sample_ts, sample_value, next_value)"
	}
	arrays := p.add(fmt.Sprintf("SELECT id, ts, ts - %d AS eval_ts, arraySort(x -> x.1, groupArray(%s)) AS points FROM %s GROUP BY id, ts", call.offset, sample, expanded))
	return p.rollupValues(arrays, call)
}

// lastSampleRollup evaluates a bare selector. Its value at a step is the
// series' last sample at or before the step, and its window comes from at most
// the 20 sample intervals that end at that sample. windowRollup copies every
// sample to each step whose matrix contains it, so a series scraped every 15s
// with a 1m step and 5m lookback gives 11 rows per sample. Here a sample
// claims only the steps before the next sample and carries its 21 latest
// points for the interval: a series scraped more often than the step gives at
// most one row per step.
func (p *nativeRangePlan) lastSampleRollup(samples string, call rangeRollupCall) string {
	count := (p.end-p.start)/p.step + 1
	arrays := p.add("SELECT id, arraySort(x -> x.1, groupArray((sample_ts, sample_value))) AS points FROM " + samples + " GROUP BY id")
	// Sample k is the last point of the steps whose eval_ts is in
	// [ts_k, next_ts), while it is inside the matrix: eval_ts < ts_k + matrix.
	spans := fmt.Sprintf("arrayMap((t, next) -> (toUInt64(greatest(0, ceil((t + %d - %d) / %d))), toUInt64(greatest(0, least(%d, ceil((least(next, t + %d) + %d - %d) / %d))))), tss, arrayPushBack(arrayPopFront(tss), toInt64(9223372036854775807)))", call.offset, p.start, p.step, count, call.matrix, call.offset, p.start, p.step)
	// Build the claims before ARRAY JOIN so the series' points are not copied
	// to every sample row.
	// whole: every claimed step's matrix holds all of the sample's recent
	// points, so they give one window for all of its steps.
	claims := p.add(fmt.Sprintf("SELECT id, claim.1 AS first_idx, claim.2 AS end_idx, claim.3 AS recent, recent[1].1 > toInt64(%d) + toInt64(end_idx-1)*%d - %d - %d AS whole FROM (SELECT id, arrayMap(k -> (spans[k].1, spans[k].2, arraySlice(points, greatest(1, k-20), k-greatest(1, k-20)+1)), arrayFilter(k -> spans[k].1 < spans[k].2, arrayEnumerate(spans))) AS claimed FROM (SELECT id, points, arrayMap(x -> x.1, points) AS tss, %s AS spans FROM %s)) ARRAY JOIN claimed AS claim", p.start, p.step, call.offset, call.matrix, spans, arrays))
	// A whole claim's sample is the value while eval_ts < ts_k + window_ms,
	// so it needs no steps past that and no points at each step.
	sized := p.add(fmt.Sprintf("SELECT id, first_idx, if(whole, least(end_idx, greatest(first_idx, toUInt64(greatest(0, ceil((last_ts + window_ms + %d - %d) / %d))))), end_idx) AS last_idx, arrayFilter(x -> NOT whole, recent) AS step_points, whole, last_value FROM (SELECT *, recent AS points, points[-1].1 AS last_ts, points[-1].2 AS last_value, %s FROM %s)", call.offset, p.start, p.step, p.sampleWindowColumns(call), claims))
	// Other claims keep, at each step, the recent points inside its matrix.
	steps := p.add(fmt.Sprintf("SELECT id, ts, eval_ts, whole, last_value, arrayFilter(x -> x.1 > eval_ts - %d, step_points) AS points FROM (SELECT id, step_points, whole, last_value, toInt64(%d) + toInt64(idx)*%d AS ts, ts - %d AS eval_ts FROM %s ARRAY JOIN range(first_idx, last_idx) AS idx)", call.matrix, p.start, p.step, call.offset, sized))
	windows := p.add("SELECT *, " + p.sampleWindowColumns(call) + ", arrayFilter(x -> x.1 > eval_ts-window_ms, points) AS current FROM " + steps)
	return p.add("SELECT id, ts, if(whole, last_value, current[-1].2) AS value FROM " + windows + " WHERE if(whole, " + nonStaleSampleSQL("last_value") + ", NOT empty(current) AND " + nonStaleSampleSQL("current[-1].2") + ")")
}

// sampleWindowColumns computes a step's window_ms from its sorted points as
// metricsQLSampleInterval does: the last 20 intervals in the step's left-open
// matrix, with interpolation before applying the integer margin.
func (p *nativeRangePlan) sampleWindowColumns(call rangeRollupCall) string {
	window := strconv.FormatInt(call.window, 10)
	if call.window == 0 {
		window = fmt.Sprintf("greatest(%d, max_prev)", p.step)
		if call.name == "default_rollup" {
			window = fmt.Sprintf("least(%s, %d)", window, call.lookback)
		}
	}
	return fmt.Sprintf("arraySort(arraySlice(arrayPopFront(arrayDifference(arrayMap(x -> x.1, points))), -20)) AS gaps, 0.6*(length(gaps)-1) AS pos, toUInt64(pos)+1 AS gap_index, if(empty(gaps), toInt64(%d), gaps[gap_index] + toInt64((gaps[least(gap_index+1,length(gaps))]-gaps[gap_index])*(pos-floor(pos)))) AS sample_gap, least(if(sample_gap <= 0 OR empty(gaps), toInt64(%d), %s), toInt64(%d)) AS max_prev, toInt64(%s) AS window_ms", p.step, p.step, metricsQLSampleIntervalMarginSQL("sample_gap"), call.lookback, window)
}

func (p *nativeRangePlan) rollupValues(source string, call rangeRollupCall) string {
	switch call.name {
	case "sum_over_time", "avg_over_time", "min_over_time", "max_over_time", "count_over_time", "last_over_time", "present_over_time":
		values := map[string]string{"sum_over_time": "arraySum(vs)", "avg_over_time": "arrayAvg(vs)", "min_over_time": "arrayMin(vs)", "max_over_time": "arrayMax(vs)", "count_over_time": "toFloat64(length(vs))", "last_over_time": "vs[-1]", "present_over_time": "toFloat64(1)"}
		return p.add("SELECT id, ts, " + values[call.name] + " AS value FROM (SELECT *, arrayMap(x -> x.2, points) AS vs FROM " + source + ")")
	}
	interval := p.add("SELECT *, " + p.sampleWindowColumns(call) + " FROM " + source)
	prepared := p.add("SELECT *, arrayFilter(x -> x.1 > eval_ts-window_ms, points) AS current, length(points)-length(current) AS before FROM " + interval)
	prev := "before > 0 AND points[before].1 > eval_ts-window_ms-max_prev"
	if call.windowTotal() {
		prev = "before > 0 AND (points[before].1 > eval_ts-window_ms-max_prev OR current[1].1-points[before].1 < " + strconv.FormatInt(call.lookback, 10) + ")"
	}
	base := p.add("SELECT *, (" + prev + ") AS has_prev, if(has_prev, before, before+1) AS initial_begin FROM " + prepared + " WHERE NOT empty(current)")
	begin := "initial_begin"
	if call.name == "irate" || call.name == "idelta" {
		begin = "greatest(initial_begin, length(points)-1)"
	}
	baseline := "points[begin].2"
	if call.windowTotal() {
		// current[1].3 is the sample after current[1], in this window or after it.
		baseline = "if(has_prev, points[begin].2, if(abs(current[1].2) < 10*(abs(current[1].3-current[1].2)+1), 0, current[1].2))"
	}
	if call.name == "idelta" {
		baseline = "if(length(points)-begin=0, 0, points[begin].2)"
	}
	ready := p.add("SELECT *, " + begin + " AS begin, " + baseline + " AS baseline, arraySlice(points, begin) AS tail FROM " + base)
	value := "points[-1].2-baseline"
	if call.counter() {
		value += " + arraySum(arrayMap((v, prev) -> if(v < prev, if((prev-v)*8 < prev, prev-v, prev), 0), arrayMap(x -> x.2, tail), arrayPushFront(arrayPopBack(arrayMap(x -> x.2, tail)), baseline)))"
	}
	if call.name == "rate" || call.name == "irate" {
		value = "if(length(tail)<2 OR points[-1].1-points[begin].1<=0, nan, (" + value + ")/((points[-1].1-points[begin].1)/1000))"
	}
	return p.add("SELECT id, ts, " + value + " AS value FROM " + ready)
}

// For series without a lookback-sized gap, increase and delta need only
// neighbours, not the full matrix at every step. Series with larger gaps use
// the exact per-step interval calculation above; both stay in one statement.
func (p *nativeRangePlan) totalRollup(samples string, call rangeRollupCall, sumContributions bool) string {
	arrays := p.add(fmt.Sprintf("SELECT id, arraySort(x -> x.1, groupArray((sample_ts,sample_value))) AS points, arrayMax(arrayDifference(arrayMap(x -> x.1,points))) >= %d AS long_gap FROM %s GROUP BY id", call.lookback, samples))
	neighbours := p.add("SELECT id, sample.1 AS sample_ts, sample.2 AS v, sample.3 AS prev_ts, sample.4 AS prev_v, sample.5 AS next_ts, sample.6 AS next_v FROM (SELECT id, arrayMap(x -> x.1,points) AS tss, arrayMap(x -> x.2,points) AS vs, arrayZip(tss,vs,arrayPushFront(arrayPopBack(tss)," + rangePushdownSentinel + "),arrayPushFront(arrayPopBack(vs),toFloat64(0)),arrayPushBack(arrayPopFront(tss),toInt64(9223372036854775807)),arrayPushBack(arrayPopFront(vs),toFloat64(0))) AS neighbours FROM " + arrays + " WHERE NOT long_gap) ARRAY JOIN neighbours AS sample")
	count := (p.end-p.start)/p.step + 1
	expanded := p.add(fmt.Sprintf("SELECT *, toInt64(%d)+toInt64(idx)*%d AS ts, ts - (%d) AS eval_ts FROM %s ARRAY JOIN range(toUInt64(greatest(0,ceil((sample_ts + (%d) - (%d))/%d))),toUInt64(greatest(0,least(%d,ceil((sample_ts + (%d) + (%d) - (%d))/%d))))) AS idx", p.start, p.step, call.offset, neighbours, call.offset, p.start, p.step, count, call.offset, call.window, p.start, p.step))
	diff := "v-prev_v"
	if call.counter() {
		diff = "if(v>=prev_v,v-prev_v,if((prev_v-v)*8<prev_v,0,v))"
	}
	// The next sample may be after the window, as in VictoriaMetrics.
	baseline := "if(abs(v)<10*(abs(if(next_ts<9223372036854775807,next_v-v,0))+1),v,0)"
	contribution := fmt.Sprintf("if(prev_ts > eval_ts-%d, %s, %s)", call.matrix, diff, baseline)
	fastSQL := "SELECT id, ts, " + contribution + " AS value FROM " + expanded
	if !sumContributions {
		fastSQL = "SELECT id, ts, sum(" + contribution + ") AS value FROM " + expanded + " GROUP BY id, ts"
	}
	fast := p.add(fastSQL)
	// next_value is the series' following sample; the last sample uses its own value.
	sparse := p.add("SELECT id, sample.1 AS sample_ts, sample.2 AS sample_value, next_value FROM " + arrays + " ARRAY JOIN points AS sample, arrayPushBack(arrayPopFront(arrayMap(x -> x.2, points)), points[-1].2) AS next_value WHERE long_gap")
	exact := p.windowRollup(sparse, call)
	return p.add("SELECT * FROM " + fast + " UNION ALL SELECT * FROM " + exact)
}
