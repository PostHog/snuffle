package snuffle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/prometheus/prometheus/model/labels"
	promvalue "github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
)

var postHogHistogramSuffixes = []string{"_bucket", "_count", "_sum"}

type postHogHistogramAlias struct {
	baseName string
	suffix   string
}

func postHogExactHistogramAlias(matchers []*labels.Matcher) (postHogHistogramAlias, bool) {
	name := exactMetricName(matchers)
	for _, suffix := range postHogHistogramSuffixes {
		if strings.HasSuffix(name, suffix) && len(name) > len(suffix) {
			return postHogHistogramAlias{baseName: strings.TrimSuffix(name, suffix), suffix: suffix}, true
		}
	}
	return postHogHistogramAlias{}, false
}

func postHogExactHistogramMetadataSQL(cfg Config, mint, maxt int64, alias postHogHistogramAlias, matchers []*labels.Matcher) string {
	name := alias.baseName + alias.suffix
	realWhere := postHogSeriesFilters(cfg, matchers, mint, maxt)
	virtualWhere := postHogSeriesFilters(cfg, postHogHistogramBaseMatchers(matchers), mint, maxt)
	virtualWhere = append(virtualWhere, "metric_name = "+sqlString(alias.baseName))
	if alias.suffix == "_bucket" {
		virtualWhere = append(virtualWhere, "metric_type = 'histogram'")
	} else {
		virtualWhere = append(virtualWhere, postHogHistogramTypeFilter)
	}
	where := []string{
		teamFilter(cfg),
		"metric_name IN (" + sqlString(name) + ", " + sqlString(alias.baseName) + ")",
		"((" + strings.Join(realWhere, " AND ") + ") OR (" + strings.Join(virtualWhere, " AND ") + "))",
	}
	// The temporality column marks stored delta counters named like a histogram
	// component, so counter functions over them read the running total.
	return postHogSelectedSeriesWhereSQL(cfg, where, cfg.MaxSeries, []string{"aggregation_temporality = 'delta' AS delta"})
}

func (q *CHQuerier) selectPostHogExactHistogramMetadata(ctx context.Context, mint, maxt int64, alias postHogHistogramAlias, matchers []*labels.Matcher) ([]*seriesMeta, map[uint64]postHogHistogramSource, []uint64, error) {
	for _, matcher := range matchers {
		if matcher.Name == labels.MetricName && !matcher.Matches(alias.baseName+alias.suffix) {
			return nil, nil, nil, nil
		}
	}
	series := make([]*seriesMeta, 0, 64)
	sources := make(map[uint64]postHogHistogramSource, 64)
	ids := make([]uint64, 0, 64)
	// Sources and component series share one capped scan, so the limit counts
	// every row read.
	rows := 0
	err := q.queryable.client.QueryRows(ctx, postHogExactHistogramMetadataSQL(q.queryable.cfg, mint, maxt, alias, matchers), func(row clickHouseRow) error {
		rows++
		var id uint64
		var source postHogHistogramSource
		var delta uint8
		if err := row.Scan(&id, &source.metricName, &source.serviceName, &source.resource, &source.attributes, &delta); err != nil {
			return err
		}
		if source.metricName == alias.baseName {
			sources[id] = source
			ids = append(ids, id)
			return nil
		}
		labelMap := postHogLabelMap(source.metricName, source.serviceName, source.resource, source.attributes)
		if matchesAll(labelMap, matchers) {
			series = append(series, &seriesMeta{id: id, metricName: source.metricName, labelMap: labelMap, labels: labels.FromMap(labelMap), delta: delta == 1})
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}
	if len(ids) >= q.queryable.cfg.MaxSeries {
		return nil, nil, nil, fmt.Errorf("histogram series limit exceeded (%d); tighten matchers or increase CH_MAX_SERIES", q.queryable.cfg.MaxSeries)
	}
	if rows >= q.queryable.cfg.MaxSeries {
		return nil, nil, nil, seriesLimitError(q.queryable.cfg.MaxSeries)
	}
	return series, sources, ids, nil
}

func (q *CHQuerier) selectPostHogExactHistogramSeries(ctx context.Context, mint, maxt int64, alias postHogHistogramAlias, matchers []*labels.Matcher, withSamples, latestOnly bool) ([]*seriesMeta, error) {
	series, sources, ids, err := q.selectPostHogExactHistogramMetadata(ctx, mint, maxt, alias, matchers)
	if err != nil {
		return nil, err
	}
	if len(series) == 0 && len(ids) == 0 {
		return nil, nil
	}
	if withSamples {
		if err := q.loadPostHogSamples(ctx, series, mint, maxt, latestOnly, matchers); err != nil {
			return nil, err
		}
		setPostHogDeltaTotals(series)
		series = slices.DeleteFunc(series, func(meta *seriesMeta) bool { return len(meta.samples) == 0 })
	}
	virtual, err := q.readPostHogHistogramSamples(ctx, mint, maxt, []postHogHistogramAlias{alias}, matchers, sources, ids, withSamples)
	if err != nil {
		return nil, err
	}
	if len(series)+len(virtual) > q.queryable.cfg.MaxSeries {
		return nil, fmt.Errorf("series limit exceeded (%d); tighten matchers or increase CH_MAX_SERIES", q.queryable.cfg.MaxSeries)
	}
	return mergePostHogHistogramSeries(series, virtual, metricNameEquals(matchers))
}

// mergePostHogHistogramSeries joins real component series and virtual
// histogram series that share a label set into one series. A histogram whose
// scrape arrived split across requests is stored as a native row for the
// complete part and as plain rows for the rest, so both forms carry the same
// labels. Samples of a shared series merge by timestamp. Where both forms have
// a sample at one timestamp, the real sample wins, which removes the stale
// marker the virtual builder writes for a bucket missing from a native row.
// A delta virtual series carries the running total of its own points, so it
// cannot merge with a stored series. An exact selector fails on that
// pair. A broad selector keeps the stored series and drops the delta one.
func mergePostHogHistogramSeries(real, virtual []*seriesMeta, strict bool) ([]*seriesMeta, error) {
	if len(real) == 0 {
		return virtual, nil
	}
	if len(virtual) == 0 {
		return real, nil
	}
	byLabels := make(map[string]*seriesMeta, len(virtual))
	for _, meta := range virtual {
		byLabels[meta.labels.String()] = meta
	}
	merged := make([]*seriesMeta, 0, len(real)+len(virtual))
	for _, meta := range real {
		target, ok := byLabels[meta.labels.String()]
		if !ok {
			merged = append(merged, meta)
			continue
		}
		if target.delta {
			if strict {
				return nil, invalidPostHogHistogram("histogram series %q has stored series with the same labels as its delta series", target.metricName)
			}
			slog.Warn("skipping delta histogram series that shares labels with a stored series", "metric", target.metricName)
			delete(byLabels, meta.labels.String())
			merged = append(merged, meta)
			continue
		}
		target.samples = mergeSamplesPreferFirst(meta.samples, target.samples)
	}
	for _, meta := range virtual {
		if byLabels[meta.labels.String()] == meta {
			merged = append(merged, meta)
		}
	}
	return merged, nil
}

// mergeSamplesPreferFirst returns the union of two sorted sample lists. At a
// shared timestamp the sample from the first list is kept.
func mergeSamplesPreferFirst(preferred, other []samplePoint) []samplePoint {
	if len(other) == 0 {
		return preferred
	}
	if len(preferred) == 0 {
		return other
	}
	sortSamples(preferred)
	sortSamples(other)
	out := make([]samplePoint, 0, len(preferred)+len(other))
	i, j := 0, 0
	for i < len(preferred) || j < len(other) {
		switch {
		case j >= len(other) || (i < len(preferred) && preferred[i].t < other[j].t):
			out = append(out, preferred[i])
			i++
		case i >= len(preferred) || other[j].t < preferred[i].t:
			out = append(out, other[j])
			j++
		default:
			out = append(out, preferred[i])
			i++
			j++
		}
	}
	return out
}

// postHogMaySelectHistogram reports whether the selector can name a virtual
// histogram series: without a set of metric names, any name can.
func postHogMaySelectHistogram(matchers []*labels.Matcher) bool {
	names, ok := metricNameSet(matchers)
	if !ok {
		return true
	}
	for _, name := range names {
		for _, suffix := range postHogHistogramSuffixes {
			if strings.HasSuffix(name, suffix) && len(name) > len(suffix) {
				return true
			}
		}
	}
	return false
}

// postHogHistogramSourceExistsSQL finds one stored histogram series that can
// back virtual series for the alias inside the query window. The series table
// is keyed by team, metric name, and hour, so this is a primary key lookup.
func postHogHistogramSourceExistsSQL(cfg Config, mint, maxt int64, alias postHogHistogramAlias) string {
	typeFilter := postHogHistogramTypeFilter
	if alias.suffix == "_bucket" {
		typeFilter = "metric_type = 'histogram'"
	}
	return fmt.Sprintf("SELECT 1 FROM %s WHERE %s AND metric_name = %s AND %s LIMIT 1", postHogSeriesTable(cfg), strings.Join(postHogSeriesFilters(cfg, nil, mint, maxt), " AND "), sqlString(alias.baseName), typeFilter)
}

// postHogSelectsHistogram reports whether the selector can return virtual
// histogram series inside the query window. Without a set of metric names, any
// virtual name can match; a set can when a name has a histogram suffix. An
// exact name with a histogram suffix, such as a classic histogram's _bucket
// series, only does when the team stores a histogram with the base name in the
// window.
func (s *Server) postHogSelectsHistogram(ctx context.Context, mint, maxt int64, matchers []*labels.Matcher) (bool, error) {
	if !postHogMaySelectHistogram(matchers) {
		return false, nil
	}
	alias, ok := postHogExactHistogramAlias(matchers)
	if !ok {
		return true, nil
	}
	found := false
	err := s.client.QueryRows(ctx, postHogHistogramSourceExistsSQL(s.cfg, mint, maxt, alias), func(clickHouseRow) error {
		found = true
		return nil
	})
	return found, err
}

func postHogHistogramBaseMatchers(matchers []*labels.Matcher) []*labels.Matcher {
	base := make([]*labels.Matcher, 0, len(matchers))
	for _, matcher := range matchers {
		if matcher.Name != labels.MetricName && matcher.Name != "le" {
			base = append(base, matcher)
		}
	}
	return base
}

func postHogHistogramAliasesSQL(cfg Config, mint, maxt int64, matchers []*labels.Matcher) string {
	where := postHogSeriesFilters(cfg, postHogHistogramBaseMatchers(matchers), mint, maxt)
	where = append(where, "metric_type IN ('histogram', 'exponential_histogram')")
	where = append(where, "(metric_type != 'exponential_histogram' OR suffix != '_bucket')")
	var nameConditions []string
	for _, matcher := range matchers {
		if matcher.Name != labels.MetricName {
			continue
		}
		if condition, ok := stringColumnMatcherCondition("concat(metric_name, suffix)", matcher); ok {
			nameConditions = append(nameConditions, condition)
		}
	}
	where = append(where, nameConditions...)
	// The series table is keyed by metric name: a name regex looks the base
	// names up in the metric name index first, so the scan reads only their
	// rows instead of every series of the team.
	if cfg.MetricNamesTable != "" && len(nameConditions) > 0 {
		names := append(append([]string{teamFilter(cfg)}, postHogAttributeTimeFilters(mint, maxt)...), nameConditions...)
		where = append(where, fmt.Sprintf("metric_name IN (SELECT metric_name FROM %s ARRAY JOIN ['_bucket', '_count', '_sum'] AS suffix WHERE %s)", postHogMetricNamesTable(cfg), strings.Join(names, " AND ")))
	}
	if name := exactMetricName(matchers); name != "" {
		for _, suffix := range postHogHistogramSuffixes {
			if strings.HasSuffix(name, suffix) {
				where = append(where, "metric_name = "+sqlString(strings.TrimSuffix(name, suffix)), "suffix = "+sqlString(suffix))
				break
			}
		}
	}
	return fmt.Sprintf("SELECT DISTINCT metric_name AS base_name, suffix FROM %s ARRAY JOIN ['_bucket', '_count', '_sum'] AS suffix WHERE %s ORDER BY base_name, suffix%s", postHogSeriesTable(cfg), strings.Join(where, " AND "), sqlLimit(cfg.MaxSeries+1))
}

func (q *CHQuerier) postHogHistogramAliases(ctx context.Context, mint, maxt int64, matchers []*labels.Matcher) ([]postHogHistogramAlias, error) {
	if !postHogMaySelectHistogram(matchers) {
		return nil, nil
	}
	var aliases []postHogHistogramAlias
	err := q.queryable.client.QueryRows(ctx, postHogHistogramAliasesSQL(q.queryable.cfg, mint, maxt, matchers), func(row clickHouseRow) error {
		var alias postHogHistogramAlias
		if err := row.Scan(&alias.baseName, &alias.suffix); err != nil {
			return err
		}
		aliases = append(aliases, alias)
		if len(aliases) > q.queryable.cfg.MaxSeries {
			return fmt.Errorf("histogram alias limit exceeded (%d); tighten metric name matchers", q.queryable.cfg.MaxSeries)
		}
		return nil
	})
	return aliases, err
}

const postHogHistogramTypeFilter = "metric_type IN ('histogram', 'exponential_histogram')"

// postHogHistogramSampleMatchers replaces the virtual metric name and le
// matchers with a matcher on the stored base metric names.
func postHogHistogramSampleMatchers(aliases []postHogHistogramAlias, matchers []*labels.Matcher) []*labels.Matcher {
	names := make(map[string]struct{}, len(aliases))
	for _, alias := range aliases {
		names[alias.baseName] = struct{}{}
	}
	patterns := sortedLimited(names, 0)
	for index, name := range patterns {
		patterns[index] = regexp.QuoteMeta(name)
	}
	baseMatchers := postHogHistogramBaseMatchers(matchers)
	return append(baseMatchers, labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, strings.Join(patterns, "|")))
}

// postHogHistogramSeriesSQL selects the stored histogram series behind the
// aliases, with their labels, from the series table.
func postHogHistogramSeriesSQL(cfg Config, mint, maxt int64, aliases []postHogHistogramAlias, matchers []*labels.Matcher) string {
	where := postHogSeriesFilters(cfg, postHogHistogramSampleMatchers(aliases, matchers), mint, maxt)
	where = append(where, postHogHistogramTypeFilter)
	return postHogSelectedSeriesWhereSQL(cfg, where, cfg.MaxSeries, nil)
}

// postHogHistogramSamplesSQL reads histogram samples for the selected
// fingerprints. Labels come from postHogHistogramSeriesSQL, once per series,
// not once per sample row.
func postHogHistogramSamplesSQL(cfg Config, mint, maxt int64, ids []uint64, aliases []postHogHistogramAlias, matchers []*labels.Matcher) string {
	return postHogHistogramSamplesWhereSQL(cfg, mint, maxt, "series_fingerprint IN ("+joinUint64(ids)+")", aliases, matchers)
}

func postHogHistogramSamplesWhereSQL(cfg Config, mint, maxt int64, idCondition string, aliases []postHogHistogramAlias, matchers []*labels.Matcher) string {
	where := postHogSampleFilters(cfg, postHogHistogramSampleMatchers(aliases, matchers), mint, maxt)
	where = append(where, postHogHistogramTypeFilter, idCondition)
	return fmt.Sprintf("SELECT series_fingerprint AS series_id, toUnixTimestamp64Milli(timestamp) AS ts, value, count, formatRow('RowBinary', histogram_bounds, histogram_counts) AS histogram_arrays, aggregation_temporality, toUInt8(metric_type = 'exponential_histogram') AS exponential FROM %s ORDER BY series_id, timestamp", postHogSampleRowsFrom(cfg, where, true))
}

// postHogHistogramBoundsSQL reads the distinct bound sets of the selected
// fingerprints for discovery. It returns rows in the shape of
// postHogHistogramSamplesWhereSQL with zero counts, so the series builder
// creates the same virtual series without reading every sample row.
func postHogHistogramBoundsSQL(cfg Config, mint, maxt int64, idCondition string, aliases []postHogHistogramAlias, matchers []*labels.Matcher) string {
	where := postHogSampleRowFilters(cfg, postHogHistogramSampleMatchers(aliases, matchers), mint, maxt)
	where = append(where, postHogSampleRowHasPointFilter(mint, maxt))
	where = append(where, postHogHistogramTypeFilter, idCondition)
	return fmt.Sprintf("SELECT DISTINCT series_fingerprint AS series_id, toInt64(0) AS ts, toFloat64(0) AS value, toUInt64(0) AS count, formatRow('RowBinary', histogram_bounds, arrayWithConstant(length(histogram_bounds) + 1, toUInt64(0))) AS histogram_arrays, aggregation_temporality, toUInt8(metric_type = 'exponential_histogram') AS exponential FROM %s WHERE %s ORDER BY series_id", postHogSamplesTable(cfg), strings.Join(where, " AND "))
}

// postHogHistogramSource is the stored series a virtual histogram series
// derives from.
type postHogHistogramSource struct {
	metricName  string
	serviceName string
	resource    map[string]string
	attributes  map[string]string
}

type postHogHistogramSample struct {
	id          uint64
	metricName  string
	serviceName string
	resource    map[string]string
	attributes  map[string]string
	timestamp   int64
	sum         float64
	count       uint64
	bounds      []float64
	counts      []uint64
	temporality string
	// exponential marks an exponential histogram, whose stored arrays are not
	// classic bucket layouts, so only _count and _sum read it.
	exponential bool
}

type postHogHistogramSeriesBuilder struct {
	cfg            Config
	matchers       []*labels.Matcher
	withSamples    bool
	strict         bool
	series         []*seriesMeta
	byLabels       map[string]*seriesMeta
	bySource       map[uint64]*postHogHistogramSourceSeries
	previousBucket map[uint64]map[string]*seriesMeta
	skipped        map[uint64]struct{}
	skippedRows    int64
	temporality    map[string]string
	samples        int
}

// invalidPostHogHistogramError reports a stored histogram sample that cannot
// become Prometheus series. Limit errors are not of this type. row marks a
// malformed bucket layout in one stored row.
type invalidPostHogHistogramError struct {
	message string
	row     bool
}

func (err invalidPostHogHistogramError) Error() string {
	return err.message
}

func invalidPostHogHistogram(format string, args ...any) error {
	return invalidPostHogHistogramError{message: fmt.Sprintf(format, args...)}
}

func malformedPostHogHistogramRow(format string, args ...any) error {
	return invalidPostHogHistogramError{message: fmt.Sprintf(format, args...), row: true}
}

type skippedHistogramRowsKey struct{}

// withSkippedHistogramRows returns a context in which histogram reads count
// the malformed rows they skip.
func withSkippedHistogramRows(ctx context.Context) (context.Context, *atomic.Int64) {
	skipped := &atomic.Int64{}
	return context.WithValue(ctx, skippedHistogramRowsKey{}, skipped), skipped
}

type postHogHistogramSeriesKey struct {
	suffix string
	bound  string
}

type postHogHistogramSourceSeries struct {
	labels         map[string]string
	series         map[postHogHistogramSeriesKey]*seriesMeta
	temporality    string
	bucketsChecked bool
	totalsChecked  bool
}

// newPostHogHistogramSeriesBuilder builds virtual series from stored
// histogram samples. A selector that names the metric exactly is strict: an
// invalid series fails the query. A broader selector reaches every histogram
// of the team, so one invalid histogram must not fail it; the builder skips
// that source and logs it once. A row whose bucket counts do not fit its
// bounds never fails the query: the builder skips and counts it. The samples
// table keeps one bound list per series and hour, so the rows of the other
// layout in the hour of a bucket layout change read this way.
func newPostHogHistogramSeriesBuilder(cfg Config, matchers []*labels.Matcher, withSamples bool) *postHogHistogramSeriesBuilder {
	return &postHogHistogramSeriesBuilder{cfg: cfg, matchers: matchers, withSamples: withSamples, strict: metricNameEquals(matchers), byLabels: make(map[string]*seriesMeta), bySource: make(map[uint64]*postHogHistogramSourceSeries), previousBucket: make(map[uint64]map[string]*seriesMeta), skipped: make(map[uint64]struct{}), temporality: make(map[string]string)}
}

// checkPostHogHistogramRow rejects a row whose bucket counts do not fit its
// bounds. The _bucket, _count and _sum reads all apply it, so the three agree
// on which rows exist.
func checkPostHogHistogramRow(sample postHogHistogramSample) error {
	if len(sample.counts) != len(sample.bounds)+1 {
		return malformedPostHogHistogramRow("histogram %q has %d bounds but %d bucket counts", sample.metricName, len(sample.bounds), len(sample.counts))
	}
	var cumulative uint64
	for index, count := range sample.counts {
		if count > math.MaxUint64-cumulative {
			return malformedPostHogHistogramRow("histogram %q bucket count overflows uint64", sample.metricName)
		}
		cumulative += count
		if index < len(sample.bounds) {
			upper := sample.bounds[index]
			if math.IsNaN(upper) || math.IsInf(upper, 0) || (index > 0 && upper <= sample.bounds[index-1]) {
				return malformedPostHogHistogramRow("histogram %q bounds must be finite and strictly increasing", sample.metricName)
			}
		}
	}
	if cumulative != sample.count {
		return malformedPostHogHistogramRow("histogram %q bucket counts do not match its observation count", sample.metricName)
	}
	return nil
}

// checkPostHogCountSumRow is the layout check for the _count and _sum reads.
// A histogram stored without buckets has empty bounds and counts, which OTLP
// allows, and an exponential histogram has no classic bucket layout, so those
// rows stay readable. The _bucket read still rejects both.
func checkPostHogCountSumRow(sample postHogHistogramSample) error {
	if sample.exponential || (len(sample.bounds) == 0 && len(sample.counts) == 0) {
		return nil
	}
	return checkPostHogHistogramRow(sample)
}

func postHogHistogramBuckets(sample postHogHistogramSample) (map[string]float64, error) {
	if err := checkPostHogHistogramRow(sample); err != nil {
		return nil, err
	}
	buckets := make(map[string]float64, len(sample.counts))
	var cumulative uint64
	for index, count := range sample.counts {
		cumulative += count
		bound := "+Inf"
		if index < len(sample.bounds) {
			bound = strconv.FormatFloat(sample.bounds[index], 'g', -1, 64)
		}
		buckets[bound] = float64(cumulative)
	}
	return buckets, nil
}

func (builder *postHogHistogramSeriesBuilder) add(sample postHogHistogramSample, suffixes []string) error {
	err := builder.addSample(sample, suffixes)
	var invalid invalidPostHogHistogramError
	if err == nil || !errors.As(err, &invalid) || (builder.strict && !invalid.row) {
		return err
	}
	if invalid.row {
		builder.skippedRows++
	}
	if _, seen := builder.skipped[sample.id]; !seen {
		builder.skipped[sample.id] = struct{}{}
		slog.Warn("skipping invalid histogram data", "metric", sample.metricName, "service_name", sample.serviceName, "error", err)
	}
	return nil
}

// isPostHogStaleHistogram reports whether sample is the stale marker that
// capture-apm-metrics writes for a classic histogram whose target went away
// (PostHog/posthog#133926): one row with a StaleNaN sum and zero counts.
func isPostHogStaleHistogram(sample postHogHistogramSample) bool {
	if !isStaleSampleValue(sample.sum) || sample.count != 0 {
		return false
	}
	for _, count := range sample.counts {
		if count != 0 {
			return false
		}
	}
	return true
}

func (builder *postHogHistogramSeriesBuilder) addSample(sample postHogHistogramSample, suffixes []string) error {
	source := builder.bySource[sample.id]
	if source == nil {
		source = &postHogHistogramSourceSeries{
			labels: postHogLabelMap(sample.metricName, sample.serviceName, sample.resource, sample.attributes),
			series: make(map[postHogHistogramSeriesKey]*seriesMeta),
		}
		builder.bySource[sample.id] = source
	}
	// The stale row of a classic histogram ends every component series. Its
	// _sum is already StaleNaN.
	stale := isPostHogStaleHistogram(sample)
	// rowErr is a row the _bucket read rejects, such as an exponential
	// histogram. The row's _count and _sum can still be read, so the other
	// suffixes go on and the row counts as skipped once.
	var rowErr error
	for _, suffix := range suffixes {
		switch suffix {
		case "_bucket":
			// A histogram stored without buckets (OTLP allows it) has no
			// _bucket series; its _count and _sum are still read.
			if len(sample.bounds) == 0 && len(sample.counts) == 0 {
				continue
			}
			buckets, err := postHogHistogramBuckets(sample)
			var invalid invalidPostHogHistogramError
			if errors.As(err, &invalid) && invalid.row {
				rowErr = err
				continue
			}
			if err != nil {
				return err
			}
			current := make(map[string]*seriesMeta, len(buckets))
			for bound, count := range buckets {
				if stale {
					count = math.Float64frombits(promvalue.StaleNaN)
				}
				meta, err := builder.addPoint(source, sample, postHogHistogramSeriesKey{suffix: suffix, bound: bound}, count)
				if err != nil {
					return err
				}
				if meta != nil {
					current[bound] = meta
				}
			}
			if builder.withSamples {
				for bound, previous := range builder.previousBucket[sample.id] {
					if _, exists := current[bound]; !exists {
						if err := builder.appendSample(previous, sample.timestamp, math.Float64frombits(promvalue.StaleNaN)); err != nil {
							return err
						}
					}
				}
				builder.previousBucket[sample.id] = current
			}
		case "_count":
			if err := checkPostHogCountSumRow(sample); err != nil {
				return err
			}
			count := float64(sample.count)
			if stale {
				count = math.Float64frombits(promvalue.StaleNaN)
			}
			if _, err := builder.addPoint(source, sample, postHogHistogramSeriesKey{suffix: suffix}, count); err != nil {
				return err
			}
		case "_sum":
			if err := checkPostHogCountSumRow(sample); err != nil {
				return err
			}
			if _, err := builder.addPoint(source, sample, postHogHistogramSeriesKey{suffix: suffix}, sample.sum); err != nil {
				return err
			}
		}
	}
	return rowErr
}

func (builder *postHogHistogramSeriesBuilder) addPoint(source *postHogHistogramSourceSeries, sample postHogHistogramSample, seriesKey postHogHistogramSeriesKey, value float64) (*seriesMeta, error) {
	meta := source.series[seriesKey]
	var labelMap map[string]string
	if meta == nil {
		labelMap = maps.Clone(source.labels)
		labelMap[labels.MetricName] = sample.metricName + seriesKey.suffix
		if seriesKey.suffix == "_bucket" {
			labelMap["le"] = seriesKey.bound
		}
		if !matchesAll(labelMap, builder.matchers) {
			return nil, nil
		}
	}
	if builder.withSamples {
		if sample.temporality != "cumulative" && sample.temporality != "delta" {
			return nil, invalidPostHogHistogram("histogram %q has %q aggregation temporality; virtual Prometheus counters require cumulative or delta histograms", sample.metricName, sample.temporality)
		}
		if source.temporality != "" && source.temporality != sample.temporality {
			return nil, postHogMixedTemporality(sample.metricName)
		}
		checked := &source.totalsChecked
		if seriesKey.suffix == "_bucket" {
			checked = &source.bucketsChecked
		}
		if !*checked {
			if err := builder.checkLabelSetTemporality(source, seriesKey.suffix, sample); err != nil {
				return nil, err
			}
			*checked = true
		}
		source.temporality = sample.temporality
	}
	if meta == nil {
		labelSet := labels.FromMap(labelMap)
		key := labelSet.String()
		meta = builder.byLabels[key]
		if meta == nil {
			if len(builder.series) >= builder.cfg.MaxSeries {
				return nil, fmt.Errorf("histogram series limit exceeded (%d); tighten matchers or increase CH_MAX_SERIES", builder.cfg.MaxSeries)
			}
			meta = &seriesMeta{id: labelSet.Hash(), metricName: labelMap[labels.MetricName], labelMap: labelMap, labels: labelSet}
			builder.byLabels[key] = meta
			builder.series = append(builder.series, meta)
		}
		if builder.withSamples {
			meta.delta = sample.temporality == "delta"
		}
		source.series[seriesKey] = meta
	}
	if builder.withSamples {
		if err := builder.appendSample(meta, sample.timestamp, value); err != nil {
			return nil, err
		}
	}
	return meta, nil
}

// checkLabelSetTemporality refuses a source whose temporality differs from
// another source that writes to the same series. It runs before the source
// appends its first point of each kind. The generated le label replaces an
// input attribute with that name on bucket series, so the bucket key leaves le
// out. Count and sum series keep the input attribute.
func (builder *postHogHistogramSeriesBuilder) checkLabelSetTemporality(source *postHogHistogramSourceSeries, suffix string, sample postHogHistogramSample) error {
	key := labels.NewBuilder(labels.FromMap(source.labels))
	kind := "totals"
	if suffix == "_bucket" {
		key.Del("le")
		kind = suffix
	}
	id := kind + key.Labels().String()
	if seen, exists := builder.temporality[id]; exists && seen != sample.temporality {
		return postHogMixedTemporality(sample.metricName)
	}
	builder.temporality[id] = sample.temporality
	return nil
}

// postHogMixedTemporality refuses a series with both delta and cumulative
// points. A running total over such a series has no meaning.
func postHogMixedTemporality(metricName string) error {
	return invalidPostHogHistogram("histogram %q mixes delta and cumulative aggregation temporality in one series", metricName)
}

// finish sorts the samples of each series by time. A delta series keeps its
// points as sent, and its running total in deltaTotals: rate and increase read
// window sums from the total, and irate and idelta read it as a cumulative
// counter.
func (builder *postHogHistogramSeriesBuilder) finish() []*seriesMeta {
	for _, meta := range builder.series {
		sortSamples(meta.samples)
		if meta.delta {
			meta.samples = mergePostHogDeltaSamples(meta.samples)
			meta.deltaTotals = postHogDeltaTotals(meta.samples)
		}
	}
	return builder.series
}

// mergePostHogDeltaSamples sums time-sorted delta points that share a
// timestamp, such as points from several clients, into one point. A NaN or
// infinite point is dropped from the sum. When no finite point shares its
// timestamp, it is returned as is. A stale marker stays only when no other
// point shares its timestamp.
func mergePostHogDeltaSamples(samples []samplePoint) []samplePoint {
	out := samples[:0]
	for index := 0; index < len(samples); {
		timestamp := samples[index].t
		var sum float64
		finite := false
		value := math.Float64frombits(promvalue.StaleNaN)
		for ; index < len(samples) && samples[index].t == timestamp; index++ {
			point := samples[index].v
			switch {
			case isStaleSampleValue(point):
			case !isFiniteSampleValue(point):
				value = point
			default:
				sum += point
				finite = true
			}
		}
		if finite {
			value = sum
		}
		out = append(out, samplePoint{t: timestamp, v: value})
	}
	return out
}

// postHogDeltaTotals returns the running total of the finite points of a
// time-sorted delta series, starting at its first point. The total does not
// reset after a stale marker.
func postHogDeltaTotals(samples []samplePoint) []samplePoint {
	totals := make([]samplePoint, 0, len(samples))
	var total float64
	for _, point := range samples {
		if isFiniteSampleValue(point.v) {
			total += point.v
			totals = append(totals, samplePoint{t: point.t, v: total})
		}
	}
	return totals
}

// deltaWindowSum returns the sum of the delta points of a delta series in the
// window (start, end]. The finite totals are prefix sums. The window sum is the
// last total in the window minus the last total at or before start. It reports
// false when no finite point is in the window.
func (meta *seriesMeta) deltaWindowSum(start, end int64) (float64, bool) {
	totals := meta.deltaTotals
	first := sort.Search(len(totals), func(i int) bool { return totals[i].t > start })
	last := sort.Search(len(totals), func(i int) bool { return totals[i].t > end }) - 1
	if last < first {
		return 0, false
	}
	sum := totals[last].v
	if first > 0 {
		sum -= totals[first-1].v
	}
	return sum, true
}

// deltaLastValue returns the value of the last finite point of a delta series
// in the window (start, end]. Points that share its timestamp add up, as the
// histogram builder merges them. It reports false when no finite point is in
// the window.
func (meta *seriesMeta) deltaLastValue(start, end int64) (float64, bool) {
	totals := meta.deltaTotals
	last := sort.Search(len(totals), func(i int) bool { return totals[i].t > end }) - 1
	if last < 0 || totals[last].t <= start {
		return 0, false
	}
	first := sort.Search(len(totals), func(i int) bool { return totals[i].t >= totals[last].t })
	value := totals[last].v
	if first > 0 {
		value -= totals[first-1].v
	}
	return value, true
}

// deltaTotalPoints returns the running total of a delta series at its last two
// finite points in [start, end], which is all irate reads. Copying the whole
// window on every step would cost memory in proportion to window times steps.
func (meta *seriesMeta) deltaTotalPoints(start, end int64) []promql.FPoint {
	totals := meta.deltaTotals
	first := sort.Search(len(totals), func(i int) bool { return totals[i].t >= start })
	last := sort.Search(len(totals), func(i int) bool { return totals[i].t > end })
	first = max(first, last-2)
	points := make([]promql.FPoint, 0, max(last-first, 0))
	for _, total := range totals[first:max(last, first)] {
		points = append(points, promql.FPoint{T: total.t, F: total.v})
	}
	return points
}

func isFiniteSampleValue(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

// deltaSeriesIndex finds the delta series of a select result by their labels.
// The engine passes a counter rollup only the labels and points of a series.
// The rollup therefore looks the series up here through its selector's series
// set.
type deltaSeriesIndex map[uint64][]*seriesMeta

func newDeltaSeriesIndex(series []*seriesMeta) deltaSeriesIndex {
	var index deltaSeriesIndex
	for _, meta := range series {
		if !meta.delta {
			continue
		}
		if index == nil {
			index = make(deltaSeriesIndex)
		}
		hash := meta.labels.Hash()
		index[hash] = append(index[hash], meta)
	}
	return index
}

func (index deltaSeriesIndex) find(lset labels.Labels) *seriesMeta {
	// Most selectors read no delta series. This skips hashing their labels at
	// every step.
	if len(index) == 0 {
		return nil
	}
	for _, meta := range index[lset.Hash()] {
		if labels.Equal(meta.labels, lset) {
			return meta
		}
	}
	return nil
}

func (builder *postHogHistogramSeriesBuilder) appendSample(meta *seriesMeta, timestamp int64, value float64) error {
	if builder.cfg.MaxSamples > 0 && builder.samples >= builder.cfg.MaxSamples {
		return fmt.Errorf("histogram sample limit exceeded (%d); shorten the time range or tighten matchers", builder.cfg.MaxSamples)
	}
	meta.samples = append(meta.samples, samplePoint{t: timestamp, v: value})
	builder.samples++
	return nil
}

func (q *CHQuerier) selectPostHogHistogramSources(ctx context.Context, mint, maxt int64, aliases []postHogHistogramAlias, matchers []*labels.Matcher) (map[uint64]postHogHistogramSource, []uint64, error) {
	sources := make(map[uint64]postHogHistogramSource, 64)
	ids := make([]uint64, 0, 64)
	err := q.queryable.client.QueryRows(ctx, postHogHistogramSeriesSQL(q.queryable.cfg, mint, maxt, aliases, matchers), func(row clickHouseRow) error {
		var id uint64
		var source postHogHistogramSource
		if err := row.Scan(&id, &source.metricName, &source.serviceName, &source.resource, &source.attributes); err != nil {
			return err
		}
		sources[id] = source
		ids = append(ids, id)
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if len(ids) >= q.queryable.cfg.MaxSeries {
		return nil, nil, fmt.Errorf("histogram series limit exceeded (%d); tighten matchers or increase CH_MAX_SERIES", q.queryable.cfg.MaxSeries)
	}
	return sources, ids, nil
}

func (q *CHQuerier) readPostHogHistogramSeries(ctx context.Context, mint, maxt int64, aliases []postHogHistogramAlias, matchers []*labels.Matcher, withSamples bool) ([]*seriesMeta, error) {
	if len(aliases) == 0 {
		return nil, nil
	}
	sources, ids, err := q.selectPostHogHistogramSources(ctx, mint, maxt, aliases, matchers)
	if err != nil {
		return nil, err
	}
	return q.readPostHogHistogramSamples(ctx, mint, maxt, aliases, matchers, sources, ids, withSamples)
}

func (q *CHQuerier) readPostHogHistogramSamples(ctx context.Context, mint, maxt int64, aliases []postHogHistogramAlias, matchers []*labels.Matcher, sources map[uint64]postHogHistogramSource, ids []uint64, withSamples bool) ([]*seriesMeta, error) {
	suffixes := make(map[string][]string, len(aliases))
	for _, alias := range aliases {
		suffixes[alias.baseName] = append(suffixes[alias.baseName], alias.suffix)
	}
	builder := newPostHogHistogramSeriesBuilder(q.queryable.cfg, matchers, withSamples)
	sqlFor := func(_ []uint64, idCondition string) string {
		if withSamples {
			return postHogHistogramSamplesWhereSQL(q.queryable.cfg, mint, maxt, idCondition, aliases, matchers)
		}
		return postHogHistogramBoundsSQL(q.queryable.cfg, mint, maxt, idCondition, aliases, matchers)
	}
	var sample postHogHistogramSample
	err := queryPostHogSeriesIDs(ctx, q.queryable.client, q.queryable.cfg.IDChunkSize, ids, sqlFor, func(row clickHouseRow) error {
		if err := sample.scanPacked(row); err != nil {
			return err
		}
		source, ok := sources[sample.id]
		if !ok {
			return nil
		}
		sample.metricName = source.metricName
		sample.serviceName = source.serviceName
		sample.resource = source.resource
		sample.attributes = source.attributes
		return builder.add(sample, suffixes[sample.metricName])
	})
	if err != nil {
		return nil, err
	}
	// Discovery reads bounds without counts, so only reads with samples count.
	if skipped, ok := ctx.Value(skippedHistogramRowsKey{}).(*atomic.Int64); ok && withSamples {
		skipped.Add(builder.skippedRows)
	}
	// Delta points read back as sent, and counter functions read differences
	// of their running total, so no step depends on the request start and the
	// range cache can serve delta histograms.
	return builder.finish(), nil
}

func (q *CHQuerier) appendPostHogHistogramSeries(ctx context.Context, series []*seriesMeta, mint, maxt int64, matchers []*labels.Matcher, withSamples bool) ([]*seriesMeta, error) {
	aliases, err := q.postHogHistogramAliases(ctx, mint, maxt, matchers)
	if err != nil {
		return nil, err
	}
	virtual, err := q.readPostHogHistogramSeries(ctx, mint, maxt, aliases, matchers, withSamples)
	if err != nil {
		return nil, err
	}
	if len(series)+len(virtual) > q.queryable.cfg.MaxSeries {
		return nil, fmt.Errorf("series limit exceeded (%d); tighten matchers or increase CH_MAX_SERIES", q.queryable.cfg.MaxSeries)
	}
	return mergePostHogHistogramSeries(series, virtual, false)
}

func (q *CHQuerier) postHogHistogramLabelValues(ctx context.Context, name string, matchers []*labels.Matcher) ([]string, error) {
	if len(matchers) == 0 && name != "" && name != labels.MetricName && name != "le" {
		return nil, nil
	}
	aliases, err := q.postHogHistogramAliases(ctx, q.mint, q.maxt, matchers)
	if err != nil || len(aliases) == 0 {
		return nil, err
	}
	if name == "" && len(matchers) == 0 {
		for _, alias := range aliases {
			if alias.suffix == "_bucket" {
				return []string{"le"}, nil
			}
		}
		return nil, nil
	}
	if name == labels.MetricName {
		if _, onlyNames := postHogMetricNameFilters(q.queryable.cfg, q.mint, q.maxt, matchers); onlyNames {
			values := make([]string, 0, len(aliases))
			for _, alias := range aliases {
				values = append(values, alias.baseName+alias.suffix)
			}
			return values, nil
		}
	}
	series, err := q.readPostHogHistogramSeries(ctx, q.mint, q.maxt, aliases, matchers, false)
	if err != nil {
		return nil, err
	}
	values := make(map[string]struct{})
	for _, meta := range series {
		if name == "" {
			for label := range meta.labelMap {
				values[label] = struct{}{}
			}
		} else if value, exists := meta.labelMap[name]; exists {
			values[value] = struct{}{}
		}
	}
	return sortedLimited(values, 0), nil
}
