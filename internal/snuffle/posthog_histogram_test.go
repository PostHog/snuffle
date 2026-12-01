package snuffle

import (
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	promvalue "github.com/prometheus/prometheus/model/value"
)

func histogramTestConfig() Config {
	return Config{SchemaLayout: "posthog", CHDatabase: "test", SamplesTable: "metrics4_samples", SeriesTable: "metrics4_series", MaxSeries: 100, MaxSamples: 1000, TeamID: 42}
}

func histogramTestSample() postHogHistogramSample {
	return postHogHistogramSample{id: 1, metricName: "test_duration_seconds", timestamp: 1000, sum: 12, count: 10, bounds: []float64{0.5, 1}, counts: []uint64{2, 3, 5}, temporality: "cumulative", serviceName: "api", attributes: map[string]string{"region": "metric"}, resource: map[string]string{"region": "resource"}}
}

func TestPostHogHistogramBuckets(test *testing.T) {
	sample := histogramTestSample()
	buckets, err := postHogHistogramBuckets(sample)
	if err != nil {
		test.Fatal(err)
	}
	if want := map[string]float64{"0.5": 2, "1": 5, "+Inf": 10}; !reflect.DeepEqual(buckets, want) {
		test.Fatalf("buckets = %v, want %v", buckets, want)
	}
	sample.bounds = nil
	sample.counts = []uint64{10}
	buckets, err = postHogHistogramBuckets(sample)
	if err != nil || !reflect.DeepEqual(buckets, map[string]float64{"+Inf": 10}) {
		test.Fatalf("unbounded histogram = %v, %v", buckets, err)
	}
	for _, testcase := range []struct {
		name   string
		bounds []float64
		counts []uint64
		count  uint64
	}{
		{"length", []float64{1}, []uint64{1}, 1},
		{"unsorted", []float64{2, 1}, []uint64{1, 1, 1}, 3},
		{"duplicate", []float64{1, 1}, []uint64{1, 1, 1}, 3},
		{"nan", []float64{math.NaN()}, []uint64{1, 1}, 2},
		{"infinite", []float64{math.Inf(1)}, []uint64{1, 1}, 2},
		{"count mismatch", []float64{1}, []uint64{1, 1}, 3},
		{"overflow", []float64{1}, []uint64{math.MaxUint64, 1}, 0},
	} {
		test.Run(testcase.name, func(test *testing.T) {
			sample.bounds, sample.counts, sample.count = testcase.bounds, testcase.counts, testcase.count
			if _, err := postHogHistogramBuckets(sample); err == nil {
				test.Fatal("expected invalid histogram error")
			}
		})
	}
}

func TestPostHogHistogramSeries(test *testing.T) {
	sample := histogramTestSample()
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	if err := builder.add(sample, postHogHistogramSuffixes); err != nil {
		test.Fatal(err)
	}
	if len(builder.series) != 5 {
		test.Fatalf("got %d series, want 5", len(builder.series))
	}
	for _, meta := range builder.series {
		if meta.labelMap["region"] != "resource" || meta.labelMap["service_name"] != "api" {
			test.Fatalf("labels lost: %v", meta.labelMap)
		}
		if meta.samples[0].t != sample.timestamp {
			test.Fatal("timestamp changed")
		}
		if meta.metricName == sample.metricName+"_sum" && meta.samples[0].v != 12 {
			test.Fatal("sum is not the stored sum")
		}
		if meta.metricName == sample.metricName+"_count" && meta.samples[0].v != 10 {
			test.Fatal("count is not the observation count")
		}
	}
	sample.timestamp = 2000
	sample.bounds = []float64{1}
	sample.counts = []uint64{6, 4}
	if err := builder.add(sample, []string{"_bucket"}); err != nil {
		test.Fatal(err)
	}
	for _, meta := range builder.series {
		if meta.labelMap["le"] == "0.5" && (len(meta.samples) != 2 || !isStaleSampleValue(meta.samples[1].v)) {
			test.Fatal("removed bucket did not become stale")
		}
	}
}

func TestPostHogHistogramMatchers(test *testing.T) {
	for _, matcher := range []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, "le", "1"),
		labels.MustNewMatcher(labels.MatchNotEqual, "le", "0.5"),
		labels.MustNewMatcher(labels.MatchRegexp, "le", "1|\\+Inf"),
		labels.MustNewMatcher(labels.MatchNotRegexp, "le", "0.*"),
	} {
		builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), []*labels.Matcher{matcher}, true)
		sample := histogramTestSample()
		sample.resource["le"] = "original"
		if err := builder.add(sample, []string{"_bucket"}); err != nil {
			test.Fatal(err)
		}
		sample.timestamp += 1000
		if err := builder.add(sample, []string{"_bucket"}); err != nil {
			test.Fatal(err)
		}
		for _, meta := range builder.series {
			if !matcher.Matches(meta.labelMap["le"]) || meta.labelMap["le"] == "original" {
				test.Fatalf("incorrect bucket matcher: %v", meta.labelMap)
			}
			if len(meta.samples) != 2 {
				test.Fatalf("matched bucket lost a sample: %v", meta.samples)
			}
		}
	}
	matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds_sum")}
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), matchers, true)
	if err := builder.add(histogramTestSample(), postHogHistogramSuffixes); err != nil || len(builder.series) != 1 {
		test.Fatalf("metric name matcher: %d series, %v", len(builder.series), err)
	}
}

func TestPostHogHistogramTemporalityAndLimits(test *testing.T) {
	exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds_count")}
	for _, temporality := range []string{"unspecified", ""} {
		sample := histogramTestSample()
		sample.temporality = temporality
		builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
		if err := builder.add(sample, []string{"_count"}); err == nil || !strings.Contains(err.Error(), "require cumulative or delta") {
			test.Fatalf("unsupported temporality %q: %v", temporality, err)
		}
		builder = newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, false)
		if err := builder.add(sample, []string{"_bucket"}); err != nil {
			test.Fatalf("discovery must still work: %v", err)
		}
	}
	for _, limit := range []string{"series", "samples"} {
		cfg := histogramTestConfig()
		if limit == "series" {
			cfg.MaxSeries = 2
		} else {
			cfg.MaxSamples = 2
		}
		builder := newPostHogHistogramSeriesBuilder(cfg, nil, true)
		if err := builder.add(histogramTestSample(), []string{"_bucket"}); err == nil {
			test.Fatalf("%s limit not enforced", limit)
		}
	}
}

func TestPostHogHistogramSQL(test *testing.T) {
	cfg := histogramTestConfig()
	matchers := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds_bucket"),
		labels.MustNewMatcher(labels.MatchEqual, "service_name", "api"),
		labels.MustNewMatcher(labels.MatchEqual, "le", "1"),
	}
	sql := postHogHistogramAliasesSQL(cfg, 1000, 2000, matchers)
	for _, want := range []string{"metric_name = 'test_duration_seconds'", "suffix = '_bucket'", "metric_type IN ('histogram', 'exponential_histogram')", postHogServiceNameExprSQL() + " = 'api'"} {
		if !strings.Contains(sql, want) {
			test.Fatalf("SQL missing %q: %s", want, sql)
		}
	}
	if strings.Contains(sql, "['le']") {
		test.Fatalf("virtual le must not filter source attributes: %s", sql)
	}
	if strings.Contains(sql, "NOT IN") {
		test.Fatalf("stored component series must not suppress virtual names: %s", sql)
	}
	aliases := []postHogHistogramAlias{{baseName: "test_duration_seconds", suffix: "_bucket"}}
	sql = postHogHistogramSeriesSQL(cfg, 1000, 2000, aliases, matchers)
	for _, want := range []string{"`test`.`metrics4_series`", "resource_attributes, attributes", "metric_type IN ('histogram', 'exponential_histogram')", postHogServiceNameExprSQL() + " = 'api'", "test_duration_seconds", "time_bucket >= toStartOfHour(fromUnixTimestamp64Milli(1000", "LIMIT 1 BY series_id"} {
		if !strings.Contains(sql, want) {
			test.Fatalf("series SQL missing %q: %s", want, sql)
		}
	}
	if strings.Contains(sql, "'le'") {
		test.Fatalf("virtual le must not filter source attributes: %s", sql)
	}
	sql = postHogHistogramSamplesSQL(cfg, 1000, 2000, []uint64{7}, aliases, matchers)
	for _, want := range []string{"histogram_bounds", "histogram_counts", "aggregation_temporality", "team_id = 42", "fromUnixTimestamp64Milli(1000", "fromUnixTimestamp64Milli(2000", "series_fingerprint IN (7)", "ORDER BY series_id, timestamp"} {
		if !strings.Contains(sql, want) {
			test.Fatalf("samples SQL missing %q: %s", want, sql)
		}
	}
	for _, notWant := range []string{"resource_attributes", "INNER JOIN", "selected_series", "metrics4_series"} {
		if strings.Contains(sql, notWant) {
			test.Fatalf("samples SQL must not carry labels via %q: %s", notWant, sql)
		}
	}
	for _, name := range []string{"test_duration_seconds_bucket", "test_duration_seconds_count", "test_duration_seconds_sum"} {
		if !postHogMaySelectHistogram([]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, name)}) {
			test.Fatalf("virtual selector %q not detected", name)
		}
	}
	if postHogMaySelectHistogram([]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "requests_total")}) {
		test.Fatal("ordinary exact metric must keep its existing query path")
	}
}

func TestPostHogHistogramRepeatedSamples(test *testing.T) {
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	sample := histogramTestSample()
	if err := builder.add(sample, postHogHistogramSuffixes); err != nil {
		test.Fatal(err)
	}
	initial := append([]*seriesMeta(nil), builder.series...)
	sample.timestamp = 2000
	sample.sum = 3
	sample.count = 4
	sample.counts = []uint64{1, 1, 2}
	if err := builder.add(sample, postHogHistogramSuffixes); err != nil {
		test.Fatal(err)
	}
	if !reflect.DeepEqual(initial, builder.series) || builder.samples != 10 {
		test.Fatalf("series changed or samples missing: %d series, %d samples", len(builder.series), builder.samples)
	}
	for _, meta := range builder.series {
		want := float64(3)
		if strings.HasSuffix(meta.metricName, "_count") {
			want = 4
		} else if strings.HasSuffix(meta.metricName, "_bucket") {
			want = map[string]float64{"0.5": 1, "1": 2, "+Inf": 4}[meta.labelMap["le"]]
		}
		if len(meta.samples) != 2 || meta.samples[1] != (samplePoint{t: 2000, v: want}) {
			test.Fatalf("incorrect repeated sample for %s: %v", meta.labels, meta.samples)
		}
		if meta.labelMap["region"] != "resource" || meta.labelMap["service_name"] != "api" {
			test.Fatalf("labels changed: %v", meta.labelMap)
		}
	}
}

func TestPostHogHistogramBoundSetsMergeByLabels(test *testing.T) {
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	complete := histogramTestSample()
	complete.id = 1
	complete.timestamp = 3000
	complete.sum, complete.count, complete.counts = 36, 30, []uint64{6, 9, 15}
	partial := histogramTestSample()
	partial.id = 2
	partial.timestamp = 2000
	partial.sum, partial.count, partial.bounds, partial.counts = 24, 20, []float64{0.5}, []uint64{4, 16}
	first := histogramTestSample()
	first.id = 1
	for _, sample := range []postHogHistogramSample{complete, first, partial} {
		if err := builder.add(sample, postHogHistogramSuffixes); err != nil {
			test.Fatal(err)
		}
	}
	for _, meta := range builder.series {
		sortSamples(meta.samples)
	}
	got := make(map[string][]samplePoint, len(builder.series))
	for _, meta := range builder.series {
		got[meta.metricName+"|"+meta.labelMap["le"]] = meta.samples
	}
	want := map[string][]samplePoint{
		"test_duration_seconds_bucket|0.5":  {{t: 1000, v: 2}, {t: 2000, v: 4}, {t: 3000, v: 6}},
		"test_duration_seconds_bucket|1":    {{t: 1000, v: 5}, {t: 3000, v: 15}},
		"test_duration_seconds_bucket|+Inf": {{t: 1000, v: 10}, {t: 2000, v: 20}, {t: 3000, v: 30}},
		"test_duration_seconds_count|":      {{t: 1000, v: 10}, {t: 2000, v: 20}, {t: 3000, v: 30}},
		"test_duration_seconds_sum|":        {{t: 1000, v: 12}, {t: 2000, v: 24}, {t: 3000, v: 36}},
	}
	if !reflect.DeepEqual(got, want) {
		test.Fatalf("bound sets did not merge into sorted series: %v", got)
	}
}

func TestPostHogHistogramSourceIdentity(test *testing.T) {
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	for index := 0; index < 3; index++ {
		sample := histogramTestSample()
		sample.id = uint64(index + 1)
		sample.timestamp += int64(index) * 1000
		if index == 1 {
			sample.resource["region"] = "other"
		}
		if err := builder.add(sample, []string{"_bucket"}); err != nil {
			test.Fatal(err)
		}
	}
	if len(builder.series) != 6 {
		test.Fatalf("got %d series, want 6", len(builder.series))
	}
	for _, meta := range builder.series {
		if meta.labelMap["region"] == "other" {
			if len(meta.samples) != 1 || meta.samples[0].t != 2000 {
				test.Fatalf("source labels mixed: %v", meta.samples)
			}
		} else if len(meta.samples) != 2 || meta.samples[0].t != 1000 || meta.samples[1].t != 3000 {
			test.Fatalf("identical labels did not merge: %v", meta.samples)
		}
	}
}

func TestPostHogHistogramBucketReappears(test *testing.T) {
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	for index := 0; index < 4; index++ {
		sample := histogramTestSample()
		sample.timestamp += int64(index) * 1000
		if index == 1 || index == 2 {
			sample.bounds = []float64{1}
			sample.counts = []uint64{5, 5}
		}
		if err := builder.add(sample, []string{"_bucket"}); err != nil {
			test.Fatal(err)
		}
	}
	if len(builder.series) != 3 {
		test.Fatalf("got %d series, want 3", len(builder.series))
	}
	for _, meta := range builder.series {
		if meta.labelMap["le"] == "0.5" {
			if len(meta.samples) != 3 || meta.samples[0] != (samplePoint{t: 1000, v: 2}) || meta.samples[1].t != 2000 || !isStaleSampleValue(meta.samples[1].v) || meta.samples[2] != (samplePoint{t: 4000, v: 2}) {
				test.Fatalf("incorrect bucket removal or return: %v", meta.samples)
			}
		} else if len(meta.samples) != 4 {
			test.Fatalf("unchanged bucket lost samples: %v", meta.samples)
		}
	}
}

// A row whose bucket counts do not fit its bounds is skipped by _bucket,
// _count and _sum alike, so ratios between them keep the same rows.
func TestPostHogHistogramMalformedRowSkippedForEverySuffix(test *testing.T) {
	malformed := histogramTestSample()
	malformed.counts = append(malformed.counts, 0)
	for _, suffix := range []string{"_bucket", "_count", "_sum"} {
		test.Run(suffix, func(test *testing.T) {
			exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds"+suffix)}
			builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
			if err := builder.add(malformed, []string{suffix}); err != nil {
				test.Fatalf("exact selector must skip the malformed row: %v", err)
			}
			if builder.skippedRows != 1 {
				test.Fatalf("skipped rows = %d, want 1", builder.skippedRows)
			}
			if len(builder.series) != 0 {
				test.Fatalf("malformed row produced %d series", len(builder.series))
			}
		})
	}
}

func TestPostHogHistogramExponentialRowKeepsCountAndSum(test *testing.T) {
	sample := histogramTestSample()
	sample.counts = append(sample.counts, 0)
	sample.exponential = true
	for _, suffix := range []string{"_count", "_sum"} {
		test.Run(suffix, func(test *testing.T) {
			exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds"+suffix)}
			builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
			if err := builder.add(sample, []string{suffix}); err != nil {
				test.Fatal(err)
			}
			if builder.skippedRows != 0 || len(builder.series) != 1 {
				test.Fatalf("skipped = %d, series = %d, want an exponential row kept", builder.skippedRows, len(builder.series))
			}
		})
	}
}

func TestPostHogHistogramExponentialRowRejectedForBuckets(test *testing.T) {
	sample := histogramTestSample()
	sample.counts = append(sample.counts, 0)
	sample.exponential = true
	exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds_bucket")}
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
	if err := builder.add(sample, []string{"_bucket"}); err != nil {
		test.Fatal(err)
	}
	if builder.skippedRows != 1 || len(builder.series) != 0 {
		test.Fatalf("skipped = %d, series = %d, want the exponential row skipped for _bucket", builder.skippedRows, len(builder.series))
	}
}

func TestPostHogHistogramNoBucketRowKeepsCountAndSum(test *testing.T) {
	sample := histogramTestSample()
	sample.bounds, sample.counts = nil, nil
	for _, suffix := range []string{"_count", "_sum"} {
		test.Run(suffix, func(test *testing.T) {
			exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds"+suffix)}
			builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
			if err := builder.add(sample, []string{suffix}); err != nil {
				test.Fatal(err)
			}
			if builder.skippedRows != 0 || len(builder.series) != 1 {
				test.Fatalf("skipped = %d, series = %d, want a bucketless row kept", builder.skippedRows, len(builder.series))
			}
		})
	}
}

func TestPostHogHistogramRepeatedSampleChecks(test *testing.T) {
	for _, testcase := range []struct {
		name string
		// row is true for a malformed row, which an exact selector skips
		// and counts instead of failing.
		row    bool
		change func(*postHogHistogramSample)
	}{
		{"temporality", false, func(sample *postHogHistogramSample) { sample.temporality = "delta" }},
		{"count", true, func(sample *postHogHistogramSample) { sample.count++ }},
		{"bounds", true, func(sample *postHogHistogramSample) { sample.bounds = []float64{1, 0.5} }},
		{"bucket counts", true, func(sample *postHogHistogramSample) { sample.counts = append(sample.counts, 0) }},
	} {
		test.Run(testcase.name, func(test *testing.T) {
			exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds_bucket")}
			builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
			sample := histogramTestSample()
			if err := builder.add(sample, []string{"_bucket"}); err != nil {
				test.Fatal(err)
			}
			testcase.change(&sample)
			sample.timestamp += 1000
			err := builder.add(sample, []string{"_bucket"})
			if !testcase.row {
				if err == nil {
					test.Fatal("invalid repeated sample accepted")
				}
				return
			}
			if err != nil || builder.skippedRows != 1 {
				test.Fatalf("malformed row: error %v, skipped %d; want it skipped and counted", err, builder.skippedRows)
			}
			for _, meta := range builder.series {
				if len(meta.samples) != 1 {
					test.Fatalf("malformed row added samples: %v", meta.samples)
				}
			}
		})
	}
	config := histogramTestConfig()
	config.MaxSamples = 4
	builder := newPostHogHistogramSeriesBuilder(config, nil, true)
	if err := builder.add(histogramTestSample(), []string{"_bucket"}); err != nil {
		test.Fatal(err)
	}
	if err := builder.add(histogramTestSample(), []string{"_bucket"}); err == nil || !strings.Contains(err.Error(), "sample limit") {
		test.Fatalf("repeated samples bypassed limit: %v", err)
	}
	config = histogramTestConfig()
	config.MaxSeries = 3
	builder = newPostHogHistogramSeriesBuilder(config, nil, true)
	sample := histogramTestSample()
	if err := builder.add(sample, []string{"_bucket"}); err != nil {
		test.Fatal(err)
	}
	sample.bounds = []float64{2}
	sample.counts = []uint64{1, 9}
	if err := builder.add(sample, []string{"_bucket"}); err == nil || !strings.Contains(err.Error(), "series limit") {
		test.Fatalf("new bucket bypassed series limit: %v", err)
	}
}

func TestPostHogHistogramSignedZeroBounds(test *testing.T) {
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	sample := histogramTestSample()
	sample.bounds = []float64{math.Copysign(0, -1)}
	sample.counts = []uint64{1, 9}
	if err := builder.add(sample, []string{"_bucket"}); err != nil {
		test.Fatal(err)
	}
	sample.timestamp = 2000
	sample.bounds = []float64{0}
	if err := builder.add(sample, []string{"_bucket"}); err != nil {
		test.Fatal(err)
	}
	if len(builder.series) != 3 {
		test.Fatalf("signed zero boundaries merged: %d series", len(builder.series))
	}
	for _, meta := range builder.series {
		if meta.labelMap["le"] == "-0" && (len(meta.samples) != 2 || !isStaleSampleValue(meta.samples[1].v)) {
			test.Fatalf("old signed zero bucket did not become stale: %v", meta.samples)
		}
	}
}

func BenchmarkPostHogHistogramSeriesBuilder(benchmark *testing.B) {
	for _, suffixes := range [][]string{{"_bucket"}, {"_count", "_sum"}, postHogHistogramSuffixes} {
		benchmark.Run(strings.Join(suffixes, ""), func(benchmark *testing.B) {
			config := histogramTestConfig()
			config.MaxSeries = 1000
			config.MaxSamples = 0
			var samples []postHogHistogramSample
			for source := 0; source < 32; source++ {
				for step := 0; step < 128; step++ {
					sample := histogramTestSample()
					sample.id = uint64(source)
					sample.attributes["instance"] = strconv.Itoa(source)
					sample.timestamp += int64(step) * 1000
					samples = append(samples, sample)
				}
			}
			benchmark.ReportAllocs()
			benchmark.ResetTimer()
			for iteration := 0; iteration < benchmark.N; iteration++ {
				builder := newPostHogHistogramSeriesBuilder(config, nil, true)
				for _, sample := range samples {
					if err := builder.add(sample, suffixes); err != nil {
						benchmark.Fatal(err)
					}
				}
			}
		})
	}
}

func TestPostHogHistogramInvalidSourcesSkippedForBroadSelectors(test *testing.T) {
	invalid := histogramTestSample()
	invalid.id = 2
	invalid.metricName = "test_broken_seconds"
	invalid.count = 11
	unspecified := histogramTestSample()
	unspecified.id = 3
	unspecified.metricName = "test_unspecified_seconds"
	unspecified.temporality = "unspecified"
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, "test_.*")}, true)
	for _, sample := range []postHogHistogramSample{invalid, unspecified, invalid, histogramTestSample()} {
		if err := builder.add(sample, []string{"_bucket", "_count"}); err != nil {
			test.Fatalf("broad selector must skip invalid histogram %q: %v", sample.metricName, err)
		}
	}
	if len(builder.skipped) != 2 {
		test.Fatalf("skipped sources = %d, want the invalid and the unspecified histogram", len(builder.skipped))
	}
	for _, meta := range builder.series {
		if name := meta.labelMap[labels.MetricName]; !strings.HasPrefix(name, "test_duration_seconds") {
			test.Fatalf("invalid histogram produced series %q", name)
		}
	}
	if len(builder.series) != 4 {
		test.Fatalf("valid histogram produced %d series, want three buckets and a count", len(builder.series))
	}
	if builder.skippedRows != 2 {
		test.Fatalf("skipped rows = %d, want the two malformed rows", builder.skippedRows)
	}
	strict := newPostHogHistogramSeriesBuilder(histogramTestConfig(), []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_unspecified_seconds_bucket")}, true)
	if err := strict.add(unspecified, []string{"_bucket"}); err == nil || !strings.Contains(err.Error(), "aggregation temporality") {
		test.Fatalf("exact selector must report the invalid histogram: %v", err)
	}
}

func TestPostHogHistogramDiscoveryAndExistenceSQL(test *testing.T) {
	cfg := histogramTestConfig()
	aliases := []postHogHistogramAlias{{baseName: "test_duration_seconds", suffix: "_bucket"}}
	sql := postHogHistogramBoundsSQL(cfg, 1000, 2000, "series_fingerprint IN (SELECT id FROM series_ids)", aliases, nil)
	for _, want := range []string{"SELECT DISTINCT series_fingerprint", "arrayWithConstant(length(histogram_bounds) + 1, toUInt64(0))", "series_fingerprint IN (SELECT id FROM series_ids)", "team_id = 42", "ORDER BY series_id"} {
		if !strings.Contains(sql, want) {
			test.Fatalf("bounds SQL missing %q: %s", want, sql)
		}
	}
	for _, notWant := range []string{"histogram_counts", "toUnixTimestamp64Milli", "ORDER BY series_id, timestamp"} {
		if strings.Contains(sql, notWant) {
			test.Fatalf("bounds SQL must not read samples via %q: %s", notWant, sql)
		}
	}
	sql = postHogHistogramSourceExistsSQL(cfg, 1000, 2000, aliases[0])
	if want := "SELECT 1 FROM `test`.`metrics4_series` WHERE team_id = 42 AND time_bucket >= toStartOfHour(" + chTimeMillis(1000) + ") AND time_bucket <= toStartOfHour(" + chTimeMillis(2000) + ") AND metric_name = 'test_duration_seconds' AND metric_type = 'histogram' LIMIT 1"; sql != want {
		test.Fatalf("bucket existence SQL = %s, want %s", sql, want)
	}
	sql = postHogHistogramSourceExistsSQL(cfg, 1000, 2000, postHogHistogramAlias{baseName: "test_duration_seconds", suffix: "_count"})
	if !strings.Contains(sql, "metric_type IN ('histogram', 'exponential_histogram')") {
		test.Fatalf("count existence SQL must accept exponential histograms: %s", sql)
	}
}

func TestMergePostHogHistogramSeries(test *testing.T) {
	series := func(name, le string, samples ...samplePoint) *seriesMeta {
		labelMap := map[string]string{labels.MetricName: name, "service_name": "api"}
		if le != "" {
			labelMap["le"] = le
		}
		set := labels.FromMap(labelMap)
		return &seriesMeta{id: set.Hash(), metricName: name, labelMap: labelMap, labels: set, samples: samples}
	}
	stale := math.Float64frombits(promvalue.StaleNaN)
	real := []*seriesMeta{
		series("duration_bucket", "1", samplePoint{t: 2000, v: 8}),
		series("duration_bucket", "+Inf", samplePoint{t: 2000, v: 10}),
		series("duration_count", "", samplePoint{t: 2000, v: 10}),
	}
	virtual := []*seriesMeta{
		series("duration_bucket", "1", samplePoint{t: 1000, v: 5}, samplePoint{t: 2000, v: stale}, samplePoint{t: 3000, v: 12}),
		series("duration_bucket", "+Inf", samplePoint{t: 1000, v: 6}, samplePoint{t: 3000, v: 15}),
		series("duration_sum", "", samplePoint{t: 1000, v: 3}, samplePoint{t: 3000, v: 9}),
	}
	merged, err := mergePostHogHistogramSeries(real, virtual, true)
	if err != nil {
		test.Fatal(err)
	}
	got := make(map[string][]samplePoint, len(merged))
	for _, meta := range merged {
		got[meta.labels.String()] = meta.samples
	}
	want := map[string][]samplePoint{
		real[0].labels.String():    {{t: 1000, v: 5}, {t: 2000, v: 8}, {t: 3000, v: 12}},
		real[1].labels.String():    {{t: 1000, v: 6}, {t: 2000, v: 10}, {t: 3000, v: 15}},
		real[2].labels.String():    {{t: 2000, v: 10}},
		virtual[2].labels.String(): {{t: 1000, v: 3}, {t: 3000, v: 9}},
	}
	if len(merged) != len(want) || !reflect.DeepEqual(got, want) {
		test.Fatalf("merged series = %v, want %v", got, want)
	}
	if only, _ := mergePostHogHistogramSeries(nil, virtual, true); len(only) != len(virtual) {
		test.Fatalf("virtual only = %d series", len(only))
	}
	if only, _ := mergePostHogHistogramSeries(real, nil, true); len(only) != len(real) {
		test.Fatalf("real only = %d series", len(only))
	}
	unsorted := mergeSamplesPreferFirst([]samplePoint{{t: 3000, v: 3}, {t: 1000, v: 1}}, []samplePoint{{t: 2000, v: 2}, {t: 1000, v: 9}})
	if !reflect.DeepEqual(unsorted, []samplePoint{{t: 1000, v: 1}, {t: 2000, v: 2}, {t: 3000, v: 3}}) {
		test.Fatalf("unsorted merge = %v", unsorted)
	}
}

func TestMergePostHogHistogramSeriesDelta(test *testing.T) {
	series := func(name string, delta bool, samples ...samplePoint) *seriesMeta {
		labelMap := map[string]string{labels.MetricName: name, "service_name": "api"}
		set := labels.FromMap(labelMap)
		return &seriesMeta{id: set.Hash(), metricName: name, labelMap: labelMap, labels: set, samples: samples, delta: delta}
	}
	stored := func() []*seriesMeta {
		return []*seriesMeta{series("duration_count", false, samplePoint{t: 2000, v: 100})}
	}
	virtual := func() []*seriesMeta {
		return []*seriesMeta{series("duration_count", true, samplePoint{t: 1000, v: 10}, samplePoint{t: 3000, v: 20}), series("duration_sum", true, samplePoint{t: 1000, v: 5})}
	}
	if _, err := mergePostHogHistogramSeries(stored(), virtual(), true); err == nil || !strings.Contains(err.Error(), "stored series") {
		test.Fatalf("exact selector merged a stored series into a delta series: %v", err)
	}
	merged, err := mergePostHogHistogramSeries(stored(), virtual(), false)
	if err != nil {
		test.Fatalf("broad selector must skip the delta series: %v", err)
	}
	got := make(map[string][]samplePoint, len(merged))
	for _, meta := range merged {
		got[meta.metricName] = meta.samples
	}
	want := map[string][]samplePoint{"duration_count": {{t: 2000, v: 100}}, "duration_sum": {{t: 1000, v: 5}}}
	if !reflect.DeepEqual(got, want) {
		test.Fatalf("broad selector kept %v, want %v", got, want)
	}
}

func deltaHistogramTestSample(id uint64, timestamp int64, counts ...uint64) postHogHistogramSample {
	sample := histogramTestSample()
	sample.id, sample.timestamp, sample.temporality = id, timestamp, "delta"
	sample.counts = counts
	sample.count = 0
	for _, count := range counts {
		sample.count += count
	}
	sample.sum = float64(sample.count) / 2
	return sample
}

func histogramSeriesByName(series []*seriesMeta) map[string][]samplePoint {
	result := make(map[string][]samplePoint, len(series))
	for _, meta := range series {
		result[meta.metricName+"|"+meta.labelMap["le"]] = meta.samples
	}
	return result
}

func TestPostHogHistogramDeltaRunningTotal(test *testing.T) {
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	// Sources 1 and 2 carry the same labels, so they build the same series.
	// Source 2 arrives after source 1, so its points arrive out of time
	// order. Its first point shares a timestamp with source 1.
	for _, sample := range []postHogHistogramSample{
		deltaHistogramTestSample(1, 1000, 1, 1, 2),
		deltaHistogramTestSample(1, 3000, 2, 0, 0),
		deltaHistogramTestSample(2, 1000, 0, 1, 1),
		deltaHistogramTestSample(2, 2000, 1, 2, 3),
	} {
		if err := builder.add(sample, postHogHistogramSuffixes); err != nil {
			test.Fatal(err)
		}
	}
	series := builder.finish()
	// Samples are the points as sent, with points that share a timestamp
	// summed. deltaTotals is their running total.
	got := histogramSeriesByName(series)
	want := map[string][]samplePoint{
		"test_duration_seconds_bucket|0.5":  {{t: 1000, v: 1}, {t: 2000, v: 1}, {t: 3000, v: 2}},
		"test_duration_seconds_bucket|1":    {{t: 1000, v: 3}, {t: 2000, v: 3}, {t: 3000, v: 2}},
		"test_duration_seconds_bucket|+Inf": {{t: 1000, v: 6}, {t: 2000, v: 6}, {t: 3000, v: 2}},
		"test_duration_seconds_count|":      {{t: 1000, v: 6}, {t: 2000, v: 6}, {t: 3000, v: 2}},
		"test_duration_seconds_sum|":        {{t: 1000, v: 3}, {t: 2000, v: 3}, {t: 3000, v: 1}},
	}
	if !reflect.DeepEqual(got, want) {
		test.Fatalf("delta samples = %v, want %v", got, want)
	}
	totals := make(map[string][]samplePoint, len(series))
	for _, meta := range series {
		totals[meta.metricName+"|"+meta.labelMap["le"]] = meta.deltaTotals
	}
	wantTotals := map[string][]samplePoint{
		"test_duration_seconds_bucket|0.5":  {{t: 1000, v: 1}, {t: 2000, v: 2}, {t: 3000, v: 4}},
		"test_duration_seconds_bucket|1":    {{t: 1000, v: 3}, {t: 2000, v: 6}, {t: 3000, v: 8}},
		"test_duration_seconds_bucket|+Inf": {{t: 1000, v: 6}, {t: 2000, v: 12}, {t: 3000, v: 14}},
		"test_duration_seconds_count|":      {{t: 1000, v: 6}, {t: 2000, v: 12}, {t: 3000, v: 14}},
		"test_duration_seconds_sum|":        {{t: 1000, v: 3}, {t: 2000, v: 6}, {t: 3000, v: 7}},
	}
	if !reflect.DeepEqual(totals, wantTotals) {
		test.Fatalf("delta running totals = %v, want %v", totals, wantTotals)
	}
}

func TestPostHogHistogramDeltaBucketRemoval(test *testing.T) {
	withoutHalf := func(timestamp int64) postHogHistogramSample {
		sample := deltaHistogramTestSample(1, timestamp, 1, 1)
		sample.bounds = []float64{1}
		return sample
	}
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	// Source 1 removes le="0.5" at 2000 and again at 5000. At 5000, source 2
	// reports le="0.5" with the same labels, so that point keeps a value.
	for _, sample := range []postHogHistogramSample{
		deltaHistogramTestSample(1, 1000, 1, 1, 1),
		withoutHalf(2000),
		deltaHistogramTestSample(1, 4000, 2, 0, 0),
		withoutHalf(5000),
		deltaHistogramTestSample(2, 5000, 3, 0, 0),
	} {
		if err := builder.add(sample, []string{"_bucket"}); err != nil {
			test.Fatal(err)
		}
	}
	got := histogramSeriesByName(builder.finish())["test_duration_seconds_bucket|0.5"]
	if len(got) != 4 || got[0] != (samplePoint{t: 1000, v: 1}) || got[1].t != 2000 || !isStaleSampleValue(got[1].v) || got[2] != (samplePoint{t: 4000, v: 2}) || got[3] != (samplePoint{t: 5000, v: 3}) {
		test.Fatalf("removed delta bucket = %v", got)
	}
}

func TestPostHogHistogramMixedTemporality(test *testing.T) {
	exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds_count")}
	for _, testcase := range []struct {
		name   string
		second postHogHistogramSample
	}{
		{"one source", deltaHistogramTestSample(1, 2000, 2, 3, 5)},
		{"two sources with one label set", deltaHistogramTestSample(2, 2000, 2, 3, 5)},
	} {
		test.Run(testcase.name, func(test *testing.T) {
			strict := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
			if err := strict.add(histogramTestSample(), []string{"_count"}); err != nil {
				test.Fatal(err)
			}
			if err := strict.add(testcase.second, []string{"_count"}); err == nil || !strings.Contains(err.Error(), "mixes delta and cumulative") {
				test.Fatalf("exact selector accepted mixed temporality: %v", err)
			}
			later := histogramTestSample()
			later.timestamp, later.count, later.counts = 3000, 15, []uint64{3, 4, 8}
			broad := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
			for _, sample := range []postHogHistogramSample{histogramTestSample(), testcase.second, later} {
				if err := broad.add(sample, []string{"_count"}); err != nil {
					test.Fatalf("broad selector must skip the mixed sample: %v", err)
				}
			}
			if got := histogramSeriesByName(broad.finish())["test_duration_seconds_count|"]; !reflect.DeepEqual(got, []samplePoint{{t: 1000, v: 10}, {t: 3000, v: 15}}) {
				test.Fatalf("broad selector kept %v, want only the cumulative points", got)
			}
		})
	}
	test.Run("skipped delta source keeps its later cumulative points", func(test *testing.T) {
		later := histogramTestSample()
		later.id, later.timestamp, later.count, later.counts = 2, 3000, 15, []uint64{3, 4, 8}
		broad := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
		for _, sample := range []postHogHistogramSample{histogramTestSample(), deltaHistogramTestSample(2, 2000, 2, 3, 5), later} {
			if err := broad.add(sample, []string{"_count"}); err != nil {
				test.Fatalf("broad selector must skip the mixed sample: %v", err)
			}
		}
		if got := histogramSeriesByName(broad.finish())["test_duration_seconds_count|"]; !reflect.DeepEqual(got, []samplePoint{{t: 1000, v: 10}, {t: 3000, v: 15}}) {
			test.Fatalf("broad selector kept %v, want the cumulative points of both sources", got)
		}
	})
	test.Run("bucket bound only the delta source has", func(test *testing.T) {
		second := deltaHistogramTestSample(2, 2000, 1, 1)
		second.bounds = []float64{2}
		broad := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
		for _, sample := range []postHogHistogramSample{histogramTestSample(), second} {
			if err := broad.add(sample, []string{"_bucket"}); err != nil {
				test.Fatalf("broad selector must skip the mixed sample: %v", err)
			}
		}
		if got, kept := histogramSeriesByName(broad.finish())["test_duration_seconds_bucket|2"]; kept {
			test.Fatalf("broad selector kept %v from the skipped delta source", got)
		}
	})
	// The generated le label replaces an input attribute named le. These
	// sources therefore build the same bucket series.
	test.Run("sources that differ only in an le attribute", func(test *testing.T) {
		second := deltaHistogramTestSample(2, 2000, 2, 3, 5)
		second.attributes = map[string]string{"region": "metric", "le": "original"}
		exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds_bucket")}
		strict := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
		if err := strict.add(histogramTestSample(), []string{"_bucket"}); err != nil {
			test.Fatal(err)
		}
		if err := strict.add(second, []string{"_bucket"}); err == nil || !strings.Contains(err.Error(), "mixes delta and cumulative") {
			test.Fatalf("exact selector accepted mixed temporality: %v", err)
		}
		// Count and sum series keep the input le attribute. These sources
		// therefore build separate count series.
		totals := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
		for _, sample := range []postHogHistogramSample{histogramTestSample(), second} {
			if err := totals.add(sample, []string{"_count"}); err != nil {
				test.Fatalf("separate count series refused: %v", err)
			}
		}
		if series := totals.finish(); len(series) != 2 {
			test.Fatalf("count series = %d, want one per source", len(series))
		}
	})
}

func TestPostHogHistogramDeltaNaNSum(test *testing.T) {
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), nil, true)
	nan := deltaHistogramTestSample(1, 2000, 1, 1, 2)
	nan.sum = math.NaN()
	// Source 2 shares the labels of source 1. At 3000 its NaN sum shares a
	// timestamp with a finite sum from source 1.
	nanAtThree := deltaHistogramTestSample(2, 3000, 1, 1, 2)
	nanAtThree.sum = math.NaN()
	for _, sample := range []postHogHistogramSample{
		deltaHistogramTestSample(1, 1000, 1, 1, 2),
		nan,
		deltaHistogramTestSample(1, 3000, 2, 0, 0),
		nanAtThree,
		deltaHistogramTestSample(1, 4000, 2, 0, 0),
	} {
		if err := builder.add(sample, []string{"_sum"}); err != nil {
			test.Fatal(err)
		}
	}
	got := histogramSeriesByName(builder.finish())["test_duration_seconds_sum|"]
	if len(got) != 4 || got[0] != (samplePoint{t: 1000, v: 2}) || got[1].t != 2000 || !math.IsNaN(got[1].v) || isStaleSampleValue(got[1].v) || got[2] != (samplePoint{t: 3000, v: 1}) || got[3] != (samplePoint{t: 4000, v: 1}) {
		test.Fatalf("delta sum with NaN = %v", got)
	}
}

// A broad selector reads _bucket, _count and _sum of a row in one call. A row
// the _bucket read rejects because it has no buckets still gives its _count
// and _sum.
func TestPostHogHistogramBucketlessRowKeepsCountAndSum(test *testing.T) {
	sample := histogramTestSample()
	sample.bounds, sample.counts = nil, nil
	broad := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, "test_duration_seconds_.*")}
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), broad, true)
	if err := builder.add(sample, []string{"_bucket", "_count", "_sum"}); err != nil {
		test.Fatal(err)
	}
	var names []string
	for _, meta := range builder.series {
		names = append(names, meta.labels.Get(labels.MetricName))
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"test_duration_seconds_count", "test_duration_seconds_sum"}) {
		test.Fatalf("series = %v, want _count and _sum", names)
	}
}

// An exact _bucket selector over a histogram stored without buckets returns no
// series instead of failing the query.
func TestPostHogHistogramBucketlessRowHasNoBucketSeries(test *testing.T) {
	sample := histogramTestSample()
	sample.bounds, sample.counts = nil, nil
	exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds_bucket")}
	builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
	if err := builder.add(sample, []string{"_bucket"}); err != nil {
		test.Fatal(err)
	}
	if len(builder.series) != 0 {
		test.Fatalf("series = %d, want none", len(builder.series))
	}
}

// Capture's stale row (StaleNaN sum, zero counts) is a well-formed row: it
// ends every component series with a stale marker and is never skipped.
func TestPostHogHistogramStaleRowEndsEverySuffix(test *testing.T) {
	live := histogramTestSample()
	stale := histogramTestSample()
	stale.timestamp += 1000
	stale.sum, stale.count = math.Float64frombits(promvalue.StaleNaN), 0
	stale.counts = make([]uint64, len(live.counts))
	for _, suffix := range []string{"_bucket", "_count", "_sum"} {
		test.Run(suffix, func(test *testing.T) {
			exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "test_duration_seconds"+suffix)}
			builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), exact, true)
			for _, sample := range []postHogHistogramSample{live, stale} {
				if err := builder.add(sample, []string{suffix}); err != nil {
					test.Fatal(err)
				}
			}
			if len(builder.skipped) != 0 || len(builder.series) == 0 {
				test.Fatalf("skipped sources = %d, series = %d", len(builder.skipped), len(builder.series))
			}
			for _, meta := range builder.series {
				if len(meta.samples) != 2 || isStaleSampleValue(meta.samples[0].v) || !isStaleSampleValue(meta.samples[1].v) {
					test.Fatalf("%s: %v, want a point then a stale marker", meta.labels, meta.samples)
				}
			}
		})
	}
}

// A broad selector reads _bucket, _count and _sum of a row in one call. An
// exponential row, which the _bucket read rejects, still gives its _count and
// _sum and counts as skipped once. A row stored without buckets has no _bucket
// series and is not skipped.
func TestPostHogHistogramRejectedBucketsKeepCountAndSum(test *testing.T) {
	exponential := histogramTestSample()
	exponential.counts = append(exponential.counts, 0)
	exponential.exponential = true
	bucketless := histogramTestSample()
	bucketless.bounds, bucketless.counts = nil, nil
	for name, sample := range map[string]postHogHistogramSample{"exponential": exponential, "bucketless": bucketless} {
		wantSkipped := int64(0)
		if sample.exponential {
			wantSkipped = 1
		}
		test.Run(name, func(test *testing.T) {
			broad := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, "test_duration_seconds_.*")}
			builder := newPostHogHistogramSeriesBuilder(histogramTestConfig(), broad, true)
			if err := builder.add(sample, []string{"_bucket", "_count", "_sum"}); err != nil {
				test.Fatal(err)
			}
			var names []string
			for _, meta := range builder.series {
				names = append(names, meta.labels.Get(labels.MetricName))
			}
			slices.Sort(names)
			if builder.skippedRows != wantSkipped || !slices.Equal(names, []string{"test_duration_seconds_count", "test_duration_seconds_sum"}) {
				test.Fatalf("skipped rows = %d, series = %v, want %d and _count, _sum", builder.skippedRows, names, wantSkipped)
			}
		})
	}
}
