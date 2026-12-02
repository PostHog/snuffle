package snuffle

import (
	"fmt"
	"math"
	"net/url"
	"strconv"
	"testing"

	"github.com/prometheus/prometheus/prompb"
)

const nanFlagMetric = "snuffle_e2e_flag_eval_seconds_bucket"

// nanFlagSeries returns classic histograms shaped like flag evaluation timing:
// flags a, b and c see observations every 15 s, d stops observing after
// 1699999950 and e never observes. Samples run from 1699999410 to 1700000370.
func nanFlagSeries() []prompb.TimeSeries {
	bounds := []string{"0.005", "0.05", "0.5", "+Inf"}
	observations := map[string]func(k int) [4]int{
		"a": func(k int) [4]int { return [4]int{k % 2, 1 + k%3, 1 + k%2, 1} },
		"b": func(k int) [4]int { return [4]int{0, 2, k % 4, 1} },
		"c": func(k int) [4]int { return [4]int{1, 0, 1, k % 3} },
		"d": func(k int) [4]int {
			if k > 36 {
				return [4]int{}
			}
			return [4]int{1, k % 2, 2, 0}
		},
		"e": func(int) [4]int { return [4]int{} },
	}
	var series []prompb.TimeSeries
	for flag, observe := range observations {
		samples := make([][]prompb.Sample, len(bounds))
		totals := [4]int{3, 2, 3, 1}
		for k := 0; k <= 64; k++ {
			if k > 0 {
				for index, count := range observe(k) {
					totals[index] += count
				}
			}
			cumulative := 0
			for index := range bounds {
				cumulative += totals[index]
				samples[index] = append(samples[index], prompb.Sample{Timestamp: (1699999410 + int64(k)*15) * 1000, Value: float64(cumulative)})
			}
		}
		for index, bound := range bounds {
			series = append(series, prompb.TimeSeries{Labels: []prompb.Label{
				{Name: "__name__", Value: nanFlagMetric},
				{Name: "flag", Value: flag},
				{Name: "le", Value: bound},
			}, Samples: samples[index]})
		}
	}
	return series
}

// assertNaNSkipped checks aggregations over per-series quantiles where some
// series have no observations in the window (ENG-051): VictoriaMetrics gives
// those series no value, so the aggregations skip them. Expected values are
// VictoriaMetrics (Docker, victoriametrics/victoria-metrics:latest) on the same
// samples, at 1700000010 to 1700000370 every 60 s; NaN marks a step without a
// point. The instant query at 1700000370 gives the last step.
func assertNaNSkipped(t *testing.T, baseURL string) {
	t.Helper()
	postRemoteWrite(t, baseURL, &prompb.WriteRequest{Timeseries: nanFlagSeries()})
	nan := math.NaN()
	quantiles := `histogram_quantile(0.5, rate(` + nanFlagMetric + `[5m]))`
	a := []float64{0.05750000000000005, 0.049451219512195124, 0.05, 0.05750000000000005, 0.049451219512195124, 0.05, 0.05750000000000005}
	b := []float64{0.12499999999999999, 0.12499999999999999, 0.12499999999999999, 0.12499999999999999, 0.12499999999999999, 0.12499999999999999, 0.12499999999999999}
	c := []float64{0.26375, 0.28625000000000006, 0.275, 0.26375, 0.28625000000000006, 0.275, 0.26375}
	d := []float64{0.10625000000000001, 0.10625000000000004, 0.10625000000000001, 0.10625000000000001, nan, nan, nan}
	for _, check := range []struct {
		query string
		// want holds the values of each series by its flag label.
		want map[string][]float64
	}{
		{quantiles, map[string][]float64{"a": a, "b": b, "c": c, "d": d}},
		{`avg(` + quantiles + `)`, map[string][]float64{"": {0.138125, 0.1417378048780488, 0.1390625, 0.138125, 0.15356707317073173, 0.15, 0.14875000000000002}}},
		{`sum(` + quantiles + `)`, map[string][]float64{"": {0.5525, 0.5669512195121952, 0.55625, 0.5525, 0.46070121951219517, 0.45, 0.44625000000000004}}},
		{`min(` + quantiles + `)`, map[string][]float64{"": a}},
		{`max(` + quantiles + `)`, map[string][]float64{"": c}},
		{`count(` + quantiles + `)`, map[string][]float64{"": {4, 4, 4, 4, 3, 3, 3}}},
		{`quantile(0.5, ` + quantiles + `)`, map[string][]float64{"": {0.115625, 0.115625, 0.115625, 0.115625, 0.12499999999999999, 0.12499999999999999, 0.12499999999999999}}},
		{`stddev(` + quantiles + `)`, map[string][]float64{"": {0.07660011830930809, 0.08794902896657247, 0.08319487194983836, 0.07660011830930809, 0.09876056521467924, 0.09354143466934854, 0.08585962380537195}}},
		{`topk_avg(2, ` + quantiles + `)`, map[string][]float64{"b": b, "c": c}},
		{quantiles + ` or label_set(vector(7), "flag", "e")`, map[string][]float64{"a": a, "b": b, "c": c, "d": d, "e": {7, 7, 7, 7, 7, 7, 7}}},
		// The fast paths compute x / scalar in ClickHouse; 0/0 is NaN there.
		{`count(` + nanFlagMetric + ` * 0 / 0)`, map[string][]float64{}},
		{`count(` + nanFlagMetric + ` / 0)`, map[string][]float64{"": {20, 20, 20, 20, 20, 20, 20}}},
	} {
		t.Run(check.query, func(t *testing.T) {
			ranged, errText := queryOrError(t, baseURL, "/api/v1/query_range", url.Values{"query": {check.query}, "start": {"1700000010"}, "end": {"1700000370"}, "step": {"60"}})
			if errText != "" {
				t.Fatalf("range: %s", errText)
			}
			instant, errText := queryOrError(t, baseURL, "/api/v1/query", url.Values{"query": {check.query}, "time": {"1700000370"}})
			if errText != "" {
				t.Fatalf("instant: %s", errText)
			}
			got, gotInstant := map[string][]float64{}, map[string][]float64{}
			for _, result := range ranged.Result {
				values := []float64{nan, nan, nan, nan, nan, nan, nan}
				for _, point := range result.Values {
					step := (int(point[0].(float64)) - 1700000010) / 60
					values[step], _ = strconv.ParseFloat(point[1].(string), 64)
				}
				got[result.Metric["flag"]] = values
			}
			for _, result := range instant.Result {
				value, _ := strconv.ParseFloat(result.Value[1].(string), 64)
				gotInstant[result.Metric["flag"]] = []float64{value}
			}
			wantInstant := map[string][]float64{}
			for flag, values := range check.want {
				if last := values[len(values)-1]; !math.IsNaN(last) {
					wantInstant[flag] = []float64{last}
				}
			}
			assertNaNSkippedValues(t, "range", got, check.want)
			assertNaNSkippedValues(t, "instant", gotInstant, wantInstant)
		})
	}
}

func assertNaNSkippedValues(t *testing.T, name string, got, want map[string][]float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: series %v, want %v", name, got, want)
	}
	for flag, values := range want {
		if len(got[flag]) != len(values) {
			t.Fatalf("%s: flag %q = %v, want %v", name, flag, got[flag], values)
		}
		for step, value := range values {
			gotValue := got[flag][step]
			if math.IsNaN(value) != math.IsNaN(gotValue) || math.Abs(gotValue-value) > 1e-12 {
				t.Fatalf("%s: flag %q = %v, want %v", name, flag, fmt.Sprint(got[flag]), fmt.Sprint(values))
			}
		}
	}
}
