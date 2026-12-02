package snuffle

import (
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
)

const (
	windowE2EReset = "snuffle_e2e_window_reset_total"
	// windowE2EBase is on the minute, so 60 s steps from it are step aligned.
	windowE2EBase = int64(1_700_400_000_000)
)

// assertRangeWindowRollups checks that the rollup of a window adds the
// differences of that window only. It runs with the range pushdown and with
// the Prometheus engine, which must agree.
func assertRangeWindowRollups(t *testing.T, cfg Config) {
	t.Helper()
	// Samples keep their irregular times, as from an external writer.
	cfg.RemoteWriteInterval = 0
	engineCfg := cfg
	engineCfg.RangePushdown = false
	for index, pathCfg := range []Config{cfg, engineCfg} {
		name := map[bool]string{true: "pushdown", false: "engine"}[pathCfg.RangePushdown]
		mux := http.NewServeMux()
		newServer(pathCfg).routes(mux)
		api := httptest.NewServer(mux)
		defer api.Close()
		if index == 0 {
			postRemoteWrite(t, api.URL, windowE2EWriteRequest())
		}
		get := func(t *testing.T, query string, start, end time.Duration, step time.Duration) map[int64]float64 {
			t.Helper()
			seconds := func(offset time.Duration) string {
				return strconv.FormatFloat(float64(windowE2EBase+offset.Milliseconds())/1000, 'f', -1, 64)
			}
			data := apiGet[queryDataDTO](t, api.URL, "/api/v1/query_range", url.Values{
				"query": {query}, "start": {seconds(start)}, "end": {seconds(end)}, "step": {strconv.FormatFloat(step.Seconds(), 'f', -1, 64)},
			})
			points := map[int64]float64{}
			for _, series := range data.Result {
				for _, sample := range series.Values {
					value, err := strconv.ParseFloat(sampleString(sample), 64)
					if err != nil {
						t.Fatal(err)
					}
					points[int64(math.Round(sample[0].(float64)*1000))-windowE2EBase] = value
				}
			}
			return points
		}

		// A counter resets from 1e16 to zero and then adds one a minute. The
		// increase of a window after the reset is the sum of its own
		// differences. A sum over the whole series would lose them: 1e16 + 1
		// is 1e16 in a float64.
		t.Run(name+" window after a large reset", func(t *testing.T) {
			for query, want := range map[string]float64{
				`sum(increase(` + windowE2EReset + `[5m]))`: 5,
				`sum(rate(` + windowE2EReset + `[5m]))`:     5.0 / 300,
				`sum(delta(` + windowE2EReset + `[5m]))`:    5,
			} {
				points := get(t, query, 12*time.Minute, 18*time.Minute, time.Minute)
				if len(points) != 7 {
					t.Fatalf("%s: %d points, want 7: %v", query, len(points), points)
				}
				for offset, got := range points {
					if math.Abs(got-want) > 1e-9 {
						t.Fatalf("%s at %s: %v, want %v", query, time.Duration(offset)*time.Millisecond, got, want)
					}
				}
			}
		})
	}
}

func windowE2EWriteRequest() *prompb.WriteRequest {
	series := func(metric string, samples ...prompb.Sample) prompb.TimeSeries {
		return prompb.TimeSeries{Labels: []prompb.Label{
			{Name: labels.MetricName, Value: metric},
			{Name: "job", Value: "api"},
		}, Samples: samples}
	}
	var reset []prompb.Sample
	for minute := range 21 {
		value := 1e16 + float64(minute)*2000
		if minute >= 6 {
			value = float64(minute - 6)
		}
		reset = append(reset, prompb.Sample{Timestamp: windowE2EBase + int64(minute)*60_000, Value: value})
	}
	return &prompb.WriteRequest{Timeseries: []prompb.TimeSeries{series(windowE2EReset, reset...)}}
}
