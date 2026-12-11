package snuffle

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql/parser"
)

func nativeRangeTestConfig() Config {
	return Config{
		SchemaLayout:              "current",
		CHDatabase:                "test",
		SamplesTable:              "metrics_samples",
		SeriesTable:               "metrics_series",
		LabelIndexTable:           "metrics_label_index",
		MaxSeries:                 100,
		TeamID:                    42,
		LookbackDelta:             5 * time.Minute,
		RangePushdown:             true,
		RangePushdownMaxExpansion: 100,
	}
}

// nativeRangeTestPlan plans a query as tryNativeRangeGroups does and returns
// the plan's common table expressions.
func nativeRangeTestPlan(t *testing.T, query string) (string, bool) {
	t.Helper()
	step := 15 * time.Second
	start := time.UnixMilli(1_700_000_000_000)
	end := start.Add(time.Hour)
	prepared, err := prepareMetricsQLQuery(query, step, 5*time.Minute, start, end)
	if err != nil {
		t.Fatal(err)
	}
	expr, err := parser.NewParser(parser.Options{}).ParseExpr(prepared.query)
	if err != nil {
		t.Fatalf("parse %q: %v", prepared.query, err)
	}
	p := nativeRangePlan{cfg: nativeRangeTestConfig(), start: start.UnixMilli(), end: end.UnixMilli(), step: step.Milliseconds()}
	if _, ok := p.expression(expr); !ok {
		return "", false
	}
	return strings.Join(p.ctes, "\n"), true
}

// rollupScans counts the rollups in a plan: each reads the samples table once
// for its selected series.
func rollupScans(sql string) int {
	return strings.Count(sql, "AS sample_value FROM `test`.`metrics_samples`")
}

func TestNativeRangeUnionMergesEquivalentBranches(t *testing.T) {
	for _, query := range []string{
		`max by (topic, group) (lag{topic="a",group="x"} or lag{topic="b",group="y"} or lag{topic="c",group="z"})`,
		`sum by (topic, group) (increase(offset{topic="a",group="x"}[5m]) / 5 or increase(offset{topic="b",group="y"}[5m]) / 5)`,
		`lag{topic="a"} or lag{topic="b"}`,
		`max(max_over_time(lag{topic="a"}[2m]) or max_over_time(lag{topic="b"}[2m]))`,
	} {
		t.Run(query, func(t *testing.T) {
			sql, ok := nativeRangeTestPlan(t, query)
			if !ok {
				t.Fatal("not planned")
			}
			if got := rollupScans(sql); got != 1 {
				t.Fatalf("rollup scans = %d, want 1:\n%s", got, sql)
			}
			if strings.Contains(sql, "min(priority)") {
				t.Fatalf("merged union still deduplicates branches:\n%s", sql)
			}
		})
	}
}

func TestNativeRangeUnionSelectsEveryBranchOnce(t *testing.T) {
	sql, ok := nativeRangeTestPlan(t, `max by (topic, group) (lag{topic="a",group="x"} or lag{topic="b",group="y"})`)
	if !ok {
		t.Fatal("not planned")
	}
	for _, want := range []string{"'topic', 'a'", "'group', 'x'", "'topic', 'b'", "'group', 'y'", "metric_name = 'lag'"} {
		if !strings.Contains(sql, want) {
			t.Fatalf("plan lacks %s:\n%s", want, sql)
		}
	}
	// The series selection must keep each branch's matchers paired: a series
	// with topic="a" and group="y" matches neither branch.
	if !strings.Contains(sql, "groupBitOr(mr.match_bit) = full_mask") {
		t.Fatalf("plan does not require a branch's complete matcher set:\n%s", sql)
	}
}

func TestNativeRangeUnionKeepsBranchesThatDiffer(t *testing.T) {
	for _, tc := range []struct {
		query string
		scans int
	}{
		// different metrics can collide once a rollup drops __name__
		{`sum(rate(a{job="x"}[1m]) or rate(b{job="x"}[1m]))`, 2},
		{`sum(rate(lag{job="x"}[1m]) or rate(lag{job="y"}[2m]))`, 2},
		{`sum(rate(lag{job="x"}[1m]) or increase(lag{job="y"}[1m]))`, 2},
		{`sum(lag{job="x"} * 2 or lag{job="y"})`, 2},
		{`sum(lag{job="x"} or lag{job="y"} offset 1m)`, 2},
	} {
		t.Run(tc.query, func(t *testing.T) {
			sql, ok := nativeRangeTestPlan(t, tc.query)
			if !ok {
				t.Fatal("not planned")
			}
			if got := rollupScans(sql); got != tc.scans {
				t.Fatalf("rollup scans = %d, want %d:\n%s", got, tc.scans, sql)
			}
			if !strings.Contains(sql, "min(priority)") {
				t.Fatalf("union without merge must deduplicate branches:\n%s", sql)
			}
		})
	}
}

// nativeRangeSelectedSeries returns the merged plan's series selection, the
// first common table expression.
func nativeRangeSelectedSeries(t *testing.T, query string) string {
	t.Helper()
	sql, ok := nativeRangeTestPlan(t, query)
	if !ok {
		t.Fatal("not planned")
	}
	if got := rollupScans(sql); got != 1 {
		t.Fatalf("rollup scans = %d, want 1:\n%s", got, sql)
	}
	return strings.SplitN(sql, "\n", 2)[0]
}

func TestNativeRangeUnionCountsOnlyActiveSeries(t *testing.T) {
	// Series without samples in the window must not count toward the series
	// limit: each branch alone had the whole limit before the merge.
	active := "id IN (SELECT id FROM `test`.`metrics_samples` WHERE team_id = 42 AND timestamp >= "
	for _, query := range []string{
		`sum(lag{job="a"} or lag{job="b"})`,
		`sum(lag{job="a",topic="x"} or lag{job="b",topic="y"})`,
		`sum(lag{job=~"a.*"} or lag{job="b"})`,
	} {
		t.Run(query, func(t *testing.T) {
			selected := nativeRangeSelectedSeries(t, query)
			if !strings.Contains(selected, active) {
				t.Fatalf("series selection does not keep only active series:\n%s", selected)
			}
		})
	}
}

func TestNativeRangeUnionLimitsWholeUnion(t *testing.T) {
	// ClickHouse binds `a UNION DISTINCT b LIMIT n` to b alone, so the union
	// must be one query before the plan appends its LIMIT.
	selected := nativeRangeSelectedSeries(t, `sum(lag{job=~"a.*"} or lag{job="b"})`)
	union := strings.Index(selected, "SELECT * FROM (SELECT")
	limit := strings.LastIndex(selected, " LIMIT 100")
	if union < 0 || !strings.Contains(selected, " UNION DISTINCT ") || limit < 0 {
		t.Fatalf("series selection is not one wrapped union:\n%s", selected)
	}
	// LIMIT must sit at the wrapping SELECT's nesting depth, not inside an arm.
	depth := 0
	for _, r := range selected[union:limit] {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		}
	}
	if depth != 0 {
		t.Fatalf("LIMIT is not on the wrapped union (depth %d):\n%s", depth, selected)
	}
}
