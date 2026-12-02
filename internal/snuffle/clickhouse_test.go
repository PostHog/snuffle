package snuffle

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// busyConn rejects its first `busy` queries the way ClickHouse does when a
// user is over max_concurrent_queries_for_user, then runs them.
type busyConn struct {
	driver.Conn
	busy  int32
	err   error
	calls atomic.Int32
	sql   []string
}

func (c *busyConn) Query(_ context.Context, sql string, _ ...any) (driver.Rows, error) {
	c.sql = append(c.sql, sql)
	if c.calls.Add(1) <= c.busy {
		if c.err != nil {
			return nil, c.err
		}
		return nil, &clickhouse.Exception{Code: 202, Name: "TOO_MANY_SIMULTANEOUS_QUERIES", Message: "Too many simultaneous queries for user default"}
	}
	return emptyRows{}, nil
}

func (c *busyConn) Close() error { return nil }

func withBusyConn(t *testing.T, conn *busyConn) *ClickHouseClient {
	t.Helper()
	previousOpen, previousBackoff := openClickHouse, clickHouseBusyBackoff
	openClickHouse = func(Config, string, string) (clickhouse.Conn, error) { return conn, nil }
	clickHouseBusyBackoff = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	t.Cleanup(func() { openClickHouse, clickHouseBusyBackoff = previousOpen, previousBackoff })
	return NewClickHouseClient(Config{})
}

// ENG-007: a query rejected for too many simultaneous queries never started,
// so it is retried instead of failing the request.
func TestQueryRowsRetriesTooManySimultaneousQueries(t *testing.T) {
	conn := &busyConn{busy: 2}
	client := withBusyConn(t, conn)
	if err := client.QueryRows(context.Background(), "SELECT 1", func(clickHouseRow) error { return nil }); err != nil {
		t.Fatalf("QueryRows returned %v, want success after retries", err)
	}
	if got := conn.calls.Load(); got != 3 {
		t.Fatalf("queries sent = %d, want 3", got)
	}
}

func TestQueryRowsGivesUpWhenClickHouseStaysBusy(t *testing.T) {
	conn := &busyConn{busy: 100}
	client := withBusyConn(t, conn)
	err := client.QueryRows(context.Background(), "SELECT 1", func(clickHouseRow) error { return nil })
	var exception *clickhouse.Exception
	if !errors.As(err, &exception) || exception.Code != 202 {
		t.Fatalf("QueryRows returned %v, want the ClickHouse 202 error", err)
	}
	if got := conn.calls.Load(); got != 4 {
		t.Fatalf("queries sent = %d, want 4 (one try and three retries)", got)
	}
}

func TestQueryRowsDoesNotRetryOtherErrors(t *testing.T) {
	conn := &busyConn{busy: 1, err: &clickhouse.Exception{Code: 241, Name: "MEMORY_LIMIT_EXCEEDED"}}
	client := withBusyConn(t, conn)
	if err := client.QueryRows(context.Background(), "SELECT 1", func(clickHouseRow) error { return nil }); err == nil {
		t.Fatal("QueryRows succeeded, want the memory limit error")
	}
	if got := conn.calls.Load(); got != 1 {
		t.Fatalf("queries sent = %d, want 1", got)
	}
}

func TestQueryRowsStopsRetryingWhenTheRequestEnds(t *testing.T) {
	conn := &busyConn{busy: 100}
	client := withBusyConn(t, conn)
	clickHouseBusyBackoff = []time.Duration{time.Hour}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := client.QueryRows(ctx, "SELECT 1", func(clickHouseRow) error { return nil }); err == nil {
		t.Fatal("QueryRows succeeded, want an error")
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("QueryRows waited %s after the request ended", elapsed)
	}
}

// A server older than query_plan_max_limit_for_top_k_optimization rejects it
// as UNKNOWN_SETTING; the raw log query is rerun without it instead of failing.
func TestQueryRowsRetriesWithoutUnknownTopKSetting(t *testing.T) {
	conn := &busyConn{busy: 1, err: &clickhouse.Exception{Code: 115, Name: "UNKNOWN_SETTING"}}
	client := withBusyConn(t, conn)
	sql := "SELECT 1 ORDER BY timestamp DESC, observed_ns DESC LIMIT 50" + logQLTopKSetting
	if err := client.QueryRows(context.Background(), sql, func(clickHouseRow) error { return nil }); err != nil {
		t.Fatalf("QueryRows returned %v, want success without the setting", err)
	}
	if len(conn.sql) != 2 || conn.sql[1] != "SELECT 1 ORDER BY timestamp DESC, observed_ns DESC LIMIT 50" {
		t.Fatalf("queries sent = %q, want the original and then one without the setting", conn.sql)
	}
	conn = &busyConn{busy: 1, err: &clickhouse.Exception{Code: 115, Name: "UNKNOWN_SETTING"}}
	client = withBusyConn(t, conn)
	if err := client.QueryRows(context.Background(), "SELECT 1 SETTINGS other = 1", func(clickHouseRow) error { return nil }); err == nil || len(conn.sql) != 1 {
		t.Fatalf("other unknown settings: err=%v queries=%q, want the error after one query", err, conn.sql)
	}
}

// Only ClickHouse or Snuffle failing counts as error: a client that went away,
// a query that ran out of time and a query over a limit have their own status.
func TestClickHouseQueryStatus(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		ctx  context.Context
		err  error
		want string
	}{
		{context.Background(), nil, "ok"},
		{context.Background(), context.Canceled, "canceled"},
		{canceled, errors.New("read: connection reset by peer"), "canceled"},
		{context.Background(), fmt.Errorf("query: %w", context.DeadlineExceeded), "timeout"},
		{context.Background(), &clickhouse.Exception{Code: 159, Name: "TIMEOUT_EXCEEDED"}, "timeout"},
		{context.Background(), seriesLimitError(100), "limit"},
		{context.Background(), fmt.Errorf("handle clickhouse query row 3: %w", errors.New("histogram sample limit exceeded (1000); shorten the time range or tighten matchers")), "limit"},
		{context.Background(), &clickhouse.Exception{Code: 241, Name: "MEMORY_LIMIT_EXCEEDED"}, "error"},
		{context.Background(), errors.New("dial tcp: connection refused"), "error"},
	} {
		if got := clickHouseQueryStatus(tc.ctx, tc.err); got != tc.want {
			t.Errorf("clickHouseQueryStatus(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
