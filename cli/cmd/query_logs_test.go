package cmd

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/getsynq/dwhsupport/querylogs"
	"github.com/getsynq/dwhsupport/scrapper"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestQueryLogsRange(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	from, to, err := queryLogsRange("1h", "", now)
	if err != nil || !from.Equal(now.Add(-time.Hour)) || !to.Equal(now) {
		t.Fatalf("default range: %v %v %v", from, to, err)
	}
	from, to, err = queryLogsRange("2026-01-01T00:00:00Z", "1d", now)
	if err != nil || from.Day() != 1 || !to.Equal(now.Add(-24*time.Hour)) {
		t.Fatalf("timestamp and duration: %v %v %v", from, to, err)
	}
	if _, _, err := queryLogsRange("1h", "2h", now); err == nil {
		t.Fatal("expected an error when --since is after --until")
	}
	if _, _, err := queryLogsRange("yesterday", "", now); err == nil {
		t.Fatal("expected an error for an invalid --since")
	}
}

type fakeQueryLogs struct {
	logs []*querylogs.QueryLog
}

func (f *fakeQueryLogs) FetchQueryLogs(context.Context, time.Time, time.Time, querylogs.QueryObfuscator) (querylogs.QueryLogIterator, error) {
	return &fakeIterator{logs: f.logs}, nil
}

type fakeIterator struct {
	logs []*querylogs.QueryLog
}

func (it *fakeIterator) Next(context.Context) (*querylogs.QueryLog, error) {
	if len(it.logs) == 0 {
		return nil, io.EOF
	}
	log := it.logs[0]
	it.logs = it.logs[1:]
	return log, nil
}

func (it *fakeIterator) Close() error { return nil }

func TestReadQueryLogsLimit(t *testing.T) {
	provider := &fakeQueryLogs{logs: []*querylogs.QueryLog{{QueryID: "a"}, {QueryID: "b"}, {QueryID: "c"}}}
	obfuscator, err := querylogs.NewQueryObfuscator(querylogs.ObfuscationNone)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		limit     int
		rows      int
		truncated bool
	}{
		{limit: 0, rows: 3},
		{limit: 3, rows: 3},
		{limit: 2, rows: 2, truncated: true},
	}
	for _, c := range cases {
		provider := &fakeQueryLogs{logs: provider.logs}
		rows, truncated, err := readQueryLogs(t.Context(), provider, time.Time{}, time.Now(), obfuscator, c.limit)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != c.rows || truncated != c.truncated {
			t.Errorf("limit %d: %d rows, truncated %v; want %d rows, truncated %v", c.limit, len(rows), truncated, c.rows, c.truncated)
		}
	}
}

func TestNewQueryLogRow(t *testing.T) {
	started := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	finished := started.Add(1500 * time.Millisecond)
	meta, err := structpb.NewStruct(map[string]any{"bytes": 10.0})
	if err != nil {
		t.Fatal(err)
	}
	row := newQueryLogRow(&querylogs.QueryLog{
		CreatedAt:          finished,
		StartedAt:          &started,
		FinishedAt:         &finished,
		QueryID:            "job_1",
		SQL:                "SELECT ?",
		SqlObfuscationMode: querylogs.ObfuscationRedactLiterals,
		DwhContext:         &querylogs.DwhContext{User: "svc@example.com", Database: "proj"},
		NativeLineage: &querylogs.NativeLineage{
			InputTables:  []scrapper.DwhFqn{{DatabaseName: "proj", SchemaName: "ds", ObjectName: "src"}},
			OutputTables: []scrapper.DwhFqn{{InstanceName: "inst", DatabaseName: "proj", SchemaName: "ds", ObjectName: "dst"}},
		},
		Metadata: meta,
	})

	if row.DurationMs == nil || *row.DurationMs != 1500 {
		t.Errorf("duration_ms = %v", row.DurationMs)
	}
	if row.User != "svc@example.com" || row.Database != "proj" {
		t.Errorf("context not copied: %+v", row)
	}
	if row.SQLObfuscation != "redact-literals" {
		t.Errorf("sql_obfuscation = %q", row.SQLObfuscation)
	}
	if len(row.InputTables) != 1 || row.InputTables[0] != "proj.ds.src" {
		t.Errorf("input_tables = %v", row.InputTables)
	}
	if len(row.OutputTables) != 1 || row.OutputTables[0] != "inst.proj.ds.dst" {
		t.Errorf("output_tables = %v", row.OutputTables)
	}
	if row.Metadata["bytes"] != 10.0 {
		t.Errorf("metadata = %v", row.Metadata)
	}

	empty := newQueryLogRow(&querylogs.QueryLog{QueryID: "q"})
	if empty.DurationMs != nil || empty.InputTables != nil || empty.Metadata != nil {
		t.Errorf("a log without times, lineage or metadata: %+v", empty)
	}
}

func TestParseTableFqn(t *testing.T) {
	fqn, err := parseTableFqn("proj.ds.events.2026")
	if err != nil || fqn.DatabaseName != "proj" || fqn.SchemaName != "ds" || fqn.ObjectName != "events.2026" {
		t.Fatalf("parseTableFqn: %+v %v", fqn, err)
	}
	for _, bad := range []string{"", "proj", "proj.ds", "proj..t", ".ds.t"} {
		if _, err := parseTableFqn(bad); err == nil {
			t.Errorf("parseTableFqn(%q): expected an error", bad)
		}
	}
}

// Providers read the query history in different orders. dwhctl prints the newest
// queries first, and --limit keeps the newest ones, whatever the provider order.
func TestReadQueryLogsKeepsTheNewest(t *testing.T) {
	base := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	at := func(m int) time.Time { return base.Add(time.Duration(m) * time.Minute) }
	logs := []*querylogs.QueryLog{
		{QueryID: "2", CreatedAt: at(2)},
		{QueryID: "0", CreatedAt: at(0)},
		{QueryID: "3", CreatedAt: at(3)},
		{QueryID: "1", CreatedAt: at(1)},
	}
	obfuscator, err := querylogs.NewQueryObfuscator(querylogs.ObfuscationNone)
	if err != nil {
		t.Fatal(err)
	}

	for limit, want := range map[int]string{0: "3210", 2: "32", 4: "3210"} {
		rows, _, err := readQueryLogs(t.Context(), &fakeQueryLogs{logs: logs}, time.Time{}, time.Now(), obfuscator, limit)
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		for _, r := range rows {
			got += r.QueryID
		}
		if got != want {
			t.Errorf("limit %d: got %s, want %s", limit, got, want)
		}
	}
}
