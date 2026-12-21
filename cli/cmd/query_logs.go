package cmd

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/getsynq/dwhsupport/cli/internal/output"
	"github.com/getsynq/dwhsupport/querylogs"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/pkg/errors"
	"github.com/spf13/cobra"
)

var (
	flagQueryLogsSince     string
	flagQueryLogsUntil     string
	flagQueryLogsLimit     int
	flagQueryLogsObfuscate string
)

// obfuscationModes maps the --obfuscate values to the obfuscation modes.
var obfuscationModes = map[string]querylogs.ObfuscationMode{
	"none":            querylogs.ObfuscationNone,
	"redact-literals": querylogs.ObfuscationRedactLiterals,
	"remove-query":    querylogs.ObfuscationRemoveQuery,
}

var queryLogsCmd = &cobra.Command{
	Use:     "query-logs",
	Aliases: []string{"query-history", "querylogs"},
	Short:   "List the queries the warehouse ran in a time range, from its query history",
	Long: `List the queries the warehouse ran, read from its query history: when each
ran, who ran it, its type and status, its SQL, and the tables it read and wrote
when the warehouse reports them.

The range is --since to --until. Both take an RFC3339 timestamp or a duration
before now, such as 1h or 7d. The defaults are the last hour.

The query history usually needs more access than the catalog. On BigQuery it
needs bigquery.jobs.listAll on the project (roles/bigquery.resourceViewer). On
Snowflake it needs the SNOWFLAKE database (IMPORTED PRIVILEGES). A refused read
fails with the warehouse's permission error, so you can use this command to
check a grant. A dialect without a query history reports so and prints nothing.

--limit stops the read after that many queries (0 reads all of them). The scope
filter does not apply here: a query can touch tables in and out of scope.`,
	Example: "  dwhctl query-logs --config conn.yaml\n" +
		"  dwhctl query-logs -c conn.yaml --since 24h --limit 0 -o json\n" +
		"  dwhctl query-logs -c conn.yaml --since 2026-01-02T00:00:00Z --until 2026-01-02T01:00:00Z --wide\n" +
		"  dwhctl query-logs -c conn.yaml --obfuscate redact-literals",
	RunE: func(cmd *cobra.Command, _ []string) error {
		from, to, err := queryLogsRange(flagQueryLogsSince, flagQueryLogsUntil, time.Now().UTC())
		if err != nil {
			return err
		}
		mode, ok := obfuscationModes[flagQueryLogsObfuscate]
		if !ok {
			return errors.Errorf("invalid --obfuscate %q: want none, redact-literals or remove-query", flagQueryLogsObfuscate)
		}
		obfuscator, err := querylogs.NewQueryObfuscator(mode)
		if err != nil {
			return err
		}
		if flagQueryLogsLimit < 0 {
			return errors.Errorf("invalid --limit %d: want 0 or more", flagQueryLogsLimit)
		}

		return withScrapper(cmd, func(ctx context.Context, s scrapper.Scrapper) error {
			provider, ok := scrapper.As[querylogs.QueryLogsProvider](s)
			if !ok {
				return emitListErr("query logs", queryLogColumns, []*queryLogRow(nil), scrapper.ErrUnsupported)
			}
			rows, truncated, err := readQueryLogs(ctx, provider, from, to, obfuscator, flagQueryLogsLimit)
			if err != nil {
				return emitListErr("query logs", queryLogColumns, []*queryLogRow(nil), err)
			}
			fmt.Fprintf(output.ErrOut, "query logs: %s .. %s\n", from.Format(time.RFC3339), to.Format(time.RFC3339))
			if truncated {
				fmt.Fprintf(output.ErrOut, "query logs: stopped at --limit %d, there are more\n", flagQueryLogsLimit)
			}
			return emitList("query logs", rows, queryLogColumns)
		})
	},
}

// queryLogsRange turns --since and --until into the range to read. An empty
// --until is now.
func queryLogsRange(since, until string, now time.Time) (time.Time, time.Time, error) {
	from, err := parseTimeFlag("--since", since, now)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	to := now
	if until != "" {
		if to, err = parseTimeFlag("--until", until, now); err != nil {
			return time.Time{}, time.Time{}, err
		}
	}
	if !from.Before(to) {
		return time.Time{}, time.Time{}, errors.Errorf("--since (%s) must be before --until (%s)",
			from.Format(time.RFC3339), to.Format(time.RFC3339))
	}
	return from, to, nil
}

// parseTimeFlag reads an RFC3339 timestamp, or a duration before now such as
// 1h or 7d.
func parseTimeFlag(flag, s string, now time.Time) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), nil
	}
	if d, err := parseDuration(s); err == nil {
		return now.Add(-d), nil
	}
	return time.Time{}, errors.Errorf("invalid %s %q: want an RFC3339 timestamp or a duration like 1h or 7d", flag, s)
}

// readQueryLogs reads the query logs of the range, at most limit of them when
// limit is above 0. It reports whether it stopped at the limit.
func readQueryLogs(
	ctx context.Context,
	provider querylogs.QueryLogsProvider,
	from, to time.Time,
	obfuscator querylogs.QueryObfuscator,
	limit int,
) ([]*queryLogRow, bool, error) {
	iter, err := provider.FetchQueryLogs(ctx, from, to, obfuscator)
	if err != nil {
		return nil, false, err
	}
	defer iter.Close()

	var rows []*queryLogRow
	for {
		log, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			return rows, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		if limit > 0 && len(rows) == limit {
			return rows, true, nil
		}
		rows = append(rows, newQueryLogRow(log))
	}
}

// queryLogRow is one query log as the CLI prints it.
type queryLogRow struct {
	CreatedAt           time.Time      `json:"created_at"`
	StartedAt           *time.Time     `json:"started_at,omitempty"`
	FinishedAt          *time.Time     `json:"finished_at,omitempty"`
	DurationMs          *int64         `json:"duration_ms,omitempty"`
	QueryID             string         `json:"query_id"`
	QueryType           string         `json:"query_type"`
	Status              string         `json:"status"`
	User                string         `json:"user,omitempty"`
	Role                string         `json:"role,omitempty"`
	Instance            string         `json:"instance,omitempty"`
	Database            string         `json:"database,omitempty"`
	Schema              string         `json:"schema,omitempty"`
	Warehouse           string         `json:"warehouse,omitempty"`
	Cluster             string         `json:"cluster,omitempty"`
	SessionID           *string        `json:"session_id,omitempty"`
	NormalizedQueryHash *string        `json:"normalized_query_hash,omitempty"`
	SQL                 string         `json:"sql"`
	SQLObfuscation      string         `json:"sql_obfuscation"`
	IsTruncated         bool           `json:"is_truncated"`
	InputTables         []string       `json:"input_tables,omitempty"`
	OutputTables        []string       `json:"output_tables,omitempty"`
	CompleteLineage     bool           `json:"complete_native_lineage"`
	Metadata            map[string]any `json:"metadata,omitempty"`
}

var obfuscationModeNames = map[querylogs.ObfuscationMode]string{
	querylogs.ObfuscationNone:           "none",
	querylogs.ObfuscationRedactLiterals: "redact-literals",
	querylogs.ObfuscationRemoveQuery:    "remove-query",
}

func newQueryLogRow(log *querylogs.QueryLog) *queryLogRow {
	row := &queryLogRow{
		CreatedAt:           log.CreatedAt,
		StartedAt:           log.StartedAt,
		FinishedAt:          log.FinishedAt,
		QueryID:             log.QueryID,
		QueryType:           log.QueryType,
		Status:              log.Status,
		SessionID:           log.SessionID,
		NormalizedQueryHash: log.NormalizedQueryHash,
		SQL:                 log.SQL,
		SQLObfuscation:      obfuscationModeNames[log.SqlObfuscationMode],
		IsTruncated:         log.IsTruncated,
		CompleteLineage:     log.HasCompleteNativeLineage,
	}
	if log.StartedAt != nil && log.FinishedAt != nil {
		ms := log.FinishedAt.Sub(*log.StartedAt).Milliseconds()
		row.DurationMs = &ms
	}
	if c := log.DwhContext; c != nil {
		row.User, row.Role, row.Instance = c.User, c.Role, c.Instance
		row.Database, row.Schema, row.Warehouse, row.Cluster = c.Database, c.Schema, c.Warehouse, c.Cluster
	}
	if l := log.NativeLineage; l != nil {
		row.InputTables = fqnStrings(l.InputTables)
		row.OutputTables = fqnStrings(l.OutputTables)
	}
	if log.Metadata != nil {
		row.Metadata = log.Metadata.AsMap()
	}
	return row
}

// fqnStrings writes each table as database.schema.table, with the instance in
// front when the warehouse names one.
func fqnStrings(fqns []scrapper.DwhFqn) []string {
	if len(fqns) == 0 {
		return nil
	}
	out := make([]string, 0, len(fqns))
	for _, f := range fqns {
		name := f.DatabaseName + "." + f.SchemaName + "." + f.ObjectName
		if f.InstanceName != "" {
			name = f.InstanceName + "." + name
		}
		out = append(out, name)
	}
	return out
}

var queryLogColumns = output.Columns{
	{Header: "created_at", Path: ".created_at", Default: true},
	{Header: "user", Path: ".user", Default: true},
	{Header: "query_type", Path: ".query_type", Default: true},
	{Header: "status", Path: ".status", Default: true},
	{Header: "duration_ms", Path: ".duration_ms", Default: true},
	{Header: "sql", Path: ".sql", Default: true},
	{Header: "query_id", Path: ".query_id", Default: false},
	{Header: "started_at", Path: ".started_at", Default: false},
	{Header: "finished_at", Path: ".finished_at", Default: false},
	{Header: "role", Path: ".role", Default: false},
	{Header: "instance", Path: ".instance", Default: false},
	{Header: "database", Path: ".database", Default: false},
	{Header: "schema", Path: ".schema", Default: false},
	{Header: "warehouse", Path: ".warehouse", Default: false},
	{Header: "cluster", Path: ".cluster", Default: false},
	{Header: "session_id", Path: ".session_id", Default: false},
	{Header: "normalized_query_hash", Path: ".normalized_query_hash", Default: false},
	{Header: "sql_obfuscation", Path: ".sql_obfuscation", Default: false},
	{Header: "is_truncated", Path: ".is_truncated", Default: false},
	{Header: "input_tables", Path: ".input_tables", Default: false},
	{Header: "output_tables", Path: ".output_tables", Default: false},
	{Header: "complete_native_lineage", Path: ".complete_native_lineage", Default: false},
	{Header: "metadata", Path: ".metadata", Default: false},
}

func init() {
	queryLogsCmd.Flags().StringVar(&flagQueryLogsSince, "since", "1h", "start of the range: an RFC3339 timestamp or a duration before now (1h, 7d)")
	queryLogsCmd.Flags().StringVar(&flagQueryLogsUntil, "until", "", "end of the range: an RFC3339 timestamp or a duration before now (default now)")
	queryLogsCmd.Flags().IntVar(&flagQueryLogsLimit, "limit", 1000, "stop after this many queries (0 reads all of them)")
	queryLogsCmd.Flags().
		StringVar(&flagQueryLogsObfuscate, "obfuscate", "none", "how to obfuscate the SQL: none, redact-literals or remove-query")
	rootCmd.AddCommand(queryLogsCmd)
}
