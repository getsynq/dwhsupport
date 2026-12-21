package cmd

import (
	"context"
	"strings"
	"time"

	"github.com/getsynq/dwhsupport/cli/internal/output"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/pkg/errors"
	"github.com/spf13/cobra"
)

var (
	flagTableChangesSince string
	flagTableChangesUntil string
	flagTableChangesLimit int
)

var tableChangesCmd = &cobra.Command{
	Use:     "table-changes DATABASE.SCHEMA.TABLE",
	Aliases: []string{"table-history", "change-history"},
	Short:   "List the recent writes to one table, newest first",
	Long: `List the writes to one table in a time range, newest first: when each was
committed, the warehouse's version of it, the operation and the rows it inserted,
updated and deleted, when the warehouse reports them.

The timestamp of a write is the one to use for a time-travel query of the table
as it was before or after it. The range is --since to --until, each an RFC3339
timestamp or a duration before now. A dialect without a change history reports
so and prints nothing.`,
	Example: "  dwhctl table-changes analytics.public.orders --config conn.yaml\n" +
		"  dwhctl table-changes my-project.sales.orders -c conn.yaml --since 30d --limit 20 -o json",
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		fqn, err := parseTableFqn(args[0])
		if err != nil {
			return err
		}
		from, to, err := queryLogsRange(flagTableChangesSince, flagTableChangesUntil, time.Now().UTC())
		if err != nil {
			return err
		}
		if flagTableChangesLimit < 1 {
			return errors.Errorf("invalid --limit %d: want 1 or more", flagTableChangesLimit)
		}
		return withScrapper(cmd, func(ctx context.Context, s scrapper.Scrapper) error {
			provider, ok := scrapper.As[scrapper.TableChangeHistoryProvider](s)
			if !ok {
				return emitListErr("table changes", tableChangeColumns, []*tableChangeRow(nil), scrapper.ErrUnsupported)
			}
			events, err := provider.FetchTableChangeHistory(ctx, fqn, from, to, flagTableChangesLimit)
			if err != nil {
				return emitListErr("table changes", tableChangeColumns, []*tableChangeRow(nil), err)
			}
			rows := make([]*tableChangeRow, 0, len(events))
			for _, e := range events {
				rows = append(rows, &tableChangeRow{
					Timestamp:    e.Timestamp,
					Version:      e.Version,
					Operation:    e.Operation,
					RowsInserted: e.RowsInserted,
					RowsUpdated:  e.RowsUpdated,
					RowsDeleted:  e.RowsDeleted,
				})
			}
			return emitList("table changes", rows, tableChangeColumns)
		})
	},
}

// parseTableFqn reads a database.schema.table name. The table part keeps any
// dots after the second one.
func parseTableFqn(s string) (scrapper.DwhFqn, error) {
	parts := strings.SplitN(s, ".", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return scrapper.DwhFqn{}, errors.Errorf("invalid table %q: want database.schema.table", s)
	}
	return scrapper.DwhFqn{DatabaseName: parts[0], SchemaName: parts[1], ObjectName: parts[2]}, nil
}

// tableChangeRow is one write to a table as the CLI prints it.
type tableChangeRow struct {
	Timestamp    time.Time `json:"timestamp"`
	Version      string    `json:"version,omitempty"`
	Operation    string    `json:"operation"`
	RowsInserted *int64    `json:"rows_inserted,omitempty"`
	RowsUpdated  *int64    `json:"rows_updated,omitempty"`
	RowsDeleted  *int64    `json:"rows_deleted,omitempty"`
}

var tableChangeColumns = output.Columns{
	{Header: "timestamp", Path: ".timestamp", Default: true},
	{Header: "operation", Path: ".operation", Default: true},
	{Header: "rows_inserted", Path: ".rows_inserted", Default: true},
	{Header: "rows_updated", Path: ".rows_updated", Default: true},
	{Header: "rows_deleted", Path: ".rows_deleted", Default: true},
	{Header: "version", Path: ".version", Default: false},
}

func init() {
	tableChangesCmd.Flags().
		StringVar(&flagTableChangesSince, "since", "7d", "start of the range: an RFC3339 timestamp or a duration before now (1h, 7d)")
	tableChangesCmd.Flags().
		StringVar(&flagTableChangesUntil, "until", "", "end of the range: an RFC3339 timestamp or a duration before now (default now)")
	tableChangesCmd.Flags().IntVar(&flagTableChangesLimit, "limit", 100, "the most writes to list")
	rootCmd.AddCommand(tableChangesCmd)
}
