package fabric

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/getsynq/dwhsupport/lazy"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
)

// grantsScrapper is a scrapper of the seed workspace with FetchLastLoadTime
// on, and the fake that records its SQL.
func grantsScrapper(t *testing.T, routes ...[]fakeRoute) (*FabricScrapper, *fakeFabric) {
	sc, fake := newFakeFabricScrapper(t, routes...)
	reader := seedWorkspace(t).reader(t)
	sc.deltaLog = lazy.New(func() (*deltaLogReader, error) { return reader, nil })
	sc.conf.FetchLastLoadTime = true
	return sc, fake
}

func countQueries(fake *fakeFabric) []string {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	return lo.Filter(fake.seen, func(q string, _ int) bool { return strings.Contains(q, "AS row_count") })
}

func TestQueryTableMetricsCountsOnlyTheTablesItMaySelect(t *testing.T) {
	sc, fake := grantsScrapper(t,
		databasesRoute("sales"),
		metricsRoutesWithGrants("sales",
			listedTable{schema: "sales", table: "orders", canSelect: true},
			listedTable{schema: "dbo", table: "empty", canSelect: false},
			listedTable{schema: "sales", table: "gone", canSelect: false},
		),
	)

	rows, err := sc.QueryTableMetrics(scrapper.WithIncompleteResults(context.Background()), time.Time{})

	incomplete, ok := scrapper.AsIncomplete(err)
	require.True(t, ok, "%v", err)
	require.Len(t, incomplete.Omissions, 2)
	for _, o := range incomplete.Omissions {
		require.Equal(t, "sales", o.Database)
		require.Equal(t, scrapper.OmittedMetrics, o.Part)
		require.True(t, sc.IsPermissionError(o.Err), "a missing SELECT is a refused grant: %v", o.Err)
	}
	require.Equal(t, []string{"sales.dbo.empty", "sales.sales.gone"},
		lo.Map(incomplete.Omissions, func(o scrapper.Omission, _ int) string { return o.Scope() }))

	queries := countQueries(fake)
	require.Len(t, queries, 1)
	require.Contains(t, queries[0], "[sales].[sales].[orders]")
	require.NotContains(t, queries[0], "[empty]", "a table it may not SELECT is not counted")
	require.NotContains(t, queries[0], "[gone]")

	byTable := lo.KeyBy(rows, func(r *scrapper.TableMetricsRow) string { return r.Database + "." + r.Schema + "." + r.Table })
	require.Len(t, byTable, 2)
	require.NotNil(t, byTable["sales.sales.orders"].RowCount)
	require.Equal(t, t0.Add(2*time.Hour), *byTable["sales.sales.orders"].UpdatedAt)
	// dbo.empty has a Delta log, so its last change stays without SELECT.
	require.Nil(t, byTable["sales.dbo.empty"].RowCount)
	require.Equal(t, t0.Add(4*time.Hour), *byTable["sales.dbo.empty"].UpdatedAt)
	require.Equal(t, sc.conf.Host, byTable["sales.dbo.empty"].Instance)
	// sales.gone has no Delta log and no row count, so it has no row.
	require.NotContains(t, byTable, "sales.sales.gone")
}

func TestQueryTableMetricsWithNoSelectAtAllCountsNothing(t *testing.T) {
	sc, fake := grantsScrapper(t,
		databasesRoute("sales"),
		metricsRoutesWithGrants("sales", listedTable{schema: "sales", table: "gone", canSelect: false}),
	)

	rows, err := sc.QueryTableMetrics(scrapper.WithIncompleteResults(context.Background()), time.Time{})

	incomplete, ok := scrapper.AsIncomplete(err)
	require.True(t, ok, "a missing SELECT is no failure of the fetch: %v", err)
	require.Len(t, incomplete.Omissions, 1)
	require.Empty(t, rows)
	require.Empty(t, countQueries(fake), "no COUNT_BIG(*) is sent")
}

func TestQueryTableMetricsWithoutAskingFailsOnAMissingSelect(t *testing.T) {
	sc, fake := grantsScrapper(t,
		databasesRoute("sales"),
		metricsRoutesWithGrants("sales",
			listedTable{schema: "sales", table: "orders", canSelect: true},
			listedTable{schema: "dbo", table: "empty", canSelect: false},
		),
	)

	_, err := sc.QueryTableMetrics(context.Background(), time.Time{})

	require.Error(t, err)
	require.True(t, scrapper.Failed(err), "a caller that did not ask gets no partial result")
	require.True(t, sc.IsPermissionError(err), "%v", err)
	require.Contains(t, err.Error(), "sales.dbo.empty")
	require.Empty(t, countQueries(fake))
}

func TestQueryTableMetricsKeepsTheOtherDatabasesOfAPartialOne(t *testing.T) {
	sc, _ := grantsScrapper(t,
		databasesRoute("lake", "sales"),
		metricsRoutes("lake", [2]string{"dbo", "orders"}),
		metricsRoutesWithGrants("sales", listedTable{schema: "sales", table: "gone", canSelect: false}),
	)

	rows, err := sc.QueryTableMetrics(scrapper.WithIncompleteResults(context.Background()), time.Time{})

	incomplete, ok := scrapper.AsIncomplete(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, []string{"sales.sales.gone"},
		lo.Map(incomplete.Omissions, func(o scrapper.Omission, _ int) string { return o.Scope() }))
	require.Len(t, rows, 1)
	require.Equal(t, "lake", rows[0].Database)
	require.NotNil(t, rows[0].RowCount)
}

func TestTableMetricsListingAsksForTheSelectOfEachTable(t *testing.T) {
	sc, fake := grantsScrapper(t, databasesRoute("it's"), metricsRoutes("it's"))
	_, err := sc.QueryTableMetrics(context.Background(), time.Time{})
	require.NoError(t, err)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	listing, found := lo.Find(fake.seen, func(q string) bool { return strings.Contains(q, "sys.tables t") })
	require.True(t, found)
	require.Contains(t, listing, "HAS_PERMS_BY_NAME")
	require.Contains(t, listing, "QUOTENAME('it''s')", "the database name is an escaped literal")
	require.NotContains(t, listing, dbLiteralPlaceholder)
}
