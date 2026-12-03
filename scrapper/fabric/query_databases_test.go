package fabric

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
)

func TestQueryDatabasesReportsTheDatabaseIds(t *testing.T) {
	sc, _ := newFakeFabricScrapper(t, []fakeRoute{{
		match:   sqlContains("FROM sys.databases"),
		columns: []string{"name", "object_id"},
		rows:    [][]driver.Value{{"lake", "5"}, {"sales", "7"}},
	}})
	ctx := scope.WithScope(context.Background(), &scope.ScopeFilter{Include: []scope.ScopeRule{{Database: "sales"}}})

	rows, err := sc.QueryDatabases(ctx)

	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "sales", rows[0].Database)
	require.Equal(t, "7", lo.FromPtr(rows[0].ObjectId))
}
