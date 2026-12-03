package databricks

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	servicecatalog "github.com/databricks/databricks-sdk-go/service/catalog"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
)

func TestColumnNullable(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want *bool
	}{
		{name: "nullable", body: `{"name":"a","nullable":true}`, want: lo.ToPtr(true)},
		{name: "declared NOT NULL", body: `{"name":"a","nullable":false}`, want: lo.ToPtr(false)},
		{name: "not reported", body: `{"name":"a"}`, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var column servicecatalog.ColumnInfo
			require.NoError(t, json.Unmarshal([]byte(tc.body), &column))
			require.Equal(t, tc.want, columnNullable(column))
		})
	}
}

func TestEpochMillisToTime(t *testing.T) {
	require.Nil(t, epochMillisToTime(0))

	got := epochMillisToTime(1700000000123)
	require.NotNil(t, got)
	require.Equal(t, time.UTC, got.Location())
	require.True(t, got.Equal(time.Date(2023, 11, 14, 22, 13, 20, 123_000_000, time.UTC)), got.String())
}

func TestReportsTheObjectIdsFromUnityCatalog(t *testing.T) {
	fake := newFakeWorkspace()
	fake.addCatalog("catalog")
	fake.addSchema("catalog", "with_id")
	fake.addSchema("catalog", "without_id")
	fake.schemas["catalog"][0].SchemaId = "5b1c6f0e-schema"
	fake.addTable("catalog", "with_id", "with_id")
	fake.addTable("catalog", "with_id", "without_id")
	fake.tables["catalog.with_id"][0].TableId = "9d2e7a41-table"
	scrapper := fake.start(t)
	ctx := context.Background()

	schemas, err := scrapper.QuerySchemas(ctx)
	require.NoError(t, err)
	require.Len(t, schemas, 2)
	require.Equal(t, lo.ToPtr("5b1c6f0e-schema"), schemas[0].ObjectId)
	require.Nil(t, schemas[1].ObjectId)

	tables, err := scrapper.QueryTables(ctx)
	require.NoError(t, err)
	require.Len(t, tables, 2)
	require.Equal(t, lo.ToPtr("9d2e7a41-table"), tables[0].ObjectId)
	require.Nil(t, tables[1].ObjectId)

	// A column has no identifier of its own in Unity Catalog.
	columns, err := scrapper.QueryCatalog(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, columns)
	for _, column := range columns {
		require.Nil(t, column.ObjectId)
	}
}
