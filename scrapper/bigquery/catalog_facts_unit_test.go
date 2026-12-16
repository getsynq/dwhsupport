package bigquery

import (
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
)

func TestFieldIsNullable(t *testing.T) {
	require.True(t, fieldIsNullable(&bigquery.FieldSchema{Name: "a"}))
	require.False(t, fieldIsNullable(&bigquery.FieldSchema{Name: "a", Required: true}))
	require.False(t, fieldIsNullable(&bigquery.FieldSchema{Name: "a", Repeated: true}))
}

// A nested field follows the same rule as a column: a RECORD is a struct, a
// REPEATED field an array, and a JSON field neither, as its value can be
// anything.
func TestNestedFieldShapes(t *testing.T) {
	fields := toFieldSchemas(bigquery.Schema{
		{Name: "Payload", Type: bigquery.JSONFieldType},
		{Name: "payloads", Type: bigquery.JSONFieldType, Repeated: true},
		{Name: "address", Type: bigquery.RecordFieldType, Schema: bigquery.Schema{{Name: "city", Type: bigquery.StringFieldType}}},
		{Name: "lines", Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{{Name: "sku", Type: bigquery.StringFieldType}}},
		{Name: "label", Type: bigquery.StringFieldType},
	})

	shapes := lo.Map(fields, func(f *scrapper.SchemaColumnField, _ int) [3]any {
		return [3]any{f.Name, f.IsStruct, f.IsRepeated}
	})
	require.Equal(t, [][3]any{
		{"payload", false, false},
		{"payloads", false, true},
		{"address", true, false},
		{"lines", true, true},
		{"label", false, false},
	}, shapes)
}

func TestExtractConstraintsFromMeta_PrimaryKey(t *testing.T) {
	meta := &bigquery.TableMetadata{
		TableConstraints: &bigquery.TableConstraints{
			PrimaryKey: &bigquery.PrimaryKey{Columns: []string{"order_id", "item_id"}},
		},
		Clustering: &bigquery.Clustering{Fields: []string{"order_id"}},
	}

	rows := extractConstraintsFromMeta("project", "dataset", "order_items", meta)

	require.Equal(t, []*scrapper.TableConstraintRow{
		{
			Database: "project", Schema: "dataset", Table: "order_items", ConstraintName: "primary_key",
			ColumnName: "order_id", ConstraintType: scrapper.ConstraintTypePrimaryKey, ColumnPosition: 1, IsEnforced: lo.ToPtr(false),
		},
		{
			Database: "project", Schema: "dataset", Table: "order_items", ConstraintName: "primary_key",
			ColumnName: "item_id", ConstraintType: scrapper.ConstraintTypePrimaryKey, ColumnPosition: 2, IsEnforced: lo.ToPtr(false),
		},
		{
			Database: "project", Schema: "dataset", Table: "order_items", ConstraintName: "clustering",
			ColumnName: "order_id", ConstraintType: scrapper.ConstraintTypeClusterBy, ColumnPosition: 1,
		},
	}, rows)
}

func TestExtractConstraintsFromMeta_NoPrimaryKey(t *testing.T) {
	for name, meta := range map[string]*bigquery.TableMetadata{
		"no constraints":            {},
		"constraints without a key": {TableConstraints: &bigquery.TableConstraints{}},
	} {
		t.Run(name, func(t *testing.T) {
			require.Empty(t, extractConstraintsFromMeta("project", "dataset", "t", meta))
		})
	}
}
