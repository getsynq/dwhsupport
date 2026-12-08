package snowflake

import (
	"context"
	"database/sql/driver"
	"testing"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/jmoiron/sqlx"
	"github.com/pkg/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type LineageScanSuite struct {
	suite.Suite
}

func TestLineageScanSuite(t *testing.T) {
	suite.Run(t, new(LineageScanSuite))
}

// getLineageColumns is the column list GET_LINEAGE returned when GetLineageRow
// was last aligned with it.
var getLineageColumns = []string{
	"SOURCE_OBJECT_DATABASE",
	"SOURCE_OBJECT_SCHEMA",
	"SOURCE_OBJECT_NAME",
	"SOURCE_OBJECT_DOMAIN",
	"SOURCE_OBJECT_VERSION",
	"SOURCE_COLUMN_NAME",
	"SOURCE_STATUS",
	"TARGET_OBJECT_DATABASE",
	"TARGET_OBJECT_SCHEMA",
	"TARGET_OBJECT_NAME",
	"TARGET_OBJECT_DOMAIN",
	"TARGET_OBJECT_VERSION",
	"TARGET_COLUMN_NAME",
	"TARGET_STATUS",
	"DISTANCE",
	"PROCESS",
}

const lineageAccount = "xy12345"

// lineageEdge returns one GET_LINEAGE row from source to target, with overrides
// applied by column name.
func lineageEdge(source, target scrapper.DwhFqn, overrides map[string]driver.Value) []driver.Value {
	byColumn := map[string]driver.Value{
		"SOURCE_OBJECT_DATABASE": source.DatabaseName,
		"SOURCE_OBJECT_SCHEMA":   source.SchemaName,
		"SOURCE_OBJECT_NAME":     source.ObjectName,
		"SOURCE_OBJECT_DOMAIN":   "TABLE",
		"SOURCE_OBJECT_VERSION":  nil,
		"SOURCE_COLUMN_NAME":     nil,
		"SOURCE_STATUS":          "ACTIVE",
		"TARGET_OBJECT_DATABASE": target.DatabaseName,
		"TARGET_OBJECT_SCHEMA":   target.SchemaName,
		"TARGET_OBJECT_NAME":     target.ObjectName,
		"TARGET_OBJECT_DOMAIN":   "TABLE",
		"TARGET_OBJECT_VERSION":  nil,
		"TARGET_COLUMN_NAME":     nil,
		"TARGET_STATUS":          "ACTIVE",
		"DISTANCE":               int64(1),
		"PROCESS":                nil,
	}
	for column, value := range overrides {
		byColumn[column] = value
	}
	values := make([]driver.Value, len(getLineageColumns))
	for i, column := range getLineageColumns {
		values[i] = byColumn[column]
	}
	return values
}

func (s *LineageScanSuite) scanColumns(columns []string, rowValues ...[]driver.Value) (*scannedLineage, error) {
	db, mock, err := sqlmock.New()
	s.Require().NoError(err)
	defer func() { _ = db.Close() }()

	mockRows := sqlmock.NewRows(columns)
	for _, values := range rowValues {
		mockRows.AddRow(values...)
	}
	mock.ExpectQuery("SELECT").WillReturnRows(mockRows)

	rows, err := sqlx.NewDb(db, "sqlmock").Queryx("SELECT")
	s.Require().NoError(err)
	defer func() { _ = rows.Close() }()

	return scanLineageRows(context.Background(), rows, lineageAccount)
}

func (s *LineageScanSuite) scan(rowValues ...[]driver.Value) (*scannedLineage, error) {
	return s.scanColumns(getLineageColumns, rowValues...)
}

var (
	lineageRaw     = scrapper.DwhFqn{DatabaseName: "RAW", SchemaName: "PUBLIC", ObjectName: "ORDERS"}
	lineageStaging = scrapper.DwhFqn{DatabaseName: "ANALYTICS", SchemaName: "STAGING", ObjectName: "STG_ORDERS"}
	lineageMart    = scrapper.DwhFqn{DatabaseName: "ANALYTICS", SchemaName: "MART", ObjectName: "FCT_ORDERS"}
)

func (s *LineageScanSuite) TestNullSourceIdentityDoesNotFailTheFetch() {
	scanned, err := s.scan(
		lineageEdge(lineageStaging, lineageMart, nil),
		lineageEdge(lineageRaw, lineageStaging, map[string]driver.Value{"SOURCE_OBJECT_DATABASE": nil}),
		lineageEdge(lineageRaw, lineageStaging, nil),
	)
	s.Require().NoError(err)
	s.Equal(3, scanned.rowCount)
	s.Equal(1, scanned.unidentifiedCount)
	s.Require().Len(scanned.edges, 2)
	s.Equal(lineageStaging.ObjectName, scanned.edges[0].SourceObjectName)
	s.Equal(lineageRaw.ObjectName, scanned.edges[1].SourceObjectName)
}

func (s *LineageScanSuite) TestEveryIdentityColumnIsRequired() {
	unidentifying := []driver.Value{nil, ""}
	for _, column := range []string{
		"SOURCE_OBJECT_DATABASE", "SOURCE_OBJECT_SCHEMA", "SOURCE_OBJECT_NAME",
		"TARGET_OBJECT_DATABASE", "TARGET_OBJECT_SCHEMA", "TARGET_OBJECT_NAME",
	} {
		for _, value := range unidentifying {
			scanned, err := s.scan(
				lineageEdge(lineageRaw, lineageStaging, map[string]driver.Value{column: value}),
				lineageEdge(lineageStaging, lineageMart, nil),
			)
			s.Require().NoError(err, "%s = %#v", column, value)
			s.Equal(2, scanned.rowCount, "%s = %#v", column, value)
			s.Equal(1, scanned.unidentifiedCount, "%s = %#v", column, value)
			s.Require().Len(scanned.edges, 1, "%s = %#v", column, value)
			s.Equal(lineageMart.ObjectName, scanned.edges[0].TargetObjectName, "%s = %#v", column, value)
		}
	}
}

// The job decides from the distance whether the source's own lineage came with
// the edge, so a zero standing in for NULL would mark it fetched.
func (s *LineageScanSuite) TestNullDistanceIsSkipped() {
	scanned, err := s.scan(lineageEdge(lineageRaw, lineageStaging, map[string]driver.Value{"DISTANCE": nil}))
	s.Require().NoError(err)
	s.Equal(1, scanned.rowCount)
	s.Equal(1, scanned.unidentifiedCount)
	s.Empty(scanned.edges)
}

func (s *LineageScanSuite) TestNullDescriptiveColumnsKeepTheEdge() {
	scanned, err := s.scan(lineageEdge(lineageRaw, lineageStaging, map[string]driver.Value{
		"SOURCE_OBJECT_DOMAIN": nil,
		"SOURCE_STATUS":        nil,
		"TARGET_OBJECT_DOMAIN": nil,
		"TARGET_STATUS":        nil,
	}))
	s.Require().NoError(err)
	s.Equal(0, scanned.unidentifiedCount)
	s.Require().Len(scanned.edges, 1)
	s.Empty(scanned.edges[0].SourceObjectDomain)
	s.Empty(scanned.edges[0].SourceStatus)
	s.Empty(scanned.edges[0].TargetObjectDomain)
	s.Empty(scanned.edges[0].TargetStatus)
}

func (s *LineageScanSuite) TestEdgeCarriesEveryColumn() {
	scanned, err := s.scan(lineageEdge(lineageRaw, lineageStaging, map[string]driver.Value{
		"SOURCE_OBJECT_VERSION": "V1",
		"SOURCE_COLUMN_NAME":    "ID",
		"TARGET_OBJECT_VERSION": "V2",
		"TARGET_COLUMN_NAME":    "ORDER_ID",
		"TARGET_OBJECT_DOMAIN":  "VIEW",
		"DISTANCE":              int64(2),
		"PROCESS":               `{"query_id":"01b"}`,
	}))
	s.Require().NoError(err)
	s.Require().Len(scanned.edges, 1)

	edge := scanned.edges[0]
	s.Equal(&GetLineageRow{
		SourceObjectInstance: lineageAccount,
		SourceObjectDatabase: lineageRaw.DatabaseName,
		SourceObjectSchema:   lineageRaw.SchemaName,
		SourceObjectName:     lineageRaw.ObjectName,
		SourceObjectDomain:   "TABLE",
		SourceObjectVersion:  lo.ToPtr("V1"),
		SourceColumnName:     lo.ToPtr("ID"),
		SourceStatus:         "ACTIVE",
		TargetObjectInstance: lineageAccount,
		TargetObjectDatabase: lineageStaging.DatabaseName,
		TargetObjectSchema:   lineageStaging.SchemaName,
		TargetObjectName:     lineageStaging.ObjectName,
		TargetObjectDomain:   "VIEW",
		TargetObjectVersion:  lo.ToPtr("V2"),
		TargetColumnName:     lo.ToPtr("ORDER_ID"),
		TargetStatus:         "ACTIVE",
		Distance:             2,
		Process:              edge.Process,
	}, edge)
	s.NotNil(edge.Process)

	s.Equal(scrapper.DwhFqn{
		InstanceName: lineageAccount,
		DatabaseName: lineageRaw.DatabaseName,
		SchemaName:   lineageRaw.SchemaName,
		ObjectName:   lineageRaw.ObjectName,
	}, edge.SourceFqn())
}

func (s *LineageScanSuite) TestSelfEdgeIsDroppedButNotUnidentified() {
	scanned, err := s.scan(lineageEdge(lineageStaging, lineageStaging, nil))
	s.Require().NoError(err)
	s.Equal(1, scanned.rowCount)
	s.Equal(0, scanned.unidentifiedCount)
	s.Empty(scanned.edges)
}

func (s *LineageScanSuite) TestEmptyResultSet() {
	scanned, err := s.scan()
	s.Require().NoError(err)
	s.Equal(0, scanned.rowCount)
	s.Equal(0, scanned.unidentifiedCount)
	s.Empty(scanned.edges)
}

func (s *LineageScanSuite) TestMissingMandatoryColumnFails() {
	columns := lo.Without(getLineageColumns, "TARGET_OBJECT_NAME")
	_, err := s.scanColumns(columns)
	s.Require().Error(err)
	s.Contains(err.Error(), "TARGET_OBJECT_NAME")
}

// An optional column Snowflake withdraws, or one it adds, does not fail the scan.
func (s *LineageScanSuite) TestColumnDriftIsTolerated() {
	columns := append(lo.Without(getLineageColumns, "PROCESS"), "SOME_NEW_COLUMN")
	values := lineageEdge(lineageRaw, lineageStaging, nil)
	values = append(values[:len(values)-1], "new")
	scanned, err := s.scanColumns(columns, values)
	s.Require().NoError(err)
	s.Require().Len(scanned.edges, 1)
	s.Nil(scanned.edges[0].Process)
}

func TestIsUnsupportedFeatureDataLineageError(t *testing.T) {
	require.True(t, IsUnsupportedFeatureDataLineageError(errors.New("000002 (0A000): Unsupported feature 'Data Lineage'.")))
	require.True(t, IsUnsupportedFeatureDataLineageError(errors.Wrap(errors.New("Unsupported feature 'Data Lineage'"), "query")))
	require.False(t, IsUnsupportedFeatureDataLineageError(errors.New("Unsupported feature 'Something Else'")))
	require.False(t, IsUnsupportedFeatureDataLineageError(nil))
}

func TestTableLineageSql(t *testing.T) {
	sql, err := tableLineageSql(2)
	require.NoError(t, err)
	require.Contains(t, sql, "SNOWFLAKE.CORE.GET_LINEAGE(?, 'TABLE', 'UPSTREAM', 2)")
	require.Contains(t, sql, "'MASKED'")
}

// GET_LINEAGE resolves its object name as a reference, so an unquoted part
// folds to upper case. The parts come from information_schema exactly as
// Snowflake stores them, so each part is quoted.
func TestLineageObjectNameQuotesEachPart(t *testing.T) {
	cases := []struct {
		name string
		fqn  scrapper.DwhFqn
		want string
	}{
		{
			name: "upper case",
			fqn:  scrapper.DwhFqn{DatabaseName: "DB", SchemaName: "PUBLIC", ObjectName: "ORDERS"},
			want: `"DB"."PUBLIC"."ORDERS"`,
		},
		{
			name: "lower case schema created quoted",
			fqn:  scrapper.DwhFqn{DatabaseName: "DB", SchemaName: "raw", ObjectName: "T"},
			want: `"DB"."raw"."T"`,
		},
		{
			name: "dot, dash and space in a name",
			fqn:  scrapper.DwhFqn{DatabaseName: "DB", SchemaName: "my-schema", ObjectName: "a.b c"},
			want: `"DB"."my-schema"."a.b c"`,
		},
		{
			name: "double quote in a name",
			fqn:  scrapper.DwhFqn{DatabaseName: "DB", SchemaName: "PUBLIC", ObjectName: `say "hi"`},
			want: `"DB"."PUBLIC"."say ""hi"""`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := lineageObjectName(c.fqn)
			require.NoError(t, err)
			require.Equal(t, c.want, got)
		})
	}
}

func TestIsGetLineageUnknownError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "compilation error",
			err: errors.New(
				"002141 (42601): 01bf3b7a-0000-0000-0000-000000000000: SQL compilation error:\n" +
					"Unknown user-defined table function SNOWFLAKE.CORE.GET_LINEAGE",
			),
			want: true,
		},
		{name: "wrapped", err: errors.Wrap(errors.New("Unknown user-defined table function SNOWFLAKE.CORE.GET_LINEAGE"), "query"), want: true},
		{name: "other table function", err: errors.New("Unknown user-defined table function SNOWFLAKE.CORE.OTHER"), want: false},
		{name: "unsupported feature", err: errors.New("Unsupported feature 'Data Lineage'"), want: false},
		{name: "nil", err: nil, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, IsGetLineageUnknownError(tc.err))
		})
	}
}
