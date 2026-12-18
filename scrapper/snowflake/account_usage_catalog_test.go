package snowflake

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/samber/lo"
	"github.com/stretchr/testify/suite"
)

// AccountUsageCatalogSuite puts a CatalogFromAccountUsage scrapper in front of
// an account whose ACCOUNT_USAGE lists the databases SALES, MARKETING and the
// share PARTNER_SHARE, while the role holds a privilege on MARKETING only, so
// SHOW DATABASES lists only that one.
type AccountUsageCatalogSuite struct {
	suite.Suite
}

func TestAccountUsageCatalogSuite(t *testing.T) {
	suite.Run(t, new(AccountUsageCatalogSuite))
}

func (s *AccountUsageCatalogSuite) fake() *fakeSnowflake {
	return &fakeSnowflake{t: s.T(), routes: []fakeRoute{
		{
			match:   sqlContains("ACCOUNT_USAGE.DATABASES"),
			columns: []string{"name", "origin", "owner", "comment", "kind"},
			rows: [][]driver.Value{
				{"SALES", "", "SYSADMIN", "", "STANDARD"},
				{"MARKETING", "", "SYSADMIN", "", "STANDARD"},
				{"PARTNER_SHARE", "", "", "", "IMPORTED DATABASE"},
				{"SNOWFLAKE", "", "", "", "APPLICATION"},
				{"USER$ALICE", "", "", "", "PERSONAL DATABASE"},
			},
		},
		{
			match:   sqlContains("SHOW DATABASES"),
			columns: []string{"name", "origin", "owner", "comment", "kind"},
			rows:    [][]driver.Value{{"MARKETING", "", "SYSADMIN", "", "STANDARD"}},
		},
		{
			match:   sqlContains("SHOW STREAMS IN DATABASE MARKETING"),
			columns: []string{"created_on", "name", "database_name", "schema_name", "table_name"},
		},
		{
			match:   sqlContains("ACCOUNT_USAGE.TABLES"),
			columns: []string{"database", "schema", "table", "table_type", "description", "is_view", "is_table"},
			rows:    [][]driver.Value{{"SALES", "PUBLIC", "ORDERS", "BASE TABLE", "", false, true}},
		},
	}}
}

func (s *AccountUsageCatalogSuite) tablesQuery(fake *fakeSnowflake) string {
	statements := fake.statements(sqlContains("ACCOUNT_USAGE.TABLES"))
	s.Require().Len(statements, 1)
	return statements[0]
}

func (s *AccountUsageCatalogSuite) TestReadsAllDatabasesInOneQuery() {
	fake := s.fake()
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})

	rows, err := sc.QueryTables(context.Background())
	s.Require().NoError(err)
	s.Len(rows, 1)

	query := s.tablesQuery(fake)
	s.Contains(query, "t.table_catalog IN ('SALES', 'MARKETING')")
	s.Empty(fake.statements(func(sql string) bool { return strings.Contains(strings.ToLower(sql), ".information_schema.") }))
	// SHOW STREAMS goes only to the database the role holds a privilege on.
	s.Empty(fake.statements(sqlContains("SHOW STREAMS IN DATABASE SALES")))
	s.Len(fake.statements(sqlContains("SHOW STREAMS IN DATABASE MARKETING")), 1)
}

func (s *AccountUsageCatalogSuite) TestScopeExcludesGoIntoTheQuery() {
	fake := s.fake()
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})
	ctx := scope.WithScope(context.Background(), &scope.ScopeFilter{
		Exclude: []scope.ScopeRule{{Database: "PARTNER_SHARE"}, {Database: "SALES", Schema: "STAGING"}},
	})

	_, err := sc.QueryTables(ctx)
	s.Require().NoError(err)

	query := s.tablesQuery(fake)
	s.Contains(query, "t.table_catalog IN ('SALES', 'MARKETING')")
	s.Contains(query, "NOT (LOWER(t.table_catalog) = 'sales' AND LOWER(t.table_schema) = 'staging')")
}

func (s *AccountUsageCatalogSuite) TestConfiguredDatabasesLimitTheRead() {
	fake := s.fake()
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{
		CatalogFromAccountUsage: true,
	})
	sc.conf.Databases = []string{"SALES"}

	_, err := sc.QueryTables(context.Background())
	s.Require().NoError(err)
	s.Contains(s.tablesQuery(fake), "t.table_catalog IN ('SALES')")
}

func (s *AccountUsageCatalogSuite) TestTableMetricsAreReadWhereTheRoleCanUseTheDatabase() {
	fake := s.fake()
	fake.routes = append(fake.routes, fakeRoute{
		match:   sqlContains("MARKETING.information_schema.tables", `as "row_count"`),
		columns: []string{"database", "schema", "table", "row_count", "size_bytes", "updated_at"},
	})
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})

	_, err := sc.QueryTableMetrics(context.Background(), time.Time{})
	s.Require().NoError(err)
	s.Empty(fake.statements(sqlContains("ACCOUNT_USAGE.TABLES")))
	s.Empty(fake.statements(sqlContains("SALES.information_schema")))
	s.Len(fake.statements(sqlContains("MARKETING.information_schema.tables")), 1)
}

func (s *AccountUsageCatalogSuite) TestTableMetricsFromAccountUsage() {
	fake := s.fake()
	fake.routes = append([]fakeRoute{{
		match:   sqlContains("ACCOUNT_USAGE.TABLES", `AS "row_count"`),
		columns: []string{"database", "schema", "table", "row_count", "size_bytes", "updated_at"},
	}}, fake.routes...)
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{
		CatalogFromAccountUsage:      true,
		TableMetricsFromAccountUsage: true,
	})

	_, err := sc.QueryTableMetrics(context.Background(), time.Time{})
	s.Require().NoError(err)
	s.Len(fake.statements(sqlContains("ACCOUNT_USAGE.TABLES", `AS "row_count"`)), 1)
	s.Empty(fake.statements(sqlContains("information_schema")))
}

// withUsableShare lets the role use the share PARTNER_SHARE, as with IMPORTED
// PRIVILEGES on it, and puts a table in the share's INFORMATION_SCHEMA.
func withUsableShare(fake *fakeSnowflake) {
	fake.routes = append([]fakeRoute{
		{
			match:   sqlContains("SHOW DATABASES"),
			columns: []string{"name", "origin", "owner", "comment", "kind"},
			rows: [][]driver.Value{
				{"MARKETING", "", "SYSADMIN", "", "STANDARD"},
				{"PARTNER_SHARE", "", "", "", "IMPORTED DATABASE"},
			},
		},
		{
			match:   sqlContains("PARTNER_SHARE.information_schema.tables"),
			columns: []string{"database", "schema", "table", "table_type", "description", "is_view", "is_table"},
			rows:    [][]driver.Value{{"PARTNER_SHARE", "PUBLIC", "WEATHER", "BASE TABLE", "", false, true}},
		},
		{
			match:   sqlContains("SHOW STREAMS IN DATABASE PARTNER_SHARE"),
			columns: []string{"created_on", "name", "database_name", "schema_name", "table_name"},
		},
	}, fake.routes...)
}

// ACCOUNT_USAGE lists only the objects the account owns, so it has no rows
// for a share. A share the role can use is read from its INFORMATION_SCHEMA.
func (s *AccountUsageCatalogSuite) TestReadsAUsableShareFromItsInformationSchema() {
	fake := s.fake()
	withUsableShare(fake)
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})

	rows, err := sc.QueryTables(context.Background())
	s.Require().NoError(err)
	s.ElementsMatch(
		[]string{"SALES.PUBLIC.ORDERS", "PARTNER_SHARE.PUBLIC.WEATHER"},
		lo.Map(rows, func(row *scrapper.TableRow, _ int) string { return row.Database + "." + row.Schema + "." + row.Table }),
	)
	s.Contains(s.tablesQuery(fake), "t.table_catalog IN ('SALES', 'MARKETING')")
}

func (s *AccountUsageCatalogSuite) TestTableMetricsFromAccountUsageReadAUsableShareFromItsInformationSchema() {
	fake := s.fake()
	withUsableShare(fake)
	fake.routes = append([]fakeRoute{
		{
			match:   sqlContains("ACCOUNT_USAGE.TABLES", `AS "row_count"`),
			columns: []string{"database", "schema", "table", "row_count", "size_bytes", "updated_at"},
			rows:    [][]driver.Value{{"SALES", "PUBLIC", "ORDERS", int64(1), int64(10), nil}},
		},
		{
			match:   sqlContains("PARTNER_SHARE.information_schema.tables", `as "row_count"`),
			columns: []string{"database", "schema", "table", "row_count", "size_bytes", "updated_at"},
			rows:    [][]driver.Value{{"PARTNER_SHARE", "PUBLIC", "WEATHER", int64(2), int64(20), nil}},
		},
	}, fake.routes...)
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{
		CatalogFromAccountUsage:      true,
		TableMetricsFromAccountUsage: true,
	})

	rows, err := sc.QueryTableMetrics(context.Background(), time.Time{})
	s.Require().NoError(err)
	s.ElementsMatch(
		[]string{"SALES.PUBLIC.ORDERS", "PARTNER_SHARE.PUBLIC.WEATHER"},
		lo.Map(rows, func(row *scrapper.TableMetricsRow, _ int) string {
			return row.Database + "." + row.Schema + "." + row.Table
		}),
	)
	s.Empty(fake.statements(sqlContains("MARKETING.information_schema")))
}

// ACCOUNT_USAGE reports the id of every object, INFORMATION_SCHEMA of none, so
// a table of a share has no id.
func (s *AccountUsageCatalogSuite) TestReportsTheObjectIdsFromAccountUsage() {
	fake := s.fake()
	withUsableShare(fake)
	fake.routes = append([]fakeRoute{
		{
			match:   sqlContains("ACCOUNT_USAGE.DATABASES"),
			columns: []string{"name", "origin", "owner", "comment", "kind", "id"},
			rows: [][]driver.Value{
				{"SALES", "", "SYSADMIN", "", "STANDARD", "11"},
				{"MARKETING", "", "SYSADMIN", "", "STANDARD", "12"},
				{"PARTNER_SHARE", "", "", "", "IMPORTED DATABASE", "13"},
			},
		},
		{
			match:   sqlContains("ACCOUNT_USAGE.SCHEMATA"),
			columns: []string{"database", "schema", "description", "schema_owner", "object_id"},
			rows:    [][]driver.Value{{"SALES", "PUBLIC", "", "SYSADMIN", "21"}},
		},
		{
			match: sqlContains("ACCOUNT_USAGE.COLUMNS"),
			columns: []string{
				"instance",
				"database",
				"schema",
				"table",
				"is_view",
				"column",
				"type",
				"position",
				"object_id",
				"table_id",
				"table_created",
			},
			rows: [][]driver.Value{{"", "SALES", "PUBLIC", "ORDERS", false, "ID", "NUMBER", int64(1), "41", int64(31), nil}},
		},
		{
			match:   sqlContains("ACCOUNT_USAGE.TAG_REFERENCES"),
			columns: []string{"database", "schema", "table", "column", "domain", "tag_name", "tag_value"},
		},
		{
			match:   sqlContains("ACCOUNT_USAGE.POLICY_REFERENCES"),
			columns: policyReferenceColumns,
		},
		{
			match:   sqlContains("ACCOUNT_USAGE.TABLES"),
			columns: []string{"database", "schema", "table", "table_type", "description", "is_view", "is_table", "object_id"},
			rows:    [][]driver.Value{{"SALES", "PUBLIC", "ORDERS", "BASE TABLE", "", false, true, "31"}},
		},
		{
			match:   sqlContains("PARTNER_SHARE.information_schema.columns"),
			columns: []string{"database", "schema", "table", "is_view", "column", "type", "position"},
		},
		{
			match:   sqlContains("PARTNER_SHARE.information_schema.schemata"),
			columns: []string{"database", "schema", "description"},
		},
	}, fake.routes...)
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})
	ctx := context.Background()

	databases, err := sc.QueryDatabases(ctx)
	s.Require().NoError(err)
	s.Equal(
		map[string]string{"SALES": "11", "MARKETING": "12", "PARTNER_SHARE": "13"},
		lo.SliceToMap(databases, func(row *scrapper.DatabaseRow) (string, string) { return row.Database, lo.FromPtr(row.ObjectId) }),
	)

	schemas, err := sc.QuerySchemas(ctx)
	s.Require().NoError(err)
	s.Require().Len(schemas, 1)
	s.Equal("21", lo.FromPtr(schemas[0].ObjectId))

	tables, err := sc.QueryTables(ctx)
	s.Require().NoError(err)
	s.Equal(
		map[string]*string{"ORDERS": lo.ToPtr("31"), "WEATHER": nil},
		lo.SliceToMap(tables, func(row *scrapper.TableRow) (string, *string) { return row.Table, row.ObjectId }),
	)

	columns, err := sc.QueryCatalog(ctx)
	s.Require().NoError(err)
	s.Require().Len(columns, 1)
	s.Equal("41", lo.FromPtr(columns[0].ObjectId))
}

func (s *AccountUsageCatalogSuite) TestWarnsAboutSharesWithoutImportedPrivileges() {
	fake := s.fake()
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})

	warnings, err := sc.ValidateConfiguration(context.Background())
	s.Require().NoError(err)
	s.Require().Len(warnings, 2)
	s.Contains(warnings[0], "The role has no privileges on databases SALES.")
	s.Contains(warnings[1], "The role cannot use the shared databases PARTNER_SHARE.")
	s.Contains(warnings[1], "Grant IMPORTED PRIVILEGES on them")
}

func TestDatabaseIdent(t *testing.T) {
	for name, want := range map[string]string{
		"SALES":          "SALES",
		"_STAGE$1":       "_STAGE$1",
		"Sales":          `"Sales"`,
		"sales data":     `"sales data"`,
		`odd"name`:       `"odd""name"`,
		"1ST":            `"1ST"`,
		"foo - . :: bar": `"foo - . :: bar"`,
	} {
		if got := databaseIdent(name); got != want {
			t.Errorf("databaseIdent(%q) = %s, want %s", name, got, want)
		}
	}
}
