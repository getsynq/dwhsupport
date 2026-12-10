package snowflake

import (
	"context"
	"database/sql/driver"
	"testing"
	"time"

	dwhexecsnowflake "github.com/getsynq/dwhsupport/exec/snowflake"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/samber/lo"
	gosnowflake "github.com/snowflakedb/gosnowflake"
	"github.com/stretchr/testify/require"
)

const secureViewSql = "CREATE OR REPLACE SECURE VIEW MY_DB.MY_SCHEMA.SECURE_ORDERS AS SELECT ID FROM MY_DB.MY_SCHEMA.ORDERS"

// secureViewRoutes answer for an account where the role reads a secure view it
// does not own: INFORMATION_SCHEMA.VIEWS lists the view with no definition,
// and the schema's GET_DDL leaves the view out.
func secureViewRoutes() []fakeRoute {
	return []fakeRoute{
		{
			match:   sqlContains("SHOW DATABASES"),
			columns: []string{"name", "origin", "owner", "comment", "kind"},
			rows:    [][]driver.Value{{"MY_DB", "", "SYSADMIN", "", "STANDARD"}},
		},
		{
			match:   sqlContains("MY_DB.information_schema.views"),
			columns: []string{"database", "schema", "table", "is_view", "sql"},
			rows: [][]driver.Value{
				{"MY_DB", "MY_SCHEMA", "SECURE_ORDERS", true, ""},
				{"MY_DB", "MY_SCHEMA", "ORDERS", false, ""},
			},
		},
		{
			match:   sqlContains("SHOW STREAMS IN DATABASE MY_DB"),
			columns: []string{"created_on", "name", "database_name", "schema_name", "table_name"},
		},
		{
			match:   sqlContains(`GET_DDL('SCHEMA', '"MY_DB"."MY_SCHEMA"'`),
			columns: []string{"GET_DDL"},
			rows:    [][]driver.Value{{"create or replace TABLE MY_DB.MY_SCHEMA.ORDERS (\n\tID NUMBER(38,0)\n);"}},
		},
	}
}

func TestQuerySqlDefinitionsReadsASecureViewTheRoleDoesNotOwnFromAccountUsage(t *testing.T) {
	ctx := context.Background()
	fake := &fakeSnowflake{t: t, routes: append(secureViewRoutes(), fakeRoute{
		match:   sqlContains("SNOWFLAKE.ACCOUNT_USAGE.VIEWS"),
		columns: []string{"database", "schema", "table", "is_view", "sql", "created"},
		rows:    [][]driver.Value{{"MY_DB", "MY_SCHEMA", "SECURE_ORDERS", true, secureViewSql, nil}},
	})}
	conf := &SnowflakeScrapperConf{SnowflakeConf: dwhexecsnowflake.SnowflakeConf{Account: "ORG-ACCOUNT", Databases: []string{"MY_DB"}}}
	scr := newFakeSnowflakeScrapper(ctx, fake, conf)

	rows, err := scr.QuerySqlDefinitions(ctx)
	require.NoError(t, err)
	byName := lo.KeyBy(rows, func(r *scrapper.SqlDefinitionRow) string { return r.Table })
	require.Equal(t, secureViewSql, byName["SECURE_ORDERS"].Sql)
	require.Contains(t, byName["ORDERS"].Sql, "create or replace TABLE MY_DB.MY_SCHEMA.ORDERS")
}

var accountUsageViewsColumns = []string{"database", "schema", "table", "is_view", "sql", "created"}

func isAccountUsageViewsRead(sql string) bool { return sqlContains("ACCOUNT_USAGE.VIEWS")(sql) }

// replaceRoute puts route in place of the routes that answer query.
func replaceRoute(routes []fakeRoute, query string, route fakeRoute) []fakeRoute {
	return append([]fakeRoute{route}, lo.Filter(routes, func(r fakeRoute, _ int) bool { return !r.match(query) })...)
}

func querySecureViewDefinitions(
	ctx context.Context,
	t *testing.T,
	conf *SnowflakeScrapperConf,
	routes []fakeRoute,
) (map[string]*scrapper.SqlDefinitionRow, *fakeSnowflake, error) {
	fake := &fakeSnowflake{t: t, routes: routes}
	if conf == nil {
		conf = &SnowflakeScrapperConf{SnowflakeConf: dwhexecsnowflake.SnowflakeConf{Account: "ORG-ACCOUNT", Databases: []string{"MY_DB"}}}
	}
	scr := newFakeSnowflakeScrapper(ctx, fake, conf)
	rows, err := scr.QuerySqlDefinitions(ctx)
	return lo.KeyBy(rows, func(r *scrapper.SqlDefinitionRow) string { return r.Table }), fake, err
}

func TestAccountUsageIsNotReadWhenEveryViewHasSql(t *testing.T) {
	ctx := context.Background()
	viewSql := "create or replace view MY_DB.MY_SCHEMA.SECURE_ORDERS as SELECT ID FROM MY_DB.MY_SCHEMA.ORDERS"

	t.Run("from INFORMATION_SCHEMA", func(t *testing.T) {
		query := "MY_DB.information_schema.views"
		routes := replaceRoute(secureViewRoutes(), query, fakeRoute{
			match:   sqlContains(query),
			columns: []string{"database", "schema", "table", "is_view", "sql"},
			rows: [][]driver.Value{
				{"MY_DB", "MY_SCHEMA", "SECURE_ORDERS", true, viewSql},
				{"MY_DB", "MY_SCHEMA", "ORDERS", false, ""},
			},
		})
		byName, fake, err := querySecureViewDefinitions(ctx, t, nil, routes)
		require.NoError(t, err)
		require.Equal(t, viewSql, byName["SECURE_ORDERS"].Sql)
		require.Empty(t, fake.statements(isAccountUsageViewsRead))
	})

	t.Run("from GET_DDL", func(t *testing.T) {
		query := `GET_DDL('SCHEMA', '"MY_DB"."MY_SCHEMA"'`
		ddl := "create or replace TABLE MY_DB.MY_SCHEMA.ORDERS (\n\tID NUMBER(38,0)\n);\n" + viewSql + ";"
		routes := replaceRoute(secureViewRoutes(), query, fakeRoute{
			match:   sqlContains(query),
			columns: []string{"GET_DDL"},
			rows:    [][]driver.Value{{ddl}},
		})
		byName, fake, err := querySecureViewDefinitions(ctx, t, nil, routes)
		require.NoError(t, err)
		require.Contains(t, byName["SECURE_ORDERS"].Sql, "create or replace view MY_DB.MY_SCHEMA.SECURE_ORDERS")
		require.Empty(t, fake.statements(isAccountUsageViewsRead))
	})
}

func TestAccountUsageViewDefinitionsFillOnlyTheViewsWithNoSql(t *testing.T) {
	ctx := context.Background()
	routes := append(secureViewRoutes(), fakeRoute{
		match:   isAccountUsageViewsRead,
		columns: accountUsageViewsColumns,
		rows: [][]driver.Value{
			// A view the role does not see is not added.
			{"MY_DB", "OTHER_SCHEMA", "HIDDEN_VIEW", true, "CREATE VIEW MY_DB.OTHER_SCHEMA.HIDDEN_VIEW AS SELECT 1", nil},
			// A table with the name of a view in ACCOUNT_USAGE keeps its DDL.
			{"MY_DB", "MY_SCHEMA", "ORDERS", true, "CREATE VIEW MY_DB.MY_SCHEMA.ORDERS AS SELECT 1", nil},
		},
	})
	byName, fake, err := querySecureViewDefinitions(ctx, t, nil, routes)
	require.NoError(t, err)
	require.NotContains(t, byName, "HIDDEN_VIEW")
	require.Empty(t, byName["SECURE_ORDERS"].Sql, "a view ACCOUNT_USAGE does not list keeps no SQL")
	require.Contains(t, byName["ORDERS"].Sql, "create or replace TABLE MY_DB.MY_SCHEMA.ORDERS")
	require.Len(t, fake.statements(isAccountUsageViewsRead), 1, "ACCOUNT_USAGE is read once per scan")
}

func TestAccountUsageViewDefinitionsTakeTheNewestViewOfAName(t *testing.T) {
	ctx := context.Background()
	older := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	newer := older.Add(time.Hour)
	routes := append(secureViewRoutes(), fakeRoute{
		match:   isAccountUsageViewsRead,
		columns: accountUsageViewsColumns,
		rows: [][]driver.Value{
			{"MY_DB", "MY_SCHEMA", "SECURE_ORDERS", true, secureViewSql, newer},
			{"MY_DB", "MY_SCHEMA", "SECURE_ORDERS", true, "CREATE SECURE VIEW MY_DB.MY_SCHEMA.SECURE_ORDERS AS SELECT 1", older},
		},
	})
	byName, _, err := querySecureViewDefinitions(ctx, t, nil, routes)
	require.NoError(t, err)
	require.Equal(t, secureViewSql, byName["SECURE_ORDERS"].Sql)
}

func TestAccountUsageViewDefinitionsRefusedKeepTheRows(t *testing.T) {
	ctx := context.Background()
	routes := append(secureViewRoutes(), fakeRoute{
		match: isAccountUsageViewsRead,
		err:   &gosnowflake.SnowflakeError{Number: 2003, Message: "Object 'SNOWFLAKE.ACCOUNT_USAGE.VIEWS' does not exist or not authorized."},
	})
	byName, _, err := querySecureViewDefinitions(ctx, t, nil, routes)
	require.NoError(t, err, "a role that cannot read ACCOUNT_USAGE still gets its definitions")
	require.Contains(t, byName, "SECURE_ORDERS")
	require.Empty(t, byName["SECURE_ORDERS"].Sql)
	require.Contains(t, byName["ORDERS"].Sql, "create or replace TABLE MY_DB.MY_SCHEMA.ORDERS")
}

func TestAccountUsageViewDefinitionsStopWithTheCaller(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	routes := append(secureViewRoutes(), fakeRoute{match: isAccountUsageViewsRead, hang: true})
	_, _, err := querySecureViewDefinitions(ctx, t, nil, routes)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestAccountUsageViewDefinitionsWithoutGetDdl(t *testing.T) {
	ctx := context.Background()
	routes := append(secureViewRoutes(), fakeRoute{
		match:   isAccountUsageViewsRead,
		columns: accountUsageViewsColumns,
		rows:    [][]driver.Value{{"MY_DB", "MY_SCHEMA", "SECURE_ORDERS", true, secureViewSql, nil}},
	})
	conf := &SnowflakeScrapperConf{
		SnowflakeConf: dwhexecsnowflake.SnowflakeConf{Account: "ORG-ACCOUNT", Databases: []string{"MY_DB"}},
		NoGetDll:      true,
	}
	byName, fake, err := querySecureViewDefinitions(ctx, t, conf, routes)
	require.NoError(t, err)
	require.Equal(t, secureViewSql, byName["SECURE_ORDERS"].Sql)
	require.Empty(t, fake.statements(sqlContains("GET_DDL")))
}

func TestAccountUsageViewDefinitionsReadTheConfiguredDatabaseInScope(t *testing.T) {
	ctx := scope.WithScope(context.Background(), &scope.ScopeFilter{
		Exclude: []scope.ScopeRule{{Database: "MY_DB", Schema: "STAGING"}},
	})
	routes := append(secureViewRoutes(), fakeRoute{match: isAccountUsageViewsRead, columns: accountUsageViewsColumns})
	conf := &SnowflakeScrapperConf{
		SnowflakeConf:  dwhexecsnowflake.SnowflakeConf{Account: "ORG-ACCOUNT", Databases: []string{"MY_DB"}},
		AccountUsageDb: lo.ToPtr("SNOWFLAKE_COPY"),
	}
	_, fake, err := querySecureViewDefinitions(ctx, t, conf, routes)
	require.NoError(t, err)
	statements := fake.statements(isAccountUsageViewsRead)
	require.Len(t, statements, 1)
	require.Contains(t, statements[0], "FROM SNOWFLAKE_COPY.ACCOUNT_USAGE.VIEWS")
	require.Contains(t, statements[0], "v.table_catalog IN ('MY_DB')")
	require.Contains(t, statements[0], "NOT (LOWER(v.table_catalog) = 'my_db' AND LOWER(v.table_schema) = 'staging')")
}

func TestAccountUsageIsNotReadForTheViewsOfAShare(t *testing.T) {
	ctx := context.Background()
	routes := []fakeRoute{
		{
			match:   sqlContains("SHOW DATABASES"),
			columns: []string{"name", "origin", "owner", "comment", "kind"},
			rows:    [][]driver.Value{{"PARTNER_SHARE", "PARTNER.ACCOUNT.SHARE", "", "", "IMPORTED DATABASE"}},
		},
		{
			match:   sqlContains("PARTNER_SHARE.information_schema.views"),
			columns: []string{"database", "schema", "table", "is_view", "sql"},
			rows:    [][]driver.Value{{"PARTNER_SHARE", "PUBLIC", "SHARED_VIEW", true, ""}},
		},
		{
			match:   sqlContains("SHOW STREAMS IN DATABASE PARTNER_SHARE"),
			columns: []string{"created_on", "name", "database_name", "schema_name", "table_name"},
		},
	}
	conf := &SnowflakeScrapperConf{SnowflakeConf: dwhexecsnowflake.SnowflakeConf{Account: "ORG-ACCOUNT", Databases: []string{"PARTNER_SHARE"}}}
	byName, fake, err := querySecureViewDefinitions(ctx, t, conf, routes)
	require.NoError(t, err)
	require.Contains(t, byName, "SHARED_VIEW")
	require.Empty(t, byName["SHARED_VIEW"].Sql)
	require.Empty(t, fake.statements(isAccountUsageViewsRead))
}
