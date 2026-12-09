package snowflake

import (
	"context"
	"database/sql/driver"
	"testing"

	dwhexecsnowflake "github.com/getsynq/dwhsupport/exec/snowflake"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/samber/lo"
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
