package snowflake

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/getsynq/dwhsupport/logging"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/getsynq/dwhsupport/sqldialect"
	"github.com/pkg/errors"
	"github.com/samber/lo"
)

// accountUsageViewDefinitionsQuery reads the definitions of the live views of
// the databases: %[1]s is the database holding ACCOUNT_USAGE and %[2]s the
// quoted names of the databases.
var accountUsageViewDefinitionsQuery = `
SELECT v.table_catalog AS "database",
       v.table_schema AS "schema",
       v.table_name AS "table",
       TRUE AS "is_view",
       v.view_definition AS "sql",
       v.created AS "created"
FROM %[1]s.ACCOUNT_USAGE.VIEWS AS v
WHERE v.deleted IS NULL
  AND NVL(v.view_definition, '') != ''
  AND v.table_catalog IN (%[2]s)
  /* SYNQ_SCOPE_FILTER */
`

// addViewDefinitionsFromAccountUsage gives each view with no SQL its definition
// from ACCOUNT_USAGE.VIEWS. INFORMATION_SCHEMA.VIEWS shows the definition of a
// view only to the role that owns it. GET_DDL of a schema gives the other
// views, but leaves out a secure view the role does not own. ACCOUNT_USAGE
// shows every definition to a role with IMPORTED PRIVILEGES on the SNOWFLAKE
// database.
//
// The read is best effort. If the role cannot read ACCOUNT_USAGE, or the read
// fails, the rows stay as they are. ACCOUNT_USAGE is up to 90 minutes late, so
// a view created since then gets its definition on a later scan. An imported
// share has no objects in ACCOUNT_USAGE, so its views are not read.
func (e *SnowflakeScrapper) addViewDefinitionsFromAccountUsage(ctx context.Context, rows []*scrapper.SqlDefinitionRow) error {
	missing := map[objectName]*scrapper.SqlDefinitionRow{}
	for _, row := range rows {
		if row.IsView && row.Sql == "" {
			missing[objectName{row.Database, row.Schema, row.Table}] = row
		}
	}
	if len(missing) == 0 {
		return nil
	}

	existing, err := e.GetExistingDbs(ctx)
	if err != nil {
		return err
	}
	shared := sharedDatabases(existing)
	var databases []string
	for name := range missing {
		if !shared[name.database] {
			databases = append(databases, name.database)
		}
	}
	slices.Sort(databases)
	databases = slices.Compact(databases)
	if len(databases) == 0 {
		return nil
	}

	read, err := e.readViewDefinitionsFromAccountUsage(ctx, databases)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		logging.GetLogger(ctx).WithError(err).
			WithField("views_without_sql", len(missing)).
			Warn("failed to read the view definitions from ACCOUNT_USAGE, the views the role does not own keep no SQL")
		return nil
	}

	filled := 0
	for _, definition := range read {
		row, found := missing[objectName{definition.Database, definition.Schema, definition.Table}]
		if !found {
			continue
		}
		row.Sql = definition.Sql
		filled++
	}
	logging.GetLogger(ctx).
		WithField("views_without_sql", len(missing)).
		WithField("filled", filled).
		Info("read the view definitions from ACCOUNT_USAGE")
	return nil
}

// readViewDefinitionsFromAccountUsage reads the definitions of the views of the
// databases, the newest view of each name.
func (e *SnowflakeScrapper) readViewDefinitionsFromAccountUsage(ctx context.Context, databases []string) ([]*accountUsageSqlDefinitionRow, error) {
	dialect := sqldialect.NewSnowflakeDialect()
	names := lo.Map(databases, func(database string, _ int) string { return dialect.StringLiteral(database) })
	query := fmt.Sprintf(accountUsageViewDefinitionsQuery, e.accountUsageDb(), strings.Join(names, ", "))
	query = scope.AppendScopeConditions(ctx, query, "v.table_catalog", "v.table_schema", "v.table_name")

	source := fmt.Sprintf("%s.ACCOUNT_USAGE.VIEWS", e.accountUsageDb())
	rows, err := e.executor.QueryRows(ctx, query)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to query %s", source)
	}
	defer rows.Close()
	read, err := scrapper.ScanAll[accountUsageSqlDefinitionRow](ctx, rows, source)
	if err != nil {
		return nil, err
	}
	return newestByName(read,
		func(row *accountUsageSqlDefinitionRow) objectName {
			return objectName{row.Database, row.Schema, row.Table}
		},
		rowIndex[*accountUsageSqlDefinitionRow],
		func(row *accountUsageSqlDefinitionRow) *time.Time { return row.Created },
	), nil
}
