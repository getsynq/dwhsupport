package mssql

import (
	"context"
	_ "embed"
	"slices"

	dwhexec "github.com/getsynq/dwhsupport/exec"
	dwhexecmssql "github.com/getsynq/dwhsupport/exec/mssql"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
)

//go:embed query_catalog.sql
var queryCatalogSql string

func (e *MSSQLScrapper) QueryCatalog(ctx context.Context) ([]*scrapper.CatalogColumnRow, error) {
	classifications, err := e.sensitivityClassificationsOrNone(ctx)
	if err != nil {
		return nil, err
	}
	sql := scope.AppendScopeConditions(ctx, queryCatalogSql, "", "s.name", "t.name")
	return dwhexecmssql.NewQuerier[scrapper.CatalogColumnRow](e.executor).QueryMany(ctx, sql,
		dwhexec.WithPostProcessors(func(row *scrapper.CatalogColumnRow) (*scrapper.CatalogColumnRow, error) {
			row.Instance = e.conf.Host
			// Each row gets its own slice: the wrappers filter tags in place.
			if tags := classifications[classifiedColumn{schema: row.Schema, table: row.Table, column: row.Column}]; len(tags) > 0 {
				row.ColumnTags = slices.Clone(tags)
			}
			return row.ResolveNumeric(e.DialectType()), nil
		}),
	)
}
