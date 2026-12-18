package mssql

import (
	"context"
	"database/sql"
	_ "embed"
	"strings"

	"github.com/getsynq/dwhsupport/logging"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/pkg/errors"
)

//go:embed query_sensitivity_classifications.sql
var querySensitivityClassificationsSql string

// The tag names of a sensitivity classification. SQL Server gives each
// classified column a label and an information type, and either can be
// missing.
const (
	sensitivityLabelTagName = "sensitivity_label"
	informationTypeTagName  = "information_type"
)

type sensitivityClassificationRow struct {
	Schema          string         `db:"schema"`
	Table           string         `db:"table"`
	Column          string         `db:"column"`
	Label           sql.NullString `db:"label"`
	InformationType sql.NullString `db:"information_type"`
}

type classifiedColumn struct {
	schema, table, column string
}

// querySensitivityClassifications reads the sensitivity classification of the
// columns of the database, the built-in PII marker of SQL Server, Azure SQL
// and Synapse (ADD SENSITIVITY CLASSIFICATION). Each column gets a
// sensitivity_label tag and an information_type tag, for what of the two the
// classification holds.
func (e *MSSQLScrapper) querySensitivityClassifications(ctx context.Context) (map[classifiedColumn][]*scrapper.Tag, error) {
	query := scope.AppendScopeConditions(ctx, querySensitivityClassificationsSql, "", "s.name", "o.name")
	var rows []sensitivityClassificationRow
	if err := e.executor.Select(ctx, &rows, query); err != nil {
		return nil, errors.Wrap(err, "failed to query sensitivity classifications")
	}
	result := map[classifiedColumn][]*scrapper.Tag{}
	for _, row := range rows {
		key := classifiedColumn{schema: row.Schema, table: row.Table, column: row.Column}
		if label := strings.TrimSpace(row.Label.String); label != "" {
			result[key] = append(result[key], &scrapper.Tag{TagName: sensitivityLabelTagName, TagValue: label, Kind: scrapper.TagKindLabel})
		}
		if informationType := strings.TrimSpace(row.InformationType.String); informationType != "" {
			result[key] = append(
				result[key],
				&scrapper.Tag{TagName: informationTypeTagName, TagValue: informationType, Kind: scrapper.TagKindLabel},
			)
		}
	}
	return result, nil
}

// sensitivityClassificationsOrNone reads the sensitivity classifications, as
// querySensitivityClassifications does. The read is best-effort: a user
// without VIEW ANY SENSITIVITY CLASSIFICATION reads no rows and no error, and
// a server older than SQL Server 2019 has no sys.sensitivity_classifications.
// A failed read gives no tags, and the catalog read goes on without them. It
// answers an error only when the context is done.
func (e *MSSQLScrapper) sensitivityClassificationsOrNone(ctx context.Context) (map[classifiedColumn][]*scrapper.Tag, error) {
	classifications, err := e.querySensitivityClassifications(ctx)
	if err == nil {
		return classifications, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	logging.GetLogger(ctx).WithError(err).Warn("cannot read sensitivity classifications, catalog read without them")
	return nil, nil
}
