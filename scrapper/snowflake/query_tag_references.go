package snowflake

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/getsynq/dwhsupport/logging"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/getsynq/dwhsupport/sqldialect"
	"github.com/pkg/errors"
	"github.com/samber/lo"
	"github.com/sirupsen/logrus"
)

// tagReferencesQuery lists the tags assigned directly to tables, views and
// their columns. ACCOUNT_USAGE has no masking, unlike GET_DDL without APPLY
// TAG, and lags behind by up to two hours. A tag inherited from a database or
// a schema is left out, as it is no assignment of the object's own.
var tagReferencesQuery = `
SELECT object_database AS "database",
       object_schema AS "schema",
       object_name AS "table",
       NVL(column_name, '') AS "column",
       domain AS "domain",
       tag_database AS "tag_database",
       tag_schema AS "tag_schema",
       tag_name AS "tag_name",
       NVL(tag_value, '') AS "tag_value"
FROM %[1]s.ACCOUNT_USAGE.TAG_REFERENCES
WHERE object_deleted IS NULL
  AND domain IN ('TABLE', 'COLUMN')
  AND UPPER(object_database) IN (%[2]s)
/* SYNQ_SCOPE_FILTER */
ORDER BY tag_database, tag_schema, tag_name, tag_value
`

type tagReferenceRow struct {
	Database    string `db:"database"`
	Schema      string `db:"schema"`
	Table       string `db:"table"`
	Column      string `db:"column"`
	Domain      string `db:"domain"`
	TagDatabase string `db:"tag_database"`
	TagSchema   string `db:"tag_schema"`
	TagName     string `db:"tag_name"`
	TagValue    string `db:"tag_value"`
}

type tagReferenceTable struct {
	database, schema, table string
}

// tagReferences are the tags of the tables and columns of one scan, by the
// names Snowflake reports in information_schema: the tags of TAG_REFERENCES and
// the policies of POLICY_REFERENCES.
type tagReferences struct {
	tables  map[tagReferenceTable][]*scrapper.Tag
	columns map[tagReferenceTable]map[string][]*scrapper.Tag
	// policiesRead are the databases whose masking policies POLICY_REFERENCES
	// gave. It holds no imported share, as ACCOUNT_USAGE lists only the objects
	// the account owns.
	policiesRead map[string]bool
}

func newTagReferences() *tagReferences {
	return &tagReferences{
		tables:       map[tagReferenceTable][]*scrapper.Tag{},
		columns:      map[tagReferenceTable]map[string][]*scrapper.Tag{},
		policiesRead: map[string]bool{},
	}
}

// queryTagReferences reads the tags of every object in the databases. It
// answers nil and an error when TAG_REFERENCES cannot be read; the caller goes
// on without these tags.
func (e *SnowflakeScrapper) queryTagReferences(ctx context.Context, databases []string) (*tagReferences, error) {
	result := newTagReferences()
	if len(databases) == 0 {
		return result, nil
	}
	dialect := sqldialect.NewSnowflakeDialect()
	names := lo.Map(databases, func(database string, _ int) string { return dialect.StringLiteral(strings.ToUpper(database)) })
	query := scope.AppendScopeConditions(
		ctx,
		fmt.Sprintf(tagReferencesQuery, e.accountUsageDb(), strings.Join(names, ", ")),
		"object_database", "object_schema", "object_name",
	)
	rows, err := e.executor.QueryRows(ctx, query)
	if err != nil {
		return nil, errors.Wrap(err, "failed to query tag references")
	}
	defer rows.Close()
	references, err := scrapper.ScanAll[tagReferenceRow](ctx, rows, "ACCOUNT_USAGE.TAG_REFERENCES")
	if err != nil {
		return nil, errors.Wrap(err, "failed to read tag references")
	}

	seen := map[string]bool{}
	for _, reference := range references {
		key := tagReferenceTable{database: reference.Database, schema: reference.Schema, table: reference.Table}
		tag := &scrapper.Tag{
			TagName:  strings.Join([]string{reference.TagDatabase, reference.TagSchema, reference.TagName}, "."),
			TagValue: reference.TagValue,
			Kind:     scrapper.TagKindGovernedTag,
		}
		dedupKey := strings.Join([]string{key.database, key.schema, key.table, reference.Column, tag.TagName, tag.TagValue}, "\x00")
		if seen[dedupKey] {
			continue
		}
		seen[dedupKey] = true
		switch reference.Domain {
		case "TABLE":
			result.tables[key] = append(result.tables[key], tag)
		case "COLUMN":
			if reference.Column == "" {
				continue
			}
			if result.columns[key] == nil {
				result.columns[key] = map[string][]*scrapper.Tag{}
			}
			result.columns[key][reference.Column] = append(result.columns[key][reference.Column], tag)
		}
	}
	return result, nil
}

// apply sets the tags on the catalog rows of the objects they belong to, and
// marks the rows whose masking policies were read. A stream gets no mark:
// POLICY_REFERENCES does not list it, and a query on it is masked by the
// policies of the table it tracks.
func (r *tagReferences) apply(rows []*scrapper.CatalogColumnRow) {
	for _, row := range rows {
		row.MaskingPoliciesRead = r.policiesRead[row.Database] && row.TableType != streamTableType
		key := tagReferenceTable{database: row.Database, schema: row.Schema, table: row.Table}
		// Each row gets its own slice: the wrappers filter tags in place.
		if tags := r.tables[key]; len(tags) > 0 {
			row.TableTags = slices.Clone(tags)
		}
		if tags := r.columns[key][row.Column]; len(tags) > 0 {
			row.ColumnTags = slices.Clone(tags)
		}
	}
}

// merge adds the tags and the read databases of other to r.
func (r *tagReferences) merge(other *tagReferences) {
	for database := range other.policiesRead {
		r.policiesRead[database] = true
	}
	for key, tags := range other.tables {
		r.tables[key] = append(r.tables[key], tags...)
	}
	for key, columns := range other.columns {
		if r.columns[key] == nil {
			r.columns[key] = map[string][]*scrapper.Tag{}
		}
		for column, tags := range columns {
			r.columns[key][column] = append(r.columns[key][column], tags...)
		}
	}
}

// queryObjectTags reads the tags of TAG_REFERENCES and the policies of
// POLICY_REFERENCES. A read of POLICY_REFERENCES marks the databases it covers
// as read, except the imported shares. A refused read gives no tags from that
// read, and a refused POLICY_REFERENCES marks no database: a role
// without IMPORTED PRIVILEGES on the SNOWFLAKE database, or an AccountUsageDb
// that does not exist. The tables then keep what GET_DDL gives in
// QuerySqlDefinitions. A refusal is the same on every scan, so the tags do not
// come and go. Any other failure fails the catalog: a catalog is a full
// snapshot, so a catalog without the tags of one scan would drop them
// downstream until the next scan.
func (e *SnowflakeScrapper) queryObjectTags(ctx context.Context, databases []string) (*tagReferences, error) {
	shares, err := e.importedShares(ctx)
	if err != nil {
		return nil, err
	}
	result := newTagReferences()
	for _, read := range []struct {
		what         string
		query        func(context.Context, []string) (*tagReferences, error)
		readPolicies bool
	}{
		{what: "tag references", query: e.queryTagReferences},
		{what: "policy references", query: e.queryPolicyReferences, readPolicies: true},
	} {
		references, err := read.query(ctx, databases)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			if !isRefused(err) {
				return nil, err
			}
			logging.GetLogger(ctx).WithError(err).WithFields(logrus.Fields{"account_usage_db": e.accountUsageDb()}).
				Warnf("%s refused, catalog read without them", read.what)
			continue
		}
		if read.readPolicies {
			for _, database := range databases {
				if !shares[database] {
					references.policiesRead[database] = true
				}
			}
		}
		result.merge(references)
	}
	return result, nil
}

// addObjectTags sets the tags and policies that queryObjectTags reads on the
// rows.
func (e *SnowflakeScrapper) addObjectTags(ctx context.Context, databases []string, rows []*scrapper.CatalogColumnRow) error {
	references, err := e.queryObjectTags(ctx, databases)
	if err != nil {
		return err
	}
	references.apply(rows)
	return nil
}
