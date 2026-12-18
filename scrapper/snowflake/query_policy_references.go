package snowflake

import (
	"context"
	"fmt"
	"strings"

	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/getsynq/dwhsupport/sqldialect"
	"github.com/pkg/errors"
	"github.com/samber/lo"
)

// policyReferencesQuery lists the masking policies on columns and the row
// access policies on tables and views. ACCOUNT_USAGE gives the policy name
// also to a role without APPLY on the policy, unlike GET_DDL, which writes
// unknown_policy then. A tag-based masking policy is listed on each column it
// masks. A reference that does not apply (POLICY_STATUS other than ACTIVE,
// for example two masking policies on one column) is left out.
var policyReferencesQuery = `
SELECT ref_database_name AS "database",
       ref_schema_name AS "schema",
       ref_entity_name AS "table",
       NVL(ref_column_name, '') AS "column",
       policy_kind AS "policy_kind",
       policy_db AS "policy_database",
       policy_schema AS "policy_schema",
       policy_name AS "policy_name"
FROM %[1]s.ACCOUNT_USAGE.POLICY_REFERENCES
WHERE policy_kind IN ('MASKING_POLICY', 'ROW_ACCESS_POLICY')
  AND NVL(policy_status, 'ACTIVE') = 'ACTIVE'
  AND UPPER(ref_database_name) IN (%[2]s)
/* SYNQ_SCOPE_FILTER */
ORDER BY ref_database_name, ref_schema_name, ref_entity_name, ref_column_name, policy_db, policy_schema, policy_name
`

type policyReferenceRow struct {
	Database       string `db:"database"`
	Schema         string `db:"schema"`
	Table          string `db:"table"`
	Column         string `db:"column"`
	PolicyKind     string `db:"policy_kind"`
	PolicyDatabase string `db:"policy_database"`
	PolicySchema   string `db:"policy_schema"`
	PolicyName     string `db:"policy_name"`
}

// queryPolicyReferences reads the masking and row access policies of every
// object in the databases. A masked column gets a masking_policy tag and a
// table with a row access policy a row_access_policy tag, each with the
// policy's `<POLICY_DB>.<POLICY_SCHEMA>.<POLICY_NAME>` as the value. It
// answers nil and an error when POLICY_REFERENCES cannot be read.
func (e *SnowflakeScrapper) queryPolicyReferences(ctx context.Context, databases []string) (*tagReferences, error) {
	result := newTagReferences()
	if len(databases) == 0 {
		return result, nil
	}
	dialect := sqldialect.NewSnowflakeDialect()
	names := lo.Map(databases, func(database string, _ int) string { return dialect.StringLiteral(strings.ToUpper(database)) })
	query := scope.AppendScopeConditions(
		ctx,
		fmt.Sprintf(policyReferencesQuery, e.accountUsageDb(), strings.Join(names, ", ")),
		"ref_database_name", "ref_schema_name", "ref_entity_name",
	)
	rows, err := e.executor.QueryRows(ctx, query)
	if err != nil {
		return nil, errors.Wrap(err, "failed to query policy references")
	}
	defer rows.Close()
	references, err := scrapper.ScanAll[policyReferenceRow](ctx, rows, "ACCOUNT_USAGE.POLICY_REFERENCES")
	if err != nil {
		return nil, errors.Wrap(err, "failed to read policy references")
	}

	seen := map[string]bool{}
	for _, reference := range references {
		key := tagReferenceTable{database: reference.Database, schema: reference.Schema, table: reference.Table}
		policy := strings.Join([]string{reference.PolicyDatabase, reference.PolicySchema, reference.PolicyName}, ".")
		dedupKey := strings.Join([]string{key.database, key.schema, key.table, reference.Column, reference.PolicyKind, policy}, "\x00")
		if seen[dedupKey] {
			continue
		}
		seen[dedupKey] = true
		switch reference.PolicyKind {
		case "MASKING_POLICY":
			if reference.Column == "" {
				continue
			}
			if result.columns[key] == nil {
				result.columns[key] = map[string][]*scrapper.Tag{}
			}
			result.columns[key][reference.Column] = append(
				result.columns[key][reference.Column],
				&scrapper.Tag{TagName: scrapper.MaskingPolicyTagName, TagValue: policy, Kind: scrapper.TagKindLabel},
			)
		case "ROW_ACCESS_POLICY":
			result.tables[key] = append(
				result.tables[key],
				&scrapper.Tag{TagName: scrapper.RowAccessPolicyTagName, TagValue: policy, Kind: scrapper.TagKindLabel},
			)
		}
	}
	return result, nil
}
