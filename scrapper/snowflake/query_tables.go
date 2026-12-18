package snowflake

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/getsynq/dwhsupport/logging"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/pkg/errors"
	"github.com/samber/lo"
)

var tablesQuery = `
	select
		t.table_catalog as "database",
        t.table_schema as "schema",
        t.table_name as "table",
        IFF(t.is_dynamic = 'YES', 'DYNAMIC TABLE', t.table_type) as "table_type",
        NVL2(t.comment, t.comment, '') as "description",
        (table_type='VIEW' OR table_type='MATERIALIZED VIEW') as "is_view",
        table_type='BASE TABLE' as "is_table",
        t.table_owner as "owner",
        t.created as "created_at"
	from
		%s.information_schema.tables as t
	where
		UPPER(t.table_schema) NOT IN ('INFORMATION_SCHEMA', 'SYSADMIN')
		/* SYNQ_SCOPE_FILTER */
	`

func (e *SnowflakeScrapper) QueryTables(origCtx context.Context, opts ...scrapper.QueryTablesOption) ([]*scrapper.TableRow, error) {
	if e.conf.CatalogFromAccountUsage {
		return e.queryTablesFromAccountUsage(origCtx)
	}
	databasesToQuery, err := e.GetDatabasesToQuery(origCtx)
	if err != nil {
		return nil, err
	}
	return e.queryTablesIn(origCtx, databasesToQuery)
}

// queryTablesIn reads the tables and streams of the databases from their
// INFORMATION_SCHEMA and SHOW STREAMS.
func (e *SnowflakeScrapper) queryTablesIn(origCtx context.Context, databasesToQuery []string) ([]*scrapper.TableRow, error) {
	finalResults, err := readDatabases(
		origCtx, databasesToQuery, 8, scrapper.OmittedObjects,
		func(groupCtx context.Context, database string) ([]*scrapper.TableRow, error) {
			var tmpResults []*scrapper.TableRow

			query := scope.AppendScopeConditions(groupCtx, fmt.Sprintf(tablesQuery, databaseIdent(database)), "", "t.table_schema", "t.table_name")
			rows, err := e.executor.QueryRows(groupCtx, query)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to query tables for database %s", database)
			}
			defer rows.Close()

			tableRows, err := scrapper.ScanAll[scrapper.TableRow](
				groupCtx, rows, fmt.Sprintf("%s.information_schema.tables", database),
			)
			if err != nil {
				return nil, err
			}
			for _, result := range tableRows {
				result.Instance = e.conf.Account
				if result.Description != nil && *result.Description == "" {
					result.Description = nil
				}
				result.Owner = lo.EmptyableToPtr(lo.FromPtr(result.Owner))
				result.CreatedAt = scrapper.UTCTimePtr(result.CreatedAt)
				tmpResults = append(tmpResults, result)
			}

			streamRows, err := e.showStreamsInDatabase(groupCtx, database)
			if err == nil {
				tmpResults = append(tmpResults, e.streamTableRows(streamRows)...)
			} else {
				logging.GetLogger(groupCtx).WithField("database", database).WithError(err).Error("SHOW STREAMS IN DATABASE failed")
			}

			return tmpResults, nil
		},
	)
	if scrapper.Failed(err) {
		return nil, err
	}

	// Post-filter for SHOW STREAMS results which bypass SQL scope conditions.
	return scope.FilterRows(finalResults, scope.GetScope(origCtx)), err
}

// streamTableRows lists streams as tables.
// streamTableType is the table type of a stream, on its table row and on the
// catalog rows of its columns.
const streamTableType = "STREAM"

func (e *SnowflakeScrapper) streamTableRows(streamRows []*ShowStreamsRow) []*scrapper.TableRow {
	var out []*scrapper.TableRow
	for _, streamRow := range streamRows {
		out = append(out, &scrapper.TableRow{
			Instance:  e.conf.Account,
			Database:  streamRow.DatabaseName,
			Schema:    streamRow.SchemaName,
			Table:     streamRow.Name,
			TableType: streamTableType,
			IsView:    false,
			IsTable:   true,
			Options: map[string]interface{}{
				"table_name": streamRow.TableName,
			},
			Description: lo.EmptyableToPtr(streamRow.Comment),
			Owner:       lo.EmptyableToPtr(streamRow.Owner),
			CreatedAt:   streamRow.CreatedAt,
			Annotations: []*scrapper.Annotation{
				{
					AnnotationName:  "stream_type",
					AnnotationValue: streamRow.Type,
				},
				{
					AnnotationName:  "stream_mode",
					AnnotationValue: streamRow.Mode,
				},
				{
					AnnotationName:  "stream_stale",
					AnnotationValue: streamRow.Stale,
				},
			},
		})
	}
	return out
}

// ShowStreamsRow represents the structure of a row returned by SHOW STREAMS command
type ShowStreamsRow struct {
	// CreatedOn is the timestamp when the stream was created
	CreatedOn string
	// CreatedAt is CreatedOn as an instant in UTC, nil when SHOW STREAMS did not return one
	CreatedAt *time.Time
	// Name is the name of the stream
	Name string
	// DatabaseName is the database containing the stream
	DatabaseName string
	// SchemaName is the schema containing the stream
	SchemaName string
	// Owner is the owner of the stream
	Owner string
	// Comment is the comment/description for the stream
	Comment string
	// TableName is the name of the source table the stream tracks
	TableName string
	// SourceType is the type of source object (Table, View, etc.)
	SourceType string
	// BaseTables lists the base tables the stream tracks
	BaseTables string
	// Type is the stream type (DELTA, etc.)
	Type string
	// Stale indicates whether the stream is stale (true/false)
	Stale string
	// Mode is the stream mode: DEFAULT (standard/delta), APPEND_ONLY, or INSERT_ONLY
	Mode string
	// StaleAfter is the timestamp when the stream becomes stale (empty if NULL)
	StaleAfter string
	// InvalidReason provides the reason if the stream is invalid (empty if NULL)
	InvalidReason string
	// OwnerRoleType is the type of owner role
	OwnerRoleType string
}

func (e *SnowflakeScrapper) showStreamsInDatabase(ctx context.Context, database string) ([]*ShowStreamsRow, error) {
	var results []*ShowStreamsRow

	rows, err := e.executor.QueryRows(ctx, fmt.Sprintf("SHOW STREAMS IN DATABASE %s", databaseIdent(database)))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Use MapScan rather than StructScan: Snowflake's SHOW STREAMS returns NULL for
	// several columns (stale_after, invalid_reason, ...) which cannot be scanned into
	// a plain `string`. MapScan tolerates NULL and is also resilient to column set
	// changes across Snowflake versions.
	for rows.Next() {
		tmp := map[string]any{}
		if err := rows.MapScan(tmp); err != nil {
			return nil, err
		}
		results = append(results, &ShowStreamsRow{
			CreatedOn:     mapStr(tmp, "created_on"),
			CreatedAt:     mapTime(tmp, "created_on"),
			Name:          mapStr(tmp, "name"),
			DatabaseName:  mapStr(tmp, "database_name"),
			SchemaName:    mapStr(tmp, "schema_name"),
			Owner:         mapStr(tmp, "owner"),
			Comment:       mapStr(tmp, "comment"),
			TableName:     mapStr(tmp, "table_name"),
			SourceType:    mapStr(tmp, "source_type"),
			BaseTables:    mapStr(tmp, "base_tables"),
			Type:          mapStr(tmp, "type"),
			Stale:         mapStr(tmp, "stale"),
			Mode:          mapStr(tmp, "mode"),
			StaleAfter:    mapStr(tmp, "stale_after"),
			InvalidReason: mapStr(tmp, "invalid_reason"),
			OwnerRoleType: mapStr(tmp, "owner_role_type"),
		})
	}

	return results, nil
}

func mapStr(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	case []byte:
		return string(s)
	default:
		return fmt.Sprint(v)
	}
}

// mapTime reads a timestamp column of a MapScan row, nil when it is absent, NULL or not a time.
func mapTime(m map[string]any, key string) *time.Time {
	t, ok := m[key].(time.Time)
	if !ok {
		return nil
	}
	return scrapper.UTCTimePtr(&t)
}

func (e *SnowflakeScrapper) showShares(ctx context.Context) ([]*ShareDesc, error) {
	rows, err := e.executor.QueryRows(ctx, "SHOW SHARES")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var shares []*ShareDesc
	for rows.Next() {
		share := &ShareDesc{}
		tmp := map[string]interface{}{}
		if err := rows.MapScan(tmp); err != nil {
			return nil, err
		}
		share.Name = tmp["name"].(string)
		share.Kind = tmp["kind"].(string)
		share.OwnerAccount = tmp["owner_account"].(string)
		share.DatabaseName = tmp["database_name"].(string)
		share.To = tmp["to"].(string)
		share.Owner = tmp["owner"].(string)
		share.Comment = tmp["comment"].(string)
		share.ListingGlobalName = tmp["listing_global_name"].(string)

		if share.OwnerAccount == "SNOWFLAKE" && share.Name == "ACCOUNT_USAGE" {
			continue
		}
		if strings.HasPrefix(share.OwnerAccount, "SFSALESSHARED.") {
			continue
		}
		if strings.HasPrefix(share.OwnerAccount, "WEATHERSOURCE.") {
			continue
		}

		if share.Kind == "INBOUND" {
			if err := e.executor.Select(
				ctx, &share.Objects, fmt.Sprintf("DESCRIBE SHARE %s.%s", share.OwnerAccount, share.Name),
			); err != nil {
				return nil, err
			}
		}
		if share.Kind == "OUTBOUND" {
			if err := e.executor.Select(ctx, &share.Objects, fmt.Sprintf("DESCRIBE SHARE %s", share.Name)); err != nil {
				return nil, err
			}
		}

		shares = append(shares, share)
	}
	if len(shares) > 0 {
		logging.GetLogger(ctx).WithField("shares", shares).Info("show shares")
	} else {
		logging.GetLogger(ctx).Info("no shares")
	}
	return shares, nil
}

type ShareObject struct {
	Kind     string    `db:"kind"      json:"kind"`
	Name     string    `db:"name"      json:"name"`
	SharedOn time.Time `db:"shared_on" json:"shared_on"`
}

type ShareDesc struct {
	Name              string         `db:"name"                json:"name"`
	Kind              string         `db:"kind"                json:"kind"`
	OwnerAccount      string         `db:"owner_account"       json:"owner_account"`
	DatabaseName      string         `db:"database_name"       json:"database_name"`
	To                string         `db:"to"                  json:"to"`
	Owner             string         `db:"owner"               json:"owner"`
	Comment           string         `db:"comment"             json:"comment"`
	ListingGlobalName string         `db:"listing_global_name" json:"listing_global_name"`
	Objects           []*ShareObject `                         json:"objects"`
}

func (d *ShareDesc) String() string {
	return fmt.Sprintf(
		"Name: %s, Kind: %s, OwnerAccount: %s, DatabaseName: %s, To: %s, Owner: %s, Comment: %s, ListingGlobalName: %s", d.Name, d.Kind,
		d.OwnerAccount, d.DatabaseName, d.To, d.Owner, d.Comment, d.ListingGlobalName,
	)
}
