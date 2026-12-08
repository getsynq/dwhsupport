package snowflake

import (
	"context"
	"strings"

	"github.com/getsynq/dwhsupport/exec/querystats"
	"github.com/getsynq/dwhsupport/logging"
	"github.com/getsynq/dwhsupport/rowscan"
	"github.com/getsynq/dwhsupport/scrapper"
	dwhsql "github.com/getsynq/dwhsupport/sqldialect"
	"github.com/jmoiron/sqlx"
	"github.com/pkg/errors"
	"github.com/samber/lo"
	"github.com/sirupsen/logrus"
)

// ErrUnsupportedFeatureDataLineage is an account whose edition has no data
// lineage. It holds for every table of the account, so asking table by table is
// pointless.
var ErrUnsupportedFeatureDataLineage = errors.New("Unsupported feature 'Data Lineage'")

// ErrGetLineageUnknown is an account whose role cannot resolve
// SNOWFLAKE.CORE.GET_LINEAGE at all. Like ErrUnsupportedFeatureDataLineage it
// holds for every table of the account, so asking table by table is pointless.
var ErrGetLineageUnknown = errors.New("Unknown user-defined table function SNOWFLAKE.CORE.GET_LINEAGE")

// IsUnsupportedFeatureDataLineageError matches Snowflake's error for an account
// whose edition has no data lineage.
func IsUnsupportedFeatureDataLineageError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "Unsupported feature 'Data Lineage'")
}

// IsGetLineageUnknownError matches Snowflake's compilation error for a call to
// GET_LINEAGE that the account or role cannot resolve. Snowflake upper-cases
// the unquoted name in the message, but a case-insensitive match costs nothing.
func IsGetLineageUnknownError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), "unknown user-defined table function snowflake.core.get_lineage")
}

// getLineageMandatoryColumns are the columns a lineage edge is meaningless
// without: the two endpoints and the hop count the caller filters on.
var getLineageMandatoryColumns = []string{
	"SOURCE_OBJECT_DATABASE",
	"SOURCE_OBJECT_SCHEMA",
	"SOURCE_OBJECT_NAME",
	"SOURCE_OBJECT_DOMAIN",
	"TARGET_OBJECT_DATABASE",
	"TARGET_OBJECT_SCHEMA",
	"TARGET_OBJECT_NAME",
	"TARGET_OBJECT_DOMAIN",
	"DISTANCE",
}

// GetLineageRow is one GET_LINEAGE edge whose two ends are both identified.
type GetLineageRow struct {
	// The Snowflake account, which GET_LINEAGE does not return. The scrapper sets
	// it from its configuration.
	SourceObjectInstance string
	// The database that contains the source object
	SourceObjectDatabase string
	// The schema that contains the source object
	SourceObjectSchema string
	// The unqualified name of the source object
	SourceObjectName string
	// The domain of the source object (COLUMN, TABLE, DATASET, MODULE, STAGE)
	SourceObjectDomain string
	// The version of the source object (NULL if not versioned)
	SourceObjectVersion *string
	// The name of the source column (NULL if not a column)
	SourceColumnName *string
	// The status of the source object (ACTIVE, MASKED)
	SourceStatus string
	// The Snowflake account, as for SourceObjectInstance.
	TargetObjectInstance string
	// The database that contains the target object
	TargetObjectDatabase string
	// The schema that contains the target object
	TargetObjectSchema string
	// The unqualified name of the target object
	TargetObjectName string
	// The domain of the target object (COLUMN, TABLE, DATASET, MODULE, STAGE)
	TargetObjectDomain string
	// The version of the target object (NULL if not versioned)
	TargetObjectVersion *string
	// The name of the target column (NULL if not a column)
	TargetColumnName *string
	// The status of the target object (ACTIVE, MASKED)
	TargetStatus string
	// The distance of the target object from the source object
	Distance int
	// Details about how lineage between source and target was established
	Process interface{}
}

// getLineageResultRow is a GET_LINEAGE row as Snowflake returns it. Every
// column is nullable: GET_LINEAGE can return an edge to an object it cannot
// name, and nothing in its documentation promises any column is set.
type getLineageResultRow struct {
	SourceObjectDatabase *string     `db:"SOURCE_OBJECT_DATABASE"`
	SourceObjectSchema   *string     `db:"SOURCE_OBJECT_SCHEMA"`
	SourceObjectName     *string     `db:"SOURCE_OBJECT_NAME"`
	SourceObjectDomain   *string     `db:"SOURCE_OBJECT_DOMAIN"`
	SourceObjectVersion  *string     `db:"SOURCE_OBJECT_VERSION"`
	SourceColumnName     *string     `db:"SOURCE_COLUMN_NAME"`
	SourceStatus         *string     `db:"SOURCE_STATUS"`
	TargetObjectDatabase *string     `db:"TARGET_OBJECT_DATABASE"`
	TargetObjectSchema   *string     `db:"TARGET_OBJECT_SCHEMA"`
	TargetObjectName     *string     `db:"TARGET_OBJECT_NAME"`
	TargetObjectDomain   *string     `db:"TARGET_OBJECT_DOMAIN"`
	TargetObjectVersion  *string     `db:"TARGET_OBJECT_VERSION"`
	TargetColumnName     *string     `db:"TARGET_COLUMN_NAME"`
	TargetStatus         *string     `db:"TARGET_STATUS"`
	Distance             *int        `db:"DISTANCE"`
	Process              interface{} `db:"PROCESS"`
}

// toEdge returns the edge between two objects of account, and false when the
// row does not name both ends or has no distance. Such a row cannot become an
// edge: a caller keys lineage by both ends' FQNs and decides from the distance
// whether the source's own lineage was fetched with it.
func (r *getLineageResultRow) toEdge(account string) (*GetLineageRow, bool) {
	identity := []*string{
		r.SourceObjectDatabase, r.SourceObjectSchema, r.SourceObjectName,
		r.TargetObjectDatabase, r.TargetObjectSchema, r.TargetObjectName,
	}
	for _, part := range identity {
		if lo.FromPtr(part) == "" {
			return nil, false
		}
	}
	if r.Distance == nil {
		return nil, false
	}
	return &GetLineageRow{
		SourceObjectInstance: account,
		SourceObjectDatabase: *r.SourceObjectDatabase,
		SourceObjectSchema:   *r.SourceObjectSchema,
		SourceObjectName:     *r.SourceObjectName,
		SourceObjectDomain:   lo.FromPtr(r.SourceObjectDomain),
		SourceObjectVersion:  r.SourceObjectVersion,
		SourceColumnName:     r.SourceColumnName,
		SourceStatus:         lo.FromPtr(r.SourceStatus),
		TargetObjectInstance: account,
		TargetObjectDatabase: *r.TargetObjectDatabase,
		TargetObjectSchema:   *r.TargetObjectSchema,
		TargetObjectName:     *r.TargetObjectName,
		TargetObjectDomain:   lo.FromPtr(r.TargetObjectDomain),
		TargetObjectVersion:  r.TargetObjectVersion,
		TargetColumnName:     r.TargetColumnName,
		TargetStatus:         lo.FromPtr(r.TargetStatus),
		Distance:             *r.Distance,
		Process:              r.Process,
	}, true
}

func (r GetLineageRow) SourceFqn() scrapper.DwhFqn {
	return scrapper.DwhFqn{
		InstanceName: r.SourceObjectInstance,
		DatabaseName: r.SourceObjectDatabase,
		SchemaName:   r.SourceObjectSchema,
		ObjectName:   r.SourceObjectName,
	}
}

func (r GetLineageRow) TargetFqn() scrapper.DwhFqn {
	return scrapper.DwhFqn{
		InstanceName: r.TargetObjectInstance,
		DatabaseName: r.TargetObjectDatabase,
		SchemaName:   r.TargetObjectSchema,
		ObjectName:   r.TargetObjectName,
	}
}

// QueryTableLineage reads the upstream lineage of one table or view with
// SNOWFLAKE.CORE.GET_LINEAGE, up to depth hops. Masked objects are left out.
// It returns ErrUnsupportedFeatureDataLineage or ErrGetLineageUnknown when the
// account cannot answer GET_LINEAGE for any table.
func (e *SnowflakeScrapper) QueryTableLineage(ctx context.Context, fqn scrapper.DwhFqn, depth int) ([]*GetLineageRow, error) {
	collector, ctx := querystats.Start(ctx)
	defer collector.Finish()

	sql, err := tableLineageSql(depth)
	if err != nil {
		return nil, err
	}
	dbFqn, err := lineageObjectName(fqn)
	if err != nil {
		return nil, err
	}

	rows, err := e.Executor().QueryRows(ctx, sql, dbFqn)
	if err != nil {
		if IsUnsupportedFeatureDataLineageError(err) {
			return nil, ErrUnsupportedFeatureDataLineage
		}
		if IsGetLineageUnknownError(err) {
			return nil, ErrGetLineageUnknown
		}
		return nil, err
	}
	defer rows.Close()

	scanned, err := scanLineageRows(ctx, rows, e.conf.Account)
	if err != nil {
		return nil, err
	}
	collector.SetRowsProduced(int64(len(scanned.edges)))

	if scanned.unidentifiedCount > 0 {
		logging.GetLogger(ctx).WithFields(logrus.Fields{
			"db_fqn":                 dbFqn,
			"row_count":              scanned.rowCount,
			"unidentified_row_count": scanned.unidentifiedCount,
		}).Info("GET_LINEAGE returned edges without a named source or target, skipping them")
	}
	return scanned.edges, nil
}

// lineageObjectName is the object name GET_LINEAGE is asked about. Each part
// is a name as Snowflake reports it in information_schema, and is quoted, as
// GET_LINEAGE resolves the name as a reference. Unquoted, a lower-case schema
// `raw` folds to `RAW`, and a name with a dot or a dash does not parse.
func lineageObjectName(fqn scrapper.DwhFqn) (string, error) {
	name, err := dwhsql.QualifiedIdent(
		dwhsql.CanonicalIdent(fqn.DatabaseName),
		dwhsql.CanonicalIdent(fqn.SchemaName),
		dwhsql.CanonicalIdent(fqn.ObjectName),
	).ToSql(dwhsql.NewSnowflakeDialect())
	if err != nil {
		return "", errors.Wrap(err, "failed to quote the name of the table to read the lineage of")
	}
	return name, nil
}

func tableLineageSql(depth int) (string, error) {
	sel := dwhsql.
		NewSelect().
		Cols(dwhsql.Star()).
		From(
			dwhsql.TableFn(
				"SNOWFLAKE.CORE.GET_LINEAGE",
				dwhsql.Sql("?"), dwhsql.String("TABLE"),
				dwhsql.String("UPSTREAM"),
				dwhsql.Int64(int64(depth)),
			),
		).Where(
		dwhsql.NotIn(dwhsql.Identifier("SOURCE_STATUS"), dwhsql.String("MASKED")),
		dwhsql.NotIn(dwhsql.Identifier("TARGET_STATUS"), dwhsql.String("MASKED")),
	)
	return sel.ToSql(dwhsql.NewSnowflakeDialect())
}

// scannedLineage is what one GET_LINEAGE result set yielded.
type scannedLineage struct {
	// edges are the rows between two different, fully named objects.
	edges []*GetLineageRow
	// rowCount is every row read.
	rowCount int
	// unidentifiedCount is the rows dropped for not naming both ends.
	unidentifiedCount int
}

// scanLineageRows drains a GET_LINEAGE result set into the edges between two
// different objects of account. A row that does not name both of its ends is
// counted and dropped rather than failing the result set, so one object
// Snowflake cannot name does not cost the table the rest of its lineage.
func scanLineageRows(ctx context.Context, rows *sqlx.Rows, account string) (*scannedLineage, error) {
	// GET_LINEAGE is a table function on a Snowflake-managed schema, so its shape
	// is the vendor's to change. Scan what the result set actually carries rather
	// than insisting it match getLineageResultRow column for column.
	scanner, err := rowscan.New[getLineageResultRow](rows)
	if err != nil {
		return nil, err
	}
	scanner.LogColumnDrift(ctx, "SNOWFLAKE.CORE.GET_LINEAGE")
	if err := scanner.RequireColumns(getLineageMandatoryColumns...); err != nil {
		return nil, errors.Wrap(err, "SNOWFLAKE.CORE.GET_LINEAGE is not compatible")
	}

	scanned := &scannedLineage{}
	for rows.Next() {
		row := &getLineageResultRow{}
		if err := scanner.Scan(rows, row); err != nil {
			return nil, err
		}
		scanned.rowCount++

		edge, ok := row.toEdge(account)
		if !ok {
			scanned.unidentifiedCount++
			continue
		}
		if edge.SourceFqn() == edge.TargetFqn() {
			continue
		}

		scanned.edges = append(scanned.edges, edge)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return scanned, nil
}
