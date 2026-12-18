package scrapper

import (
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/samber/lo"
)

type DwhFqn struct {
	InstanceName string
	DatabaseName string
	SchemaName   string
	ObjectName   string
}

type HasTableFqn interface {
	TableFqn() DwhFqn
}

type TableMetricsRow struct {
	Instance  string     `db:"instance"   json:"instance"   ch:"instance"   bigquery:"instance"`
	Database  string     `db:"database"   json:"database"   ch:"_database"  bigquery:"database"`
	Schema    string     `db:"schema"     json:"schema"     ch:"schema"     bigquery:"schema"`
	Table     string     `db:"table"      json:"table"      ch:"table"      bigquery:"table"`
	RowCount  *int64     `db:"row_count"  json:"row_count"  ch:"row_count"  bigquery:"row_count"`
	UpdatedAt *time.Time `db:"updated_at" json:"updated_at" ch:"updated_at" bigquery:"updated_at"`
	SizeBytes *int64     `db:"size_bytes" json:"size_bytes" ch:"size_bytes" bigquery:"size_bytes"`
	// NotReRead lists the metrics this read left unset because the table has not changed since
	// the last fetch and reading them again is expensive, so the scrapper skipped it. The value
	// the last read of the table reported still holds, and a caller that kept it fills it in with
	// ReuseLastReading. An unset metric not listed here is one the warehouse did not report.
	NotReRead []TableMetric `db:"-" json:"not_re_read,omitempty" ch:"-" bigquery:"-"`
}

// TableMetric names one metric of a TableMetricsRow.
type TableMetric string

const (
	TableMetricRowCount  TableMetric = "row_count"
	TableMetricSizeBytes TableMetric = "size_bytes"
)

// MarkNotReRead records that the expensive read of the table was skipped as it has not changed
// since the last fetch. Only the metrics the cheap read left unset are listed: one it did report
// is current.
func (r *TableMetricsRow) MarkNotReRead() {
	r.NotReRead = nil
	if r.RowCount == nil {
		r.NotReRead = append(r.NotReRead, TableMetricRowCount)
	}
	if r.SizeBytes == nil {
		r.NotReRead = append(r.NotReRead, TableMetricSizeBytes)
	}
}

// ReuseLastReading fills each metric listed in NotReRead from the last reading of the same table,
// and leaves listed only those the last reading did not have either. A metric this read did
// report is never replaced.
func (r *TableMetricsRow) ReuseLastReading(rowCount, sizeBytes *int64) {
	var still []TableMetric
	for _, metric := range r.NotReRead {
		var field **int64
		var last *int64
		switch metric {
		case TableMetricRowCount:
			field, last = &r.RowCount, rowCount
		case TableMetricSizeBytes:
			field, last = &r.SizeBytes, sizeBytes
		default:
			still = append(still, metric)
			continue
		}
		if *field != nil {
			continue
		}
		if last == nil {
			still = append(still, metric)
			continue
		}
		*field = lo.ToPtr(*last)
	}
	r.NotReRead = still
}

func (r TableMetricsRow) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: r.Instance,
		DatabaseName: r.Database,
		SchemaName:   r.Schema,
		ObjectName:   r.Table,
	}
}

// TagKind says what a warehouse means by a tag, as the platforms use one word
// for things that work differently.
type TagKind string

const (
	// TagKindLabel is free key-value metadata on an object: BigQuery labels,
	// Databricks tags and the parts of a SQL Server sensitivity classification.
	// The name is the key, the value may be empty.
	TagKindLabel TagKind = "label"
	// TagKindGovernedTag is a tag that is an object of its own, with the values
	// it allows and the policies it carries: Snowflake tags. The name is the
	// tag's `<TAG_DATABASE>.<TAG_SCHEMA>.<TAG_NAME>`, unquoted, as Snowflake
	// stores it.
	TagKindGovernedTag TagKind = "governed_tag"
	// TagKindPolicyTag is a classification in a taxonomy that controls who
	// reads a column: BigQuery policy tags, on columns only. The name is the
	// display name of the taxonomy and the value the display path of the policy
	// tag inside it, `<parent>:...:<tag>`. One whose taxonomy could not be read
	// is named by resource instead, see IsUnresolvedPolicyTag.
	TagKindPolicyTag TagKind = "policy_tag"
)

// The names of the label tags that say a policy of the platform is attached
// to an object. The value is the full name of the policy, or empty when the
// platform does not give it.
const (
	// MaskingPolicyTagName is on a column that the platform masks: a Snowflake
	// masking policy.
	MaskingPolicyTagName = "masking_policy"
	// RowAccessPolicyTagName is on a table whose rows the platform filters: a
	// Snowflake row access policy.
	RowAccessPolicyTagName = "row_access_policy"
)

// Tag is a tag or label the warehouse assigns to a table or a column. Kind
// says which, and the name is the platform's own, with nothing added to it.
type Tag struct {
	TagName  string  `json:"tag_name"`
	TagValue string  `json:"tag_value"`
	Kind     TagKind `json:"kind,omitempty"`
}

// IsUnresolvedPolicyTag is whether this is a policy tag whose taxonomy could
// not be read, so it carries the taxonomy's resource name as its name and the
// policy tag's resource name as its value, rather than their display names.
func (t Tag) IsUnresolvedPolicyTag() bool {
	return t.Kind == TagKindPolicyTag && strings.HasPrefix(t.TagName, policyTagResourcePrefix)
}

// policyTagResourcePrefix starts the resource name of a Data Catalog taxonomy.
// A display name cannot start with it, as it holds a '/'.
const policyTagResourcePrefix = "projects/"

func (t Tag) String() string {
	return fmt.Sprintf("%s:%s", t.TagName, t.TagValue)
}

type CatalogColumnRow struct {
	Instance           string  `db:"instance"             json:"instance"             ch:"instance"             bigquery:"instance"`
	Database           string  `db:"database"             json:"database"             ch:"_database"            bigquery:"database"`
	Schema             string  `db:"schema"               json:"schema"               ch:"schema"               bigquery:"schema"`
	Table              string  `db:"table"                json:"table"                ch:"table"                bigquery:"table"`
	IsView             bool    `db:"is_view"              json:"is_view"              ch:"is_view"              bigquery:"is_view"`
	IsTable            bool    `db:"is_table"             json:"is_table"             ch:"is_table"             bigquery:"is_table"`
	IsMaterializedView bool    `db:"is_materialized_view" json:"is_materialized_view" ch:"is_materialized_view" bigquery:"is_materialized_view"`
	TableType          string  `db:"table_type"           json:"table_type"           ch:"table_type"           bigquery:"table_type"`
	Column             string  `db:"column"               json:"column"               ch:"column"               bigquery:"column"`
	Type               string  `db:"type"                 json:"type"                 ch:"type"                 bigquery:"type"`
	Position           int32   `db:"position"             json:"position"             ch:"position"             bigquery:"position"`
	Comment            *string `db:"comment"              json:"comment"              ch:"comment"              bigquery:"comment"`
	TableComment       *string `db:"table_comment"        json:"table_comment"        ch:"table_comment"        bigquery:"table_comment"`
	ColumnTags         []*Tag  `                          json:"column_tags"`
	TableTags          []*Tag  `                          json:"table_tags"`
	IsStructColumn     bool    `db:"is_struct_column"     json:"is_struct_column"     ch:"is_struct_column"     bigquery:"is_struct_column"`
	IsArrayColumn      bool    `db:"is_array_column"      json:"is_array_column"      ch:"is_array_column"      bigquery:"is_array_column"`
	FieldSchemas       []*SchemaColumnField
	// Precision and Scale are an exact numeric column's declared size, and
	// NumericCategory what kind of number the column holds, all filled by
	// ResolveNumeric. Both sizes are nil for every other column, and for a
	// numeric whose size the warehouse does not report: a nil scale is not a
	// scale of 0.
	Precision       *int64          `db:"numeric_precision" json:"precision,omitempty"        ch:"numeric_precision"`
	Scale           *int64          `db:"numeric_scale"     json:"scale,omitempty"            ch:"numeric_scale"`
	NumericCategory NumericCategory `                       json:"numeric_category,omitempty"`
	// IsNullable is true when the column accepts NULL and false when it is
	// declared NOT NULL. Nil when the warehouse does not report it, which is
	// never read as either.
	IsNullable *bool `db:"is_nullable" json:"is_nullable,omitempty" ch:"is_nullable" bigquery:"is_nullable"`
	// ObjectId is the identifier of the column as known by the underlying warehouse,
	// optional, see ObjectId on TableRow.
	ObjectId *string `db:"object_id" json:"object_id,omitempty" ch:"-" bigquery:"-"`
	// MaskingPoliciesRead is true when the scrapper read the masking policies of
	// the table. Then a column without a MaskingPolicyTagName tag is not masked.
	// When it is false, nothing is known about the masking of the columns: the
	// platform has no policy read, or the read was refused. Every row of a
	// table has the same value.
	MaskingPoliciesRead bool `json:"masking_policies_read,omitempty"`
}

type SchemaColumnField struct {
	Name string `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	// Human readable name of the column as present in dbt or data warehouse.
	HumanName string `protobuf:"bytes,2,opt,name=human_name,json=humanName,proto3" json:"human_name,omitempty"`
	// Native data type of the column as present in data warehouse.
	NativeType string `protobuf:"bytes,4,opt,name=native_type,json=nativeType,proto3" json:"native_type,omitempty"`
	// Description of the column
	Description *string `protobuf:"bytes,5,opt,name=description,proto3" json:"description,omitempty"`
	// Ordinal position of the column in the table, starting from 1
	OrdinalPosition int32 `protobuf:"varint,6,opt,name=ordinal_position,json=ordinalPosition,proto3" json:"ordinal_position,omitempty"`
	// Indicates that the column type could be used as a struct/json in a data warehouse
	IsStruct bool `protobuf:"varint,7,opt,name=is_struct,json=isStruct,proto3" json:"is_struct,omitempty"`
	// Indicates that the column is a repeated field in a data warehouse (e.g. array)
	IsRepeated bool `protobuf:"varint,8,opt,name=is_repeated,json=isRepeated,proto3" json:"is_repeated,omitempty"`
	// Fields inside of the struct/record like column
	Fields []*SchemaColumnField `protobuf:"bytes,9,rep,name=fields,proto3" json:"fields,omitempty"`
}

func (r CatalogColumnRow) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: r.Instance,
		DatabaseName: r.Database,
		SchemaName:   r.Schema,
		ObjectName:   r.Table,
	}
}

func (r CatalogColumnRow) GetComment() string {
	if r.Comment == nil {
		return ""
	}
	return *r.Comment
}

func (r CatalogColumnRow) GetTableComment() string {
	if r.TableComment == nil {
		return ""
	}
	return *r.TableComment
}

type Annotation struct {
	AnnotationName  string `json:"annotation_name"`
	AnnotationValue string `json:"annotation_value"`
}

type TableRow struct {
	Instance           string                 `db:"instance"             json:"instance"             ch:"instance"             bigquery:"instance"`
	Database           string                 `db:"database"             json:"database"             ch:"_database"            bigquery:"database"`
	Schema             string                 `db:"schema"               json:"schema"               ch:"schema"               bigquery:"schema"`
	Table              string                 `db:"table"                json:"table"                ch:"table"                bigquery:"table"`
	TableType          string                 `db:"table_type"           json:"table_type"           ch:"table_type"           bigquery:"table_type"`
	Description        *string                `db:"description"          json:"description"          ch:"description"          bigquery:"description"`
	Tags               []*Tag                 `db:"tags"                 json:"tags"`
	IsView             bool                   `db:"is_view"              json:"is_view"              ch:"is_view"`
	IsTable            bool                   `db:"is_table"             json:"is_table"             ch:"is_table"`
	IsMaterializedView bool                   `db:"is_materialized_view" json:"is_materialized_view" ch:"is_materialized_view"`
	Options            map[string]interface{} `db:"options"              json:"options"`
	Annotations        []*Annotation          `db:"annotations"          json:"annotations"`

	// Owner is the role or user the warehouse names as the object's owner, nil
	// when it does not report one.
	Owner *string `db:"owner" json:"owner,omitempty" ch:"owner"`
	// CreatedAt is when the warehouse created the object, always UTC. Nil when
	// it does not report it.
	CreatedAt *time.Time `db:"created_at" json:"created_at,omitempty" ch:"created_at"`
	// ObjectId is the identifier of the object as known by the underlying
	// warehouse, as text. It is optional: nil when the warehouse has no such
	// identifier, or the read does not report it (Snowflake reports it only from
	// ACCOUNT_USAGE). It is not an identity, as a warehouse can give a new
	// identifier to an object replaced under the same name.
	ObjectId *string `db:"object_id" json:"object_id,omitempty" ch:"-" bigquery:"-"`

	// Constraints is optionally populated by QueryTables when WithConstraints() is passed.
	// When non-nil, callers may skip a separate QueryTableConstraints call.
	Constraints []*TableConstraintRow `json:"constraints,omitempty"`

	// CopyOf is the table this one is a copy of, as the warehouse states it:
	// the base table of a BigQuery table snapshot or table clone. Nil when the
	// object is not a copy, or the warehouse does not say what it copies.
	CopyOf *TableCopyOf `json:"copy_of,omitempty"`

	// ForeignOf is where a foreign table reads its rows from, as the warehouse
	// states it: the wrapper and server of a Postgres foreign table, and for
	// postgres_fdw the remote table. Nil when the object is not a foreign table.
	ForeignOf *TableForeignOf `json:"foreign_of,omitempty"`

	// LinkedFrom is the table a read-only link serves in this warehouse, as the
	// warehouse states it: the source table of a table in a BigQuery linked
	// dataset. Nil when the object is not in a link, or the source cannot be
	// named.
	LinkedFrom *TableLinkedFrom `json:"linked_from,omitempty"`
}

// TableLinkedFrom names the source table a link serves. The link holds no rows
// of its own and cannot be written: every read of it reads the source.
type TableLinkedFrom struct {
	Instance string `json:"instance,omitempty"`
	Database string `json:"database"`
	Schema   string `json:"schema"`
	Table    string `json:"table"`
}

func (l TableLinkedFrom) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: l.Instance,
		DatabaseName: l.Database,
		SchemaName:   l.Schema,
		ObjectName:   l.Table,
	}
}

// TableForeignOf names the foreign data wrapper and server a foreign table
// reads through, and, when the wrapper is one whose options say so, the remote
// table it reads. The foreign table holds no rows of its own: every read goes
// to the remote side.
type TableForeignOf struct {
	// Wrapper is the foreign data wrapper's name (postgres_fdw, mysql_fdw,
	// file_fdw, ...).
	Wrapper string `json:"wrapper"`
	// Server is the foreign server's name.
	Server string `json:"server"`
	// Host, Port and Database are the server's connection options as written,
	// each empty when the server does not set it, and for postgres_fdw libpq's
	// default then applies (a local socket, 5432, the user name). They are
	// filled for postgres_fdw only, the one wrapper whose options are known.
	Host     string `json:"host,omitempty"`
	Port     string `json:"port,omitempty"`
	Database string `json:"database,omitempty"`
	// Schema and Table name the remote table, with postgres_fdw's defaults
	// applied: an option left out takes the foreign table's own name. Empty
	// for any other wrapper.
	Schema string `json:"schema,omitempty"`
	Table  string `json:"table,omitempty"`
}

// TableFqn names the remote table, with the server's host as the instance.
func (f TableForeignOf) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: f.Host,
		DatabaseName: f.Database,
		SchemaName:   f.Schema,
		ObjectName:   f.Table,
	}
}

// TableCopyKind is how a table copy was made, in the platform's own terms.
type TableCopyKind string

const (
	// TableCopySnapshot is a read-only copy of the base table at one point in
	// time (BigQuery table snapshot).
	TableCopySnapshot TableCopyKind = "snapshot"
	// TableCopyClone is a writable copy that starts from the base table at one
	// point in time and is changed on its own after that (BigQuery table clone).
	TableCopyClone TableCopyKind = "clone"
)

// TableCopyOf names the base table a copy was made from. The copy holds the
// base table's data as of At, so it is neither a view of the base nor fed by
// it: a caller decides whether that is lineage.
type TableCopyOf struct {
	Kind     TableCopyKind `json:"kind"`
	Instance string        `json:"instance,omitempty"`
	Database string        `json:"database"`
	Schema   string        `json:"schema"`
	Table    string        `json:"table"`
	// At is the time of the base table the copy holds, in UTC. Nil when the
	// warehouse does not report it.
	At *time.Time `json:"at,omitempty"`
}

func (c TableCopyOf) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: c.Instance,
		DatabaseName: c.Database,
		SchemaName:   c.Schema,
		ObjectName:   c.Table,
	}
}

func (r TableRow) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: r.Instance,
		DatabaseName: r.Database,
		SchemaName:   r.Schema,
		ObjectName:   r.Table,
	}
}

// UTCTimePtr returns t in UTC, or nil when t is nil or the zero time, which
// several APIs return for a time they do not know.
func UTCTimePtr(t *time.Time) *time.Time {
	if t == nil || t.IsZero() {
		return nil
	}
	return lo.ToPtr(t.UTC())
}

func GetTableRowOption[T any](tableRow *TableRow, optionName string) T {
	def := lo.Empty[T]()
	if tableRow != nil {
		if tableRow.Options != nil && len(tableRow.Options) > 0 {
			if v, found := tableRow.Options[optionName]; found {
				if v, ok := v.(T); ok {
					return v
				}
			}
		}
	}

	return def
}

type SqlDefinitionRow struct {
	Instance           string  `db:"instance"             json:"instance"              ch:"instance"             bigquery:"instance"`
	Database           string  `db:"database"             json:"database"              ch:"_database"            bigquery:"database"`
	Schema             string  `db:"schema"               json:"schema"                ch:"schema"               bigquery:"schema"`
	Table              string  `db:"table"                json:"table"                 ch:"table"                bigquery:"table"`
	IsView             bool    `db:"is_view"              json:"is_view"               ch:"is_view"              bigquery:"is_view"`
	IsTable            bool    `db:"is_table"             json:"is_table"              ch:"is_table"             bigquery:"is_table"`
	IsMaterializedView bool    `db:"is_materialized_view" json:"is_materialized_view"  ch:"is_materialized_view" bigquery:"is_materialized_view"`
	TableType          string  `db:"table_type"           json:"table_type"            ch:"table_type"           bigquery:"table_type"`
	Sql                string  `db:"sql"                  json:"sql"                   ch:"sql"                  bigquery:"sql"`
	Description        *string `                          json:"description,omitempty"`
	Tags               []*Tag  `                          json:"tags,omitempty"`
	// ColumnTags holds the tags of each column the definition assigns them in,
	// by the column name as the definition writes it, unquoted.
	ColumnTags map[string][]*Tag `json:"column_tags,omitempty"`
}

type DatabaseRow struct {
	Instance      string  `db:"instance"       json:"instance"       ch:"instance"       bigquery:"instance"`
	Database      string  `db:"database"       json:"database"       ch:"_database"      bigquery:"database"`
	Description   *string `db:"description"    json:"description"    ch:"description"    bigquery:"description"`
	DatabaseType  *string `db:"database_type"  json:"database_type"  ch:"database_type"  bigquery:"database_type"`
	DatabaseOwner *string `db:"database_owner" json:"database_owner" ch:"database_owner" bigquery:"database_owner"`
	// ObjectId is the identifier of the database as known by the underlying warehouse,
	// optional, see ObjectId on TableRow.
	ObjectId *string `db:"object_id" json:"object_id,omitempty" ch:"-" bigquery:"-"`
}

func (r *DatabaseRow) SetInstance(instance string) {
	r.Instance = instance
}

// SchemaRow describes a single schema (or the warehouse concept we map to a
// schema — e.g. a ClickHouse database, a BigQuery dataset, an Oracle user).
// It mirrors DatabaseRow one level deeper in the (database, schema) hierarchy.
type SchemaRow struct {
	Instance    string  `db:"instance"     json:"instance"     ch:"instance"     bigquery:"instance"`
	Database    string  `db:"database"     json:"database"     ch:"_database"    bigquery:"database"`
	Schema      string  `db:"schema"       json:"schema"       ch:"schema"       bigquery:"schema"`
	Description *string `db:"description"  json:"description"  ch:"description"  bigquery:"description"`
	SchemaType  *string `db:"schema_type"  json:"schema_type"  ch:"schema_type"  bigquery:"schema_type"`
	SchemaOwner *string `db:"schema_owner" json:"schema_owner" ch:"schema_owner" bigquery:"schema_owner"`
	// ObjectId is the identifier of the schema as known by the underlying warehouse,
	// optional, see ObjectId on TableRow.
	ObjectId *string `db:"object_id" json:"object_id,omitempty" ch:"-" bigquery:"-"`
}

func (r *SchemaRow) SetInstance(instance string) {
	r.Instance = instance
}

// TableFqn returns the schema's fully-qualified name with an empty object name.
// This lets SchemaRow satisfy HasTableFqn for generic helpers, though scope
// filtering of schemas should use FilterSchemaRows (schema-level partial eval).
func (r SchemaRow) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: r.Instance,
		DatabaseName: r.Database,
		SchemaName:   r.Schema,
	}
}

// RoutineKind says whether a routine is called as a statement of its own or
// used inside one: a stored procedure or a user-defined function.
type RoutineKind string

const (
	RoutineKindProcedure RoutineKind = "PROCEDURE"
	RoutineKindFunction  RoutineKind = "FUNCTION"
)

// RoutineRow describes a stored procedure or a user-defined function, under
// the same instance, database and schema the warehouse's tables are reported
// under.
type RoutineRow struct {
	Instance string      `db:"instance" json:"instance"`
	Database string      `db:"database" json:"database"`
	Schema   string      `db:"schema"   json:"schema"`
	Name     string      `db:"name"     json:"name"`
	Kind     RoutineKind `db:"kind"     json:"kind"`
	// RoutineType is the warehouse's own name for the kind of routine, such as
	// BigQuery's TABLE FUNCTION or SQL Server's SQL_INLINE_TABLE_VALUED_FUNCTION.
	RoutineType string `db:"routine_type" json:"routine_type"`
	// Language is the language of the body as the warehouse names it (SQL,
	// JAVASCRIPT, PLSQL). Nil when the warehouse does not say.
	Language *string `db:"language" json:"language,omitempty"`
	// Arguments is the parameter list as the warehouse states it, without the
	// enclosing parentheses. Nil when the warehouse does not say.
	Arguments *string `db:"arguments" json:"arguments,omitempty"`
	// ReturnType is the type a function returns. Nil for a procedure, and when
	// the warehouse does not say.
	ReturnType *string `db:"return_type" json:"return_type,omitempty"`
	// Definition is the statement that creates the routine, signature and body,
	// so a parser can read the tables the routine uses. Nil when the warehouse
	// withholds it (an encrypted module, a role that may not read it) or has
	// none (an external routine).
	Definition  *string `db:"definition"  json:"definition,omitempty"`
	Description *string `db:"description" json:"description,omitempty"`
}

func (r *RoutineRow) SetInstance(instance string) {
	r.Instance = instance
}

// TableFqn returns the routine's fully-qualified name, so scope filtering
// treats a routine as an object of its schema.
func (r RoutineRow) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: r.Instance,
		DatabaseName: r.Database,
		SchemaName:   r.Schema,
		ObjectName:   r.Name,
	}
}

type WithSetInstance interface {
	SetInstance(instance string)
}

func (r SqlDefinitionRow) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: r.Instance,
		DatabaseName: r.Database,
		SchemaName:   r.Schema,
		ObjectName:   r.Table,
	}
}

type Value interface {
	isValue()
}

type DoubleValue float64

func (DoubleValue) isValue() {}

type IntValue int64

func (IntValue) isValue() {}

type TimeValue time.Time

func (TimeValue) isValue() {}

type IgnoredValue struct{}

func (IgnoredValue) isValue() {}

// NullValue is a SQL NULL, from a decoder that has no other way to say so
// (stdsql.ValueFromRaw over a QueryMaps row). Every As* accessor reports false
// for it and AsGo gives nil. ColumnValue says NULL with IsNull instead.
type NullValue struct{}

func (NullValue) isValue() {}

// StringValue preserves text values verbatim. Used by RunRawQuery so generic
// "run this query" surfaces see string columns as strings rather than having
// them collapsed to IgnoredValue (as QueryCustomMetrics does, which is correct
// for the metrics/profile agent path but wrong for raw data preview).
type StringValue string

func (StringValue) isValue() {}

// JsonValue carries a complex / nested cell — an array/list/vector, a
// struct/record/named-tuple, a map, or a semi-structured object/variant — as
// canonical JSON text. Warehouses expose these either as native nested values
// (ClickHouse Array/Map/Tuple/Nested, BigQuery repeated fields & STRUCT/RECORD,
// DuckDB LIST/STRUCT/MAP, Postgres arrays, Trino array/map/row) or as
// JSON/semi-structured strings (Snowflake ARRAY/OBJECT/VARIANT, Redshift SUPER,
// Fabric/MSSQL nvarchar JSON). Rather than flatten them to fmt.Sprint garbage or
// lossy scalars, RunRawQuery normalises them to JSON so a single frontend
// renderer can show a structured tree uniformly across every warehouse.
//
// The text is always valid JSON. Precision-sensitive scalars are encoded so the
// JSON round-trip is lossless at the text level: arbitrary-precision integers as
// JSON number literals, decimals as JSON numbers, and timestamps as RFC3339
// strings. JsonValue is only emitted on the RunRawQuery path — the metrics /
// profile path (QueryCustomMetrics) still collapses non-scalar cells to
// IgnoredValue, since a nested cell cannot be a metric or a segment.
type JsonValue string

func (JsonValue) isValue() {}

// BigIntValue represents arbitrary precision integers (e.g., DuckDB hugeint, uint128)
type BigIntValue big.Int

func (*BigIntValue) isValue() {}

// String returns the string representation of the big integer
func (v *BigIntValue) String() string {
	return (*big.Int)(v).String()
}

// BigInt returns the underlying *big.Int
func (v *BigIntValue) BigInt() *big.Int {
	return (*big.Int)(v)
}

// NewBigIntValue creates a BigIntValue from a *big.Int
func NewBigIntValue(v *big.Int) *BigIntValue {
	return (*BigIntValue)(v)
}

type ColumnValue struct {
	Name   string
	Value  Value
	IsNull bool
}

type SegmentValue struct {
	Name  string
	Value string
}

type CustomMetricsRow struct {
	Segments     []*SegmentValue
	ColumnValues []*ColumnValue
}

// TableConstraintRow represents a constraint or key on a table column.
// This covers traditional indexes, primary keys, unique constraints,
// as well as warehouse-specific concepts like BigQuery partitioning/clustering,
// ClickHouse sorting keys, and Snowflake clustering keys.
//
// ConstraintExpression holds what the columns cannot say: a CHECK's condition
// (without CHECK (...) around it), the whole key as the platform renders it
// where its entries can be expressions (a ClickHouse partition key, a
// Snowflake clustering key), or INTERLEAVED on a Redshift interleaved sort key.
type TableConstraintRow struct {
	Instance             string `db:"instance"              json:"instance"              ch:"instance"              bigquery:"instance"`
	Database             string `db:"database"              json:"database"              ch:"_database"             bigquery:"database"`
	Schema               string `db:"schema"                json:"schema"                ch:"schema"                bigquery:"schema"`
	Table                string `db:"table"                 json:"table"                 ch:"table"                 bigquery:"table"`
	ConstraintName       string `db:"constraint_name"       json:"constraint_name"       ch:"constraint_name"       bigquery:"constraint_name"`
	ColumnName           string `db:"column_name"           json:"column_name"           ch:"column_name"           bigquery:"column_name"`
	ConstraintType       string `db:"constraint_type"       json:"constraint_type"       ch:"constraint_type"       bigquery:"constraint_type"`
	ColumnPosition       int32  `db:"column_position"       json:"column_position"       ch:"column_position"       bigquery:"column_position"`
	ConstraintExpression string `db:"constraint_expression" json:"constraint_expression" ch:"constraint_expression" bigquery:"constraint_expression"`
	// IsEnforced is whether the platform checks the constraint on every write:
	// nil when the platform has no such notion (a sort or partition key), false
	// for a key it only records, such as every Snowflake key on a standard
	// table and every Redshift key.
	IsEnforced *bool `db:"is_enforced" json:"is_enforced" ch:"is_enforced" bigquery:"is_enforced"`
	// IsRely is a Snowflake key's RELY: the optimizer may assume the key holds,
	// which says nothing about whether Snowflake checks it. Nil on every other
	// platform.
	IsRely *bool `db:"is_rely" json:"is_rely,omitempty" ch:"is_rely" bigquery:"is_rely"`
	// IndexType is the kind of index, as the platform's catalog names it
	// (btree, gin, CLUSTERED, BITMAP, bloom_filter). Empty where the catalog
	// does not say, and on constraints no index backs.
	IndexType string `db:"index_type" json:"index_type,omitempty" ch:"index_type" bigquery:"index_type"`
	// The table a FOREIGN KEY references, on the same instance, and on each
	// column's row the referenced column at the same position. Empty for every
	// other constraint type.
	ReferencedDatabase   string `db:"referenced_database"    json:"referenced_database,omitempty"    ch:"referenced_database"    bigquery:"referenced_database"`
	ReferencedSchema     string `db:"referenced_schema"      json:"referenced_schema,omitempty"      ch:"referenced_schema"      bigquery:"referenced_schema"`
	ReferencedTable      string `db:"referenced_table"       json:"referenced_table,omitempty"       ch:"referenced_table"       bigquery:"referenced_table"`
	ReferencedColumnName string `db:"referenced_column_name" json:"referenced_column_name,omitempty" ch:"referenced_column_name" bigquery:"referenced_column_name"`
}

func (r TableConstraintRow) TableFqn() DwhFqn {
	return DwhFqn{
		InstanceName: r.Instance,
		DatabaseName: r.Database,
		SchemaName:   r.Schema,
		ObjectName:   r.Table,
	}
}

// ReferencedTableFqn is the table a FOREIGN KEY row references, on the row's
// own instance, and false for a row that references none.
func (r TableConstraintRow) ReferencedTableFqn() (DwhFqn, bool) {
	if r.ReferencedTable == "" {
		return DwhFqn{}, false
	}
	return DwhFqn{
		InstanceName: r.Instance,
		DatabaseName: r.ReferencedDatabase,
		SchemaName:   r.ReferencedSchema,
		ObjectName:   r.ReferencedTable,
	}, true
}

// Constraint type constants
const (
	ConstraintTypePrimaryKey      = "PRIMARY KEY"
	ConstraintTypeUniqueIndex     = "UNIQUE INDEX"
	ConstraintTypeForeignKey      = "FOREIGN KEY"
	ConstraintTypeIndex           = "INDEX"
	ConstraintTypeSortingKey      = "SORTING KEY"
	ConstraintTypePartitionBy     = "PARTITION BY"
	ConstraintTypeClusterBy       = "CLUSTER BY"
	ConstraintTypeDistributionKey = "DISTRIBUTION KEY"
	ConstraintTypeProjection      = "PROJECTION"
	ConstraintTypeCheck           = "CHECK"
)
