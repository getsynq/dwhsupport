package redshift

import (
	"os"
	"strconv"
	"testing"

	dwhexecredshift "github.com/getsynq/dwhsupport/exec/redshift"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scrappertest"
	"github.com/getsynq/dwhsupport/testenv"
	"github.com/samber/lo"
	"github.com/stretchr/testify/suite"
)

// RedshiftCatalogFactsSuite checks column nullability, owner, creation time
// and size on a products fixture, and the comment on its schema.
type RedshiftCatalogFactsSuite struct {
	scrappertest.CatalogFactsSuite
}

func TestRedshiftCatalogFactsSuite(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping Redshift catalog tests in CI")
	}
	suite.Run(t, new(RedshiftCatalogFactsSuite))
}

func (s *RedshiftCatalogFactsSuite) SetupSuite() {
	host := testenv.EnvOrDefault("REDSHIFT_HOST", "")
	if host == "" {
		s.T().Skip("REDSHIFT_HOST env var not set")
	}
	port, err := strconv.Atoi(testenv.EnvOrDefault("REDSHIFT_PORT", "5439"))
	s.Require().NoError(err)
	sc, err := NewRedshiftScrapper(s.Ctx(), &RedshiftScrapperConf{
		RedshiftConf: dwhexecredshift.RedshiftConf{
			Host:     host,
			Port:     port,
			User:     testenv.EnvOrDefault("REDSHIFT_USER", ""),
			Password: testenv.EnvOrDefault("REDSHIFT_PASSWORD", ""),
			Database: testenv.EnvOrDefault("REDSHIFT_DATABASE", "dev"),
		},
	})
	if err != nil {
		s.T().Skipf("Could not connect to Redshift: %v", err)
	}
	s.Scrapper = sc

	s.ColumnsTable = scrappertest.FixtureTable{Schema: "schema_a", Table: "products"}
	s.NotNullColumn, s.NullableColumn = "id", "description"
	s.Table = s.ColumnsTable
	s.ExpectOwner, s.ExpectCreatedAt, s.ExpectSizeBytes = true, true, true

	s.DescribedSchema = scrappertest.FixtureSchema{Schema: "schema_a"}
	s.SchemaDescription = "Primary test schema: products, orders, constraints"
}

func (s *RedshiftCatalogFactsSuite) TearDownSuite() {
	if s.Scrapper != nil {
		_ = s.Scrapper.Close()
	}
}

// The fixture schema and table carry their oid as ObjectId, a column carries none.
func (s *RedshiftCatalogFactsSuite) TestReportsTheObjectIds() {
	requireOid := func(objectId *string, what string) {
		s.Require().NotNil(objectId, what)
		_, err := strconv.ParseUint(*objectId, 10, 32)
		s.Require().NoError(err, "%s: %q is not an oid", what, *objectId)
	}

	schemas, err := s.Scrapper.QuerySchemas(s.Ctx())
	s.Require().NoError(err)
	schema, found := lo.Find(schemas, func(r *scrapper.SchemaRow) bool { return r.Schema == s.DescribedSchema.Schema })
	s.Require().True(found, "fixture schema %s not listed", s.DescribedSchema)
	requireOid(schema.ObjectId, "schema")

	tables, err := s.Scrapper.QueryTables(s.Ctx())
	s.Require().NoError(err)
	table, found := lo.Find(tables, func(r *scrapper.TableRow) bool {
		return r.Schema == s.Table.Schema && r.Table == s.Table.Table
	})
	s.Require().True(found, "fixture table %s not listed", s.Table)
	requireOid(table.ObjectId, "table")

	columns, err := s.Scrapper.QueryCatalog(s.Ctx())
	s.Require().NoError(err)
	for _, column := range columns {
		s.Require().Nil(column.ObjectId, "column %s.%s.%s", column.Schema, column.Table, column.Column)
	}
}
