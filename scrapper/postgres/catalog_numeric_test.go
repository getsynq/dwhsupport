package postgres

import (
	"os"
	"strconv"
	"testing"

	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scrappertest"
	"github.com/getsynq/dwhsupport/testenv"
	"github.com/samber/lo"
	"github.com/stretchr/testify/suite"
)

// PostgresCatalogNumericSuite checks the precision, scale and numeric category
// QueryCatalog reports for a products fixture.
type PostgresCatalogNumericSuite struct {
	scrappertest.CatalogNumericSuite
}

func TestPostgresCatalogNumericSuite(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping Postgres catalog tests in CI")
	}
	suite.Run(t, new(PostgresCatalogNumericSuite))
}

func (s *PostgresCatalogNumericSuite) SetupSuite() {
	if testenv.EnvOrDefault("POSTGRES_HOST", "") == "" {
		s.T().Skip("POSTGRES_HOST env var not set")
	}
	sc, err := newPostgresScrapperFromEnv(s.Ctx())
	if err != nil {
		s.T().Skipf("Could not connect to Postgres: %v", err)
	}
	s.Scrapper = sc

	priceP, priceS := scrappertest.Sized(10, 2)
	s.Database, s.Schema, s.Table = "", "schema_a", "products"
	s.Want = []scrappertest.CatalogNumericColumn{
		{Column: "id", Category: scrapper.NumericCategoryInteger},
		{Column: "price", Category: scrapper.NumericCategoryDecimal, Precision: priceP, Scale: priceS},
		{Column: "weight", Category: scrapper.NumericCategoryFloat},
		{Column: "name", Category: scrapper.NumericCategoryNone},
	}
}

func (s *PostgresCatalogNumericSuite) TearDownSuite() {
	if s.Scrapper != nil {
		_ = s.Scrapper.Close()
	}
}

// The fixture schema and table carry their oid as ObjectId, a column carries none.
func (s *PostgresCatalogNumericSuite) TestReportsTheObjectIds() {
	requireOid := func(objectId *string, what string) {
		s.Require().NotNil(objectId, what)
		_, err := strconv.ParseUint(*objectId, 10, 32)
		s.Require().NoError(err, "%s: %q is not an oid", what, *objectId)
	}

	schemas, err := s.Scrapper.QuerySchemas(s.Ctx())
	s.Require().NoError(err)
	schema, found := lo.Find(schemas, func(r *scrapper.SchemaRow) bool { return r.Schema == s.Schema })
	s.Require().True(found, "fixture schema %s not listed", s.Schema)
	requireOid(schema.ObjectId, "schema")

	tables, err := s.Scrapper.QueryTables(s.Ctx())
	s.Require().NoError(err)
	table, found := lo.Find(tables, func(r *scrapper.TableRow) bool { return r.Schema == s.Schema && r.Table == s.Table })
	s.Require().True(found, "fixture table %s.%s not listed", s.Schema, s.Table)
	requireOid(table.ObjectId, "table")

	columns, err := s.Scrapper.QueryCatalog(s.Ctx())
	s.Require().NoError(err)
	for _, column := range columns {
		s.Require().Nil(column.ObjectId, "column %s.%s.%s", column.Schema, column.Table, column.Column)
	}
}
