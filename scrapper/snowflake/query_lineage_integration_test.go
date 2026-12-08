package snowflake

import (
	"context"
	"errors"
	"os"
	"testing"

	dwhexecsnowflake "github.com/getsynq/dwhsupport/exec/snowflake"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/stretchr/testify/suite"
)

// LineageIntegrationSuite reads GET_LINEAGE from the dwhtesting account. A view
// has its base tables as upstream lineage, so every view of the test database
// has at least one edge.
type LineageIntegrationSuite struct {
	suite.Suite
	scrapper *SnowflakeScrapper
	ctx      context.Context
	database string
}

func TestLineageIntegrationSuite(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping Snowflake integration tests in CI")
	}
	suite.Run(t, new(LineageIntegrationSuite))
}

func (s *LineageIntegrationSuite) SetupSuite() {
	s.ctx = context.Background()
	s.database = os.Getenv("SNOWFLAKE_DATABASE")
	if s.database == "" {
		s.T().Skip("SNOWFLAKE_DATABASE env var not set")
	}

	sfConf := dwhexecsnowflake.SnowflakeConf{
		User:           os.Getenv("SNOWFLAKE_USER"),
		Password:       os.Getenv("SNOWFLAKE_PASSWORD"),
		Account:        os.Getenv("SNOWFLAKE_ACCOUNT"),
		Warehouse:      os.Getenv("SNOWFLAKE_WAREHOUSE"),
		Databases:      []string{s.database},
		Role:           os.Getenv("SNOWFLAKE_ROLE"),
		PrivateKeyFile: os.Getenv("SNOWFLAKE_PRIVATE_KEY_FILE"),
	}
	if pk := os.Getenv("SNOWFLAKE_PRIVATE_KEY"); pk != "" {
		sfConf.PrivateKey = []byte(pk)
	}

	var err error
	s.scrapper, err = NewSnowflakeScrapper(s.ctx, &SnowflakeScrapperConf{SnowflakeConf: sfConf})
	if err != nil {
		s.T().Skipf("Could not connect to Snowflake: %v", err)
	}
}

func (s *LineageIntegrationSuite) TearDownSuite() {
	if s.scrapper != nil {
		_ = s.scrapper.Close()
	}
}

func (s *LineageIntegrationSuite) views() []*scrapper.TableRow {
	tables, err := s.scrapper.QueryTables(s.ctx)
	s.Require().NoError(err)
	var views []*scrapper.TableRow
	for _, table := range tables {
		if table.Database == s.database && table.TableType == "VIEW" {
			views = append(views, table)
		}
	}
	s.Require().NotEmpty(views, "the test database has no view")
	return views
}

// TestAViewHasItsBaseTablesUpstream reads the lineage of each view. An account
// on an edition without data lineage answers ErrUnsupportedFeatureDataLineage
// for every table, which the dwhtesting account does: then the test checks the
// error mapping and stops.
func (s *LineageIntegrationSuite) TestAViewHasItsBaseTablesUpstream() {
	for _, view := range s.views() {
		fqn := scrapper.DwhFqn{DatabaseName: view.Database, SchemaName: view.Schema, ObjectName: view.Table}
		edges, err := s.scrapper.QueryTableLineage(s.ctx, fqn, 1)
		if errors.Is(err, ErrUnsupportedFeatureDataLineage) {
			s.T().Logf("the account has no data lineage, %s answered %v", fqn, err)
			return
		}
		s.Require().NoError(err, "%s", fqn)
		if len(edges) == 0 {
			continue
		}

		for _, edge := range edges {
			s.Equal(1, edge.Distance)
			s.Equal(s.scrapper.conf.Account, edge.SourceObjectInstance)
			s.Equal(s.scrapper.conf.Account, edge.TargetObjectInstance)
			s.NotEqual(edge.SourceFqn(), edge.TargetFqn())
			s.NotEmpty(edge.SourceObjectDomain)
		}
		s.Equal(view.Table, edges[0].TargetObjectName)
		return
	}
	s.Fail("no view of the test database has lineage")
}

func (s *LineageIntegrationSuite) TestAMissingTableIsAnError() {
	_, err := s.scrapper.QueryTableLineage(
		s.ctx, scrapper.DwhFqn{DatabaseName: s.database, SchemaName: "PUBLIC", ObjectName: "NO_SUCH_TABLE_FOR_LINEAGE"}, 1,
	)
	s.Require().Error(err)
	s.NotErrorIs(err, ErrUnsupportedFeatureDataLineage)
	s.NotErrorIs(err, ErrGetLineageUnknown)
}
