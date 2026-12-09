package fabric

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"sort"
	"testing"
	"time"

	dwhexecfabric "github.com/getsynq/dwhsupport/exec/fabric"
	"github.com/getsynq/dwhsupport/querylogs"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/getsynq/dwhsupport/testenv"
	"github.com/stretchr/testify/suite"
)

// FabricLeastPrivilegeSuite proves the base access level of the Fabric guide.
// The minimal principal (FABRIC_MINIMAL_*) has no workspace role. It has plain
// Read on each item and VIEW DEFINITION in each database. The catalog it reads
// must be the same as the catalog of the Member principal (FABRIC_*), and it
// must not read a row. dev-infra/dwhtesting/lib/fabric/SCRAPER_AUTH.md in the
// cloud repo records the grants.
type FabricLeastPrivilegeSuite struct {
	suite.Suite
	ctx     context.Context
	member  *FabricScrapper
	minimal *FabricScrapper
}

func TestFabricLeastPrivilegeSuite(t *testing.T) {
	if os.Getenv("CI") != "" || os.Getenv("FABRIC_HOST") == "" || os.Getenv("FABRIC_MINIMAL_CLIENT_ID") == "" {
		t.Skip("needs the Fabric seed workspace and the minimal principal (FABRIC_* and FABRIC_MINIMAL_* variables)")
	}
	suite.Run(t, new(FabricLeastPrivilegeSuite))
}

func (s *FabricLeastPrivilegeSuite) SetupSuite() {
	s.ctx = context.Background()
	var err error
	// The fixture Warehouse and the SQL analytics endpoint of the fixture
	// Lakehouse: the minimal principal has plain Read on both items.
	sc := &scope.ScopeFilter{Include: []scope.ScopeRule{
		{Database: testenv.EnvOrDefault("FABRIC_DATABASE", "COALESCE_QUALITY_DWHTESTING")},
		{Database: testenv.EnvOrDefault("FABRIC_LAKEHOUSE", "COALESCE_QUALITY_LH")},
	}}
	s.member, err = newFabricScrapper(s.ctx, sc)
	s.Require().NoError(err)

	conf := &FabricScrapperConf{
		FabricConf: dwhexecfabric.FabricConf{
			Host:         testenv.EnvOrDefault("FABRIC_HOST", ""),
			Database:     testenv.EnvOrDefault("FABRIC_DATABASE", "COALESCE_QUALITY_DWHTESTING"),
			ClientID:     testenv.EnvOrDefault("FABRIC_MINIMAL_CLIENT_ID", ""),
			ClientSecret: testenv.EnvOrDefault("FABRIC_MINIMAL_CLIENT_SECRET", ""),
			TenantID:     testenv.EnvOrDefault("FABRIC_TENANT_ID", ""),
		},
		Scope: sc,
	}
	s.minimal, err = NewFabricScrapper(s.ctx, conf)
	s.Require().NoError(err)
}

func (s *FabricLeastPrivilegeSuite) TearDownSuite() {
	if s.member != nil {
		s.member.Close()
	}
	if s.minimal != nil {
		s.minimal.Close()
	}
}

// sameRows checks that both principals read the same rows, in any order.
func sameRows[T any](s *FabricLeastPrivilegeSuite, what string, read func(*FabricScrapper) ([]*T, error)) {
	s.T().Helper()
	member, err := read(s.member)
	s.Require().NoError(err, "member: %s", what)
	minimal, err := read(s.minimal)
	s.Require().NoError(err, "minimal: %s", what)
	s.Require().NotEmpty(member, "member: %s", what)
	s.Equal(sortedJSON(s, member), sortedJSON(s, minimal), what)
}

func sortedJSON[T any](s *FabricLeastPrivilegeSuite, rows []*T) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		b, err := json.Marshal(r)
		s.Require().NoError(err)
		out = append(out, string(b))
	}
	sort.Strings(out)
	return out
}

func (s *FabricLeastPrivilegeSuite) TestSameDatabases() {
	sameRows(s, "databases", func(sc *FabricScrapper) ([]*scrapper.DatabaseRow, error) { return sc.QueryDatabases(s.ctx) })
}

func (s *FabricLeastPrivilegeSuite) TestSameSchemas() {
	sameRows(s, "schemas", func(sc *FabricScrapper) ([]*scrapper.SchemaRow, error) { return sc.QuerySchemas(s.ctx) })
}

func (s *FabricLeastPrivilegeSuite) TestSameTables() {
	sameRows(s, "tables", func(sc *FabricScrapper) ([]*scrapper.TableRow, error) { return sc.QueryTables(s.ctx) })
}

func (s *FabricLeastPrivilegeSuite) TestSameColumns() {
	sameRows(s, "columns", func(sc *FabricScrapper) ([]*scrapper.CatalogColumnRow, error) { return sc.QueryCatalog(s.ctx) })
}

func (s *FabricLeastPrivilegeSuite) TestSameConstraints() {
	sameRows(s, "constraints", func(sc *FabricScrapper) ([]*scrapper.TableConstraintRow, error) {
		return sc.QueryTableConstraints(s.ctx)
	})
}

func (s *FabricLeastPrivilegeSuite) TestSameRoutines() {
	sameRows(s, "routines", func(sc *FabricScrapper) ([]*scrapper.RoutineRow, error) { return sc.QueryRoutines(s.ctx) })
}

func (s *FabricLeastPrivilegeSuite) TestSameSqlDefinitions() {
	sameRows(s, "SQL definitions", func(sc *FabricScrapper) ([]*scrapper.SqlDefinitionRow, error) { return sc.QuerySqlDefinitions(s.ctx) })
}

// The minimal principal cannot read a row, and the refusal is a permission
// error, so callers can skip and recommend the grant.
func (s *FabricLeastPrivilegeSuite) TestReadsNoRows() {
	for _, sql := range []string{
		"SELECT TOP 1 * FROM sales.products",
		"SELECT COUNT_BIG(*) FROM sales.products",
	} {
		it, err := s.minimal.RunRawQuery(s.ctx, sql)
		if err == nil {
			_, err = it.Next(s.ctx)
			it.Close()
		}
		s.Require().Error(err, sql)
		s.True(s.minimal.IsPermissionError(err), "%s: %v", sql, err)
	}
}

// Without SELECT the row counts are refused. A caller that accepts an
// incomplete result gets each table as an omission with a permission error, so
// the metrics fetch can skip and recommend the grant. One that does not gets
// the permission error.
func (s *FabricLeastPrivilegeSuite) TestTableMetricsRefused() {
	_, err := s.minimal.QueryTableMetrics(s.ctx, time.Time{})
	s.Require().Error(err)
	s.True(s.minimal.IsPermissionError(err), "%v", err)

	rows, err := s.minimal.QueryTableMetrics(scrapper.WithIncompleteResults(s.ctx), time.Time{})
	incomplete, ok := scrapper.AsIncomplete(err)
	s.Require().True(ok, "%v", err)
	s.Empty(rows)
	s.NotEmpty(incomplete.Omissions)
	for _, o := range incomplete.Omissions {
		s.Equal(scrapper.OmittedMetrics, o.Part)
		s.True(s.minimal.IsPermissionError(o.Err), "%s: %v", o.Scope(), o.Err)
	}
}

// Query history is in queryinsights, which needs SELECT on its views. Without
// it the read is refused with a permission error.
func (s *FabricLeastPrivilegeSuite) TestQueryLogsRefused() {
	obfuscator, err := querylogs.NewQueryObfuscator(querylogs.ObfuscationNone)
	s.Require().NoError(err)
	iter, err := s.minimal.FetchQueryLogs(s.ctx, time.Now().Add(-24*time.Hour), time.Now(), obfuscator)
	if err == nil {
		defer iter.Close()
		_, err = iter.Next(s.ctx)
	}
	s.Require().Error(err)
	s.NotErrorIs(err, io.EOF)
	s.True(s.minimal.IsPermissionError(err), "%v", err)
}

// With no workspace role the workspace role assignments are refused. The users
// come from the database, and the API source says why it has none.
func (s *FabricLeastPrivilegeSuite) TestPlatformUsersWithoutRole() {
	users, err := s.minimal.QueryPlatformUsers(s.ctx)
	s.Require().NoError(err)
	s.Require().Len(users.Sources, 2)
	s.Equal(sourceWorkspaceRoleAssignments, users.Sources[0].Source)
	s.NotEmpty(users.Sources[0].Refused)
	s.Empty(users.Sources[0].Users)
	s.Empty(users.Sources[1].Refused)
	s.NotEmpty(users.Sources[1].Users)
}

// With no workspace role the workspace items cannot be listed, so no table has
// a last load time, and the metrics read does not fail on it.
func (s *FabricLeastPrivilegeSuite) TestLastLoadTimeWithoutOneLake() {
	reader, err := s.minimal.deltaLog.Get()
	s.Require().NoError(err)
	_, _, err = reader.itemOf(s.ctx, testenv.EnvOrDefault("FABRIC_DATABASE", "COALESCE_QUALITY_DWHTESTING"))
	s.Require().Error(err)
	s.True(s.minimal.IsPermissionError(err), "%v", err)

	s.minimal.conf.FetchLastLoadTime = true
	defer func() { s.minimal.conf.FetchLastLoadTime = false }()
	rows, err := s.minimal.QueryTableMetrics(scrapper.WithIncompleteResults(s.ctx), time.Time{})
	s.Require().False(scrapper.Failed(err), "%v", err)
	s.Empty(rows)
}
