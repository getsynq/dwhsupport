package oracle

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	dwhexecoracle "github.com/getsynq/dwhsupport/exec/oracle"
	"github.com/getsynq/dwhsupport/querylogs"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scrappertest"
	"github.com/getsynq/dwhsupport/sqldialect"
	"github.com/getsynq/dwhsupport/testenv"
	"github.com/samber/lo"
	"github.com/stretchr/testify/suite"
)

func newOracleScrapperFromEnv(ctx context.Context) (*OracleScrapper, error) {
	conf := &OracleScrapperConf{
		OracleConf: dwhexecoracle.OracleConf{
			User:        testenv.EnvOrDefault("ORACLE_USER", "synq"),
			Password:    testenv.EnvOrDefault("ORACLE_PASSWORD", "SynqTest1"),
			Host:        testenv.EnvOrDefault("ORACLE_HOST", "127.0.0.1"),
			Port:        testenv.EnvOrDefaultInt("ORACLE_PORT", 1521),
			ServiceName: testenv.EnvOrDefault("ORACLE_SERVICE", "FREEPDB1"),
		},
	}
	return NewOracleScrapper(ctx, conf)
}

// OracleScrapperSuite tests all scrapper methods against an Oracle instance.
// Requires a pre-seeded database (e.g. via dwhtesting staging infra).
type OracleScrapperSuite struct {
	suite.Suite
	scrapper    *OracleScrapper
	ctx         context.Context
	serviceName string
}

func TestOracleScrapperSuite(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping Oracle tests in CI")
	}
	suite.Run(t, new(OracleScrapperSuite))
}

func (s *OracleScrapperSuite) SetupSuite() {
	s.ctx = context.Background()
	s.serviceName = testenv.EnvOrDefault("ORACLE_SERVICE", "FREEPDB1")
	sc, err := newOracleScrapperFromEnv(s.ctx)
	if err != nil {
		s.T().Skipf("Could not connect to Oracle: %v", err)
	}
	s.scrapper = sc
}

func (s *OracleScrapperSuite) TearDownSuite() {
	if s.scrapper != nil {
		s.scrapper.Close()
	}
}

func (s *OracleScrapperSuite) TestQueryDatabases() {
	databases, err := s.scrapper.QueryDatabases(s.ctx)
	s.Require().NoError(err)
	s.NotEmpty(databases, "Should return at least one database (user/schema)")

	var foundA, foundB bool
	for _, db := range databases {
		s.Nilf(db.ObjectId, "a database row is a user, its id is reported on the schema: %s", db.Database)
		if db.Database == "SYNQ_A" {
			foundA = true
		}
		if db.Database == "SYNQ_B" {
			foundB = true
		}
	}
	s.True(foundA, "Should find SYNQ_A user/schema")
	s.True(foundB, "Should find SYNQ_B user/schema")
}

func (s *OracleScrapperSuite) TestQuerySchemas() {
	schemas, err := s.scrapper.QuerySchemas(s.ctx)
	s.Require().NoError(err)

	var foundA bool
	for _, schema := range schemas {
		s.NotEmptyf(lo.FromPtr(schema.ObjectId), "a schema reports the USER_ID of its user: %s", schema.Schema)
		if schema.Schema == "SYNQ_A" {
			foundA = true
		}
	}
	s.True(foundA, "Should find SYNQ_A schema")
}

func (s *OracleScrapperSuite) TestQueryTables() {
	tables, err := s.scrapper.QueryTables(s.ctx)
	s.Require().NoError(err)
	s.NotEmpty(tables, "Should return tables")

	var foundProducts, foundOrderItems, foundActiveProducts, foundOrderSummary bool
	var foundCustomers, foundCustomerRegions bool
	for _, t := range tables {
		s.Equal(s.serviceName, t.Database)
		s.NotEmptyf(lo.FromPtr(t.ObjectId), "a table reports its OBJECT_ID: %s.%s", t.Schema, t.Table)

		switch {
		case t.Schema == "SYNQ_A" && t.Table == "PRODUCTS":
			foundProducts = true
			s.Equal("TABLE", t.TableType)
			s.NotNil(t.Description)
			s.Equal("Product catalog with inventory tracking", *t.Description)
		case t.Schema == "SYNQ_A" && t.Table == "ORDER_ITEMS":
			foundOrderItems = true
			s.Equal("TABLE", t.TableType)
		case t.Schema == "SYNQ_A" && t.Table == "ACTIVE_PRODUCTS":
			foundActiveProducts = true
			s.Equal("VIEW", t.TableType)
		case t.Schema == "SYNQ_A" && t.Table == "ORDER_SUMMARY":
			foundOrderSummary = true
			s.Equal("VIEW", t.TableType)
		case t.Schema == "SYNQ_B" && t.Table == "CUSTOMERS":
			foundCustomers = true
			s.Equal("TABLE", t.TableType)
		case t.Schema == "SYNQ_B" && t.Table == "CUSTOMER_REGIONS":
			foundCustomerRegions = true
			s.Equal("VIEW", t.TableType)
		}
	}

	s.True(foundProducts, "Should find SYNQ_A.PRODUCTS")
	s.True(foundOrderItems, "Should find SYNQ_A.ORDER_ITEMS")
	s.True(foundActiveProducts, "Should find SYNQ_A.ACTIVE_PRODUCTS view")
	s.True(foundOrderSummary, "Should find SYNQ_A.ORDER_SUMMARY view")
	s.True(foundCustomers, "Should find SYNQ_B.CUSTOMERS")
	s.True(foundCustomerRegions, "Should find SYNQ_B.CUSTOMER_REGIONS view")
}

func (s *OracleScrapperSuite) TestQueryCatalog() {
	catalog, err := s.scrapper.QueryCatalog(s.ctx)
	s.Require().NoError(err)
	s.NotEmpty(catalog, "Should return catalog entries")

	var foundIdCol, foundNameCol, foundPriceCol, foundCreatedAtCol bool
	var foundIdComment, foundNameComment, foundTableComment bool
	for _, col := range catalog {
		s.Equal(s.serviceName, col.Database)
		s.Nil(col.ObjectId, "Oracle has no id of its own for a column")

		if col.Schema == "SYNQ_A" && col.Table == "PRODUCTS" {
			switch col.Column {
			case "ID":
				foundIdCol = true
				s.Contains(col.Type, "NUMBER")
			case "NAME":
				foundNameCol = true
				s.Contains(col.Type, "NVARCHAR2")
			case "PRICE":
				foundPriceCol = true
				s.Contains(col.Type, "NUMBER")
			case "CREATED_AT":
				foundCreatedAtCol = true
				s.Contains(col.Type, "TIMESTAMP")
			}
			if col.Comment != nil {
				switch col.Column {
				case "ID":
					foundIdComment = true
					s.Equal("Unique product identifier", *col.Comment)
				case "NAME":
					foundNameComment = true
					s.Equal("Product display name", *col.Comment)
				}
			}
			if col.TableComment != nil && *col.TableComment == "Product catalog with inventory tracking" {
				foundTableComment = true
			}
		}
	}

	s.True(foundIdCol, "Should find ID column")
	s.True(foundNameCol, "Should find NAME column")
	s.True(foundPriceCol, "Should find PRICE column")
	s.True(foundCreatedAtCol, "Should find CREATED_AT column")
	s.True(foundIdComment, "Should find comment on ID column")
	s.True(foundNameComment, "Should find comment on NAME column")
	s.True(foundTableComment, "Should find table comment")
}

func (s *OracleScrapperSuite) TestQueryTableMetrics() {
	metrics, err := s.scrapper.QueryTableMetrics(s.ctx, time.Time{})
	s.Require().NoError(err)
	s.NotEmpty(metrics, "Should return table metrics")

	var foundProducts, foundOrderItems bool
	for _, m := range metrics {
		s.Equal(s.serviceName, m.Database)

		if m.Schema == "SYNQ_A" && m.Table == "PRODUCTS" {
			foundProducts = true
			s.NotNil(m.RowCount, "products should have row_count")
			s.GreaterOrEqual(*m.RowCount, int64(3))
		}
		if m.Schema == "SYNQ_A" && m.Table == "ORDER_ITEMS" {
			foundOrderItems = true
			s.NotNil(m.RowCount, "order_items should have row_count")
			s.GreaterOrEqual(*m.RowCount, int64(3))
		}
	}

	s.True(foundProducts, "Should find metrics for SYNQ_A.PRODUCTS")
	s.True(foundOrderItems, "Should find metrics for SYNQ_A.ORDER_ITEMS")
}

func (s *OracleScrapperSuite) TestQuerySqlDefinitions() {
	definitions, err := s.scrapper.QuerySqlDefinitions(s.ctx)
	s.Require().NoError(err)
	s.NotEmpty(definitions, "Should return SQL definitions")

	var foundActiveProducts, foundOrderSummary bool
	for _, def := range definitions {
		s.Equal(s.serviceName, def.Database)

		if def.Schema == "SYNQ_A" && def.Table == "ACTIVE_PRODUCTS" {
			foundActiveProducts = true
			s.True(def.IsView)
			s.NotEmpty(def.Sql)
			s.Contains(strings.ToUpper(def.Sql), "PRODUCTS")
		}
		if def.Schema == "SYNQ_A" && def.Table == "ORDER_SUMMARY" {
			foundOrderSummary = true
			s.True(def.IsView)
			s.NotEmpty(def.Sql)
			s.Contains(strings.ToUpper(def.Sql), "ORDER_ITEMS")
		}
	}

	s.True(foundActiveProducts, "Should find SQL definition for ACTIVE_PRODUCTS view")
	s.True(foundOrderSummary, "Should find SQL definition for ORDER_SUMMARY view")
}

func (s *OracleScrapperSuite) TestQueryTableConstraints() {
	constraints, err := s.scrapper.QueryTableConstraints(s.ctx)
	s.Require().NoError(err)
	s.NotEmpty(constraints, "Should return table constraints")

	var foundProductsPK, foundOrderItemsCompositePK bool
	var foundOrderItemsUniqueConstraint bool
	var foundCheckConstraint bool
	for _, c := range constraints {
		s.Equal(s.serviceName, c.Database)
		s.NotEmpty(c.ConstraintName)
		s.NotNil(c.IsEnforced, "IsEnforced should always be set for Oracle constraints")

		if c.ConstraintType != scrapper.ConstraintTypeCheck {
			s.NotEmpty(c.ColumnName)
		}

		switch {
		case c.Schema == "SYNQ_A" && c.Table == "PRODUCTS" && c.ConstraintType == scrapper.ConstraintTypePrimaryKey && c.ColumnName == "ID":
			foundProductsPK = true
			s.True(*c.IsEnforced, "PRIMARY KEY should be enforced")
		case c.Schema == "SYNQ_A" && c.Table == "ORDER_ITEMS" && c.ConstraintType == scrapper.ConstraintTypePrimaryKey:
			foundOrderItemsCompositePK = true
		case c.Schema == "SYNQ_A" && c.Table == "ORDER_ITEMS" && c.ConstraintType == scrapper.ConstraintTypeUniqueIndex:
			foundOrderItemsUniqueConstraint = true
		case c.ConstraintType == scrapper.ConstraintTypeCheck:
			foundCheckConstraint = true
			s.Empty(c.ColumnName, "CHECK constraints should have empty column name")
			s.NotEmpty(c.ConstraintExpression, "CHECK constraints should have expression")
		}
	}

	s.True(foundProductsPK, "Should find PRIMARY KEY for PRODUCTS.ID")
	s.True(foundOrderItemsCompositePK, "Should find composite PRIMARY KEY for ORDER_ITEMS")
	s.True(foundOrderItemsUniqueConstraint, "Should find UNIQUE constraint on ORDER_ITEMS")
	s.True(foundCheckConstraint, "Should find at least one CHECK constraint")
}

func (s *OracleScrapperSuite) TestFetchQueryLogs() {
	// Run a query through the scrapper executor to ensure V$SQL has recent entries.
	s.scrapper.executor.GetDb().Exec("SELECT COUNT(*) FROM synq_a.products WHERE category = 'Electronics'")

	obfuscator, err := querylogs.NewQueryObfuscator(querylogs.ObfuscationNone)
	s.Require().NoError(err)

	from := time.Now().Add(-1 * time.Hour)
	to := time.Now().Add(1 * time.Hour)

	iter, err := s.scrapper.FetchQueryLogs(s.ctx, from, to, obfuscator)
	s.Require().NoError(err)
	defer iter.Close()

	var logs []*querylogs.QueryLog
	for {
		log, iterErr := iter.Next(s.ctx)
		if iterErr != nil {
			s.Require().ErrorIs(iterErr, io.EOF, "Iterator should end with EOF, got: %v", iterErr)
			break
		}
		logs = append(logs, log)
	}

	s.NotEmpty(logs, "Should return query logs from V$SQL")

	// Oracle folds an unquoted user name to upper case, and that is how its
	// dictionary names the user who parsed the statement.
	connectedAs := strings.ToUpper(testenv.EnvOrDefault("ORACLE_USER", "synq"))
	var users []string
	s.Require().NoError(s.scrapper.executor.Select(s.ctx, &users, "SELECT username FROM ALL_USERS"))
	var ranByUs bool
	for _, log := range logs {
		// V$SQL keeps the cursors of a user dropped since, such as the ones the
		// other tests create, and ALL_USERS has no name left to give them.
		if lo.Contains(users, log.DwhContext.Schema) {
			s.NotEmpty(log.DwhContext.User, "User (the parsing user) should be set on %s", log.QueryID)
		}
		if strings.Contains(log.SQL, "category = 'Electronics'") && log.DwhContext.User == connectedAs {
			ranByUs = true
		}
	}
	s.True(ranByUs, "the statement this test ran should name %s as its user", connectedAs)

	for _, log := range logs {
		s.NotEmpty(log.SQL, "SQL should not be empty")
		s.NotEmpty(log.QueryID, "QueryID (sql_id) should not be empty")
		s.Equal("oracle", log.SqlDialect)
		s.NotNil(log.DwhContext)
		s.Equal(s.serviceName, log.DwhContext.Database)
		s.NotEmpty(log.DwhContext.Schema, "Schema (parsing_schema_name) should be set")
		s.Equal("SUCCESS", log.Status)
		s.False(log.CreatedAt.IsZero(), "CreatedAt should be set")
		s.NotEmpty(log.QueryType, "QueryType should be mapped from command_type")
	}
}

// TestFetchQueryLogsWithDiagnosticsPack reads the AWR history (DBA_HIST_*), which
// names its user the same way V$SQL does. AWR keeps hourly snapshots, so a row
// from the last week is what it can check, and an empty window checks only that
// the query runs.
func (s *OracleScrapperSuite) TestFetchQueryLogsWithDiagnosticsPack() {
	conf := *s.scrapper.conf
	conf.UseDiagnosticsPack = true
	sc := &OracleScrapper{conf: &conf, executor: s.scrapper.executor}

	obfuscator, err := querylogs.NewQueryObfuscator(querylogs.ObfuscationNone)
	s.Require().NoError(err)

	iter, err := sc.FetchQueryLogs(s.ctx, time.Now().Add(-7*24*time.Hour), time.Now().Add(time.Hour), obfuscator)
	if err != nil && strings.Contains(err.Error(), "ORA-00942") {
		s.T().Skipf("the test user may not read the AWR views: %v", err)
	}
	s.Require().NoError(err)
	defer iter.Close()

	n := 0
	for {
		log, iterErr := iter.Next(s.ctx)
		if iterErr != nil {
			s.Require().ErrorIs(iterErr, io.EOF)
			break
		}
		n++
		s.NotEmpty(log.DwhContext.User, "User (the parsing user) should be set on %s", log.QueryID)
	}
	s.T().Logf("fetched %d query logs from AWR", n)
}

// OracleComplianceSuite runs the standard compliance test suite.
type OracleComplianceSuite struct {
	scrappertest.ComplianceSuite
}

func TestOracleComplianceSuite(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping Oracle compliance tests in CI")
	}
	suite.Run(t, new(OracleComplianceSuite))
}

func (s *OracleComplianceSuite) SetupSuite() {
	sc, err := newOracleScrapperFromEnv(s.Ctx())
	if err != nil {
		s.T().Skipf("Could not connect to Oracle: %v", err)
	}
	s.Scrapper = sc
}

func (s *OracleComplianceSuite) TearDownSuite() {
	if s.Scrapper != nil {
		s.Scrapper.Close()
	}
}

// OracleScopeComplianceSuite runs the scope filtering compliance checks.
type OracleScopeComplianceSuite struct {
	scrappertest.ScopeComplianceSuite
}

func TestOracleScopeComplianceSuite(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping Oracle scope compliance tests in CI")
	}
	suite.Run(t, new(OracleScopeComplianceSuite))
}

func (s *OracleScopeComplianceSuite) SetupSuite() {
	sc, err := newOracleScrapperFromEnv(s.Ctx())
	if err != nil {
		s.T().Skipf("Could not connect to Oracle: %v", err)
	}
	s.Scrapper = sc
}

func (s *OracleScopeComplianceSuite) TearDownSuite() {
	if s.Scrapper != nil {
		s.Scrapper.Close()
	}
}

// OracleMonitorComplianceSuite runs the monitor compliance checks.
type OracleMonitorComplianceSuite struct {
	scrappertest.MonitorComplianceSuite
}

func TestOracleMonitorComplianceSuite(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping Oracle monitor compliance tests in CI")
	}
	suite.Run(t, new(OracleMonitorComplianceSuite))
}

func (s *OracleMonitorComplianceSuite) SetupSuite() {
	sc, err := newOracleScrapperFromEnv(s.Ctx())
	if err != nil {
		s.T().Skipf("Could not connect to Oracle: %v", err)
	}
	s.Scrapper = sc
	s.Config = scrappertest.MonitorComplianceConfig{
		SegmentsSQL:          `SELECT DISTINCT category as "segment" FROM synq_a.products`,
		CustomMetricsSQL:     `SELECT category as "segment_name", CAST(SUM(price * quantity) AS FLOAT) as "total_value", COUNT(*) as "product_count" FROM synq_a.products GROUP BY category`,
		ShapeSQL:             `SELECT id, name, price, created_at, is_active FROM synq_a.products`,
		ExpectedSegments:     []string{"Electronics", "Accessories"},
		ExpectedShapeColumns: []string{"ID", "NAME", "PRICE", "CREATED_AT", "IS_ACTIVE"},
	}
}

func (s *OracleMonitorComplianceSuite) TearDownSuite() {
	if s.Scrapper != nil {
		s.Scrapper.Close()
	}
}

// OracleMetricsExecutionSuite runs metrics SQL generation + execution checks.
type OracleMetricsExecutionSuite struct {
	scrappertest.MetricsExecutionSuite
}

func TestOracleMetricsExecutionSuite(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping Oracle metrics execution tests in CI")
	}
	suite.Run(t, new(OracleMetricsExecutionSuite))
}

func (s *OracleMetricsExecutionSuite) SetupSuite() {
	sc, err := newOracleScrapperFromEnv(s.Ctx())
	if err != nil {
		s.T().Skipf("Could not connect to Oracle: %v", err)
	}
	s.Scrapper = sc
	s.Config = scrappertest.MetricsExecutionConfig{
		TableFqn:          sqldialect.TableFqn("FREEPDB1", "SYNQ_A", "PRODUCTS"),
		PartitioningField: "CREATED_AT",
		SegmentField:      "CATEGORY",
		NumericField:      "PRICE",
		TextField:         "NAME",
		TimeField:         "CREATED_AT",
	}
}

func (s *OracleMetricsExecutionSuite) TearDownSuite() {
	if s.Scrapper != nil {
		s.Scrapper.Close()
	}
}
