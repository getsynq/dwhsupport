package snowflake

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/pkg/errors"
	"github.com/samber/lo"
	gosnowflake "github.com/snowflakedb/gosnowflake"
	"github.com/stretchr/testify/suite"
)

var policyReferenceColumns = []string{
	"database", "schema", "table", "column", "policy_kind", "policy_database", "policy_schema", "policy_name",
}

func policyReferencesAnswering(rows ...[]driver.Value) fakeRoute {
	return fakeRoute{match: sqlContains("ACCOUNT_USAGE.POLICY_REFERENCES"), columns: policyReferenceColumns, rows: rows}
}

func policyReferencesFailing(err error) fakeRoute {
	return fakeRoute{match: sqlContains("ACCOUNT_USAGE.POLICY_REFERENCES"), err: err}
}

func maskingPolicy(name string) *scrapper.Tag {
	return &scrapper.Tag{TagName: scrapper.MaskingPolicyTagName, TagValue: name, Kind: scrapper.TagKindLabel}
}

func rowAccessPolicy(name string) *scrapper.Tag {
	return &scrapper.Tag{TagName: scrapper.RowAccessPolicyTagName, TagValue: name, Kind: scrapper.TagKindLabel}
}

// PolicyReferencesSuite reads the catalog of TagReferencesSuite from
// INFORMATION_SCHEMA, with the policies POLICY_REFERENCES lists for it.
type PolicyReferencesSuite struct {
	suite.Suite
}

func TestPolicyReferencesSuite(t *testing.T) {
	suite.Run(t, new(PolicyReferencesSuite))
}

func (s *PolicyReferencesSuite) scrapperWith(conf *SnowflakeScrapperConf, tags, policies fakeRoute) (*SnowflakeScrapper, *fakeSnowflake) {
	ctx := context.Background()
	// The first route that matches answers, so these go before the defaults.
	fake := &fakeSnowflake{t: s.T(), routes: append([]fakeRoute{tags, policies}, (&TagReferencesSuite{}).catalogRoutes()...)}
	if conf == nil {
		conf = &SnowflakeScrapperConf{}
	}
	conf.Account = "ORG-ACCOUNT"
	conf.Databases = []string{"MY_DB"}
	return newFakeSnowflakeScrapper(ctx, fake, conf), fake
}

func (s *PolicyReferencesSuite) TestPoliciesGoOnTheirColumnAndTable() {
	scr, _ := s.scrapperWith(nil, tagReferencesAnswering(), policyReferencesAnswering(
		[]driver.Value{"MY_DB", "CRM", "CUSTOMERS", "EMAIL", "MASKING_POLICY", "MY_DB", "GOVERNANCE", "MASK_EMAIL"},
		// The same reference twice is one tag.
		[]driver.Value{"MY_DB", "CRM", "CUSTOMERS", "EMAIL", "MASKING_POLICY", "MY_DB", "GOVERNANCE", "MASK_EMAIL"},
		[]driver.Value{"MY_DB", "CRM", "CUSTOMERS", "", "ROW_ACCESS_POLICY", "MY_DB", "GOVERNANCE", "REGION_RAP"},
		// A masking policy on a view column.
		[]driver.Value{"MY_DB", "CRM", "ACTIVE_CUSTOMERS", "EMAIL", "MASKING_POLICY", "OTHER_DB", "SECURITY", "MASK_EMAIL"},
		// A masking policy without a column names no column to tag.
		[]driver.Value{"MY_DB", "CRM", "orders", "", "MASKING_POLICY", "MY_DB", "GOVERNANCE", "MASK_ALL"},
		// A policy kind this read does not tag.
		[]driver.Value{"MY_DB", "CRM", "orders", "", "PROJECTION_POLICY", "MY_DB", "GOVERNANCE", "NO_PROJECTION"},
		// Names are exact: ORDERS is another object than orders.
		[]driver.Value{"MY_DB", "CRM", "ORDERS", "", "ROW_ACCESS_POLICY", "MY_DB", "GOVERNANCE", "REGION_RAP"},
		// An object and a column the catalog does not list.
		[]driver.Value{"MY_DB", "CRM", "GONE", "", "ROW_ACCESS_POLICY", "MY_DB", "GOVERNANCE", "REGION_RAP"},
		[]driver.Value{"MY_DB", "CRM", "CUSTOMERS", "DROPPED", "MASKING_POLICY", "MY_DB", "GOVERNANCE", "MASK_EMAIL"},
	))

	rows, err := scr.QueryCatalog(context.Background())
	s.Require().NoError(err)

	customers := []*scrapper.Tag{rowAccessPolicy("MY_DB.GOVERNANCE.REGION_RAP")}
	s.Equal(map[string]columnTags{
		"CUSTOMERS.ID":           {table: customers},
		"CUSTOMERS.EMAIL":        {table: customers, column: []*scrapper.Tag{maskingPolicy("MY_DB.GOVERNANCE.MASK_EMAIL")}},
		"ACTIVE_CUSTOMERS.EMAIL": {column: []*scrapper.Tag{maskingPolicy("OTHER_DB.SECURITY.MASK_EMAIL")}},
		"orders.ID":              {},
	}, tagsByColumn(rows))
}

func (s *PolicyReferencesSuite) TestPoliciesComeAfterTheTagsOfTheSameObject() {
	scr, _ := s.scrapperWith(nil,
		tagReferencesAnswering(
			[]driver.Value{"MY_DB", "CRM", "CUSTOMERS", "", "TABLE", "MY_DB", "GOVERNANCE", "TEAM", "crm"},
			[]driver.Value{"MY_DB", "CRM", "CUSTOMERS", "EMAIL", "COLUMN", "MY_DB", "GOVERNANCE", "PII", "high"},
		),
		policyReferencesAnswering(
			[]driver.Value{"MY_DB", "CRM", "CUSTOMERS", "EMAIL", "MASKING_POLICY", "MY_DB", "GOVERNANCE", "MASK_EMAIL"},
			[]driver.Value{"MY_DB", "CRM", "CUSTOMERS", "", "ROW_ACCESS_POLICY", "MY_DB", "GOVERNANCE", "REGION_RAP"},
		),
	)
	rows, err := scr.QueryCatalog(context.Background())
	s.Require().NoError(err)

	email := lo.FindOrElse(rows, nil, func(r *scrapper.CatalogColumnRow) bool { return r.Table == "CUSTOMERS" && r.Column == "EMAIL" })
	s.Require().NotNil(email)
	s.Equal([]*scrapper.Tag{
		{TagName: "MY_DB.GOVERNANCE.TEAM", TagValue: "crm", Kind: scrapper.TagKindGovernedTag},
		rowAccessPolicy("MY_DB.GOVERNANCE.REGION_RAP"),
	}, email.TableTags)
	s.Equal([]*scrapper.Tag{
		{TagName: "MY_DB.GOVERNANCE.PII", TagValue: "high", Kind: scrapper.TagKindGovernedTag},
		maskingPolicy("MY_DB.GOVERNANCE.MASK_EMAIL"),
	}, email.ColumnTags)
}

func (s *PolicyReferencesSuite) TestTheQueryReadsOnlyActivePoliciesOfTheScannedDatabases() {
	scr, fake := s.scrapperWith(nil, tagReferencesAnswering(), policyReferencesAnswering())
	_, err := scr.QueryCatalog(context.Background())
	s.Require().NoError(err)

	statements := fake.statements(sqlContains("POLICY_REFERENCES"))
	s.Require().Len(statements, 1, "one read per scan")
	s.Contains(statements[0], "FROM SNOWFLAKE.ACCOUNT_USAGE.POLICY_REFERENCES")
	s.Contains(statements[0], "policy_kind IN ('MASKING_POLICY', 'ROW_ACCESS_POLICY')")
	s.Contains(statements[0], "NVL(policy_status, 'ACTIVE') = 'ACTIVE'")
	s.Contains(statements[0], "UPPER(ref_database_name) IN ('MY_DB')")
}

func (s *PolicyReferencesSuite) TestTheAccountUsageDatabaseCanBeOverridden() {
	scr, fake := s.scrapperWith(
		&SnowflakeScrapperConf{AccountUsageDb: lo.ToPtr("USAGE_COPY")},
		tagReferencesAnswering(), policyReferencesAnswering(),
	)
	_, err := scr.QueryCatalog(context.Background())
	s.Require().NoError(err)
	s.Len(fake.statements(sqlContains("FROM USAGE_COPY.ACCOUNT_USAGE.POLICY_REFERENCES")), 1)
}

func (s *PolicyReferencesSuite) TestTheScopeIsPushedDown() {
	scr, fake := s.scrapperWith(nil, tagReferencesAnswering(), policyReferencesAnswering())
	ctx := scope.WithScope(context.Background(), &scope.ScopeFilter{
		Include: []scope.ScopeRule{{Database: "MY_DB", Schema: "CRM"}},
	})
	_, err := scr.QueryCatalog(ctx)
	s.Require().NoError(err)

	statements := fake.statements(sqlContains("POLICY_REFERENCES"))
	s.Require().Len(statements, 1)
	s.Contains(statements[0], "ref_schema_name")
	s.NotContains(statements[0], "SYNQ_SCOPE_FILTER")
}

func (s *PolicyReferencesSuite) TestOneFailedReadKeepsTheOther() {
	refused := func(view string) error {
		return &gosnowflake.SnowflakeError{
			Number: 3001, SQLState: "42501", Message: "SQL access control error: Insufficient privileges to operate on view '" + view + "'",
		}
	}
	tag := []driver.Value{"MY_DB", "CRM", "CUSTOMERS", "EMAIL", "COLUMN", "MY_DB", "GOVERNANCE", "PII", "high"}
	policy := []driver.Value{"MY_DB", "CRM", "CUSTOMERS", "EMAIL", "MASKING_POLICY", "MY_DB", "GOVERNANCE", "MASK_EMAIL"}
	pii := &scrapper.Tag{TagName: "MY_DB.GOVERNANCE.PII", TagValue: "high", Kind: scrapper.TagKindGovernedTag}

	cases := map[string]struct {
		tags, policies fakeRoute
		want           []*scrapper.Tag
	}{
		"policy references refused": {
			tags: tagReferencesAnswering(tag), policies: policyReferencesFailing(refused("POLICY_REFERENCES")),
			want: []*scrapper.Tag{pii},
		},
		"tag references refused": {
			tags: tagReferencesFailing(refused("TAG_REFERENCES")), policies: policyReferencesAnswering(policy),
			want: []*scrapper.Tag{maskingPolicy("MY_DB.GOVERNANCE.MASK_EMAIL")},
		},
		"both refused": {
			tags:     tagReferencesFailing(refused("TAG_REFERENCES")),
			policies: policyReferencesFailing(refused("POLICY_REFERENCES")),
		},
	}
	for name, c := range cases {
		s.Run(name, func() {
			scr, _ := s.scrapperWith(nil, c.tags, c.policies)
			rows, err := scr.QueryCatalog(context.Background())
			s.Require().NoError(err)
			s.Len(rows, 4)
			s.Equal(c.want, tagsByColumn(rows)["CUSTOMERS.EMAIL"].column)
		})
	}
}

// A transient failure of either read fails the catalog, as a catalog without the policies would
// add every PII column to pii=true, masked=false until the next scan.
func (s *PolicyReferencesSuite) TestATransientFailureFailsTheCatalog() {
	reset := errors.New("connection reset by peer")
	for name, c := range map[string]struct{ tags, policies fakeRoute }{
		"policy references": {tags: tagReferencesAnswering(), policies: policyReferencesFailing(reset)},
		"tag references":    {tags: tagReferencesFailing(reset), policies: policyReferencesAnswering()},
	} {
		s.Run(name, func() {
			scr, _ := s.scrapperWith(nil, c.tags, c.policies)
			_, err := scr.QueryCatalog(context.Background())
			s.Require().Error(err)
			s.ErrorContains(err, name)
		})
	}
}

func (s *PolicyReferencesSuite) TestACancelledReadFailsTheCatalog() {
	ctx, cancel := context.WithCancel(context.Background())
	scr, _ := s.scrapperWith(nil, tagReferencesAnswering(), fakeRoute{
		match: sqlContains("ACCOUNT_USAGE.POLICY_REFERENCES"),
		hang:  true,
	})
	go cancel()
	_, err := scr.QueryCatalog(ctx)
	s.ErrorIs(err, context.Canceled)
}

// The catalog from ACCOUNT_USAGE reads the policies as the catalog from
// INFORMATION_SCHEMA does.
func (s *AccountUsageCatalogSuite) TestCatalogWithPolicies() {
	fake := s.fake()
	withReplacedOrders(fake)
	fake.routes = append([]fakeRoute{policyReferencesAnswering(
		[]driver.Value{"SALES", "PUBLIC", "ORDERS", "AMOUNT", "MASKING_POLICY", "SALES", "GOVERNANCE", "MASK_AMOUNT"},
		[]driver.Value{"SALES", "PUBLIC", "ORDERS", "", "ROW_ACCESS_POLICY", "SALES", "GOVERNANCE", "REGION_RAP"},
	)}, fake.routes...)
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})

	columns, err := sc.QueryCatalog(context.Background())
	s.Require().NoError(err)
	orders := []*scrapper.Tag{rowAccessPolicy("SALES.GOVERNANCE.REGION_RAP")}
	s.Equal(map[string]columnTags{
		"ORDERS.ID":     {table: orders},
		"ORDERS.AMOUNT": {table: orders, column: []*scrapper.Tag{maskingPolicy("SALES.GOVERNANCE.MASK_AMOUNT")}},
	}, tagsByColumn(columns))
	s.Len(fake.statements(sqlContains("ACCOUNT_USAGE.POLICY_REFERENCES")), 1)
}

// A refused POLICY_REFERENCES leaves the columns of the catalog from
// ACCOUNT_USAGE.
func (s *AccountUsageCatalogSuite) TestCatalogWithoutPolicyReferences() {
	fake := s.fake()
	withReplacedOrders(fake)
	fake.routes = append([]fakeRoute{policyReferencesFailing(&gosnowflake.SnowflakeError{
		Number: 3001, SQLState: "42501", Message: "SQL access control error: Insufficient privileges to operate on view 'POLICY_REFERENCES'",
	})}, fake.routes...)
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})

	columns, err := sc.QueryCatalog(context.Background())
	s.Require().NoError(err)
	s.Len(columns, 2)
}

// A transient POLICY_REFERENCES failure fails the catalog from ACCOUNT_USAGE too.
func (s *AccountUsageCatalogSuite) TestCatalogFailsWhenPolicyReferencesFail() {
	fake := s.fake()
	withReplacedOrders(fake)
	fake.routes = append([]fakeRoute{policyReferencesFailing(errors.New("connection reset by peer"))}, fake.routes...)
	sc := newFakeSnowflakeScrapper(context.Background(), fake, &SnowflakeScrapperConf{CatalogFromAccountUsage: true})

	_, err := sc.QueryCatalog(context.Background())
	s.ErrorContains(err, "policy references")
}
