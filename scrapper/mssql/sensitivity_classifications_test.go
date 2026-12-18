package mssql

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	dwhexecmssql "github.com/getsynq/dwhsupport/exec/mssql"
	"github.com/getsynq/dwhsupport/scrapper"
	"github.com/getsynq/dwhsupport/scrapper/scope"
	"github.com/jmoiron/sqlx"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/samber/lo"
	"github.com/stretchr/testify/suite"
)

var (
	sensitivityClassificationColumns = []string{"schema", "table", "column", "label", "information_type"}
	catalogColumns                   = []string{"database", "schema", "table", "is_view", "table_comment", "column", "position", "type", "comment"}
)

// SensitivityClassificationsSuite reads the catalog of a table crm.customers
// with the columns id, email, full_name, region and notes, and a view
// crm.active_customers with the column email.
type SensitivityClassificationsSuite struct {
	suite.Suite
	mock    sqlmock.Sqlmock
	scraper *MSSQLScrapper
}

func TestSensitivityClassificationsSuite(t *testing.T) {
	suite.Run(t, new(SensitivityClassificationsSuite))
}

func (s *SensitivityClassificationsSuite) SetupTest() {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherFunc(func(expected, actual string) error {
		if !strings.Contains(actual, expected) {
			return sqlmock.ErrCancelled
		}
		return nil
	})))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = db.Close() })
	conf := &MSSQLScrapperConf{MSSQLConf: dwhexecmssql.MSSQLConf{Host: "mssql.example.com", Database: "synq_test"}}
	s.mock = mock
	s.scraper = &MSSQLScrapper{conf: conf, executor: dwhexecmssql.NewMSSQLExecutorFromDb(&conf.MSSQLConf, sqlx.NewDb(db, "sqlserver"))}
}

func (s *SensitivityClassificationsSuite) TearDownTest() {
	s.NoError(s.mock.ExpectationsWereMet())
}

func (s *SensitivityClassificationsSuite) expectCatalog() *sqlmock.ExpectedQuery {
	rows := sqlmock.NewRows(catalogColumns)
	for _, r := range [][]driver.Value{
		{"synq_test", "crm", "customers", false, nil, "id", int64(1), "int", nil},
		{"synq_test", "crm", "customers", false, nil, "email", int64(2), "nvarchar(255)", nil},
		{"synq_test", "crm", "customers", false, nil, "full_name", int64(3), "nvarchar(200)", nil},
		{"synq_test", "crm", "customers", false, nil, "region", int64(4), "varchar(50)", nil},
		{"synq_test", "crm", "customers", false, nil, "notes", int64(5), "nvarchar(max)", nil},
		{"synq_test", "crm", "active_customers", true, nil, "email", int64(1), "nvarchar(255)", nil},
	} {
		rows.AddRow(r...)
	}
	return s.mock.ExpectQuery("sys.columns c").WillReturnRows(rows)
}

func (s *SensitivityClassificationsSuite) catalog(ctx context.Context) map[string]*scrapper.CatalogColumnRow {
	rows, err := s.scraper.QueryCatalog(ctx)
	s.Require().NoError(err)
	return lo.KeyBy(rows, func(r *scrapper.CatalogColumnRow) string { return r.Table + "." + r.Column })
}

func label(name, value string) *scrapper.Tag {
	return &scrapper.Tag{TagName: name, TagValue: value, Kind: scrapper.TagKindLabel}
}

func (s *SensitivityClassificationsSuite) TestColumnsGetTheirLabelAndInformationType() {
	rows := sqlmock.NewRows(sensitivityClassificationColumns).
		AddRow("crm", "customers", "email", "Confidential - GDPR", "Contact Info").
		AddRow("crm", "customers", "full_name", nil, "Name").
		AddRow("crm", "customers", "region", "Public", nil).
		AddRow("crm", "customers", "notes", "  ", "")
	s.mock.ExpectQuery("sys.sensitivity_classifications").WillReturnRows(rows)
	s.expectCatalog()

	byColumn := s.catalog(context.Background())

	s.Equal(
		[]*scrapper.Tag{label("sensitivity_label", "Confidential - GDPR"), label("information_type", "Contact Info")},
		byColumn["customers.email"].ColumnTags,
	)
	s.Equal([]*scrapper.Tag{label("information_type", "Name")}, byColumn["customers.full_name"].ColumnTags)
	s.Equal([]*scrapper.Tag{label("sensitivity_label", "Public")}, byColumn["customers.region"].ColumnTags)
	s.Nil(byColumn["customers.notes"].ColumnTags, "a blank classification gives no tag")
	s.Nil(byColumn["customers.id"].ColumnTags)
	s.Nil(byColumn["active_customers.email"].ColumnTags, "a column of the same name in another table keeps its own tags")
	for _, row := range byColumn {
		s.Nil(row.TableTags)
		s.Equal("mssql.example.com", row.Instance)
	}
}

func (s *SensitivityClassificationsSuite) TestNoClassificationGivesNoTags() {
	s.mock.ExpectQuery("sys.sensitivity_classifications").WillReturnRows(sqlmock.NewRows(sensitivityClassificationColumns))
	s.expectCatalog()

	byColumn := s.catalog(context.Background())

	s.Len(byColumn, 6)
	for _, row := range byColumn {
		s.Nil(row.ColumnTags)
	}
}

func (s *SensitivityClassificationsSuite) TestAFailedReadLeavesTheCatalogWithoutTags() {
	for name, err := range map[string]error{
		"no such view before SQL Server 2019": mssql.Error{Number: 208, Message: "Invalid object name 'sys.sensitivity_classifications'."},
		"permission denied":                   mssql.Error{Number: 229, Message: "The SELECT permission was denied"},
	} {
		s.Run(name, func() {
			s.SetupTest()
			s.mock.ExpectQuery("sys.sensitivity_classifications").WillReturnError(err)
			s.expectCatalog()

			byColumn := s.catalog(context.Background())

			s.Len(byColumn, 6)
			for _, row := range byColumn {
				s.Nil(row.ColumnTags)
			}
			s.NoError(s.mock.ExpectationsWereMet())
		})
	}
}

func (s *SensitivityClassificationsSuite) TestADoneContextFailsTheCatalogRead() {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := s.scraper.QueryCatalog(ctx)

	s.ErrorIs(err, context.Canceled)
}

func (s *SensitivityClassificationsSuite) TestTheScopeNarrowsTheRead() {
	ctx := scope.WithScope(context.Background(), &scope.ScopeFilter{Include: []scope.ScopeRule{{Schema: "crm", Table: "customers"}}})
	// Only a query with the scope condition matches "'customers'".
	s.mock.ExpectQuery("'customers'").WillReturnRows(
		sqlmock.NewRows(sensitivityClassificationColumns).AddRow("crm", "customers", "email", "Confidential", nil),
	)
	s.expectCatalog()

	byColumn := s.catalog(ctx)

	s.Equal([]*scrapper.Tag{label("sensitivity_label", "Confidential")}, byColumn["customers.email"].ColumnTags)
}
