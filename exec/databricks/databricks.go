package databricks

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"net/http"

	"github.com/databricks/databricks-sdk-go"
	"github.com/databricks/databricks-sdk-go/config"
	servicesql "github.com/databricks/databricks-sdk-go/service/sql"
	_ "github.com/databricks/databricks-sql-go"
	dbsql "github.com/databricks/databricks-sql-go"
	"github.com/getsynq/dwhsupport/exec"
	"github.com/getsynq/dwhsupport/exec/querycontext"
	"github.com/getsynq/dwhsupport/exec/querystats"
	"github.com/getsynq/dwhsupport/exec/stdsql"
	"github.com/jmoiron/sqlx"
	"github.com/pkg/errors"
)

type Auth interface {
	Configure(config *databricks.Config)
}

var (
	_ Auth = &TokenAuth{}
	_ Auth = &OAuthM2mAuth{}
)

func NewTokenAuth(token string) *TokenAuth {
	return &TokenAuth{Token: token}
}

func NewOAuthM2mAuth(clientId, clientSecret string) *OAuthM2mAuth {
	return &OAuthM2mAuth{ClientId: clientId, ClientSecret: clientSecret}
}

type TokenAuth struct {
	Token string
}

func (t TokenAuth) Configure(config *databricks.Config) {
	config.Token = t.Token
}

type OAuthM2mAuth struct {
	ClientId     string
	ClientSecret string
}

func (o OAuthM2mAuth) Configure(config *databricks.Config) {
	config.ClientID = o.ClientId
	config.ClientSecret = o.ClientSecret
}

type DatabricksConf struct {
	WorkspaceUrl string
	Auth         Auth
	WarehouseId  string
}

type Executor interface {
	stdsql.StdSqlExecutor
}

var _ stdsql.StdSqlExecutor = &DatabricksExecutor{}

type DatabricksExecutor struct {
	conf      *DatabricksConf
	sqlClient *sqlx.DB
}

func (e *DatabricksExecutor) GetDb() *sqlx.DB {
	return e.sqlClient
}

func (e *DatabricksExecutor) Close() error {
	return e.sqlClient.Close()
}

func NewDatabricksExecutor(ctx context.Context, conf *DatabricksConf) (*DatabricksExecutor, error) {
	databricksConfig := &databricks.Config{
		Host: conf.WorkspaceUrl,
	}
	conf.Auth.Configure(databricksConfig)
	client, err := NewWorkspaceClient(databricksConfig)
	if err != nil {
		return nil, err
	}

	// Poor man ping
	_, err = client.DataSources.List(ctx)
	if err != nil {
		// A workspace over its control-plane quota is not a workspace we cannot
		// authenticate against, and reporting it as one sends the customer to check
		// credentials that are fine.
		if IsRateLimitError(err) {
			return nil, errors.Wrap(err, "failed to reach the workspace")
		}
		return nil, exec.ConnectionError(err, IsAuthError)
	}

	warehouses, err := client.Warehouses.ListAll(ctx, servicesql.ListWarehousesRequest{})
	if err != nil {
		return nil, errors.Wrap(err, "failed to list all warehouse")
	}
	if len(warehouses) == 0 {
		return nil, errors.New("no warehouse found")
	}
	odbcParams := warehouses[0].OdbcParams
	if warehouseId := NormalizeWarehouseId(conf.WarehouseId); warehouseId != "" {
		warehouseResp, err := client.Warehouses.GetById(ctx, warehouseId)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to get warehouse %q", warehouseId)
		}
		odbcParams = warehouseResp.OdbcParams
	}

	var connector driver.Connector
	switch t := conf.Auth.(type) {
	case *TokenAuth:
		connector, err = dbsql.NewConnector(
			dbsql.WithAccessToken(t.Token),
			dbsql.WithHTTPPath(odbcParams.Path),
			dbsql.WithServerHostname(odbcParams.Hostname),
			dbsql.WithUserAgentEntry("synq/1.0.0"),
		)
	case *OAuthM2mAuth:
		connector, err = dbsql.NewConnector(
			dbsql.WithAuthenticator(workspaceAuthenticator{config: client.Config}),
			dbsql.WithHTTPPath(odbcParams.Path),
			dbsql.WithServerHostname(odbcParams.Hostname),
			dbsql.WithUserAgentEntry("synq/1.0.0"),
		)
	default:
		return nil, errors.Errorf("unsupported auth type %T", conf.Auth)
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to create databricks sql connector")
	}
	db := sql.OpenDB(connector)

	sqlClient := sqlx.NewDb(db, "databricks")

	return &DatabricksExecutor{sqlClient: sqlClient}, nil
}

// workspaceAuthenticator authenticates the SQL driver's requests with the credentials
// of the workspace client, so the driver uses the same token, with the scopes found
// for the secret (negotiatedToken). The driver's own OAuth M2M authenticator always
// adds all-apis to the scopes it asks for, which a secret with scopes is refused.
type workspaceAuthenticator struct {
	config *config.Config
}

func (a workspaceAuthenticator) Authenticate(r *http.Request) error {
	return a.config.Authenticate(r)
}

// NewDatabricksExecutorOnDb runs statements over a connection the caller opened
// itself, such as a test's stand-in for a SQL warehouse.
func NewDatabricksExecutorOnDb(db *sqlx.DB) *DatabricksExecutor {
	return &DatabricksExecutor{sqlClient: db}
}

func (e *DatabricksExecutor) Exec(ctx context.Context, query string, args ...any) error {
	query = querycontext.AppendSQLComment(ctx, query)
	collector, ctx := querystats.Start(ctx)
	defer collector.Finish()
	_, err := e.sqlClient.ExecContext(ctx, query, args...)
	return err
}

func (e *DatabricksExecutor) QueryRows(ctx context.Context, sql string, args ...interface{}) (*sqlx.Rows, error) {
	sql = querycontext.AppendSQLComment(ctx, sql)
	return e.sqlClient.QueryxContext(ctx, sql, args...)
}

func (e *DatabricksExecutor) Select(ctx context.Context, dest any, query string, args ...any) error {
	query = querycontext.AppendSQLComment(ctx, query)
	collector, ctx := querystats.Start(ctx)
	defer collector.Finish()
	return e.sqlClient.SelectContext(ctx, dest, query, args...)
}
