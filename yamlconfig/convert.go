package yamlconfig

import (
	"fmt"
	"strings"

	agentdwhv1 "buf.build/gen/go/getsynq/api/protocolbuffers/go/synq/agent/dwh/v1"
	commonv1 "buf.build/gen/go/getsynq/api/protocolbuffers/go/synq/common/v1"
)

// ToProtoConnections converts all YAML connections to proto Connection messages.
// Connection IDs are used as the map keys and as default names when name is empty.
func ToProtoConnections(conns map[string]*Connection) (map[string]*agentdwhv1.Connection, error) {
	result := make(map[string]*agentdwhv1.Connection, len(conns))
	for id, conn := range conns {
		proto, err := ToProtoConnection(id, conn)
		if err != nil {
			return nil, fmt.Errorf("connection %q: %w", id, err)
		}
		result[id] = proto
	}
	return result, nil
}

// ToProtoConnection converts a single YAML Connection to a proto Connection message.
func ToProtoConnection(id string, conn *Connection) (*agentdwhv1.Connection, error) {
	if conn == nil {
		return nil, fmt.Errorf("nil connection")
	}

	name := conn.Name
	if name == "" {
		name = id
	}

	proto := &agentdwhv1.Connection{
		Name:        name,
		Disabled:    conn.Disabled,
		Parallelism: int32(conn.Parallelism),
	}

	switch {
	case conn.Postgres != nil:
		proto.Config = &agentdwhv1.Connection_Postgres{
			Postgres: postgresConfToProto(conn.Postgres),
		}
	case conn.Snowflake != nil:
		proto.Config = &agentdwhv1.Connection_Snowflake{
			Snowflake: snowflakeConfToProto(conn.Snowflake),
		}
	case conn.BigQuery != nil:
		proto.Config = &agentdwhv1.Connection_Bigquery{
			Bigquery: bigqueryConfToProto(conn.BigQuery),
		}
	case conn.Redshift != nil:
		proto.Config = &agentdwhv1.Connection_Redshift{
			Redshift: redshiftConfToProto(conn.Redshift),
		}
	case conn.MySQL != nil:
		proto.Config = &agentdwhv1.Connection_Mysql{
			Mysql: mysqlConfToProto(conn.MySQL),
		}
	case conn.Clickhouse != nil:
		clickhouse, err := clickhouseConfToProto(conn.Clickhouse)
		if err != nil {
			return nil, err
		}
		proto.Config = &agentdwhv1.Connection_Clickhouse{
			Clickhouse: clickhouse,
		}
	case conn.Trino != nil:
		proto.Config = &agentdwhv1.Connection_Trino{
			Trino: trinoConfToProto(conn.Trino),
		}
	case conn.Databricks != nil:
		proto.Config = &agentdwhv1.Connection_Databricks{
			Databricks: databricksConfToProto(conn.Databricks),
		}
	case conn.MSSQL != nil:
		proto.Config = &agentdwhv1.Connection_Mssql{
			Mssql: mssqlConfToProto(conn.MSSQL),
		}
	case conn.Oracle != nil:
		proto.Config = &agentdwhv1.Connection_Oracle{
			Oracle: oracleConfToProto(conn.Oracle),
		}
	case conn.DuckDB != nil:
		proto.Config = &agentdwhv1.Connection_Duckdb{
			Duckdb: duckdbConfToProto(conn.DuckDB),
		}
	case conn.Athena != nil:
		proto.Config = &agentdwhv1.Connection_Athena{
			Athena: athenaConfToProto(conn.Athena),
		}
	case conn.Fabric != nil:
		proto.Config = &agentdwhv1.Connection_Fabric{
			Fabric: fabricConfToProto(conn.Fabric),
		}
	case conn.Db2 != nil:
		proto.Config = &agentdwhv1.Connection_Db2{
			Db2: db2ConfToProto(conn.Db2),
		}
	default:
		return nil, fmt.Errorf("no database type configured")
	}

	return proto, nil
}

func postgresConfToProto(c *PostgresConf) *agentdwhv1.PostgresConf {
	return &agentdwhv1.PostgresConf{
		Host:          c.Host,
		Port:          int32(c.Port),
		Database:      c.Database,
		Username:      c.Username,
		Password:      c.Password,
		AllowInsecure: c.AllowInsecure,
	}
}

func snowflakeConfToProto(c *SnowflakeConf) *agentdwhv1.SnowflakeConf {
	sf := &agentdwhv1.SnowflakeConf{
		Account:        c.Account,
		Warehouse:      c.Warehouse,
		Role:           c.Role,
		Username:       c.Username,
		Password:       c.Password,
		PrivateKey:     c.PrivateKey,
		PrivateKeyFile: c.PrivateKeyFile,
		Databases:      c.Databases,
		UseGetDdl:      c.UseGetDdl,
	}
	if c.PrivateKeyPassphrase != "" {
		sf.PrivateKeyPassphrase = &c.PrivateKeyPassphrase
	}
	if c.AccountUsageDb != "" {
		sf.AccountUsageDb = &c.AccountUsageDb
	}
	if c.AuthType != "" {
		sf.AuthType = &c.AuthType
	}
	if c.CatalogFromAccountUsage {
		sf.CatalogFromAccountUsage = &c.CatalogFromAccountUsage
	}
	if c.TableMetricsFromAccountUsage {
		sf.TableMetricsFromAccountUsage = &c.TableMetricsFromAccountUsage
	}
	if c.FetchTableLineage {
		sf.FetchTableLineage = &c.FetchTableLineage
	}
	return sf
}

func bigqueryConfToProto(c *BigQueryConf) *agentdwhv1.BigQueryConf {
	return &agentdwhv1.BigQueryConf{
		ProjectId:                  c.ProjectId,
		Region:                     c.Region,
		ServiceAccountKey:          c.ServiceAccountKey,
		ServiceAccountKeyFile:      c.ServiceAccountKeyFile,
		ImpersonateServiceAccounts: c.ImpersonateServiceAccounts,
		Datasets:                   c.Datasets,
		FetchPolicyTags:            c.FetchPolicyTags,
	}
}

func redshiftConfToProto(c *RedshiftConf) *agentdwhv1.RedshiftConf {
	return &agentdwhv1.RedshiftConf{
		Host:                   c.Host,
		Port:                   int32(c.Port),
		Database:               c.Database,
		Username:               c.Username,
		Password:               c.Password,
		FreshnessFromQueryLogs: c.FreshnessFromQueryLogs,
		UseShowCreateTable:     c.UseShowCreateTable,
	}
}

func mysqlConfToProto(c *MySQLConf) *agentdwhv1.MySQLConf {
	return &agentdwhv1.MySQLConf{
		Host:          c.Host,
		Port:          int32(c.Port),
		Database:      c.Database,
		Username:      c.Username,
		Password:      c.Password,
		AllowInsecure: c.AllowInsecure,
		Params:        c.Params,
	}
}

func clickhouseConfToProto(c *ClickhouseConf) (*agentdwhv1.ClickhouseConf, error) {
	cluster, err := clickhouseClusterConfToProto(c.Cluster)
	if err != nil {
		return nil, err
	}
	return &agentdwhv1.ClickhouseConf{
		Host:          c.Host,
		Port:          int32(c.Port),
		InstanceName:  c.InstanceName,
		Database:      c.Database,
		Username:      c.Username,
		Password:      c.Password,
		AllowInsecure: c.AllowInsecure,
		Settings:      c.Settings,
		Cluster:       cluster,
	}, nil
}

func clickhouseClusterConfToProto(c *ClickhouseClusterConf) (*agentdwhv1.ClickhouseClusterConf, error) {
	if c == nil {
		return nil, nil
	}
	mode, err := clickhouseClusterMode(c.Mode)
	if err != nil {
		return nil, err
	}
	return &agentdwhv1.ClickhouseClusterConf{
		Mode: mode,
		Name: c.Name,
	}, nil
}

// clickhouseClusterMode maps the YAML spelling of a cluster mode onto the proto
// enum. An unrecognised spelling is rejected rather than treated as unset: the
// fan-out across "default" is already what an unset mode means, so accepting a
// misspelled "single_node" would hand back the missing-REMOTE-grant failure the
// setting exists to avoid, with nothing to point at.
func clickhouseClusterMode(mode string) (agentdwhv1.ClickhouseClusterMode, error) {
	switch strings.ReplaceAll(strings.ToLower(strings.TrimSpace(mode)), "-", "_") {
	case "":
		return agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_UNSPECIFIED, nil
	case ClickhouseClusterModeAllReplicas:
		return agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_ALL_REPLICAS, nil
	case ClickhouseClusterModeSingleNode:
		return agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_SINGLE_NODE, nil
	default:
		return agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_UNSPECIFIED,
			fmt.Errorf(
				"clickhouse: unknown cluster mode %q, expected %q or %q",
				mode,
				ClickhouseClusterModeAllReplicas,
				ClickhouseClusterModeSingleNode,
			)
	}
}

func trinoConfToProto(c *TrinoConf) *agentdwhv1.TrinoConf {
	t := &agentdwhv1.TrinoConf{
		Host:                c.Host,
		Username:            c.Username,
		Password:            c.Password,
		Catalogs:            c.Catalogs,
		NoShowCreateView:    c.NoShowCreateView,
		NoShowCreateTable:   c.NoShowCreateTable,
		NoMaterializedViews: c.NoMaterializedViews,
		FetchTableComments:  c.FetchTableComments,
	}
	if c.Port != 0 {
		port := int32(c.Port)
		t.Port = &port
	}
	if c.UsePlaintext {
		t.UsePlaintext = &c.UsePlaintext
	}
	return t
}

func databricksConfToProto(c *DatabricksConf) *agentdwhv1.DatabricksConf {
	d := &agentdwhv1.DatabricksConf{
		WorkspaceUrl:               c.WorkspaceUrl,
		RefreshTableMetrics:        c.RefreshTableMetrics,
		RefreshTableMetricsUseScan: c.RefreshTableMetricsUseScan,
		FetchTableTags:             c.FetchTableTags,
		UseShowCreateTable:         c.UseShowCreateTable,
	}
	if c.AuthToken != "" {
		d.AuthToken = &c.AuthToken
	}
	if c.AuthClient != "" {
		d.AuthClient = &c.AuthClient
	}
	if c.AuthSecret != "" {
		d.AuthSecret = &c.AuthSecret
	}
	if c.Warehouse != "" {
		d.Warehouse = &c.Warehouse
	}
	return d
}

func mssqlConfToProto(c *MSSQLConf) *agentdwhv1.MSSQLConf {
	return &agentdwhv1.MSSQLConf{
		Host:                c.Host,
		Port:                int32(c.Port),
		Database:            c.Database,
		Username:            c.Username,
		Password:            c.Password,
		TrustCert:           c.TrustCert,
		Encrypt:             c.Encrypt,
		FedAuth:             c.FedAuth,
		AccessToken:         c.AccessToken,
		ApplicationClientId: c.ApplicationClientId,
		IntegratedAuth:      c.IntegratedAuth,
	}
}

func db2ConfToProto(c *Db2Conf) *agentdwhv1.Db2Conf {
	return &agentdwhv1.Db2Conf{
		Hostname:                 c.Hostname,
		Port:                     int32(c.Port),
		Database:                 c.Database,
		User:                     c.User,
		Password:                 c.Password,
		Security:                 c.Security,
		SslServerCertificateFile: c.SSLServerCertificateFile,
		SslServerCertificatePem:  c.SSLServerCertificatePEM,
		Authentication:           c.Authentication,
	}
}

func oracleConfToProto(c *OracleConf) *agentdwhv1.OracleConf {
	return &agentdwhv1.OracleConf{
		Host:               c.Host,
		Port:               int32(c.Port),
		ServiceName:        c.ServiceName,
		Username:           c.Username,
		Password:           c.Password,
		Ssl:                c.SSL,
		SslVerify:          c.SSLVerify,
		WalletPath:         c.WalletPath,
		UseDiagnosticsPack: c.UseDiagnosticsPack,
	}
}

func athenaConfToProto(c *AthenaConf) *agentdwhv1.AthenaConf {
	return &agentdwhv1.AthenaConf{
		Region:                c.Region,
		Workgroup:             c.Workgroup,
		Catalog:               c.Catalog,
		AccessKeyId:           c.AccessKeyID,
		SecretAccessKey:       c.SecretAccessKey,
		SessionToken:          c.SessionToken,
		AwsProfile:            c.AwsProfile,
		RoleArn:               c.RoleArn,
		ExternalId:            c.ExternalID,
		RoleSessionName:       c.RoleSessionName,
		Scope:                 scopeConfToProto(c.Scope),
		UseShowCreateTable:    c.UseShowCreateTable,
		UseShowCreateView:     c.UseShowCreateView,
		UseIcebergMetricsScan: c.UseIcebergMetricsScan,
	}
}

func fabricConfToProto(c *FabricConf) *agentdwhv1.FabricConf {
	return &agentdwhv1.FabricConf{
		Host:         c.Host,
		Database:     c.Database,
		AuthType:     c.AuthType,
		ClientId:     c.ClientId,
		ClientSecret: c.ClientSecret,
		TenantId:     c.TenantId,
		AccessToken:  c.AccessToken,
		Scope:        scopeConfToProto(c.Scope),
	}
}

func scopeConfToProto(c *ScopeConf) *commonv1.ScopeFilter {
	if c == nil {
		return nil
	}
	if len(c.Include) == 0 && len(c.Exclude) == 0 {
		return nil
	}
	out := &commonv1.ScopeFilter{
		Include: make([]*commonv1.ScopeRule, 0, len(c.Include)),
		Exclude: make([]*commonv1.ScopeRule, 0, len(c.Exclude)),
	}
	for _, r := range c.Include {
		out.Include = append(out.Include, &commonv1.ScopeRule{
			Database: r.Database,
			Schema:   r.Schema,
			Table:    r.Table,
		})
	}
	for _, r := range c.Exclude {
		out.Exclude = append(out.Exclude, &commonv1.ScopeRule{
			Database: r.Database,
			Schema:   r.Schema,
			Table:    r.Table,
		})
	}
	return out
}

func duckdbConfToProto(c *DuckDBConf) *agentdwhv1.DuckDBConf {
	d := &agentdwhv1.DuckDBConf{
		Database:          c.Database,
		MotherduckAccount: c.MotherduckAccount,
		MotherduckToken:   c.MotherduckToken,
	}
	// When motherduck_token is set but account is empty, the database field
	// serves as the motherduck account name. Clear database to satisfy proto
	// validation (cloud mode requires motherduck_account + motherduck_token, no database).
	if d.MotherduckToken != "" && d.MotherduckAccount == "" {
		d.MotherduckAccount = d.Database
		d.Database = ""
	}
	return d
}
