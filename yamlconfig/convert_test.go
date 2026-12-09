package yamlconfig

import (
	"os"
	"testing"

	agentdwhv1 "buf.build/gen/go/getsynq/api/protocolbuffers/go/synq/agent/dwh/v1"
	commonv1 "buf.build/gen/go/getsynq/api/protocolbuffers/go/synq/common/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestToProtoConnections_AllTypes(t *testing.T) {
	data, err := os.ReadFile("testdata/full_example.yaml")
	require.NoError(t, err)

	conns, err := ParseConnections(data, ParseOptions{})
	require.NoError(t, err)

	protos, err := ToProtoConnections(conns)
	require.NoError(t, err)
	assert.Len(t, protos, 16)

	// Verify Postgres
	pg := protos["pg-local"]
	require.NotNil(t, pg)
	assert.Equal(t, "PG Local", pg.GetName())
	pgConf := pg.GetPostgres()
	require.NotNil(t, pgConf)
	assert.Equal(t, "localhost", pgConf.GetHost())
	assert.Equal(t, int32(54320), pgConf.GetPort())
	assert.True(t, pgConf.GetAllowInsecure())

	// Verify MySQL with params
	mysql := protos["mysql-prod"]
	require.NotNil(t, mysql)
	assert.Equal(t, int32(4), mysql.GetParallelism())
	mysqlConf := mysql.GetMysql()
	require.NotNil(t, mysqlConf)
	assert.Equal(t, "utf8mb4", mysqlConf.GetParams()["charset"])

	// Verify BigQuery disabled
	bq := protos["bq-project"]
	require.NotNil(t, bq)
	assert.True(t, bq.GetDisabled())
	bqConf := bq.GetBigquery()
	require.NotNil(t, bqConf)
	assert.Equal(t, "my-gcp-project", bqConf.GetProjectId())
	assert.True(t, bqConf.GetFetchPolicyTags())

	// Verify Snowflake
	sf := protos["sf-main"]
	require.NotNil(t, sf)
	sfConf := sf.GetSnowflake()
	require.NotNil(t, sfConf)
	assert.Equal(t, "SYNQ_USER", sfConf.GetUsername())
	assert.Equal(t, []string{"ANALYTICS", "STAGING"}, sfConf.GetDatabases())
	assert.True(t, sfConf.GetUseGetDdl())
	assert.Equal(t, "SNOWFLAKE", sfConf.GetAccountUsageDb())
	assert.True(t, sfConf.GetCatalogFromAccountUsage())
	assert.True(t, sfConf.GetTableMetricsFromAccountUsage())
	assert.True(t, sfConf.GetFetchTableLineage())

	// Verify Clickhouse
	ch := protos["ch-staging"]
	require.NotNil(t, ch)
	chConf := ch.GetClickhouse()
	require.NotNil(t, chConf)
	assert.Equal(t, int32(9440), chConf.GetPort())
	assert.Equal(t, "staging", chConf.GetInstanceName())
	assert.Equal(t, "analytics", chConf.GetDatabase())
	assert.Equal(t, map[string]string{"max_execution_time": "300"}, chConf.GetSettings())
	assert.Equal(
		t,
		agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_ALL_REPLICAS,
		chConf.GetCluster().GetMode(),
	)
	assert.Equal(t, "analytics_cluster", chConf.GetCluster().GetName())

	// Verify Trino
	trino := protos["trino-galaxy"]
	require.NotNil(t, trino)
	trinoConf := trino.GetTrino()
	require.NotNil(t, trinoConf)
	assert.Equal(t, []string{"tpch", "iceberg_gcs"}, trinoConf.GetCatalogs())
	assert.True(t, trinoConf.GetFetchTableComments())

	// Verify Databricks with OAuth
	dbr := protos["databricks-prod"]
	require.NotNil(t, dbr)
	dbrConf := dbr.GetDatabricks()
	require.NotNil(t, dbrConf)
	assert.True(t, dbrConf.GetRefreshTableMetrics())
	assert.True(t, dbrConf.GetFetchTableTags())
	assert.Equal(t, "abc123def456", dbrConf.GetWarehouse())

	// Verify MSSQL
	mssql := protos["mssql-azure"]
	require.NotNil(t, mssql)
	mssqlConf := mssql.GetMssql()
	require.NotNil(t, mssqlConf)
	assert.Equal(t, int32(1433), mssqlConf.GetPort())
	assert.True(t, mssqlConf.GetTrustCert())
	assert.True(t, protos["mssql-onprem"].GetMssql().GetIntegratedAuth())

	// Verify Oracle
	ora := protos["oracle-prod"]
	require.NotNil(t, ora)
	oraConf := ora.GetOracle()
	require.NotNil(t, oraConf)
	assert.Equal(t, "ORCL", oraConf.GetServiceName())
	assert.True(t, oraConf.GetSsl())
	assert.True(t, oraConf.GetUseDiagnosticsPack())

	// Verify DuckDB
	duck := protos["duckdb-local"]
	require.NotNil(t, duck)
	duckConf := duck.GetDuckdb()
	require.NotNil(t, duckConf)
	assert.Equal(t, ":memory:", duckConf.GetDatabase())

	// Verify MotherDuck
	md := protos["motherduck"]
	require.NotNil(t, md)
	mdConf := md.GetDuckdb()
	require.NotNil(t, mdConf)
	assert.Equal(t, "my-org", mdConf.GetMotherduckAccount())

	// Verify Redshift
	rs := protos["redshift-prod"]
	require.NotNil(t, rs)
	rsConf := rs.GetRedshift()
	require.NotNil(t, rsConf)
	assert.Equal(t, int32(5439), rsConf.GetPort())
	assert.True(t, rsConf.GetFreshnessFromQueryLogs())
	assert.True(t, rsConf.GetUseShowCreateTable())

	// Verify Fabric
	fabric := protos["fabric-prod"]
	require.NotNil(t, fabric)
	assert.Equal(t, "Fabric Warehouse", fabric.GetName())
	fabricConf := fabric.GetFabric()
	require.NotNil(t, fabricConf)
	assert.Equal(t, "my-workspace.datawarehouse.fabric.microsoft.com", fabricConf.GetHost())
	assert.Equal(t, "analytics", fabricConf.GetDatabase())
	fabricScope := fabricConf.GetScope()
	require.NotNil(t, fabricScope)
	require.Len(t, fabricScope.GetInclude(), 1)
	assert.Equal(t, "analytics", fabricScope.GetInclude()[0].GetDatabase())
	require.Len(t, fabricScope.GetExclude(), 1)
	assert.Equal(t, "staging", fabricScope.GetExclude()[0].GetSchema())
	assert.Equal(t, "tmp_*", fabricScope.GetExclude()[0].GetTable())

	// Verify Db2
	db2 := protos["db2-prod"]
	require.NotNil(t, db2)
	assert.Equal(t, "Db2 Production", db2.GetName())
	db2Conf := db2.GetDb2()
	require.NotNil(t, db2Conf)
	assert.Equal(t, "db2.example.com", db2Conf.GetHostname())
	assert.Equal(t, int32(50001), db2Conf.GetPort())
	assert.Equal(t, "SAMPLE", db2Conf.GetDatabase())
	assert.Equal(t, "db2inst1", db2Conf.GetUser())
	assert.Equal(t, "SSL", db2Conf.GetSecurity())
	assert.Equal(t, "/opt/certs/db2server.arm", db2Conf.GetSslServerCertificateFile())
	assert.Empty(t, db2Conf.GetSslServerCertificatePem())
	assert.Equal(t, "SERVER_ENCRYPT", db2Conf.GetAuthentication())
}

func TestFromProtoConnection_Db2(t *testing.T) {
	original := &Db2Conf{
		Hostname:                "db2.example.com",
		Port:                    50001,
		Database:                "SAMPLE",
		User:                    "db2inst1",
		Password:                "secret",
		Security:                "SSL",
		SSLServerCertificatePEM: "-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----\n",
		Authentication:          "SERVER",
	}
	pb, err := ToProtoConnection("db2", &Connection{Db2: original})
	require.NoError(t, err)
	rt := FromProtoConnection(pb)
	require.NotNil(t, rt)
	assert.Equal(t, original, rt.Db2)
}

func TestFromProtoConnection_BigQuery(t *testing.T) {
	for _, original := range []*BigQueryConf{
		{
			ProjectId:         "my-gcp-project",
			Region:            "europe-west2",
			ServiceAccountKey: `{"type":"service_account"}`,
			Datasets:          []string{"analytics"},
			FetchPolicyTags:   true,
		},
		{ProjectId: "my-gcp-project", Region: "europe-west2", ServiceAccountKey: `{"type":"service_account"}`},
		{
			ProjectId:                  "my-gcp-project",
			Region:                     "europe-west2",
			ImpersonateServiceAccounts: []string{"hop@my-gcp-project.iam.gserviceaccount.com", "reader@data-project.iam.gserviceaccount.com"},
		},
		{ProjectId: "my-gcp-project", Region: "europe-west2"},
	} {
		pb, err := ToProtoConnection("bigquery", &Connection{BigQuery: original})
		require.NoError(t, err)
		assert.Equal(t, original.FetchPolicyTags, pb.GetBigquery().GetFetchPolicyTags())
		assert.Equal(t, original.ImpersonateServiceAccounts, pb.GetBigquery().GetImpersonateServiceAccounts())
		rt := FromProtoConnection(pb)
		require.NotNil(t, rt)
		assert.Equal(t, original, rt.BigQuery)
	}
}

func TestFromProtoConnection_Redshift(t *testing.T) {
	for _, original := range []*RedshiftConf{
		{
			Host:                   "redshift.example.com",
			Port:                   5439,
			Database:               "analytics",
			Username:               "synq",
			Password:               "secret",
			FreshnessFromQueryLogs: true,
			UseShowCreateTable:     true,
		},
		{Host: "redshift.example.com", Port: 5439, Database: "analytics", Username: "synq", Password: "secret"},
	} {
		pb, err := ToProtoConnection("redshift", &Connection{Redshift: original})
		require.NoError(t, err)
		assert.Equal(t, original.UseShowCreateTable, pb.GetRedshift().GetUseShowCreateTable())
		rt := FromProtoConnection(pb)
		require.NotNil(t, rt)
		assert.Equal(t, original, rt.Redshift)
	}
}

func TestFromProtoConnection_MSSQLIntegratedAuth(t *testing.T) {
	original := &MSSQLConf{Host: "sqlserver.corp.example.com", Database: "warehouse", IntegratedAuth: true}
	pb, err := ToProtoConnection("mssql", &Connection{MSSQL: original})
	require.NoError(t, err)
	rt := FromProtoConnection(pb)
	require.NotNil(t, rt)
	assert.Equal(t, original, rt.MSSQL)
}

func TestToProtoConnection_DefaultName(t *testing.T) {
	conn := &Connection{
		Postgres: &PostgresConf{
			Host: "localhost", Port: 5432, Username: "u", Password: "p", Database: "db",
		},
	}

	proto, err := ToProtoConnection("my-conn-id", conn)
	require.NoError(t, err)
	assert.Equal(t, "my-conn-id", proto.GetName())
}

func TestToProtoConnection_ExplicitName(t *testing.T) {
	conn := &Connection{
		Name: "My Postgres",
		Postgres: &PostgresConf{
			Host: "localhost", Port: 5432, Username: "u", Password: "p", Database: "db",
		},
	}

	proto, err := ToProtoConnection("conn-id", conn)
	require.NoError(t, err)
	assert.Equal(t, "My Postgres", proto.GetName())
}

func TestToProtoConnection_NilConn(t *testing.T) {
	_, err := ToProtoConnection("id", nil)
	require.Error(t, err)
}

func TestToProtoConnection_NoDialect(t *testing.T) {
	_, err := ToProtoConnection("id", &Connection{Name: "empty"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no database type")
}

func TestToProtoConnection_TrinoOptionalFields(t *testing.T) {
	conn := &Connection{
		Trino: &TrinoConf{
			Host:         "trino.example.com",
			Port:         8443,
			UsePlaintext: true,
		},
	}

	proto, err := ToProtoConnection("trino", conn)
	require.NoError(t, err)
	trinoConf := proto.GetTrino()
	require.NotNil(t, trinoConf)
	assert.Equal(t, int32(8443), trinoConf.GetPort())
	assert.True(t, trinoConf.HasPort())
	assert.True(t, trinoConf.GetUsePlaintext())
	assert.True(t, trinoConf.HasUsePlaintext())
}

func TestToProtoConnection_TrinoZeroPort(t *testing.T) {
	conn := &Connection{
		Trino: &TrinoConf{
			Host: "trino.example.com",
		},
	}

	proto, err := ToProtoConnection("trino", conn)
	require.NoError(t, err)
	trinoConf := proto.GetTrino()
	require.NotNil(t, trinoConf)
	assert.False(t, trinoConf.HasPort())
}

func TestToProtoConnection_DatabricksOptionalFields(t *testing.T) {
	conn := &Connection{
		Databricks: &DatabricksConf{
			WorkspaceUrl: "https://example.com",
			AuthToken:    "tok123",
			Warehouse:    "wh-id",
		},
	}

	proto, err := ToProtoConnection("dbr", conn)
	require.NoError(t, err)
	dbrConf := proto.GetDatabricks()
	require.NotNil(t, dbrConf)
	assert.True(t, dbrConf.HasAuthToken())
	assert.Equal(t, "tok123", dbrConf.GetAuthToken())
	assert.True(t, dbrConf.HasWarehouse())
	assert.False(t, dbrConf.HasAuthClient())
}

func TestToProtoConnection_SnowflakeOptionalFields(t *testing.T) {
	conn := &Connection{
		Snowflake: &SnowflakeConf{
			Account:              "acc",
			Warehouse:            "wh",
			Role:                 "role",
			Username:             "user",
			PrivateKeyPassphrase: "passphrase",
			AccountUsageDb:       "CUSTOM_DB",
			AuthType:             "externalbrowser",
		},
	}

	proto, err := ToProtoConnection("sf", conn)
	require.NoError(t, err)
	sfConf := proto.GetSnowflake()
	require.NotNil(t, sfConf)
	assert.True(t, sfConf.HasPrivateKeyPassphrase())
	assert.Equal(t, "passphrase", sfConf.GetPrivateKeyPassphrase())
	assert.True(t, sfConf.HasAccountUsageDb())
	assert.Equal(t, "CUSTOM_DB", sfConf.GetAccountUsageDb())
	assert.True(t, sfConf.HasAuthType())
	assert.Equal(t, "externalbrowser", sfConf.GetAuthType())
}

func TestToProtoConnection_FabricServicePrincipal(t *testing.T) {
	conn := &Connection{
		Fabric: &FabricConf{
			Host:         "ws.datawarehouse.fabric.microsoft.com",
			Database:     "WH",
			ClientId:     "app-id",
			ClientSecret: "sekret",
			TenantId:     "tenant-id",
		},
	}

	proto, err := ToProtoConnection("fabric", conn)
	require.NoError(t, err)
	fabricConf := proto.GetFabric()
	require.NotNil(t, fabricConf)
	assert.Equal(t, "ws.datawarehouse.fabric.microsoft.com", fabricConf.GetHost())
	assert.Equal(t, "WH", fabricConf.GetDatabase())
	assert.Equal(t, "app-id", fabricConf.GetClientId())
	assert.Equal(t, "sekret", fabricConf.GetClientSecret())
	assert.Equal(t, "tenant-id", fabricConf.GetTenantId())
	assert.Empty(t, fabricConf.GetAuthType())
	assert.Nil(t, fabricConf.GetScope(), "no scope configured")
}

func TestToProtoConnection_FabricAmbientAuth(t *testing.T) {
	conn := &Connection{
		Fabric: &FabricConf{
			Host:     "ws.datawarehouse.fabric.microsoft.com",
			AuthType: "azure_cli",
		},
	}

	proto, err := ToProtoConnection("fabric", conn)
	require.NoError(t, err)
	fabricConf := proto.GetFabric()
	require.NotNil(t, fabricConf)
	assert.Equal(t, "azure_cli", fabricConf.GetAuthType())
	assert.Empty(t, fabricConf.GetClientSecret())
}

func TestToProtoConnection_FabricAccessToken(t *testing.T) {
	conn := &Connection{
		Fabric: &FabricConf{
			Host:        "ws.datawarehouse.fabric.microsoft.com",
			AccessToken: "pre-acquired-token",
		},
	}

	proto, err := ToProtoConnection("fabric", conn)
	require.NoError(t, err)
	fabricConf := proto.GetFabric()
	require.NotNil(t, fabricConf)
	assert.Equal(t, "pre-acquired-token", fabricConf.GetAccessToken())
}

func TestFromProtoConnection_Fabric(t *testing.T) {
	proto := &agentdwhv1.Connection{
		Name: "fab",
		Config: &agentdwhv1.Connection_Fabric{
			Fabric: &agentdwhv1.FabricConf{
				Host:         "ws.datawarehouse.fabric.microsoft.com",
				Database:     "WH",
				AuthType:     "managed_identity",
				ClientId:     "uami-id",
				ClientSecret: "sekret",
				TenantId:     "tenant-id",
				AccessToken:  "tok",
				Scope: &commonv1.ScopeFilter{
					Include: []*commonv1.ScopeRule{{Database: "analytics"}},
					Exclude: []*commonv1.ScopeRule{{Schema: "staging", Table: "tmp_*"}},
				},
			},
		},
	}

	conn := FromProtoConnection(proto)
	require.NotNil(t, conn)
	assert.Equal(t, "fabric", conn.DialectType())
	require.NotNil(t, conn.Fabric)
	assert.Equal(t, "ws.datawarehouse.fabric.microsoft.com", conn.Fabric.Host)
	assert.Equal(t, "WH", conn.Fabric.Database)
	assert.Equal(t, "managed_identity", conn.Fabric.AuthType)
	assert.Equal(t, "uami-id", conn.Fabric.ClientId)
	assert.Equal(t, "sekret", conn.Fabric.ClientSecret)
	assert.Equal(t, "tenant-id", conn.Fabric.TenantId)
	assert.Equal(t, "tok", conn.Fabric.AccessToken)
	require.NotNil(t, conn.Fabric.Scope)
	require.Len(t, conn.Fabric.Scope.Include, 1)
	assert.Equal(t, "analytics", conn.Fabric.Scope.Include[0].Database)
	require.Len(t, conn.Fabric.Scope.Exclude, 1)
	assert.Equal(t, "staging", conn.Fabric.Scope.Exclude[0].Schema)
	assert.Equal(t, "tmp_*", conn.Fabric.Scope.Exclude[0].Table)
}

func TestToProtoConnection_ClickhouseSettingsAndCluster(t *testing.T) {
	conn := &Connection{
		Clickhouse: &ClickhouseConf{
			Host:     "clickhouse.example",
			Port:     9440,
			Username: "scraper",
			Password: "sekret",
			Settings: map[string]string{"max_execution_time": "300"},
			Cluster: &ClickhouseClusterConf{
				Mode: ClickhouseClusterModeAllReplicas,
				Name: "analytics_cluster",
			},
		},
	}

	proto, err := ToProtoConnection("ch", conn)
	require.NoError(t, err)
	chConf := proto.GetClickhouse()
	require.NotNil(t, chConf)
	assert.Equal(t, map[string]string{"max_execution_time": "300"}, chConf.GetSettings())
	assert.Equal(
		t,
		agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_ALL_REPLICAS,
		chConf.GetCluster().GetMode(),
	)
	assert.Equal(t, "analytics_cluster", chConf.GetCluster().GetName())
}

// The instance name and the connection database survive a round trip through the
// proto as two separate settings.
func TestClickhouseInstanceNameAndDatabaseRoundTrip(t *testing.T) {
	proto, err := ToProtoConnection("ch", &Connection{
		Clickhouse: &ClickhouseConf{
			Host:         "abc123xyz0.europe-west4.gcp.clickhouse.cloud",
			InstanceName: "prod",
			Database:     "analytics",
			Username:     "scraper",
			Password:     "sekret",
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "prod", proto.GetClickhouse().GetInstanceName())
	assert.Equal(t, "analytics", proto.GetClickhouse().GetDatabase())

	back := FromProtoConnection(proto)
	require.NotNil(t, back.Clickhouse)
	assert.Equal(t, "prod", back.Clickhouse.InstanceName)
	assert.Equal(t, "analytics", back.Clickhouse.Database)
}

func TestToProtoConnection_ClickhouseNoClusterConfigured(t *testing.T) {
	conn := &Connection{
		Clickhouse: &ClickhouseConf{Host: "clickhouse.example", Username: "u", Password: "p"},
	}

	proto, err := ToProtoConnection("ch", conn)
	require.NoError(t, err)
	assert.Nil(t, proto.GetClickhouse().GetCluster())
	assert.Empty(t, proto.GetClickhouse().GetSettings())
}

func TestToProtoConnection_ClickhouseClusterModeSpellings(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want agentdwhv1.ClickhouseClusterMode
	}{
		{"", agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_UNSPECIFIED},
		{"single_node", agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_SINGLE_NODE},
		{"single-node", agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_SINGLE_NODE},
		{"Single_Node", agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_SINGLE_NODE},
		{" all_replicas ", agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_ALL_REPLICAS},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			conn := &Connection{
				Clickhouse: &ClickhouseConf{
					Host:    "clickhouse.example",
					Cluster: &ClickhouseClusterConf{Mode: tc.mode},
				},
			}

			proto, err := ToProtoConnection("ch", conn)
			require.NoError(t, err)
			assert.Equal(t, tc.want, proto.GetClickhouse().GetCluster().GetMode())
		})
	}
}

// A misspelled mode is rejected. Falling back to the default would silently give
// back the fan-out the setting exists to switch off.
func TestToProtoConnection_ClickhouseUnknownClusterMode(t *testing.T) {
	conn := &Connection{
		Clickhouse: &ClickhouseConf{
			Host:    "clickhouse.example",
			Cluster: &ClickhouseClusterConf{Mode: "singlenode"},
		},
	}

	_, err := ToProtoConnection("ch", conn)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `unknown cluster mode "singlenode"`)
}

func TestFromProtoConnection_Clickhouse(t *testing.T) {
	proto := &agentdwhv1.Connection{
		Name: "ch",
		Config: &agentdwhv1.Connection_Clickhouse{
			Clickhouse: &agentdwhv1.ClickhouseConf{
				Host:     "clickhouse.example",
				Port:     9440,
				Database: "analytics",
				Username: "scraper",
				Password: "sekret",
				Settings: map[string]string{"max_execution_time": "300"},
				Cluster: &agentdwhv1.ClickhouseClusterConf{
					Mode: agentdwhv1.ClickhouseClusterMode_CLICKHOUSE_CLUSTER_MODE_SINGLE_NODE,
				},
			},
		},
	}

	conn := FromProtoConnection(proto)
	require.NotNil(t, conn)
	require.NotNil(t, conn.Clickhouse)
	assert.Equal(t, map[string]string{"max_execution_time": "300"}, conn.Clickhouse.Settings)
	require.NotNil(t, conn.Clickhouse.Cluster)
	assert.Equal(t, ClickhouseClusterModeSingleNode, conn.Clickhouse.Cluster.Mode)
	assert.Empty(t, conn.Clickhouse.Cluster.Name)
}

// A conf written before the enum existed carries no mode. It comes back without
// one rather than gaining a spelling the customer never wrote.
func TestFromProtoConnection_ClickhouseClusterModeUnspecified(t *testing.T) {
	proto := &agentdwhv1.Connection{
		Config: &agentdwhv1.Connection_Clickhouse{
			Clickhouse: &agentdwhv1.ClickhouseConf{
				Host:    "clickhouse.example",
				Cluster: &agentdwhv1.ClickhouseClusterConf{Name: "analytics_cluster"},
			},
		},
	}

	conn := FromProtoConnection(proto)
	require.NotNil(t, conn.Clickhouse.Cluster)
	assert.Empty(t, conn.Clickhouse.Cluster.Mode)
	assert.Equal(t, "analytics_cluster", conn.Clickhouse.Cluster.Name)
}

func TestRoundTrip_AllTypes(t *testing.T) {
	data, err := os.ReadFile("testdata/full_example.yaml")
	require.NoError(t, err)

	// Parse YAML → structs
	conns, err := ParseConnections(data, ParseOptions{})
	require.NoError(t, err)

	// Convert to proto
	protos, err := ToProtoConnections(conns)
	require.NoError(t, err)

	// Convert back to structs
	roundTripped := FromProtoConnections(protos)

	// Verify each connection round-trips
	for id, original := range conns {
		rt := roundTripped[id]
		require.NotNil(t, rt, "missing connection %s after round-trip", id)
		assert.Equal(t, original.DialectType(), rt.DialectType(), "dialect mismatch for %s", id)

		// Name: proto uses connection ID as default name if empty,
		// so round-tripped name may differ from original empty name
		if original.Name != "" {
			assert.Equal(t, original.Name, rt.Name, "name mismatch for %s", id)
		}
	}
}

func TestToProtoConnection_DuckDBMotherduckNormalization(t *testing.T) {
	// When motherduck_token is set but account is empty, database becomes account
	conn := &Connection{
		DuckDB: &DuckDBConf{
			Database:        "my-db",
			MotherduckToken: "tok_abc123",
		},
	}

	proto, err := ToProtoConnection("duck", conn)
	require.NoError(t, err)
	duckConf := proto.GetDuckdb()
	require.NotNil(t, duckConf)
	assert.Equal(t, "my-db", duckConf.GetMotherduckAccount(), "database should become motherduck_account")
	assert.Equal(t, "", duckConf.GetDatabase(), "database should be cleared")
	assert.Equal(t, "tok_abc123", duckConf.GetMotherduckToken())
}

func TestToProtoConnection_DuckDBMotherduckExplicitAccount(t *testing.T) {
	// When both account and token are set, no normalization should happen
	conn := &Connection{
		DuckDB: &DuckDBConf{
			Database:          "some-db",
			MotherduckAccount: "explicit-account",
			MotherduckToken:   "tok_abc123",
		},
	}

	proto, err := ToProtoConnection("duck", conn)
	require.NoError(t, err)
	duckConf := proto.GetDuckdb()
	require.NotNil(t, duckConf)
	assert.Equal(t, "explicit-account", duckConf.GetMotherduckAccount())
	assert.Equal(t, "some-db", duckConf.GetDatabase(), "database should be preserved when account is explicit")
}

func TestToProtoConnection_DuckDBLocalNoNormalization(t *testing.T) {
	// Local DuckDB (no token) should not normalize
	conn := &Connection{
		DuckDB: &DuckDBConf{
			Database: ":memory:",
		},
	}

	proto, err := ToProtoConnection("duck", conn)
	require.NoError(t, err)
	duckConf := proto.GetDuckdb()
	require.NotNil(t, duckConf)
	assert.Equal(t, ":memory:", duckConf.GetDatabase())
	assert.Equal(t, "", duckConf.GetMotherduckAccount())
}

func TestFromProtoConnection_Nil(t *testing.T) {
	assert.Nil(t, FromProtoConnection(nil))
}

func TestFromProtoConnection_Postgres(t *testing.T) {
	proto := &agentdwhv1.Connection{
		Name:        "test-pg",
		Parallelism: 4,
		Config: &agentdwhv1.Connection_Postgres{
			Postgres: &agentdwhv1.PostgresConf{
				Host:          "localhost",
				Port:          5432,
				Database:      "mydb",
				Username:      "admin",
				Password:      "secret",
				AllowInsecure: true,
			},
		},
	}

	conn := FromProtoConnection(proto)
	require.NotNil(t, conn)
	assert.Equal(t, "test-pg", conn.Name)
	assert.Equal(t, 4, conn.Parallelism)
	assert.Equal(t, "postgres", conn.DialectType())
	require.NotNil(t, conn.Postgres)
	assert.Equal(t, "localhost", conn.Postgres.Host)
	assert.Equal(t, 5432, conn.Postgres.Port)
	assert.True(t, conn.Postgres.AllowInsecure)
}
