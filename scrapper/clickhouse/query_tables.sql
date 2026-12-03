SELECT tbls.database as schema,
       tbls.name     as table,
       tbls.engine   as table_type,
       tbls.comment  as description,
       -- A table in an Ordinary database has no UUID: system.tables reports all zeros.
       nullIf(toString(tbls.uuid), '00000000-0000-0000-0000-000000000000') as object_id
FROM clusterAllReplicas(default, system.tables) tbls
WHERE schema NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')
  /* SYNQ_SCOPE_FILTER */
LIMIT 1 by schema, table