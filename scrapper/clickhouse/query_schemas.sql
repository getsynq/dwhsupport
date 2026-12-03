SELECT name    as schema,
       comment as description,
       engine  as schema_type,
       -- An Ordinary database has no UUID: system.databases reports all zeros.
       nullIf(toString(uuid), '00000000-0000-0000-0000-000000000000') as object_id
FROM clusterAllReplicas(default, system.databases)
WHERE name NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')
  /* SYNQ_SCOPE_FILTER */
LIMIT 1 by schema
