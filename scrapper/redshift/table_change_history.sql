SELECT
    q.end_time  AS timestamp,
    q.query_id  AS version,
    q.query_type AS operation
FROM SYS_QUERY_HISTORY q
WHERE q.status = 'success'
  AND q.query_type IN ('INSERT', 'UPDATE', 'DELETE', 'COPY', 'MERGE', 'CTAS', 'TRUNCATE', 'DDL')
  AND q.end_time BETWEEN $1 AND $2
  AND q.query_id IN (
      -- table_name is database.schema.table. The insert and delete steps write to the table,
      -- a scan step only reads it.
      SELECT DISTINCT query_id
      FROM SYS_QUERY_DETAIL
      WHERE step_name IN ('insert', 'delete')
        AND LOWER(TRIM(table_name)) = LOWER(COALESCE(NULLIF($3, ''), current_database()) || '.' || $4 || '.' || $5)
  )
ORDER BY q.end_time DESC
LIMIT $6
