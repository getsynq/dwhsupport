SELECT
    d.name                              AS [database],
    sp.name                             AS database_owner,
    CAST(d.database_id AS NVARCHAR(20)) AS object_id
FROM
    sys.databases d
    LEFT JOIN sys.server_principals sp
        ON d.owner_sid = sp.sid
WHERE
    d.database_id > 4
    AND d.state_desc = 'ONLINE'
    AND d.name NOT IN ('master', 'tempdb', 'model', 'msdb')
ORDER BY
    d.name
