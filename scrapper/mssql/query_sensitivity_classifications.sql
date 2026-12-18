SELECT
    s.name                AS [schema],
    o.name                AS [table],
    c.name                AS [column],
    sc.label              AS label,
    sc.information_type   AS information_type
FROM
    sys.sensitivity_classifications sc
    INNER JOIN sys.objects o
        ON o.object_id = sc.major_id
    INNER JOIN sys.schemas s
        ON s.schema_id = o.schema_id
    INNER JOIN sys.columns c
        ON c.object_id = sc.major_id AND c.column_id = sc.minor_id
WHERE
    sc.class = 1
    AND o.is_ms_shipped = 0
    /* SYNQ_SCOPE_FILTER */
ORDER BY
    s.name, o.name, c.column_id
