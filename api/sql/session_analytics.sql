-- Session analytics by device and traffic source
SELECT
    d.device,
    ts.traffic_source,
    COUNT(DISTINCT s.session_sk) AS total_sessions,
    COUNT(e.event_sk) AS total_events,
    ROUND(CAST(COUNT(e.event_sk) AS DOUBLE) / NULLIF(COUNT(DISTINCT s.session_sk), 0), 2) AS avg_actions_per_session
FROM lakehouse.gold.fact_sessions s
JOIN lakehouse.gold.dim_device d ON s.device_sk = d.device_sk
JOIN lakehouse.gold.dim_traffic_source ts ON s.source_sk = ts.source_sk
LEFT JOIN lakehouse.gold.fact_clickstream_events e ON s.session_sk = e.session_sk
WHERE d.device_sk <> -1 AND ts.source_sk <> -1
GROUP BY d.device, ts.traffic_source
ORDER BY total_sessions DESC
