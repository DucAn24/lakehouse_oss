-- Clickstream conversion funnel analysis (Funnel Analysis)
SELECT
    event_type,
    COUNT(DISTINCT session_sk) AS unique_sessions,
    COUNT(event_sk) AS total_events,
    ROUND(
        COALESCE(
            CAST(COUNT(DISTINCT session_sk) AS DOUBLE) * 100.0 / NULLIF((
                SELECT COUNT(DISTINCT session_sk)
                FROM lakehouse.gold.fact_clickstream_events
                WHERE UPPER(event_type) = 'PAGE_VIEW'
            ), 0),
            0.0
        ),
        2
    ) AS conversion_rate_pct
FROM lakehouse.gold.fact_clickstream_events
GROUP BY event_type
ORDER BY total_events DESC
