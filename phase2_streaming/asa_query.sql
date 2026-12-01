-- Phase 2.2: 10-second tumbling window per warehouse (category)
-- Input alias  : WarehouseEvents  (Event Hub eh-warehouse-telemetry, JSON, UTF-8)
-- Output alias : StreamingSink    (ADLS Gen2 container streaming-sink,
--                                  path pattern windows/{date}/{time}, JSON line-separated)
-- event_timestamp = replay (send) time; the original 2024 time travels as source_timestamp.
SELECT
    System.Timestamp() AS WindowEnd,
    category,
    COUNT(*) AS EventVolume,
    AVG(CAST(metric_value AS float)) AS AvgMetricValue,     -- shelf-capacity risk ratio (0-1)
    MAX(CAST(latency_ms AS bigint)) AS MaxLatencyMs         -- converted transport delay (ms)
INTO [StreamingSink]
FROM [WarehouseEvents] TIMESTAMP BY event_timestamp
GROUP BY category, TumblingWindow(second, 10)
