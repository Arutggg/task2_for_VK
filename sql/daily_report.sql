-- Точный суточный отчёт (batch) из того же лога: дедуп по event_id, учитываются и поздние события
WITH dedup AS (
  SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY kafka_offset) AS rn
  FROM iceberg.raw.events
)
SELECT date(event_ts) AS day, event_type,
       count(*) AS events, count(DISTINCT user_id) AS users, round(sum(amount), 2) AS revenue
FROM dedup WHERE rn = 1
GROUP BY 1, 2 ORDER BY 1, 2;
