-- Offline Feature Store: признаки активности пользователя по дням (из дедуплицированных событий)
-- + атрибуты клиента из SCD2, действовавшие на конец дня (point-in-time join, без утечки будущего)
CREATE SCHEMA IF NOT EXISTS iceberg.features;
DROP TABLE IF EXISTS iceberg.features.user_daily;
CREATE TABLE iceberg.features.user_daily AS
WITH dedup AS (
  SELECT * FROM (
    SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY kafka_offset) rn FROM iceberg.raw.events
  ) WHERE rn = 1
), daily AS (
  SELECT user_id, date(event_ts) AS day,
         count(*)                                   AS events_cnt,
         count_if(event_type = 'purchase')          AS purchases_cnt,
         coalesce(sum(amount), 0)                   AS revenue_sum,
         CAST(count_if(event_type = 'add_to_cart') AS double) / count(*) AS cart_rate
  FROM dedup GROUP BY 1, 2
)
SELECT d.user_id, d.day,
       CAST(d.day + INTERVAL '1' DAY AS timestamp(6)) AS feature_ts,   -- признак известен с конца дня
       d.events_cnt, d.purchases_cnt, d.revenue_sum, d.cart_rate,
       c.city, c.segment, c.status
FROM daily d
LEFT JOIN iceberg.dim.customers_scd2 c
  ON c.customer_id = d.user_id
 AND c.valid_from <= CAST(d.day + INTERVAL '1' DAY AS timestamp(6))
 AND (c.valid_to IS NULL OR c.valid_to > CAST(d.day + INTERVAL '1' DAY AS timestamp(6)));
