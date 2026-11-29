-- «Какой статус/город был у клиента на дату X» - запрос к SCD2 в Lakehouse, источник не трогаем
SELECT customer_id, full_name, city, status, segment, valid_from, valid_to
FROM iceberg.dim.customers_scd2
WHERE TIMESTAMP '2026-11-29 13:58:00' >= valid_from
  AND (valid_to IS NULL OR TIMESTAMP '2026-11-29 13:58:00' < valid_to)
ORDER BY customer_id;
