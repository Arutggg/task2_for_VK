"""
CDC → SCD Type 2.
Kafka-топик Debezium (src.public.customers) → микробатч Spark → MERGE в Iceberg lake.dim.customers_scd2.

Идея одного микробатча:
  1. распарсить конверт Debezium (op, before, after, source.ts_ms, source.lsn);
  2. внутри батча по каждому ключу упорядочить изменения по LSN и построить
     цепочку версий: valid_to = valid_from следующего изменения (lead);
  3. MERGE #1 - закрыть текущую версию в целевой таблице (is_current=false, valid_to = первое изменение батча);
  4. MERGE #2 - вставить новые версии, если такой (customer_id, valid_from) ещё нет → батч можно
     переиграть после падения без задвоений (идемпотентность).
Удаление (op='d') только закрывает версию, новую не создаёт.
"""
from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType, LongType

spark = SparkSession.builder.appName("cdc-scd2-customers").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

row = StructType([
    StructField("customer_id", LongType()),
    StructField("full_name", StringType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
    StructField("segment", StringType()),
])
envelope = StructType([
    StructField("op", StringType()),
    StructField("before", row),
    StructField("after", row),
    StructField("ts_ms", LongType()),
    StructField("source", StructType([
        StructField("ts_ms", LongType()),
        StructField("lsn", LongType()),
    ])),
])

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.dim")
spark.sql("""
CREATE TABLE IF NOT EXISTS lake.dim.customers_scd2 (
    customer_id BIGINT,
    full_name   STRING,
    city        STRING,
    status      STRING,
    segment     STRING,
    valid_from  TIMESTAMP,
    valid_to    TIMESTAMP,
    is_current  BOOLEAN,
    cdc_op      STRING,
    src_lsn     BIGINT
) USING iceberg
PARTITIONED BY (is_current)
""")

TRACKED = ["full_name", "city", "status", "segment"]


def upsert_scd2(batch_df, batch_id):
    ss = batch_df.sparkSession  # temp view виден только в сессии микробатча
    ch = (batch_df
          .select(F.from_json(F.col("value").cast("string"), envelope).alias("e"))
          .where(F.col("e").isNotNull() & F.col("e.op").isin("c", "r", "u", "d"))
          .select(
              F.col("e.op").alias("cdc_op"),
              F.coalesce("e.after.customer_id", "e.before.customer_id").alias("customer_id"),
              *[F.col(f"e.after.{c}").alias(c) for c in TRACKED],
              *[F.col(f"e.before.{c}").alias(f"b_{c}") for c in TRACKED],
              (F.col("e.source.ts_ms") / 1000).cast("timestamp").alias("valid_from"),
              F.coalesce("e.source.lsn", F.lit(0)).alias("src_lsn"),
          ))
    # update без изменения отслеживаемых атрибутов - не новая версия
    ch = ch.where(~((F.col("cdc_op") == "u") &
                    F.expr(" AND ".join(f"{c} <=> b_{c}" for c in TRACKED))))
    ch = ch.drop(*[f"b_{c}" for c in TRACKED]).dropDuplicates(["customer_id", "src_lsn", "cdc_op"])
    if ch.rdd.isEmpty():
        return

    w = Window.partitionBy("customer_id").orderBy("src_lsn", "valid_from")
    versions = (ch
                .withColumn("valid_to", F.lead("valid_from").over(w))
                .withColumn("is_current", F.col("valid_to").isNull() & (F.col("cdc_op") != "d")))
    versions.createOrReplaceTempView("v")

    # 1) закрыть открытую версию: valid_to = момент первого изменения в этом батче
    ss.sql("""
      MERGE INTO lake.dim.customers_scd2 t
      USING (SELECT customer_id, min(valid_from) AS first_change FROM v GROUP BY customer_id) s
      ON t.customer_id = s.customer_id AND t.is_current = true AND t.valid_from < s.first_change
      WHEN MATCHED THEN UPDATE SET t.valid_to = s.first_change, t.is_current = false
    """)
    # 2) вставить новые версии (delete-события не вставляем - они только закрывают версию)
    ss.sql("""
      MERGE INTO lake.dim.customers_scd2 t
      USING (SELECT * FROM v WHERE cdc_op <> 'd') s
      ON t.customer_id = s.customer_id AND t.valid_from = s.valid_from
      WHEN NOT MATCHED THEN INSERT
        (customer_id, full_name, city, status, segment, valid_from, valid_to, is_current, cdc_op, src_lsn)
        VALUES (s.customer_id, s.full_name, s.city, s.status, s.segment,
                s.valid_from, s.valid_to, s.is_current, s.cdc_op, s.src_lsn)
    """)
    print(f"[scd2] batch {batch_id}: {versions.count()} change(s) applied", flush=True)


(spark.readStream.format("kafka")
 .option("kafka.bootstrap.servers", "kafka:9092")
 .option("subscribe", "src.public.customers")
 .option("startingOffsets", "earliest")
 .option("failOnDataLoss", "false")
 .load()
 .writeStream
 .foreachBatch(upsert_scd2)
 .option("checkpointLocation", "/checkpoints/cdc_scd2")
 .trigger(processingTime="15 seconds")
 .start()
 .awaitTermination())
