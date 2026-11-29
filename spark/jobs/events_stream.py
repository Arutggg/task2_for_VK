"""
Поток кликов/телеметрии (Kappa: один путь Kafka → Spark, батч-отчёты считаются из того же лога в Lakehouse).

Два запроса в одном приложении:
  A) bronze: ВСЕ события как есть → Iceberg lake.raw.events (append, exactly-once за счёт чекпоинта
     офсетов Kafka + атомарного коммита снапшота Iceberg). Ничего не теряем, даже сильно опоздавшие.
  B) live-мониторинг: event-time + watermark 10 мин + dropDuplicatesWithinWatermark(event_id)
     → оконные агрегаты по 1 минуте → Iceberg lake.mart.events_1min.
Дедупликация для точных суточных отчётов - в батче по event_id (см. sql/daily_report.sql).
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, TimestampType

spark = SparkSession.builder.appName("events-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", LongType()),
    StructField("event_type", StringType()),   # view / add_to_cart / purchase
    StructField("amount", DoubleType()),
    StructField("event_ts", TimestampType()),   # время на устройстве (event-time)
])

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.raw")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.mart")
spark.sql("""
CREATE TABLE IF NOT EXISTS lake.raw.events (
  event_id STRING, user_id BIGINT, event_type STRING, amount DOUBLE,
  event_ts TIMESTAMP, kafka_ts TIMESTAMP, kafka_partition INT, kafka_offset BIGINT
) USING iceberg PARTITIONED BY (days(event_ts))
""")
spark.sql("""
CREATE TABLE IF NOT EXISTS lake.mart.events_1min (
  window_start TIMESTAMP, window_end TIMESTAMP, event_type STRING,
  events BIGINT, users BIGINT, revenue DOUBLE
) USING iceberg
""")

src = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "clicks")
       .option("startingOffsets", "earliest")
       .load())

events = (src.select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
                     F.col("timestamp").alias("kafka_ts"),
                     F.col("partition").alias("kafka_partition"),
                     F.col("offset").alias("kafka_offset"))
          .select("e.*", "kafka_ts", "kafka_partition", "kafka_offset"))

# A) bronze - сырой неизменяемый лог
bronze = (events.writeStream.format("iceberg").outputMode("append")
          .option("checkpointLocation", "/checkpoints/events_bronze")
          .trigger(processingTime="20 seconds")
          .toTable("lake.raw.events"))

# B) live-агрегаты по event-time
live = (events
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
        .groupBy(F.window("event_ts", "1 minute"), "event_type")
        .agg(F.count("*").alias("events"),
             F.approx_count_distinct("user_id").alias("users"),
             F.sum("amount").alias("revenue"))
        .select(F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "event_type", "events", "users", "revenue"))

mart = (live.writeStream.format("iceberg").outputMode("append")
        .option("checkpointLocation", "/checkpoints/events_1min")
        .trigger(processingTime="20 seconds")
        .toTable("lake.mart.events_1min"))

spark.streams.awaitAnyTermination()
