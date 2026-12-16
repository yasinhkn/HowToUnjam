"""traffic.raw -> pencere gostergeleri -> traffic.indicators (Kafka) + ClickHouse.

Mesaj sozlesmesi: docs/message_contract.md (schema 1).
Karar/esik mantigi burada YOK; o karar servisinde.
"""
import os
from datetime import datetime, timezone

import clickhouse_connect
from pyspark.sql import SparkSession, functions as F, types as T

BOOT = os.environ["KAFKA_BOOTSTRAP"]
T_RAW = os.environ["TOPIC_RAW"]
T_OUT = os.environ["TOPIC_INDICATORS"]
WIN = int(os.getenv("SPARK_WINDOW_SECONDS", "5"))
WATERMARK = int(os.getenv("SPARK_WATERMARK_SECONDS", "2"))      # gec gelen veri toleransi
TRIGGER = int(os.getenv("SPARK_TRIGGER_SECONDS", "1"))          # mikro-batch araligi
SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))

spark = (SparkSession.builder.appName("traffic-indicators")
         # Varsayilan 200 shuffle partition, kucuk akista her batch'i yavaslatir
         .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("schema", T.IntegerType()),
    T.StructField("run_id", T.StringType()),
    T.StructField("scenario", T.StringType()),
    T.StructField("mode", T.StringType()),
    T.StructField("seed", T.IntegerType()),
    T.StructField("junction", T.StringType()),
    T.StructField("tls_id", T.StringType()),
    T.StructField("group", T.StringType()),
    T.StructField("ts_sim", T.DoubleType()),
    T.StructField("ts_produced_ms", T.LongType()),
    T.StructField("queue_length", T.DoubleType()),
    T.StructField("veh_count", T.DoubleType()),
    T.StructField("waiting_time", T.DoubleType()),
    T.StructField("mean_speed", T.DoubleType()),   # arac yoksa null
    T.StructField("occupancy", T.DoubleType()),
    T.StructField("program", T.StringType()),
    T.StructField("phase", T.IntegerType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOT)
       .option("subscribe", T_RAW)
       .option("startingOffsets", "latest")
       .load())

parsed = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
          .select("d.*")
          .where(F.col("ts_produced_ms").isNotNull())
          # Sozlesme: pencere ts_produced_ms uzerinden kurulur
          .withColumn("event_time", (F.col("ts_produced_ms") / 1000).cast("timestamp")))

agg = (parsed.withWatermark("event_time", f"{WATERMARK} seconds")
       .groupBy(F.window("event_time", f"{WIN} seconds"),
                "run_id", "scenario", "mode", "seed", "junction", "tls_id", "group")
       .agg(F.avg("queue_length").alias("avg_queue"),
            F.avg("waiting_time").alias("avg_waiting"),
            F.avg("mean_speed").alias("avg_speed"),
            F.avg("occupancy").alias("avg_occupancy"),
            F.count("*").alias("n_records"),
            F.max("ts_produced_ms").alias("last_ts_produced_ms"))
       .select(F.unix_millis(F.col("window.start")).alias("window_start_ms"),
               F.unix_millis(F.col("window.end")).alias("window_end_ms"),
               "run_id", "scenario", "mode", "seed", "junction", "tls_id",
               F.col("group").alias("grp"),
               "avg_queue", "avg_waiting", "avg_speed", "avg_occupancy",
               "n_records", "last_ts_produced_ms"))

# traffic.indicators mesajindaki alanlar (sozlesmedeki sira)
KAFKA_COLS = ["run_id", "junction", "tls_id", "group", "window_start_ms", "window_end_ms",
              "avg_queue", "avg_waiting", "avg_speed", "avg_occupancy", "n_records",
              "last_ts_produced_ms", "processed_at_ms"]


def ms(v):
    return datetime.fromtimestamp(v / 1000, tz=timezone.utc)


def write_batch(df, batch_id):
    df = df.withColumn("processed_at_ms", F.unix_millis(F.current_timestamp())).persist()
    rows = df.collect()
    if not rows:
        df.unpersist()
        return

    data = [[
        ms(r.window_start_ms), ms(r.window_end_ms),
        r.run_id or "", r.scenario or "", r.mode or "", r.seed or 0,
        r.junction, r.tls_id or "", r.grp or "",
        r.avg_queue, r.avg_waiting, r.avg_speed, r.avg_occupancy,
        r.n_records, r.last_ts_produced_ms, ms(r.processed_at_ms),
    ] for r in rows]

    ch = clickhouse_connect.get_client(
        host=os.environ["CLICKHOUSE_HOST"], port=int(os.environ["CLICKHOUSE_PORT"]),
        username=os.environ["CLICKHOUSE_USER"], password=os.environ["CLICKHOUSE_PASSWORD"],
        database=os.environ["CLICKHOUSE_DB"])
    ch.insert("indicators", data, column_names=[
        "window_start", "window_end", "run_id", "scenario", "mode", "seed",
        "junction", "tls_id", "grp", "avg_queue", "avg_waiting", "avg_speed",
        "avg_occupancy", "n_records", "last_ts_produced_ms", "processed_at"])

    cols = [F.col("grp").alias("group") if c == "group" else F.col(c) for c in KAFKA_COLS]
    (df.select(F.col("junction").alias("key"),
               F.to_json(F.struct(*cols), {"ignoreNullFields": "false"}).alias("value"))
       .write.format("kafka")
       .option("kafka.bootstrap.servers", BOOT)
       .option("topic", T_OUT)
       .save())
    df.unpersist()


(agg.writeStream
    .outputMode("append")
    .trigger(processingTime=f"{TRIGGER} seconds")
    .foreachBatch(write_batch)
    .option("checkpointLocation", "/tmp/checkpoints/indicators")
    .start()
    .awaitTermination())
