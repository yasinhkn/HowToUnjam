import os
from datetime import datetime, timezone

import clickhouse_connect
from pyspark.sql import SparkSession, functions as F, types as T

BOOT = os.environ["KAFKA_BOOTSTRAP"]
T_RAW = os.environ["TOPIC_RAW"]
T_OUT = os.environ["TOPIC_INDICATORS"]
WIN = int(os.getenv("SPARK_WINDOW_SECONDS", "5"))

spark = SparkSession.builder.appName("traffic-indicators").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("ts_sim", T.DoubleType()),
    T.StructField("ts_produced_ms", T.LongType()),
    T.StructField("junction", T.StringType()),
    T.StructField("tls_id", T.StringType()),
    T.StructField("queue_length", T.DoubleType()),
    T.StructField("waiting_time", T.DoubleType()),
    T.StructField("mean_speed", T.DoubleType()),
    T.StructField("occupancy", T.DoubleType()),
    T.StructField("scenario", T.StringType()),
    T.StructField("mode", T.StringType()),
    T.StructField("seed", T.IntegerType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOT)
       .option("subscribe", T_RAW)
       .option("startingOffsets", "latest")
       .load())

parsed = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
          .select("d.*")
          .withColumn("event_time", (F.col("ts_produced_ms") / 1000).cast("timestamp")))

agg = (parsed.withWatermark("event_time", "10 seconds")
       .groupBy(F.window("event_time", f"{WIN} seconds"),
                "junction", "tls_id", "scenario", "mode", "seed")
       .agg(F.coalesce(F.avg("queue_length"), F.lit(0.0)).alias("avg_queue"),
            F.coalesce(F.avg("waiting_time"), F.lit(0.0)).alias("avg_waiting"),
            F.coalesce(F.avg("mean_speed"), F.lit(0.0)).alias("avg_speed"),
            F.coalesce(F.avg("occupancy"), F.lit(0.0)).alias("avg_occupancy"),
            F.count("*").alias("n_records"),
            F.max("ts_produced_ms").alias("last_ts_produced_ms"))
       .select(F.col("window.start").alias("window_start"),
               F.col("window.end").alias("window_end"),
               "junction", "tls_id", "scenario", "mode", "seed",
               "avg_queue", "avg_waiting", "avg_speed", "avg_occupancy",
               "n_records", "last_ts_produced_ms"))


def write_batch(df, batch_id):
    df = df.withColumn("processed_at_ms", F.unix_millis(F.current_timestamp())).persist()
    rows = df.collect()
    if not rows:
        df.unpersist()
        return

    utc = timezone.utc
    data = [[
        r.window_start.replace(tzinfo=utc), r.window_end.replace(tzinfo=utc),
        r.junction, r.tls_id, r.scenario, r.mode, r.seed,
        r.avg_queue, r.avg_waiting, r.avg_speed, r.avg_occupancy,
        r.n_records, r.last_ts_produced_ms,
        datetime.fromtimestamp(r.processed_at_ms / 1000, tz=utc),
    ] for r in rows]

    ch = clickhouse_connect.get_client(
        host=os.environ["CLICKHOUSE_HOST"], port=int(os.environ["CLICKHOUSE_PORT"]),
        username=os.environ["CLICKHOUSE_USER"], password=os.environ["CLICKHOUSE_PASSWORD"],
        database=os.environ["CLICKHOUSE_DB"])
    ch.insert("indicators", data, column_names=[
        "window_start", "window_end", "junction", "tls_id", "scenario", "mode", "seed",
        "avg_queue", "avg_waiting", "avg_speed", "avg_occupancy",
        "n_records", "last_ts_produced_ms", "processed_at"])

    (df.select(F.col("junction").alias("key"),
               F.to_json(F.struct(*df.columns)).alias("value"))
       .write.format("kafka")
       .option("kafka.bootstrap.servers", BOOT)
       .option("topic", T_OUT)
       .save())
    df.unpersist()


(agg.writeStream
    .outputMode("append")
    .foreachBatch(write_batch)
    .option("checkpointLocation", "/tmp/checkpoints/indicators")
    .start()
    .awaitTermination())
