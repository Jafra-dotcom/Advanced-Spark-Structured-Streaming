from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, when,
    window, count, avg
)
from schema import event_schema

# -----------------------------------
# Spark Session
# -----------------------------------
spark = SparkSession.builder \
    .appName("AdvancedStructuredStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# -----------------------------------
# Read from Kafka
# -----------------------------------
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "events") \
    .option("startingOffsets", "earliest") \
    .load()

json_df = raw_df.selectExpr("CAST(value AS STRING)")

# -----------------------------------
# Parse JSON safely
# -----------------------------------
parsed_df = json_df.select(
    from_json(col("value"), event_schema).alias("data"),
    col("value").alias("raw_value")
)

structured_df = parsed_df.select("data.*", "raw_value")

# -----------------------------------
# Separate valid and invalid events
# -----------------------------------
valid_events = structured_df.filter(
    col("event_id").isNotNull() &
    col("device_id").isNotNull() &
    col("temperature").isNotNull() &
    col("event_time").isNotNull()
)

invalid_events = structured_df.filter(
    col("event_id").isNull() |
    col("device_id").isNull() |
    col("temperature").isNull() |
    col("event_time").isNull()
)

# -----------------------------------
# Handle Event Time + Watermark
# -----------------------------------
watermarked_df = valid_events \
    .withWatermark("event_time", "10 minutes")

# -----------------------------------
# Windowed Aggregation
# Avg temperature per device per 5 min window
# -----------------------------------
windowed_agg = watermarked_df.groupBy(
    window(col("event_time"), "5 minutes"),
    col("device_id")
).agg(
    avg("temperature").alias("avg_temperature"),
    count("*").alias("event_count")
)

# -----------------------------------
# Sink 1 — Valid Aggregations (Console)
# -----------------------------------
agg_query = windowed_agg.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .start()

# -----------------------------------
# Sink 2 — Invalid Events (Console)
# -----------------------------------
invalid_query = invalid_events.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

# -----------------------------------
# Sink 3 — File Sink (Parquet)
# -----------------------------------
file_query = windowed_agg.writeStream \
    .outputMode("update") \
    .format("parquet") \
    .option("path", "output/aggregations") \
    .option("checkpointLocation", "output/checkpoints") \
    .start()

spark.streams.awaitAnyTermination()
#####