from pyspark.sql import SparkSession
import os

KAFKA = os.environ.get("KAFKA", "kafka:19092")

spark = (
    SparkSession.builder
    .appName("iRail Bronze")
    .master("local[2]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

messages = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", "irail")
    .option("startingOffsets", "earliest")
    .load()
)

df = messages.selectExpr(
    "CAST(key AS STRING) AS train",
    "CAST(value AS STRING) AS json",
)

query = (
    df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "/data/bronze/irail")
    .option("checkpointLocation", "/data/checkpoints/bronze_irail")
    .start()
)

try:
    query.awaitTermination()
finally:
    spark.stop()