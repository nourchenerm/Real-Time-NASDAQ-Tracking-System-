# spark_aggregations.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

print("📊 Agrégations en temps réel")

spark = SparkSession.builder \
    .appName("NASDAQ-Aggregations") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "nasdaq-stocks") \
    .option("startingOffsets", "earliest") \
    .load()

schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("volume", LongType(), True),
    StructField("source", StringType(), True)
])

parsed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data"),
    col("timestamp")
).select("data.*", "timestamp")

# Watermark pour gérer les données tardives
watermarked_df = parsed_df \
    .withWatermark("timestamp", "1 minute")

# Agrégations par fenêtre de 1 minute
aggregated_df = watermarked_df \
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("symbol")
    ) \
    .agg(
        count("*").alias("count"),
        avg("price").alias("avg_price"),
        min("price").alias("min_price"),
        max("price").alias("max_price"),
        sum("volume").alias("total_volume")
    ) \
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("symbol"),
        round(col("avg_price"), 2).alias("avg_price"),
        round(col("min_price"), 2).alias("min_price"),
        round(col("max_price"), 2).alias("max_price"),
        col("total_volume"),
        col("count")
    )

# Afficher
query = aggregated_df \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime='30 seconds') \
    .start()

print("✅ Agrégations activées (fenêtre de 1 minute)")

query.awaitTermination()