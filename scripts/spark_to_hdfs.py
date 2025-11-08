# scripts/spark_to_hdfs.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os

print("🚀 SPARK → HDFS : Sauvegarde dans le Data Lake")

# Configuration HDFS
os.environ['HADOOP_CONF_DIR'] = '/opt/hadoop/etc/hadoop'

spark = SparkSession.builder \
    .appName("NASDAQ-HDFS-Loader") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://hadoop-namenode:9000") \
    .config("spark.hadoop.dfs.replication", "1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Lire depuis Kafka
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "nasdaq-stocks") \
    .option("startingOffsets", "latest") \
    .load()

# Schéma des données
schema = StructType([
    StructField("symbol", StringType()),
    StructField("timestamp", StringType()),
    StructField("price", DoubleType()),
    StructField("open", DoubleType()),
    StructField("high", DoubleType()),
    StructField("low", DoubleType()),
    StructField("volume", LongType()),
    StructField("source", StringType())
])

# Parsing JSON + enrichissement
processed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*").withColumn(
    "processing_time", current_timestamp()
).withColumn(
    "date_partition", date_format(col("timestamp"), "yyyy-MM-dd")
)

# Sauvegarde HDFS avec partitionnement
query = processed_df.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "hdfs://hadoop-namenode:9000/nasdaq/raw_stocks") \
    .option("checkpointLocation", "/opt/checkpoint/hdfs_raw") \
    .partitionBy("date_partition") \
    .trigger(processingTime='60 seconds') \
    .start()

print("✅ HDFS Sauvegarde activée: hdfs://hadoop-namenode:9000/nasdaq/raw_stocks")
print("📊 Données partitionnées par date")
query.awaitTermination()