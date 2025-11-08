# spark_consumer.py - VERSION AVANCÉE
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

print("="*70)
print("🚀 NASDAQ Spark Streaming Consumer - VERSION AVANCÉE")
print("="*70)

spark = SparkSession.builder \
    .appName("NASDAQ-Kafka-Consumer-Advanced") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
    .config("spark.sql.streaming.checkpointLocation", "/opt/checkpoint") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("✅ Spark Session créée")
print("📡 Connexion à Kafka...\n")

# Lire depuis Kafka
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "nasdaq-stocks") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

print("✅ Connecté à Kafka")

# Schéma des données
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

# Parser le JSON
parsed_df = df \
    .select(
        col("key").cast("string").alias("symbol_key"),
        from_json(col("value").cast("string"), schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ) \
    .select("symbol_key", "data.*", "kafka_timestamp")

# ============================================
# CALCULS AVANCÉS EN TEMPS RÉEL
# ============================================

# 1. Variation de prix
processed_df = parsed_df \
    .withColumn("price_change", col("price") - col("open")) \
    .withColumn("price_change_pct", round((col("price") - col("open")) / col("open") * 100, 2)) \
    .withColumn("spread", col("high") - col("low")) \
    .withColumn("spread_pct", round((col("high") - col("low")) / col("open") * 100, 2))

# 2. Volatilité (basée sur le spread)
processed_df = processed_df \
    .withColumn("volatility_indicator", 
                when(col("spread_pct") > 2, "HIGH")
                .when(col("spread_pct") > 1, "MEDIUM")
                .otherwise("LOW"))

# 3. Signal de trading simple
processed_df = processed_df \
    .withColumn("signal",
                when(col("price_change_pct") > 1, "🟢 BUY")
                .when(col("price_change_pct") < -1, "🔴 SELL")
                .otherwise("⚪ HOLD"))

# 4. Volume analysis
processed_df = processed_df \
    .withColumn("volume_millions", round(col("volume") / 1000000, 2))

# Sélectionner les colonnes à afficher
final_df = processed_df.select(
    "symbol",
    "timestamp",
    "price",
    "price_change",
    "price_change_pct",
    "spread",
    "volatility_indicator",
    "volume_millions",
    "signal"
)

print("🔄 Calculs avancés en cours...\n")

# Afficher dans la console
query = final_df \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 20) \
    .trigger(processingTime='10 seconds') \
    .start()

print("="*70)
print("✅ Spark Streaming actif avec indicateurs avancés !")
print("📊 Affichage toutes les 10 secondes")
print("🌐 Spark UI: http://localhost:4040")
print("🛑 Appuyez sur Ctrl+C pour arrêter")
print("="*70)

query.awaitTermination()