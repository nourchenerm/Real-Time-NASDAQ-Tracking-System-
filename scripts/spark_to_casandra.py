from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

print("="*70)
print("💾 NASDAQ → Cassandra Streaming")
print("="*70)

# Créer session Spark avec connecteur Cassandra
spark = SparkSession.builder \
    .appName("NASDAQ-to-Cassandra") \
    .config("spark.jars.packages", 
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,"
            "com.datastax.spark:spark-cassandra-connector_2.12:3.4.0") \
    .config("spark.cassandra.connection.host", "cassandra") \
    .config("spark.cassandra.connection.port", "9042") \
    .config("spark.sql.extensions", "com.datastax.spark.connector.CassandraSparkExtensions") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("✅ Spark Session créée")
print("📡 Connexion à Cassandra...")

# Schéma des données
schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", LongType(), True)
])

# Lire depuis Kafka
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "nasdaq-stocks") \
    .option("startingOffsets", "latest") \
    .load()

print("✅ Connecté à Kafka")

# Parser JSON
df_stocks = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Enrichir les données
df_enriched = df_stocks \
    .withColumn("date", to_date(col("timestamp"))) \
    .withColumn("hour", hour(col("timestamp"))) \
    .withColumn("price_change", col("close") - col("open")) \
    .withColumn("price_change_pct", 
                round((col("close") - col("open")) / col("open") * 100, 2))

print("✅ Transformations appliquées")

# Fonction pour écrire dans Cassandra par batch
def write_to_cassandra(batch_df, batch_id):
    try:
        # Écrire dans Cassandra
        batch_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .mode("append") \
            .options(table="stock_prices", keyspace="nasdaq") \
            .save()
        
        count = batch_df.count()
        print(f"✅ Batch {batch_id}: {count} lignes sauvegardées dans Cassandra")
        
    except Exception as e:
        print(f"❌ Erreur Batch {batch_id}: {str(e)}")

# Démarrer le streaming
query = df_enriched.writeStream \
    .foreachBatch(write_to_cassandra) \
    .outputMode("append") \
    .option("checkpointLocation", "/opt/checkpoint/cassandra") \
    .trigger(processingTime='10 seconds') \
    .start()

print("="*70)
print("✅ Streaming vers Cassandra activé")
print("📊 Keyspace: nasdaq")
print("📋 Table: stock_prices")
print("🔄 Batch toutes les 10 secondes")
print("🛑 Ctrl+C pour arrêter")
print("="*70)

query.awaitTermination()