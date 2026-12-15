# %% [markdown]
# Partie 4 — lecture Kafka avec Spark Structured Streaming.
# Lancer ce script avant le producteur pour consommer les nouveaux événements.

# %%
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from sahlpay_spark import create_spark_session


KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "transactions"
BRONZE_RAW_PATH = "s3a://lake/bronze/transactions_raw"
CHECKPOINT_ROOT = "s3a://lake/checkpoints/partie4"
TRIGGER_INTERVAL = "5 seconds"

TRANSACTION_SCHEMA = StructType(
    [
        StructField("tx_id", StringType(), False),
        StructField("type", StringType(), True),
        StructField("payer_wallet", StringType(), True),
        StructField("payee_id", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("city", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("status", StringType(), True),
        StructField("amount_mad", DoubleType(), True),
        StructField("event_time", TimestampType(), True),
    ]
)


spark = create_spark_session("SahlPay-Partie-4-Structured-Streaming")
spark.conf.set("spark.sql.session.timeZone", "UTC")

kafka_source = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

raw_json = kafka_source.select(F.col("value").cast("string").alias("value"))
events = (
    raw_json.select(F.from_json("value", TRANSACTION_SCHEMA).alias("event"))
    .filter(F.col("event").isNotNull())
    .select("event.*")
)

queries = []
try:
    queries.append(
        raw_json.writeStream.format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 10)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    queries.append(
        raw_json.writeStream.format("text")
        .outputMode("append")
        .option("path", BRONZE_RAW_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/bronze")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    city_status_counts = events.groupBy("city", "status").count()
    queries.append(
        city_status_counts.writeStream.format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .option("numRows", 100)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/city-status")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    window_counts = (
        events.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "10 minutes"), "city")
        .count()
    )
    queries.append(
        window_counts.writeStream.format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 100)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/watermarked-windows")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print(f"Kafka : {KAFKA_BOOTSTRAP_SERVERS}, topic : {KAFKA_TOPIC}")
    print(f"Bronze brut : {BRONZE_RAW_PATH}")
    print("Structured Streaming actif. Arrêter avec Ctrl+C.")
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("Arrêt demandé; fermeture des requêtes Structured Streaming.")
finally:
    for query in queries:
        if query.isActive:
            query.stop()
    spark.stop()
