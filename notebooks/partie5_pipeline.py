# %% [markdown]
# Partie 5 — nettoyage, enrichissement et indicateurs durables.
# Le flux Kafka est nettoyé vers Silver; les fenêtres Gold lisent Silver.

# %%
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from sahlpay_spark import (
    MERCHANTS_BRONZE_PATH,
    ensure_merchants_available,
    create_spark_session,
)


KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "transactions"
SILVER_PATH = "s3a://lake/silver/transactions_clean"
GOLD_KPI_PATH = "s3a://lake/gold/kpi_city_10min_v3"
GOLD_REJECTION_PATH = "s3a://lake/gold/kpi_city_rejection_10min_slide5_v3"
GOLD_SESSION_PATH = "s3a://lake/gold/device_sessions_5min_v3"
CHECKPOINT_ROOT = "s3a://lake/checkpoints/partie5"
GOLD_CHECKPOINT_ROOT = f"{CHECKPOINT_ROOT}/gold-v3"
TRIGGER_INTERVAL = "15 seconds"
WATERMARK_DELAY = "10 minutes"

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

MERCHANT_SCHEMA = StructType(
    [
        StructField("merchant_id", StringType(), False),
        StructField("name", StringType(), True),
        StructField("city", StringType(), True),
        StructField("category", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
    ]
)

SILVER_SCHEMA = StructType(
    [field for field in TRANSACTION_SCHEMA.fields if field.name != "city"]
    + [
        StructField("merchant_id", StringType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("merchant_city", StringType(), True),
        StructField("amount_band", StringType(), True),
        StructField("city", StringType(), True),
        StructField("event_date", DateType(), True),
    ]
)


def read_deduplicated_kafka_stream(spark):
    kafka_rows = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )
    parsed = (
        kafka_rows.select(
            F.from_json(
                F.col("value").cast("string"),
                TRANSACTION_SCHEMA,
            ).alias("event")
        )
        .filter(F.col("event").isNotNull())
        .select("event.*")
    )
    return (
        parsed.withWatermark("event_time", WATERMARK_DELAY)
        .dropDuplicates(["tx_id", "status"])
    )


def enrich_transactions(transactions, merchants):
    joined = transactions.alias("tx").join(
        F.broadcast(merchants).alias("m"),
        (F.col("tx.type") == "P2M")
        & (F.col("tx.payee_id") == F.col("m.merchant_id")),
        "left",
    )
    amount = F.col("tx.amount_mad")
    return joined.select(
        F.col("tx.tx_id").alias("tx_id"),
        F.col("tx.type").alias("type"),
        F.col("tx.payer_wallet").alias("payer_wallet"),
        F.col("tx.payee_id").alias("payee_id"),
        F.col("tx.device_id").alias("device_id"),
        F.col("tx.city").alias("city"),
        F.col("tx.channel").alias("channel"),
        F.col("tx.status").alias("status"),
        amount.alias("amount_mad"),
        F.col("tx.event_time").alias("event_time"),
        F.col("m.merchant_id").alias("merchant_id"),
        F.col("m.name").alias("merchant_name"),
        F.when(
            F.col("tx.type") == "P2M",
            F.coalesce(F.col("m.category"), F.lit("unknown")),
        )
        .otherwise(F.lit(None).cast(StringType()))
        .alias("merchant_category"),
        F.col("m.city").alias("merchant_city"),
        F.to_date(F.col("tx.event_time")).alias("event_date"),
        F.when(amount.isNull(), F.lit(None).cast(StringType()))
        .when(amount < 50, F.lit("micro"))
        .when(amount <= 2000, F.lit("standard"))
        .otherwise(F.lit("eleve"))
        .alias("amount_band"),
    )


def read_silver_stream(spark):
    return (
        spark.readStream.schema(SILVER_SCHEMA)
        .option("maxFilesPerTrigger", 200)
        .parquet(SILVER_PATH)
    )


spark = create_spark_session(
    "SahlPay-Partie-5-Production-Pipeline",
    enable_delta=True,
    max_cores=2,
)
spark.conf.set("spark.sql.session.timeZone", "UTC")
ensure_merchants_available(spark)

silver_path = spark._jvm.org.apache.hadoop.fs.Path(SILVER_PATH)
silver_fs = silver_path.getFileSystem(
    spark.sparkContext._jsc.hadoopConfiguration()
)
silver_fs.mkdirs(silver_path)

merchants = spark.read.schema(MERCHANT_SCHEMA).json(MERCHANTS_BRONZE_PATH)
silver_input = read_deduplicated_kafka_stream(spark)
silver_output = enrich_transactions(silver_input, merchants)

queries = []
stopped_by_user = False
try:
    queries.append(
        silver_output.writeStream.format("parquet")
        .outputMode("append")
        .option("path", SILVER_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver")
        .partitionBy("city", "event_date")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    gold_spark = spark.newSession()
    gold_spark.conf.set("spark.sql.shuffle.partitions", "4")
    tumbling_kpis = (
        read_silver_stream(gold_spark)
        .withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(
            F.count("*").alias("transaction_event_count"),
            F.sum("amount_mad").alias("amount_total_mad"),
        )
    )
    queries.append(
        tumbling_kpis.writeStream.format("delta")
        .outputMode("append")
        .option("path", GOLD_KPI_PATH)
        .option(
            "checkpointLocation",
            f"{GOLD_CHECKPOINT_ROOT}/gold-kpi-city-10min",
        )
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    sliding_rejection = (
        read_silver_stream(gold_spark)
        .withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
        .agg(
            F.count("*").alias("total_event_count"),
            F.sum(
                F.when(F.col("status") == "REJECTED", 1).otherwise(0)
            ).alias("rejected_event_count"),
        )
        .withColumn(
            "rejection_rate",
            F.when(
                F.col("total_event_count") > 0,
                F.col("rejected_event_count") / F.col("total_event_count"),
            ),
        )
    )
    queries.append(
        sliding_rejection.writeStream.format("parquet")
        .outputMode("append")
        .option("path", GOLD_REJECTION_PATH)
        .option(
            "checkpointLocation",
            f"{GOLD_CHECKPOINT_ROOT}/gold-rejection-slide5",
        )
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    device_sessions = (
        read_silver_stream(gold_spark)
        .filter(F.col("device_id").isNotNull())
        .withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(
            "device_id",
            F.session_window("event_time", "5 minutes").alias("session"),
        )
        .agg(
            F.count("*").alias("transaction_event_count"),
            F.min("event_time").alias("first_event_time"),
            F.max("event_time").alias("last_event_time"),
        )
        .select(
            "device_id",
            F.col("session.start").alias("session_start"),
            F.col("session.end").alias("session_end"),
            "transaction_event_count",
            "first_event_time",
            "last_event_time",
            (
                F.unix_timestamp("last_event_time")
                - F.unix_timestamp("first_event_time")
            ).alias("duration_seconds"),
        )
    )
    queries.append(
        device_sessions.writeStream.format("parquet")
        .outputMode("append")
        .option("path", GOLD_SESSION_PATH)
        .option(
            "checkpointLocation",
            f"{GOLD_CHECKPOINT_ROOT}/gold-device-sessions",
        )
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print(f"Kafka : {KAFKA_BOOTSTRAP_SERVERS}, topic : {KAFKA_TOPIC}")
    print(f"Silver Parquet : {SILVER_PATH}")
    print(f"Gold Delta KPI : {GOLD_KPI_PATH}")
    print("Pipeline actif. Arrêter avec Ctrl+C pour afficher les KPI et l'historique Delta.")
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    stopped_by_user = True
    print("Arrêt demandé; fermeture des requêtes Structured Streaming.")
finally:
    for query in queries:
        if query.isActive:
            query.stop()
    try:
        if stopped_by_user:
            print("\nDerniers KPI Gold (Delta)")
            spark.read.format("delta").load(GOLD_KPI_PATH).show(100, truncate=False)
            print("\nHistorique de la table Delta")
            spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_KPI_PATH}`").show(
                20,
                truncate=False,
            )
    finally:
        spark.stop()
