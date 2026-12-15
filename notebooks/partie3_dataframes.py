# %% [markdown]
# Partie 3 — Spark SQL, DataFrames, jointure et export Parquet.
# Les schémas sont explicites : aucune inférence de schéma n'est utilisée.

# %%
import os
import time

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from sahlpay_spark import (
    HISTORY_BRONZE_PATH,
    MERCHANTS_BRONZE_PATH,
    SILVER_HISTORY_PATH,
    create_spark_session,
    ensure_history_available,
    ensure_merchants_available,
)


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


def amount_band(amount):
    if amount is None:
        return None
    if amount < 50:
        return "micro"
    if amount <= 2000:
        return "standard"
    return "eleve"


spark = create_spark_session("SahlPay-Partie-3-DataFrames")
ensure_history_available(spark)
ensure_merchants_available(spark)

transactions = (
    spark.read.schema(TRANSACTION_SCHEMA)
    .option("mode", "FAILFAST")
    .json(HISTORY_BRONZE_PATH)
    .cache()
)
print(f"Événements chargés : {transactions.count():,}")

merchants = spark.read.schema(MERCHANT_SCHEMA).json(MERCHANTS_BRONZE_PATH)
transactions.createOrReplaceTempView("transactions")

completed = transactions.filter(F.col("status") == "COMPLETED")

started = time.perf_counter()
city_df = completed.groupBy("city").agg(
    F.sum("amount_mad").alias("total_mad"),
    F.avg("amount_mad").alias("average_mad"),
)
city_df_results = sorted(
    (row.city, round(row.total_mad, 2), round(row.average_mad, 2))
    for row in city_df.collect()
)
dataframe_seconds = time.perf_counter() - started

started = time.perf_counter()
city_sql_results = sorted(
    (row.city, round(row.total_mad, 2), round(row.average_mad, 2))
    for row in spark.sql(
        """
        SELECT city,
               SUM(amount_mad) AS total_mad,
               AVG(amount_mad) AS average_mad
        FROM transactions
        WHERE status = 'COMPLETED'
        GROUP BY city
        """
    ).collect()
)
sql_seconds = time.perf_counter() - started

if city_df_results != city_sql_results:
    raise AssertionError("Les agrégations DataFrame et SQL donnent des résultats différents.")

print("\nMontant encaissé par ville (DataFrame et SQL)")
for city, total, average in city_df_results:
    print(f"{city:12} total={total:,.2f} MAD  moyenne={average:,.2f} MAD")
print(f"Temps DataFrame : {dataframe_seconds:.3f} s")
print(f"Temps SQL       : {sql_seconds:.3f} s")

transactions_alias = transactions.alias("tx")
merchants_alias = F.broadcast(merchants).alias("m")
joined = transactions_alias.join(
    merchants_alias,
    (F.col("tx.type") == "P2M") & (F.col("tx.payee_id") == F.col("m.merchant_id")),
    "left",
)
enriched = (
    joined.select(
        "tx.*",
        F.col("m.merchant_id").alias("merchant_id"),
        F.col("m.name").alias("merchant_name"),
        F.col("m.category").alias("merchant_category"),
        F.col("m.city").alias("merchant_city"),
    )
    .withColumn(
        "merchant_category",
        F.when(
            F.col("type") == "P2M",
            F.coalesce(F.col("merchant_category"), F.lit("unknown")),
        ).otherwise(F.lit(None).cast(StringType())),
    )
    .cache()
)
enriched.count()

print("\nMontant COMPLETED par catégorie et ville")
(
    enriched.filter((F.col("status") == "COMPLETED") & (F.col("type") == "P2M"))
    .groupBy("city", "merchant_category")
    .agg(F.sum("amount_mad").alias("total_mad"))
    .orderBy("city", "merchant_category")
    .show(100, truncate=False)
)

amount_band_udf = F.udf(amount_band, StringType())
band_input = transactions.select("tx_id", "amount_mad").cache()
band_input.count()
udf_bands = band_input.select(
    "tx_id", amount_band_udf("amount_mad").alias("amount_band")
)
native_bands = band_input.select(
    "tx_id",
    F.when(F.col("amount_mad").isNull(), F.lit(None).cast(StringType()))
    .when(F.col("amount_mad") < 50, "micro")
    .when(F.col("amount_mad") <= 2000, "standard")
    .otherwise("eleve")
    .alias("amount_band"),
)

started = time.perf_counter()
udf_band_counts = sorted(
    (row.amount_band, row["count"])
    for row in udf_bands.groupBy("amount_band").count().collect()
)
udf_seconds = time.perf_counter() - started

started = time.perf_counter()
native_band_counts = sorted(
    (row.amount_band, row["count"])
    for row in native_bands.groupBy("amount_band").count().collect()
)
native_seconds = time.perf_counter() - started

differences = udf_bands.exceptAll(native_bands).unionByName(
    native_bands.exceptAll(udf_bands)
).count()
if differences:
    raise AssertionError(f"UDF et expressions natives diffèrent sur {differences} lignes.")

print("\nComparaison amount_band")
print(f"Comptages identiques : {udf_band_counts == native_band_counts}")
print(f"Temps UDF Python     : {udf_seconds:.3f} s")
print(f"Temps when/otherwise : {native_seconds:.3f} s")
print("L'expression native reste dans Catalyst et évite les allers-retours Python/JVM.")

enriched_for_export = enriched.withColumn(
    "amount_band",
    F.when(F.col("amount_mad").isNull(), F.lit(None).cast(StringType()))
    .when(F.col("amount_mad") < 50, "micro")
    .when(F.col("amount_mad") <= 2000, "standard")
    .otherwise("eleve"),
)

print("\nPlan détaillé de la jointure merchants")
enriched_for_export.explain(True)

(
    enriched_for_export.write.mode("overwrite")
    .partitionBy("city")
    .parquet(SILVER_HISTORY_PATH)
)
silver_rows = spark.read.parquet(SILVER_HISTORY_PATH).count()
print(f"\nParquet écrit dans {SILVER_HISTORY_PATH} ({silver_rows:,} lignes)")

band_input.unpersist()
enriched.unpersist()
transactions.unpersist()
if os.getenv("SAHLPAY_KEEP_SPARK_UI") == "1":
    input("Spark UI : http://localhost:4040 — appuie sur Entrée pour terminer.")
spark.stop()
