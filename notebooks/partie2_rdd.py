# %% [markdown]
# Partie 2 — traitement batch avec l'API bas niveau RDD.
# Le fichier local est publié dans MinIO avant d'être lu par les workers Spark.

# %%
import json
import os
import time

from sahlpay_spark import HISTORY_BRONZE_PATH, create_spark_session, ensure_history_available


def add_amount_and_count(left, right):
    return left[0] + right[0], left[1] + right[1]


spark = create_spark_session("SahlPay-Partie-2-RDD")
sc = spark.sparkContext
ensure_history_available(spark)

events = sc.textFile(HISTORY_BRONZE_PATH).map(json.loads)
completed = events.filter(lambda event: event["status"] == "COMPLETED")
completed = completed.cache()
completed_count = completed.count()
print(f"Événements COMPLETED mis en cache pour la mesure : {completed_count:,}")

city_metrics = (
    completed.map(
        lambda event: (
            event["city"],
            (float(event["amount_mad"]), 1),
        )
    )
    .reduceByKey(add_amount_and_count)
    .mapValues(lambda value: (value[0], value[0] / value[1]))
)

started = time.perf_counter()
city_results = sorted(city_metrics.collect())
city_seconds = time.perf_counter() - started

merchant_counts = (
    completed.filter(lambda event: event["type"] == "P2M")
    .map(lambda event: (event["payee_id"], 1))
    .reduceByKey(lambda left, right: left + right)
)
started = time.perf_counter()
top_merchants = merchant_counts.takeOrdered(5, key=lambda row: (-row[1], row[0]))
merchant_seconds = time.perf_counter() - started

print("Montant encaissé par ville (MAD) : total, moyenne par paiement")
for city, (total, average) in city_results:
    print(f"{city:12} total={total:,.2f}  moyenne={average:,.2f}")
print(f"Temps agrégation par ville : {city_seconds:.3f} s")

print("\nTop 5 commerçants par paiements COMPLETED")
for merchant_id, count in top_merchants:
    print(f"{merchant_id}: {count}")
print(f"Temps top 5 : {merchant_seconds:.3f} s")

print("\nLineage RDD des transactions validées :")
lineage = completed.toDebugString()
print(lineage.decode("utf-8") if isinstance(lineage, bytes) else lineage)
print(
    "\nTransformations paresseuses : map(json.loads), filter, map, reduceByKey, "
    "mapValues. Actions : collect et takeOrdered. reduceByKey déclenche un shuffle."
)

completed.unpersist()
if os.getenv("SAHLPAY_KEEP_SPARK_UI") == "1":
    input("Spark UI : http://localhost:4040 — appuie sur Entrée pour terminer.")
spark.stop()
