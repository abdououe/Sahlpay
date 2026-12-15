# %% [markdown]
# Partie 1 — cluster Spark et positionnement
# À lancer depuis le conteneur Jupyter ou avec %run /workspace/partie1_cluster.py.

# %%
import os
import time

from sahlpay_spark import create_spark_session

spark = create_spark_session("SahlPay-Partie-1")
sc = spark.sparkContext

deadline = time.monotonic() + 60
while sc.defaultParallelism < 4 and time.monotonic() < deadline:
    time.sleep(1)

print(f"Version Spark : {spark.version}")
print(f"Master        : {sc.master}")
print(f"Application   : {sc.appName}")
print(f"Cœurs dispo.  : {sc.defaultParallelism}")
print("Interface du Master : http://localhost:8080")
print("Interface MinIO      : http://localhost:9001 (lake)")

if sc.defaultParallelism < 4:
    spark.stop()
    raise RuntimeError("Les deux Workers Spark ne sont pas encore inscrits auprès du Master.")

if os.getenv("SAHLPAY_KEEP_SPARK_UI") == "1":
    input("Spark UI : http://localhost:4040 — appuie sur Entrée pour terminer.")

spark.stop()
