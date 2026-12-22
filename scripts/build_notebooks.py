#!/usr/bin/env python3
"""
Génère les 3 notebooks Jupyter (.ipynb) prêts à ouvrir dans VS Code ou JupyterLab :
  - notebooks/01_batch_parties_1_2_3.ipynb
  - notebooks/02_streaming_parties_4_5.ipynb
  - notebooks/03_graphes_partie_6.ipynb
"""
from __future__ import annotations

import json
from pathlib import Path


def md_cell(text: str) -> dict:
    return {
        "cell_type": "markdown",
        "metadata": {},
        "source": [line + "\n" for line in text.strip("\n").splitlines()],
    }


def code_cell(code: str) -> dict:
    return {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {},
        "outputs": [],
        "source": [line + "\n" for line in code.strip("\n").splitlines()],
    }


def make_notebook(cells: list[dict]) -> dict:
    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {
                "name": "python",
                "version": "3.11",
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def build_nb1() -> dict:
    return make_notebook([
        md_cell("""
# SahlPay.ma — Jalon 1 : Parties 1, 2 et 3 (Batch PySpark)

Ce notebook regroupe tout le **Jalon 1** prêt à exécuter cellule par cellule (ou via **Run All / Tout exécuter** en haut de VS Code ou JupyterLab) :
- **Partie 1** : Connexion au cluster Spark (`spark://spark-master:7077`), diagnostic `SparkSession` & MinIO (`s3a://lake`).
- **Partie 2** : Traitement batch **SparkCore (RDD)** — `filter`, `reduceByKey`, `aggregateByKey`, top 5 commerçants, lineage (`toDebugString`).
- **Partie 3** : **Spark SQL & DataFrames** — schéma explicite `StructType`, jointure `merchants`, UDF vs `when/otherwise`, Parquet partitionné par `city`, `explain(True)`.

> **Mode d'exécution automatique** :
> - Dans **Docker Compose** (recommandé) : se connecte automatiquement au Master `spark://spark-master:7077` et à MinIO `s3a://lake`.
> - En **local** dans VS Code (sans Docker) : utilisez `USE_LOCAL_FALLBACK = True` pour tester sur `local[*]` et `./lake`.
"""),
        code_cell("""
import io
import json
import os
import time
from contextlib import redirect_stdout
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Configuration (auto-détection Docker vs local)
IN_DOCKER = Path("/workspace").exists()
PROJECT_ROOT = Path("/workspace") if IN_DOCKER else Path("..").resolve()
USE_LOCAL_FALLBACK = not IN_DOCKER

SPARK_MASTER_URL = os.getenv(
    "SPARK_MASTER_URL",
    "local[*]" if USE_LOCAL_FALLBACK else "spark://spark-master:7077",
)
LAKE_ROOT = os.getenv(
    "LAKE_ROOT",
    str((PROJECT_ROOT / "lake").as_posix()) if USE_LOCAL_FALLBACK else "s3a://lake",
).rstrip("/")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")

PATH_HISTORY = (
    str((PROJECT_ROOT / "data" / "transactions_history.jsonl").as_posix())
    if USE_LOCAL_FALLBACK
    else f"{LAKE_ROOT}/bronze/history/transactions_history.jsonl"
)
PATH_MERCHANTS = (
    str((PROJECT_ROOT / "data" / "merchants.json").as_posix())
    if USE_LOCAL_FALLBACK
    else f"{LAKE_ROOT}/bronze/history/merchants.json"
)
PATH_SILVER_HISTORY = f"{LAKE_ROOT}/silver/transactions_history"

print(f"PROJECT_ROOT : {PROJECT_ROOT}")
print(f"MASTER       : {SPARK_MASTER_URL}")
print(f"LAKE_ROOT    : {LAKE_ROOT}")
print(f"HISTORY      : {PATH_HISTORY}")
print(f"MERCHANTS    : {PATH_MERCHANTS}")
"""),
        md_cell("""
---
## Partie 1 : Mise en place du cluster et diagnostic `SparkSession`
"""),
        code_cell("""
# S'assurer que le fichier d'historique et merchants.json existent (et sont uploadés sur MinIO en mode Docker)
local_history = PROJECT_ROOT / "data" / "transactions_history.jsonl"
local_merchants = PROJECT_ROOT / "data" / "merchants.json"

if not local_merchants.exists():
    raise FileNotFoundError("data/merchants.json manquant. Exécutez scripts/generate_merchants.py")
if not local_history.exists():
    raise FileNotFoundError("data/transactions_history.jsonl manquant. Exécutez producer.py --mode file --n 50000")

if not USE_LOCAL_FALLBACK and LAKE_ROOT.startswith("s3a://"):
    import boto3
    from botocore.client import Config
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    bucket = LAKE_ROOT.replace("s3a://", "")
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)
    s3.upload_file(str(local_history), bucket, "bronze/history/transactions_history.jsonl")
    s3.upload_file(str(local_merchants), bucket, "bronze/history/merchants.json")
    print(f"Fichiers synchronisés dans s3://{bucket}/bronze/history/")
else:
    print("Mode local : lecture directe depuis ./data/")
"""),
        code_cell("""
builder = (
    SparkSession.builder
    .appName("SahlPay-Notebook-Jalon1")
    .master(SPARK_MASTER_URL)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "6")
)

if LAKE_ROOT.startswith("s3a://"):
    builder = (
        builder
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )

spark = builder.getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("WARN")

print("=" * 60)
print(f"Version Spark       : {spark.version}")
print(f"Master              : {sc.master}")
print(f"App Name            : {sc.appName}")
print(f"Cœurs disponibles   : {sc.defaultParallelism} (sc.defaultParallelism)")
print(f"Spark UI            : {sc.uiWebUrl}")
print("=" * 60)

# Test distribué simple
assert sc.parallelize(range(1, 1001), max(2, sc.defaultParallelism)).sum() == 500500
print("Test parallélisme distribué : OK (sum(1..1000) = 500500)")
"""),
        md_cell("""
---
## Partie 2 : Traitement batch avec SparkCore (API RDD)
"""),
        code_cell("""
def parse_line(line: str):
    line = line.strip()
    if not line:
        return None
    try:
        return json.loads(line)
    except json.JSONDecodeError:
        return None

t_rdd_start = time.perf_counter()

# 1. Chargement et parsing JSON (transformations lazy)
raw_rdd = sc.textFile(PATH_HISTORY)
parsed_rdd = raw_rdd.map(parse_line).filter(lambda x: x is not None)

# 2. Filtrage sur COMPLETED
completed_rdd = parsed_rdd.filter(lambda tx: tx.get("status") == "COMPLETED").cache()
completed_count_rdd = completed_rdd.count()  # ACTION
print(f"Transactions COMPLETED (RDD) : {completed_count_rdd}")

# 3. Montant total par ville (map + reduceByKey)
t_city_rdd_start = time.perf_counter()
total_by_city_rdd = (
    completed_rdd
    .map(lambda tx: (tx["city"], float(tx["amount_mad"])))
    .reduceByKey(lambda a, b: a + b)
)
total_by_city = total_by_city_rdd.collect()  # ACTION
t_city_rdd = time.perf_counter() - t_city_rdd_start

# 4. Montant moyen par ville en UN SEUL PASSAGE (somme, nombre)
stats_reduce_rdd = (
    completed_rdd
    .map(lambda tx: (tx["city"], (float(tx["amount_mad"]), 1)))
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
)
stats_reduce = stats_reduce_rdd.mapValues(lambda s: (s[0], s[1], s[0] / s[1])).collect()

stats_agg_rdd = (
    completed_rdd
    .map(lambda tx: (tx["city"], float(tx["amount_mad"])))
    .aggregateByKey(
        (0.0, 0),
        lambda acc, val: (acc[0] + val, acc[1] + 1),
        lambda a, b: (a[0] + b[0], a[1] + b[1]),
    )
)
stats_agg = stats_agg_rdd.mapValues(lambda s: (s[0], s[1], s[0] / s[1])).collect()

# Vérification cohérence reduceByKey vs aggregateByKey
assert {c: round(v[2], 4) for c, v in stats_reduce} == {c: round(v[2], 4) for c, v in stats_agg}

print("\\n--- Montant total & moyen par ville (reduceByKey en 1 passage) ---")
print(f"{'Ville':<15} {'Nb tx':>8} {'Total (MAD)':>16} {'Moyenne (MAD)':>15}")
print("-" * 58)
for city, (s_amt, cnt, avg_amt) in sorted(stats_reduce, key=lambda x: -x[1][0]):
    print(f"{city:<15} {cnt:>8} {s_amt:>16,.2f} {avg_amt:>15,.2f}")

# 5. Top 5 des commerçants (P2M)
top5_merchants = (
    completed_rdd
    .filter(lambda tx: tx.get("type") == "P2M")
    .map(lambda tx: (tx["payee_id"], 1))
    .reduceByKey(lambda a, b: a + b)
    .takeOrdered(5, key=lambda kv: -kv[1])  # ACTION
)
print("\\n--- Top 5 des commerçants (P2M) ---")
for rank, (mid, cnt) in enumerate(top5_merchants, 1):
    print(f"  {rank}. {mid} : {cnt} paiements COMPLETED")

t_rdd_total = time.perf_counter() - t_rdd_start
print(f"\\nTemps total Partie 2 (RDD) : {t_rdd_total:.3f} s (agrégation ville : {t_city_rdd:.3f} s)")
"""),
        code_cell("""
# 6. Lineage RDD (toDebugString)
print("--- Lineage RDD (total_by_city_rdd) ---")
print(total_by_city_rdd.toDebugString().decode("utf-8"))
print("Transformations (lazy) : textFile, map, filter, reduceByKey, aggregateByKey, mapValues")
print("Actions                : count, collect, takeOrdered")
"""),
        md_cell("""
---
## Partie 3 : Spark SQL et DataFrames
"""),
        code_cell("""
# 1. Schémas explicites (sans inférence automatique)
TRANSACTION_SCHEMA = StructType([
    StructField("tx_id", StringType(), False),
    StructField("type", StringType(), False),
    StructField("payer_wallet", StringType(), False),
    StructField("payee_id", StringType(), False),
    StructField("device_id", StringType(), False),
    StructField("city", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("status", StringType(), False),
    StructField("amount_mad", DoubleType(), False),
    StructField("event_time", StringType(), False),
])

MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("category", StringType(), False),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

tx_df = (
    spark.read.schema(TRANSACTION_SCHEMA).json(PATH_HISTORY)
    .withColumn("event_ts", F.to_timestamp("event_time"))
    .withColumn("date", F.to_date("event_ts"))
)
merchants_df = spark.read.schema(MERCHANT_SCHEMA).json(PATH_MERCHANTS)
completed_df = tx_df.filter(F.col("status") == "COMPLETED").cache()

print(f"Transactions COMPLETED (DataFrame) : {completed_df.count()}")
print(f"Commerçants chargés                : {merchants_df.count()}")
tx_df.printSchema()
"""),
        code_cell("""
# 2. Montant par ville : API DataFrame puis Spark SQL
t_df_start = time.perf_counter()
city_df_res = (
    completed_df.groupBy("city")
    .agg(
        F.count("*").alias("tx_count"),
        F.round(F.sum("amount_mad"), 2).alias("total_amount_mad"),
        F.round(F.avg("amount_mad"), 2).alias("avg_amount_mad"),
    )
    .orderBy(F.desc("total_amount_mad"))
)
city_df_res.show(20, truncate=False)
t_city_df = time.perf_counter() - t_df_start

completed_df.createOrReplaceTempView("transactions_completed")
merchants_df.createOrReplaceTempView("merchants")

t_sql_start = time.perf_counter()
city_sql_res = spark.sql(\"\"\"
    SELECT
        city,
        COUNT(*) AS tx_count,
        ROUND(SUM(amount_mad), 2) AS total_amount_mad,
        ROUND(AVG(amount_mad), 2) AS avg_amount_mad
    FROM transactions_completed
    GROUP BY city
    ORDER BY total_amount_mad DESC
\"\"\")
city_sql_res.show(20, truncate=False)
t_city_sql = time.perf_counter() - t_sql_start

print(f"Temps agrégation ville -> RDD: {t_city_rdd:.3f}s | DataFrame: {t_city_df:.3f}s | SQL: {t_city_sql:.3f}s")
"""),
        code_cell("""
# 3. Jointure paiements P2M <-> référentiel merchants
p2m_joined_df = (
    completed_df.filter(F.col("type") == "P2M")
    .join(
        merchants_df.select(
            "merchant_id",
            F.col("name").alias("merchant_name"),
            F.col("category").alias("merchant_category"),
        ),
        F.col("payee_id") == F.col("merchant_id"),
        "inner",
    )
)

(
    p2m_joined_df
    .groupBy("city", "merchant_category")
    .agg(
        F.count("*").alias("tx_count"),
        F.round(F.sum("amount_mad"), 2).alias("total_amount_mad"),
    )
    .orderBy("city", F.desc("total_amount_mad"))
    .show(15, truncate=False)
)
"""),
        code_cell("""
# 4. Comparaison UDF Python vs expression native Catalyst (when/otherwise)
def classify_amount_band_py(amount):
    if amount is None:
        return "inconnu"
    if amount < 50.0:
        return "micro"
    if amount <= 2000.0:
        return "standard"
    return "eleve"

amount_band_udf = F.udf(classify_amount_band_py, StringType())

t_udf_start = time.perf_counter()
udf_rows = (
    completed_df.withColumn("amount_band", amount_band_udf(F.col("amount_mad")))
    .groupBy("amount_band").count().collect()
)
t_udf = time.perf_counter() - t_udf_start

native_expr = (
    F.when(F.col("amount_mad") < 50.0, "micro")
    .when(F.col("amount_mad") <= 2000.0, "standard")
    .otherwise("eleve")
)
t_nat_start = time.perf_counter()
nat_rows = (
    completed_df.withColumn("amount_band", native_expr)
    .groupBy("amount_band").count().collect()
)
t_nat = time.perf_counter() - t_nat_start

print(f"UDF Python     : {t_udf:.3f} s -> {sorted((r['amount_band'], r['count']) for r in udf_rows)}")
print(f"when/otherwise : {t_nat:.3f} s -> {sorted((r['amount_band'], r['count']) for r in nat_rows)}")
if t_nat > 0:
    print(f"Gain sans UDF  : x{t_udf / t_nat:.2f}")
"""),
        code_cell("""
# 5. Écriture Parquet nettoyé et enrichi, partitionné par city
enriched_df = (
    tx_df.dropDuplicates(["tx_id", "status"])
    .join(
        merchants_df.select(
            "merchant_id",
            F.col("name").alias("merchant_name"),
            F.col("category").alias("merchant_category"),
        ),
        (F.col("type") == "P2M") & (F.col("payee_id") == F.col("merchant_id")),
        "left",
    )
    .drop("merchant_id")
    .withColumn("amount_band", native_expr)
)

enriched_df.write.mode("overwrite").partitionBy("city").parquet(PATH_SILVER_HISTORY)
print(f"Parquet partitionné écrit dans : {PATH_SILVER_HISTORY}")
"""),
        code_cell("""
# 6. explain(True) sur la jointure pour inspecter Catalyst & la stratégie physique
buf = io.StringIO()
with redirect_stdout(buf):
    p2m_joined_df.explain(True)
explain_text = buf.getvalue()
print(explain_text)

strategy = (
    "BroadcastHashJoin" if "BroadcastHashJoin" in explain_text
    else "SortMergeJoin" if "SortMergeJoin" in explain_text
    else "Autre"
)
print(f"=> Stratégie de jointure physique détectée : {strategy}")

# Sauvegarde des métriques pour le rapport
metrics_dir = PROJECT_ROOT / "metrics"
metrics_dir.mkdir(parents=True, exist_ok=True)
(metrics_dir / "part3_explain.txt").write_text(explain_text, encoding="utf-8")
summary = {
    "rdd_city_agg_sec": round(t_city_rdd, 4),
    "df_city_agg_sec": round(t_city_df, 4),
    "sql_city_agg_sec": round(t_city_sql, 4),
    "udf_amount_band_sec": round(t_udf, 4),
    "native_when_otherwise_sec": round(t_nat, 4),
    "join_strategy": strategy,
}
(metrics_dir / "jalon1_notebook_metrics.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
print("\\nRésumé sauvegardé :", summary)
"""),
        code_cell("""
# 7. Graphique comparatif des temps d'exécution (Parties 2 & 3)
try:
    import matplotlib.pyplot as plt
    labels = ["RDD\\nreduceByKey", "DataFrame\\ngroupBy", "Spark SQL\\nGROUP BY", "UDF\\nPython", "Native\\nwhen/otherwise"]
    values = [t_city_rdd, t_city_df, t_city_sql, t_udf, t_nat]
    colors = ["#e74c3c", "#3498db", "#2ecc71", "#f39c12", "#1abc9c"]

    plt.figure(figsize=(9, 4))
    bars = plt.bar(labels, values, color=colors)
    plt.ylabel("Temps (secondes)")
    plt.title("SahlPay.ma — Comparaison RDD vs DataFrame vs SQL vs UDF")
    for b, v in zip(bars, values):
        plt.text(b.get_x() + b.get_width()/2, v, f"{v:.3f}s", ha="center", va="bottom", fontsize=9)
    plt.tight_layout()
    plt.show()
except ImportError:
    print("matplotlib non installé : graphique ignoré.")
"""),
        md_cell("""
### Arrêt propre (optionnel)
Décommentez la cellule ci-dessous quand vous avez fini d'inspecter Spark UI (`http://localhost:4040`).
"""),
        code_cell("""
# spark.stop()
"""),
    ])


def build_nb2() -> dict:
    return make_notebook([
        md_cell("""
# SahlPay.ma — Jalon 2 : Parties 4 et 5 (Structured Streaming Spark–Kafka & Delta Lake)

Ce notebook exécute les **Parties 4 et 5** avec une durée bornée (`STREAM_SECONDS`) pour fonctionner proprement avec le bouton **Run All** de VS Code / JupyterLab.

**Prérequis** :
1. Stack Docker démarrée : `docker compose up -d`
2. Producteur Kafka actif (dans un terminal) :
   ```bash
   docker exec -it sahlpay-jupyter python /workspace/producer.py --mode kafka --rate 20 --bootstrap-servers kafka:9092 --topic transactions
   ```
"""),
        code_cell("""
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
LAKE_ROOT = os.getenv("LAKE_ROOT", "s3a://lake").rstrip("/")

STREAM_SECONDS = 30  # Durée de démonstration par requête (modifiable)

TRANSACTION_SCHEMA = StructType([
    StructField("tx_id", StringType(), False),
    StructField("type", StringType(), False),
    StructField("payer_wallet", StringType(), False),
    StructField("payee_id", StringType(), False),
    StructField("device_id", StringType(), False),
    StructField("city", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("status", StringType(), False),
    StructField("amount_mad", DoubleType(), False),
    StructField("event_time", StringType(), False),
])

MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("category", StringType(), False),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

spark = (
    SparkSession.builder
    .appName("SahlPay-Notebook-Streaming")
    .master(SPARK_MASTER_URL)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "6")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print(f"Spark {spark.version} prêt | Kafka: {KAFKA_BOOTSTRAP_SERVERS} / {KAFKA_TOPIC} | Lake: {LAKE_ROOT}")
"""),
        md_cell("""
---
## Partie 4 : Structured Streaming depuis Kafka (Bronze JSON + watermark 10 min)
"""),
        code_cell("""
raw_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_stream = (
    raw_kafka
    .select(
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_ingest_ts"),
        F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("data"),
    )
    .select("partition", "offset", "kafka_ingest_ts", "data.*")
    .withColumn("event_ts", F.to_timestamp("event_time"))
)

# Sink Bronze JSON
q_bronze = (
    parsed_stream
    .writeStream
    .queryName("nb_part4_bronze_json")
    .format("json")
    .outputMode("append")
    .option("path", f"{LAKE_ROOT}/bronze/transactions_raw")
    .option("checkpointLocation", f"{LAKE_ROOT}/checkpoints/nb_part4_bronze_raw")
    .trigger(processingTime="5 seconds")
    .start()
)

# Sink mémoire pour afficher facilement l'agrégation ville/statut dans le notebook
agg_city_status = (
    parsed_stream
    .withWatermark("event_ts", "10 minutes")
    .groupBy("city", "status")
    .agg(F.count("*").alias("tx_count"))
    .orderBy("city", "status")
)
q_agg = (
    agg_city_status
    .writeStream
    .queryName("nb_part4_agg")
    .format("memory")
    .outputMode("complete")
    .trigger(processingTime="5 seconds")
    .start()
)

# Moniteur d'événements en retard (> 10 min -> écartés par le watermark)
late_monitor = (
    parsed_stream
    .withColumn("delay_min", F.round((F.unix_timestamp("kafka_ingest_ts") - F.unix_timestamp("event_ts")) / 60.0, 2))
    .withColumn(
        "watermark_status",
        F.when(F.col("delay_min") > 10.0, "DROPPED_BY_10MIN_WATERMARK")
        .when(F.col("delay_min") > 1.0, "LATE_ACCEPTED")
        .otherwise("ON_TIME"),
    )
    .filter(F.col("delay_min") > 1.0)
    .select("tx_id", "city", "status", "event_time", "kafka_ingest_ts", "delay_min", "watermark_status")
)
q_late = (
    late_monitor
    .writeStream
    .queryName("nb_part4_late")
    .format("memory")
    .outputMode("append")
    .trigger(processingTime="5 seconds")
    .start()
)

print(f"Exécution Partie 4 pendant {STREAM_SECONDS}s...")
spark.streams.awaitAnyTermination(STREAM_SECONDS)
for q in (q_bronze, q_agg, q_late):
    q.stop()

print("\\n--- Agrégation ville x statut (mode complete) ---")
spark.sql("SELECT * FROM nb_part4_agg ORDER BY city, status").show(30, truncate=False)

print("--- Événements tardifs observés (watermark 10 min) ---")
spark.sql("SELECT * FROM nb_part4_late ORDER BY delay_min DESC").show(15, truncate=False)
"""),
        md_cell("""
---
## Partie 5 : Pipeline de production (dédoublonnage, Silver Parquet, fenêtrage, Gold Delta Lake)
"""),
        code_cell("""
merchants_static = (
    spark.read.schema(MERCHANT_SCHEMA).json(f"{LAKE_ROOT}/bronze/history/merchants.json")
    .select("merchant_id", F.col("name").alias("merchant_name"), F.col("category").alias("merchant_category"))
)

deduped = (
    parsed_stream
    .filter(F.col("tx_id").isNotNull() & F.col("event_ts").isNotNull())
    .withWatermark("event_ts", "10 minutes")
    .dropDuplicates(["tx_id", "status"])
)

amount_band_expr = (
    F.when(F.col("amount_mad") < 50.0, "micro")
    .when(F.col("amount_mad") <= 2000.0, "standard")
    .otherwise("eleve")
)

enriched = (
    deduped
    .join(F.broadcast(merchants_static), (F.col("type") == "P2M") & (F.col("payee_id") == F.col("merchant_id")), "left")
    .drop("merchant_id")
    .withColumn("amount_band", amount_band_expr)
    .withColumn("date", F.to_date("event_ts"))
)

# Sink Silver Parquet (city, date)
q_silver = (
    enriched.drop("event_ts")
    .writeStream
    .queryName("nb_part5_silver")
    .format("parquet")
    .outputMode("append")
    .partitionBy("city", "date")
    .option("path", f"{LAKE_ROOT}/silver/transactions_clean")
    .option("checkpointLocation", f"{LAKE_ROOT}/checkpoints/part5_silver_clean")
    .trigger(processingTime="10 seconds")
    .start()
)

# Fenêtre tumbling 10 min -> Gold Delta Lake
tumbling_df = (
    enriched
    .groupBy(F.window("event_ts", "10 minutes"), F.col("city"))
    .agg(F.count("*").alias("tx_count"), F.round(F.sum("amount_mad"), 2).alias("total_amount_mad"))
    .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "city", "tx_count", "total_amount_mad")
)
q_gold = (
    tumbling_df
    .writeStream
    .queryName("nb_part5_gold_delta")
    .format("delta")
    .outputMode("append")
    .option("path", f"{LAKE_ROOT}/gold/kpi_city_10min")
    .option("checkpointLocation", f"{LAKE_ROOT}/checkpoints/part5_gold_kpi_10min")
    .trigger(processingTime="10 seconds")
    .start()
)

# Fenêtre sliding 10 min / 5 min (taux de rejet)
sliding_df = (
    enriched
    .groupBy(F.window("event_ts", "10 minutes", "5 minutes"), F.col("city"))
    .agg(
        F.count("*").alias("total_tx"),
        F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("rejected_tx"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "city", "total_tx", "rejected_tx",
        F.round(F.col("rejected_tx") / F.col("total_tx"), 4).alias("rejection_rate"),
    )
)
q_sliding = (
    sliding_df.writeStream.queryName("nb_part5_sliding").format("parquet").outputMode("append")
    .option("path", f"{LAKE_ROOT}/gold/kpi_rejection_sliding")
    .option("checkpointLocation", f"{LAKE_ROOT}/checkpoints/part5_gold_rejection_sliding")
    .trigger(processingTime="10 seconds").start()
)

# Fenêtre session (inactivité 5 min) par device_id
session_df = (
    enriched
    .groupBy(F.session_window("event_ts", "5 minutes"), F.col("device_id"))
    .agg(F.count("*").alias("tx_count"))
    .select(
        F.col("session_window.start").alias("session_start"),
        F.col("session_window.end").alias("session_end"),
        "device_id", "tx_count",
        (F.unix_timestamp("session_window.end") - F.unix_timestamp("session_window.start")).alias("duration_sec"),
    )
)
q_session = (
    session_df.writeStream.queryName("nb_part5_session").format("parquet").outputMode("append")
    .option("path", f"{LAKE_ROOT}/gold/kpi_session_device")
    .option("checkpointLocation", f"{LAKE_ROOT}/checkpoints/part5_gold_session_device")
    .trigger(processingTime="10 seconds").start()
)

print(f"Pipeline Partie 5 actif pendant {STREAM_SECONDS}s...")
spark.streams.awaitAnyTermination(STREAM_SECONDS)
for q in (q_silver, q_gold, q_sliding, q_session):
    q.stop()
print("Requêtes arrêtées proprement.")
"""),
        code_cell("""
# Relecture de la table Delta Gold et DESCRIBE HISTORY
gold_path = f"{LAKE_ROOT}/gold/kpi_city_10min"
try:
    gold_df = spark.read.format("delta").load(gold_path)
    print(f"Lignes Delta Gold : {gold_df.count()}")
    gold_df.orderBy(F.desc("window_start"), "city").show(20, truncate=False)
    print("--- DESCRIBE HISTORY ---")
    spark.sql(f"DESCRIBE HISTORY delta.`{gold_path}`").select("version", "timestamp", "operation", "operationMetrics").show(20, truncate=False)
except Exception as exc:
    print(f"Table Gold pas encore alimentée (attendez la fermeture d'une fenêtre de 10 min) : {exc}")

# Vérification doublons Silver
try:
    silver_df = spark.read.parquet(f"{LAKE_ROOT}/silver/transactions_clean")
    total = silver_df.count()
    distinct_keys = silver_df.select("tx_id", "status").distinct().count()
    print(f"Silver : total={total} | clés distinctes={distinct_keys} | doublons={total - distinct_keys}")
except Exception as exc:
    print(f"Silver indisponible : {exc}")
"""),
        code_cell("""
# spark.stop()
"""),
    ])


def build_nb3() -> dict:
    return make_notebook([
        md_cell("""
# SahlPay.ma — Jalon 2 : Partie 6 (Analyse de graphes avec GraphFrames & GraphX)

Ce notebook exécute toute la **Partie 6** :
1. Préparation des sommets (`wallets`, `devices`, `merchants`), des arêtes (`USES_DEVICE`, `PAYS`, `TRANSFERS_TO`), suppression des orphelines et mapping `Long` unique.
2. Analyse **GraphFrames** (`find()` pour appareils partagés, cycles `A→B→C→A`, chaînes `wallet→wallet→merchant`, degrés, comptes collecteurs).
3. Évaluation face à la vérité terrain `data/fraud_ground_truth.json` (TP / FP / FN / Rappel / Précision).
4. Export Parquet partitionné par `anomaly_type` + **visualisation interactive du sous-graphe suspect**.
5. Exécution **GraphX (Scala)** et rapprochement des degrés GraphFrames vs GraphX.
"""),
        code_cell("""
import json
import os
import subprocess
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

IN_DOCKER = Path("/workspace").exists()
PROJECT_ROOT = Path("/workspace") if IN_DOCKER else Path("..").resolve()
SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077" if IN_DOCKER else "local[*]")
LAKE_ROOT = os.getenv("LAKE_ROOT", "s3a://lake" if IN_DOCKER else str((PROJECT_ROOT / "lake").as_posix())).rstrip("/")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")

builder = (
    SparkSession.builder
    .appName("SahlPay-Notebook-Part6-Graph")
    .master(SPARK_MASTER_URL)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "6")
)
if LAKE_ROOT.startswith("s3a://"):
    builder = (
        builder
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    )

spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print(f"Spark {spark.version} prêt | LAKE_ROOT={LAKE_ROOT}")
"""),
        md_cell("## 6.1 Préparation des sommets, arêtes et mapping numérique `Long`"),
        code_cell("""
MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("category", StringType(), False),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

silver_clean = f"{LAKE_ROOT}/silver/transactions_clean"
silver_hist = f"{LAKE_ROOT}/silver/transactions_history"
merchants_path = f"{LAKE_ROOT}/bronze/history/merchants.json" if LAKE_ROOT.startswith("s3a://") else str((PROJECT_ROOT / "data" / "merchants.json").as_posix())

try:
    tx_df = spark.read.parquet(silver_clean)
    _ = tx_df.take(1)
    source_used = silver_clean
except Exception:
    tx_df = spark.read.parquet(silver_hist)
    source_used = silver_hist

valid_tx = tx_df.dropDuplicates(["tx_id", "status"]).filter(F.col("status").isin("COMPLETED", "AUTHORIZED")).cache()
print(f"Source : {source_used} ({valid_tx.count()} tx)")

merchants_ref = spark.read.schema(MERCHANT_SCHEMA).json(merchants_path).select(
    F.col("merchant_id").alias("id"), F.lit("merchant").alias("type"), F.col("name").alias("label"), "city"
)
wallets_v = (
    valid_tx.select(F.col("payer_wallet").alias("id"), "city")
    .unionByName(valid_tx.filter(F.col("type") == "P2P").select(F.col("payee_id").alias("id"), "city"))
    .groupBy("id").agg(F.first("city", ignorenulls=True).alias("city"))
    .withColumn("type", F.lit("wallet")).withColumn("label", F.col("id"))
    .select("id", "type", "label", "city")
)
devices_v = (
    valid_tx.groupBy(F.col("device_id").alias("id")).agg(F.first("city", ignorenulls=True).alias("city"))
    .withColumn("type", F.lit("device")).withColumn("label", F.col("id"))
    .select("id", "type", "label", "city")
)
merchants_v = merchants_ref.join(valid_tx.filter(F.col("type") == "P2M").select(F.col("payee_id").alias("id")).distinct(), "id", "inner")

vertices_df = wallets_v.unionByName(devices_v).unionByName(merchants_v).dropDuplicates(["id"]).cache()

uses_dev = valid_tx.groupBy(F.col("payer_wallet").alias("src"), F.col("device_id").alias("dst")).agg(
    F.count("*").alias("tx_count"), F.round(F.sum("amount_mad"), 2).alias("total_amount"), F.round(F.avg("amount_mad"), 2).alias("avg_amount")
).withColumn("rel", F.lit("USES_DEVICE"))
pays = valid_tx.filter(F.col("type") == "P2M").groupBy(F.col("payer_wallet").alias("src"), F.col("payee_id").alias("dst")).agg(
    F.count("*").alias("tx_count"), F.round(F.sum("amount_mad"), 2).alias("total_amount"), F.round(F.avg("amount_mad"), 2).alias("avg_amount")
).withColumn("rel", F.lit("PAYS"))
transfers = valid_tx.filter(F.col("type") == "P2P").groupBy(F.col("payer_wallet").alias("src"), F.col("payee_id").alias("dst")).agg(
    F.count("*").alias("tx_count"), F.round(F.sum("amount_mad"), 2).alias("total_amount"), F.round(F.avg("amount_mad"), 2).alias("avg_amount")
).withColumn("rel", F.lit("TRANSFERS_TO"))

raw_edges = uses_dev.unionByName(pays).unionByName(transfers)
v_ids = vertices_df.select("id")
edges_df = raw_edges.join(v_ids.withColumnRenamed("id", "src"), "src", "left_semi").join(v_ids.withColumnRenamed("id", "dst"), "dst", "left_semi").cache()

id_map = vertices_df.select("id", "type").withColumn("vertex_id_long", F.row_number().over(Window.orderBy("type", "id")).cast("long"))

graph_in = f"{LAKE_ROOT}/gold/graph_input"
vertices_df.write.mode("overwrite").parquet(f"{graph_in}/vertices")
edges_df.write.mode("overwrite").parquet(f"{graph_in}/edges")
id_map.write.mode("overwrite").parquet(f"{graph_in}/vertex_id_map")

print(f"Arêtes orphelines exclues : {raw_edges.count() - edges_df.count()}")
vertices_df.groupBy("type").count().show()
edges_df.groupBy("rel").count().show()
"""),
        md_cell("## 6.2 & 6.3 Analyse GraphFrames : motifs, degrés & anomalies"),
        code_cell("""
from graphframes import GraphFrame

THRESHOLD_SHARED_DEVICE_ACCOUNTS = 4
THRESHOLD_COLLECTOR_IN_DEGREE = 15
THRESHOLD_COLLECTOR_MAX_AVG_AMOUNT = 60.0

g = GraphFrame(vertices_df, edges_df)

# Appareils partagés
shared_devices_df = (
    edges_df.filter(F.col("rel") == "USES_DEVICE")
    .groupBy(F.col("dst").alias("device_id"))
    .agg(
        F.countDistinct("src").alias("account_count"),
        F.collect_set("src").alias("wallets"),
        F.sum("tx_count").alias("total_tx"),
        F.round(F.sum("total_amount"), 2).alias("total_amount"),
    )
    .filter(F.col("account_count") >= THRESHOLD_SHARED_DEVICE_ACCOUNTS)
    .orderBy(F.desc("account_count"))
)
print(f"Appareils partagés (>= {THRESHOLD_SHARED_DEVICE_ACCOUNTS} comptes) :")
shared_devices_df.select("device_id", "account_count", "total_tx", "total_amount").show(15, truncate=False)

# Transferts circulaires A -> B -> C -> A
cycles_raw = (
    g.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
    .filter(
        (F.col("e1.rel") == "TRANSFERS_TO")
        & (F.col("e2.rel") == "TRANSFERS_TO")
        & (F.col("e3.rel") == "TRANSFERS_TO")
        & (F.col("a.id") != F.col("b.id"))
        & (F.col("b.id") != F.col("c.id"))
        & (F.col("a.id") != F.col("c.id"))
    )
    .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"),
            (F.col("e1.total_amount") + F.col("e2.total_amount") + F.col("e3.total_amount")).alias("cycle_amount"))
    .collect()
)

def canon_cycle(a, b, c):
    best = min((a, b, c), (b, c, a), (c, a, b))
    return "->".join(best) + f"->{best[0]}"

seen_cycles = {}
for r in cycles_raw:
    seen_cycles[canon_cycle(r["a"], r["b"], r["c"])] = (frozenset([r["a"], r["b"], r["c"]]), float(r["cycle_amount"]))

print(f"Transferts circulaires uniques : {len(seen_cycles)}")
for k, (_, amt) in sorted(seen_cycles.items()):
    print(f"  - {k} ({amt:,.2f} MAD)")

# Chaînes compte -> compte -> commerçant
chain_count = g.find("(a)-[e1]->(b); (b)-[e2]->(m)").filter(
    (F.col("e1.rel") == "TRANSFERS_TO") & (F.col("e2.rel") == "PAYS") & (F.col("m.type") == "merchant")
).count()
print(f"Chaînes wallet -> wallet -> merchant : {chain_count}")

# Degrés & comptes collecteurs sur le sous-graphe des transferts
g_transfers = GraphFrame(vertices_df.filter(F.col("type") == "wallet"), edges_df.filter(F.col("rel") == "TRANSFERS_TO"))
deg_df = (
    g_transfers.degrees.withColumnRenamed("degree", "total_degree")
    .join(g_transfers.inDegrees.withColumnRenamed("inDegree", "in_degree"), "id", "left")
    .join(g_transfers.outDegrees.withColumnRenamed("outDegree", "out_degree"), "id", "left")
    .fillna(0)
)
deg_df.write.mode("overwrite").parquet(f"{LAKE_ROOT}/gold/graph_analysis_degrees_transfers")

collectors_df = (
    edges_df.filter(F.col("rel") == "TRANSFERS_TO")
    .groupBy(F.col("dst").alias("wallet_id"))
    .agg(
        F.countDistinct("src").alias("sender_count"),
        F.sum("tx_count").alias("total_tx"),
        F.round(F.sum("total_amount"), 2).alias("total_amount"),
        F.round(F.sum("total_amount") / F.sum("tx_count"), 2).alias("avg_tx_amount"),
        F.collect_set("src").alias("senders"),
    )
    .filter((F.col("sender_count") >= THRESHOLD_COLLECTOR_IN_DEGREE) & (F.col("avg_tx_amount") <= THRESHOLD_COLLECTOR_MAX_AVG_AMOUNT))
    .orderBy(F.desc("sender_count"))
)
print("Comptes collecteurs détectés :")
collectors_df.select("wallet_id", "sender_count", "total_tx", "total_amount", "avg_tx_amount").show(15, truncate=False)
"""),
        md_cell("## 6.6 & 6.7 Évaluation vérité terrain, export Parquet & visualisation"),
        code_cell("""
import matplotlib.pyplot as plt
import networkx as nx
from matplotlib.patches import Patch

# Assemblage anomalies
sd_rows = shared_devices_df.collect()
col_rows = collectors_df.collect()

anomaly_rows = []
for r in sd_rows:
    anomaly_rows.append(("shared_device", r["device_id"], float(r["account_count"]), float(r["total_amount"]), int(r["total_tx"]),
                         f"Appareil utilisé par {r['account_count']} comptes", ",".join(sorted(r["wallets"]))))
for k, (_, amt) in sorted(seen_cycles.items()):
    anomaly_rows.append(("circular_transfer", k, 3.0, round(amt, 2), 3, "Cycle A->B->C->A", k))
for r in col_rows:
    anomaly_rows.append(("collector_account", r["wallet_id"], float(r["sender_count"]), float(r["total_amount"]), int(r["total_tx"]),
                         f"Reçoit de {r['sender_count']} comptes (moy. {r['avg_tx_amount']} MAD)", ",".join(sorted(r["senders"]))))

schema = StructType([
    StructField("anomaly_type", StringType(), False),
    StructField("entity_id", StringType(), False),
    StructField("metric_value", DoubleType(), False),
    StructField("total_amount", DoubleType(), False),
    StructField("tx_count", LongType(), False),
    StructField("reason", StringType(), False),
    StructField("details", StringType(), False),
])
out_path = f"{LAKE_ROOT}/gold/graph_analysis"
spark.createDataFrame(anomaly_rows, schema=schema).write.mode("overwrite").partitionBy("anomaly_type").parquet(out_path)
print(f"{len(anomaly_rows)} anomalies exportées dans {out_path}")

# Évaluation face à fraud_ground_truth.json
gt_path = PROJECT_ROOT / "data" / "fraud_ground_truth.json"
if gt_path.exists():
    gt = json.loads(gt_path.read_text(encoding="utf-8"))
    for name, det, truth in [
        ("shared_device", {r["device_id"] for r in sd_rows}, {d["device_id"] for d in gt["shared_devices"]}),
        ("circular_ring", {v[0] for v in seen_cycles.values()}, {frozenset(r["wallets"]) for r in gt["circular_rings"]}),
        ("collector", {r["wallet_id"] for r in col_rows}, {c["wallet_id"] for c in gt["collectors"]}),
    ]:
        tp, fp, fn = len(det & truth), len(det - truth), len(truth - det)
        print(f"  {name:<15} | TP={tp}/{len(truth)} | FP={fp} | FN={fn}")

# Visualisation inline du sous-graphe suspect
nx_g = nx.DiGraph()
colors_map = {}
if sd_rows:
    dev = sd_rows[0]["device_id"]
    colors_map[dev] = "#e74c3c"
    for w in sd_rows[0]["wallets"][:10]:
        nx_g.add_edge(w, dev)
        colors_map[w] = "#3498db"
if seen_cycles:
    nodes = next(iter(seen_cycles.keys())).split("->")
    for i in range(len(nodes) - 1):
        nx_g.add_edge(nodes[i], nodes[i + 1])
        colors_map[nodes[i]] = "#f39c12"
        colors_map[nodes[i + 1]] = "#f39c12"
if col_rows:
    tgt = col_rows[0]["wallet_id"]
    colors_map[tgt] = "#9b59b6"
    for s in col_rows[0]["senders"][:8]:
        nx_g.add_edge(s, tgt)
        colors_map.setdefault(s, "#1abc9c")

plt.figure(figsize=(11, 7))
pos = nx.spring_layout(nx_g, k=0.8, seed=42)
nx.draw(nx_g, pos, with_labels=True, node_color=[colors_map.get(n, "#95a5a6") for n in nx_g.nodes()],
        node_size=650, font_size=7.5, font_weight="bold", arrows=True, edge_color="#555555")
plt.legend(handles=[
    Patch(facecolor="#e74c3c", label="Appareil partagé"),
    Patch(facecolor="#f39c12", label="Cycle A→B→C→A"),
    Patch(facecolor="#9b59b6", label="Compte collecteur"),
    Patch(facecolor="#3498db", label="Wallet (appareil)"),
    Patch(facecolor="#1abc9c", label="Wallet (expéditeur)"),
], loc="upper left")
plt.title("SahlPay.ma — Sous-graphe des structures inhabituelles détectées")
plot_file = PROJECT_ROOT / "outputs" / "suspect_subgraph.png"
plot_file.parent.mkdir(parents=True, exist_ok=True)
plt.savefig(plot_file, dpi=150, bbox_inches="tight")
plt.show()
"""),
        md_cell("## 6.4 & 6.5 Exécution GraphX (Scala) & comparaison des degrés"),
        code_cell("""
# Lancement GraphX en Scala via spark-shell (ou sbt JAR s'il existe)
script = PROJECT_ROOT / "graphx-scala" / "run_graphx.sh"
if IN_DOCKER and script.exists():
    res = subprocess.run(["bash", str(script)], check=True, text=True)
    gx = spark.read.parquet(f"{LAKE_ROOT}/gold/graph_analysis_graphx")
    gf = spark.read.parquet(f"{LAKE_ROOT}/gold/graph_analysis_degrees_transfers")
    cmp_df = (
        gf.select("id", F.col("total_degree").cast("int").alias("gf_deg"), F.col("in_degree").cast("int").alias("gf_in"))
        .join(gx.select("id", F.col("total_degree").cast("int").alias("gx_deg"), F.col("in_degree").cast("int").alias("gx_in"), "component_id", F.round("pagerank", 5).alias("pagerank")), "id", "full_outer")
        .fillna(0, subset=["gf_deg", "gf_in", "gx_deg", "gx_in"])
    )
    mismatches = cmp_df.filter((F.col("gf_deg") != F.col("gx_deg")) | (F.col("gf_in") != F.col("gx_in"))).count()
    print(f"Divergences de degrés GraphFrames vs GraphX : {mismatches} (attendu : 0)")
    cmp_df.orderBy(F.desc("gf_in"), F.desc("pagerank")).show(10, truncate=False)
else:
    print("Exécutez cette cellule dans le conteneur JupyterLab (Docker) pour lancer GraphX en Scala.")
"""),
        code_cell("""
# spark.stop()
"""),
    ])


def main() -> None:
    out_dir = Path("notebooks")
    out_dir.mkdir(parents=True, exist_ok=True)
    mapping = {
        "01_batch_parties_1_2_3.ipynb": build_nb1(),
        "02_streaming_parties_4_5.ipynb": build_nb2(),
        "03_graphes_partie_6.ipynb": build_nb3(),
    }
    for name, nb in mapping.items():
        path = out_dir / name
        path.write_text(json.dumps(nb, indent=2, ensure_ascii=False), encoding="utf-8")
        # Validation JSON
        parsed = json.loads(path.read_text(encoding="utf-8"))
        print(f"OK : {path} ({len(parsed['cells'])} cellules)")


if __name__ == "__main__":
    main()
