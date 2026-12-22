"""
Configuration et schémas partagés pour la plateforme Big Data SahlPay.ma.
"""
from __future__ import annotations

import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Paramètres d'environnement (avec valeurs par défaut pour Docker Compose)
# ---------------------------------------------------------------------------
SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "lake")

# Racine du Data Lake : s3a://lake par défaut, ou chemin local via LAKE_ROOT
LAKE_ROOT = os.getenv("LAKE_ROOT", f"s3a://{LAKE_BUCKET}").rstrip("/")

# Chemins des couches Bronze / Silver / Gold / Checkpoints
PATH_HISTORY_RAW = f"{LAKE_ROOT}/bronze/history/transactions_history.jsonl"
PATH_MERCHANTS_RAW = f"{LAKE_ROOT}/bronze/history/merchants.json"
PATH_BRONZE_STREAM = f"{LAKE_ROOT}/bronze/transactions_raw"
PATH_SILVER_HISTORY = f"{LAKE_ROOT}/silver/transactions_history"
PATH_SILVER_CLEAN = f"{LAKE_ROOT}/silver/transactions_clean"
PATH_GOLD_KPI_10MIN = f"{LAKE_ROOT}/gold/kpi_city_10min"
PATH_GOLD_REJECTION_SLIDING = f"{LAKE_ROOT}/gold/kpi_rejection_sliding"
PATH_GOLD_SESSION_DEVICE = f"{LAKE_ROOT}/gold/kpi_session_device"
PATH_GRAPH_INPUT = f"{LAKE_ROOT}/gold/graph_input"
PATH_GRAPH_ANALYSIS = f"{LAKE_ROOT}/gold/graph_analysis"
PATH_GRAPH_ANALYSIS_GRAPHX = f"{LAKE_ROOT}/gold/graph_analysis_graphx"
PATH_CHECKPOINTS = f"{LAKE_ROOT}/checkpoints"

# ---------------------------------------------------------------------------
# Schémas explicites (aucune inférence automatique)
# ---------------------------------------------------------------------------
TRANSACTION_SCHEMA = StructType([
    StructField("tx_id", StringType(), False),
    StructField("type", StringType(), False),          # P2M ou P2P
    StructField("payer_wallet", StringType(), False),
    StructField("payee_id", StringType(), False),      # M-xxx ou W-xxxxx
    StructField("device_id", StringType(), False),
    StructField("city", StringType(), False),
    StructField("channel", StringType(), False),       # APP, QR ou USSD
    StructField("status", StringType(), False),        # INITIATED, AUTHORIZED, COMPLETED, REJECTED, REVERSED
    StructField("amount_mad", DoubleType(), False),
    StructField("event_time", StringType(), False),    # ISO-8601 UTC
])

MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("category", StringType(), False),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])


def build_spark_session(
    app_name: str,
    master: str | None = None,
    enable_delta: bool = False,
) -> SparkSession:
    """
    Crée une SparkSession connectée au cluster Standalone (par défaut)
    et configurée pour MinIO (S3A) et optionnellement Delta Lake.
    """
    target_master = master or SPARK_MASTER_URL
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(target_master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "6"))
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

    if enable_delta:
        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
