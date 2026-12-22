#!/usr/bin/env python3
"""
Partie 5 : Pipeline de production Spark–Kafka (Bronze → Silver → Gold Delta Lake).

Fonctionnalités :
  1. Nettoyage & dédoublonnage : dropDuplicates(["tx_id", "status"]) + watermark 10 min
  2. Enrichissement stream-static avec merchants.json + amount_band + date
  3. Sink Silver Parquet partitionné par (city, date) dans lake/silver/transactions_clean/
  4. Fenêtrage :
       - Tumbling 10 min par ville (nb tx, montant total) -> Delta Lake Gold
       - Sliding 10 min / 5 min par ville (taux de rejet) -> Parquet Gold
       - Session window (inactivité 5 min) par device_id -> Parquet Gold
  5. Vérification Delta Lake (--verify-gold : lecture batch + DESCRIBE HISTORY)
  6. Vérification reprise après panne (--verify-recovery : comptages & offsets checkpoints)
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    MERCHANT_SCHEMA,
    PATH_CHECKPOINTS,
    PATH_GOLD_KPI_10MIN,
    PATH_GOLD_REJECTION_SLIDING,
    PATH_GOLD_SESSION_DEVICE,
    PATH_MERCHANTS_RAW,
    PATH_SILVER_CLEAN,
    TRANSACTION_SCHEMA,
    build_spark_session,
)


def read_silver_stream(spark, bootstrap_servers: str, topic: str, merchants_path: str, starting_offsets: str):
    raw_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_kafka
        .select(
            F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("data"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ingest_ts"),
        )
        .select("data.*", "kafka_partition", "kafka_offset", "kafka_ingest_ts")
        .withColumn("event_ts", F.to_timestamp("event_time"))
        .filter(F.col("tx_id").isNotNull() & F.col("event_ts").isNotNull())
    )

    # 1. Watermark + dédoublonnage sur (tx_id, status)
    deduped = (
        parsed
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["tx_id", "status"])
    )

    # 2. Jointure stream-static avec le référentiel merchants
    merchants_static = (
        spark.read
        .schema(MERCHANT_SCHEMA)
        .json(merchants_path)
        .select(
            "merchant_id",
            F.col("name").alias("merchant_name"),
            F.col("category").alias("merchant_category"),
        )
    )

    amount_band_expr = (
        F.when(F.col("amount_mad") < 50.0, "micro")
        .when(F.col("amount_mad") <= 2000.0, "standard")
        .otherwise("eleve")
    )

    enriched = (
        deduped
        .join(
            F.broadcast(merchants_static),
            (F.col("type") == "P2M") & (F.col("payee_id") == F.col("merchant_id")),
            "left",
        )
        .drop("merchant_id")
        .withColumn("amount_band", amount_band_expr)
        .withColumn("date", F.to_date("event_ts"))
    )
    return enriched


def verify_gold(spark) -> None:
    print("=" * 70)
    print(f"VÉRIFICATION TABLE DELTA GOLD : {PATH_GOLD_KPI_10MIN}")
    print("=" * 70)
    gold_df = spark.read.format("delta").load(PATH_GOLD_KPI_10MIN)
    print(f"Nombre de lignes Gold : {gold_df.count()}")
    gold_df.orderBy(F.desc("window_start"), "city").show(20, truncate=False)

    print("\n--- DESCRIBE HISTORY (Delta Lake) ---")
    spark.sql(f"DESCRIBE HISTORY delta.`{PATH_GOLD_KPI_10MIN}`").select(
        "version", "timestamp", "operation", "operationMetrics"
    ).show(20, truncate=False)


def verify_recovery(spark) -> None:
    print("=" * 70)
    print("VÉRIFICATION DE REPRISE APRÈS PANNE (COMPTAGES & OFFSETS)")
    print("=" * 70)

    # Comptage Silver + contrôle doublons
    try:
        silver_df = spark.read.parquet(PATH_SILVER_CLEAN)
        total = silver_df.count()
        distinct_keys = silver_df.select("tx_id", "status").distinct().count()
        print(f"Silver ({PATH_SILVER_CLEAN}) :")
        print(f"  - Total lignes            : {total}")
        print(f"  - Clés (tx_id, status)    : {distinct_keys}")
        print(f"  - Doublons résiduels      : {total - distinct_keys}")
    except Exception as exc:
        print(f"Silver indisponible : {exc}")

    # Comptage Gold Delta
    try:
        gold_df = spark.read.format("delta").load(PATH_GOLD_KPI_10MIN)
        sums = gold_df.agg(F.sum("tx_count").alias("sum_tx"), F.round(F.sum("total_amount_mad"), 2).alias("sum_amt")).collect()[0]
        print(f"Gold Delta ({PATH_GOLD_KPI_10MIN}) :")
        print(f"  - Lignes (fenêtres/ville) : {gold_df.count()}")
        print(f"  - Somme tx_count          : {sums['sum_tx']}")
        print(f"  - Somme montant (MAD)     : {sums['sum_amt']}")
    except Exception as exc:
        print(f"Gold Delta indisponible : {exc}")

    # Lecture des derniers offsets checkpointés pour Silver
    offsets_dir = f"{PATH_CHECKPOINTS}/part5_silver_clean/offsets"
    try:
        sc = spark.sparkContext
        hadoop_conf = sc._jsc.hadoopConfiguration()
        uri = sc._jvm.java.net.URI(offsets_dir)
        fs = sc._jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
        p = sc._jvm.org.apache.hadoop.fs.Path(offsets_dir)
        if fs.exists(p):
            statuses = [s for s in fs.listStatus(p) if not s.getPath().getName().startswith(".")]
            statuses.sort(key=lambda s: int(s.getPath().getName()) if s.getPath().getName().isdigit() else -1)
            if statuses:
                latest = statuses[-1].getPath()
                content = spark.read.text(str(latest)).collect()
                print(f"\nDernier fichier d'offset ({latest.getName()}) :")
                for row in content:
                    print(" ", row["value"])
        else:
            print(f"\nRépertoire offsets introuvable : {offsets_dir}")
    except Exception as exc:
        print(f"\nImpossible de lire les offsets : {exc}")
    print("=" * 70)


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 5 : Pipeline production Spark–Kafka")
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--merchants", default=PATH_MERCHANTS_RAW)
    parser.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument("--duration", type=int, default=0, help="Arrêt auto après N s (0 = infini).")
    parser.add_argument("--verify-gold", action="store_true", help="Relit Delta Gold et affiche DESCRIBE HISTORY.")
    parser.add_argument("--verify-recovery", action="store_true", help="Vérifie comptages & offsets checkpoints.")
    args = parser.parse_args()

    spark = build_spark_session("SahlPay-Part5-ProductionPipeline", enable_delta=True)

    if args.verify_gold:
        verify_gold(spark)
        spark.stop()
        return

    if args.verify_recovery:
        verify_recovery(spark)
        spark.stop()
        return

    enriched_df = read_silver_stream(
        spark,
        args.bootstrap_servers,
        args.topic,
        args.merchants,
        args.starting_offsets,
    )

    queries = []

    # 3. Sink Silver Parquet partitionné par city et date
    q_silver = (
        enriched_df
        .drop("event_ts")
        .writeStream
        .queryName("part5_silver_clean")
        .format("parquet")
        .outputMode("append")
        .partitionBy("city", "date")
        .option("path", PATH_SILVER_CLEAN)
        .option("checkpointLocation", f"{PATH_CHECKPOINTS}/part5_silver_clean")
        .trigger(processingTime=args.trigger)
        .start()
    )
    queries.append(q_silver)

    # 4a. Fenêtre tumbling de 10 minutes par ville -> Sink Gold Delta Lake
    tumbling_df = (
        enriched_df
        .groupBy(F.window("event_ts", "10 minutes"), F.col("city"))
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("amount_mad"), 2).alias("total_amount_mad"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "city",
            "tx_count",
            "total_amount_mad",
        )
    )

    q_gold_tumbling = (
        tumbling_df
        .writeStream
        .queryName("part5_gold_tumbling_delta")
        .format("delta")
        .outputMode("append")
        .option("path", PATH_GOLD_KPI_10MIN)
        .option("checkpointLocation", f"{PATH_CHECKPOINTS}/part5_gold_kpi_10min")
        .trigger(processingTime=args.trigger)
        .start()
    )
    queries.append(q_gold_tumbling)

    # 4b. Fenêtre sliding 10 min / 5 min par ville : taux de rejet (REJECTED / total)
    sliding_df = (
        enriched_df
        .groupBy(F.window("event_ts", "10 minutes", "5 minutes"), F.col("city"))
        .agg(
            F.count("*").alias("total_tx"),
            F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("rejected_tx"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "city",
            "total_tx",
            "rejected_tx",
            F.round(F.col("rejected_tx") / F.col("total_tx"), 4).alias("rejection_rate"),
        )
    )

    q_sliding = (
        sliding_df
        .writeStream
        .queryName("part5_gold_sliding_rejection")
        .format("parquet")
        .outputMode("append")
        .option("path", PATH_GOLD_REJECTION_SLIDING)
        .option("checkpointLocation", f"{PATH_CHECKPOINTS}/part5_gold_rejection_sliding")
        .trigger(processingTime=args.trigger)
        .start()
    )
    queries.append(q_sliding)

    # 4c. Fenêtre session (inactivité 5 min) par device_id : durée & nb transactions
    session_df = (
        enriched_df
        .groupBy(F.session_window("event_ts", "5 minutes"), F.col("device_id"))
        .agg(F.count("*").alias("tx_count"))
        .select(
            F.col("session_window.start").alias("session_start"),
            F.col("session_window.end").alias("session_end"),
            "device_id",
            "tx_count",
            (F.unix_timestamp("session_window.end") - F.unix_timestamp("session_window.start")).alias("duration_sec"),
        )
    )

    q_session = (
        session_df
        .writeStream
        .queryName("part5_gold_session_device")
        .format("parquet")
        .outputMode("append")
        .option("path", PATH_GOLD_SESSION_DEVICE)
        .option("checkpointLocation", f"{PATH_CHECKPOINTS}/part5_gold_session_device")
        .trigger(processingTime=args.trigger)
        .start()
    )
    queries.append(q_session)

    print("=" * 70)
    print("PARTIE 5 — PIPELINE DE PRODUCTION ACTIF (4 requêtes streaming)")
    print(f"  Silver Parquet : {PATH_SILVER_CLEAN}")
    print(f"  Gold Delta     : {PATH_GOLD_KPI_10MIN}")
    print(f"  Gold Sliding   : {PATH_GOLD_REJECTION_SLIDING}")
    print(f"  Gold Session   : {PATH_GOLD_SESSION_DEVICE}")
    print(f"  Checkpoints    : {PATH_CHECKPOINTS}/part5_*")
    print("=" * 70)

    try:
        if args.duration > 0:
            spark.streams.awaitAnyTermination(args.duration)
            for q in queries:
                q.stop()
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nArrêt propre des requêtes streaming...")
        for q in queries:
            q.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
