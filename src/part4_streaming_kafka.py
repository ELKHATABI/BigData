#!/usr/bin/env python3
"""
Partie 4 : Structured Streaming depuis Apache Kafka.

Prérequis :
  - Topic Kafka 'transactions' actif (3 partitions)
  - Lancer : python producer.py --mode kafka --rate 20

Modes disponibles (--mode) :
  - console-raw    : affiche le flux brut typé en console (outputMode("append"))
  - bronze-raw     : écrit le flux brut JSON dans lake/bronze/transactions_raw/
  - agg-city-status: compte les transactions par ville et statut (complete)
  - late-monitor   : affiche les événements en retard > 10 min (preuve watermark)
  - all            : lance en parallèle console-raw, bronze-raw et agg-city-status
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    PATH_BRONZE_STREAM,
    PATH_CHECKPOINTS,
    TRANSACTION_SCHEMA,
    build_spark_session,
)


def read_kafka_parsed(spark, bootstrap_servers: str, topic: str, starting_offsets: str = "latest"):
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
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_ingest_ts"),
            F.col("value").cast("string").alias("raw_json"),
            F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("data"),
        )
        .select(
            "topic",
            "partition",
            "offset",
            "kafka_ingest_ts",
            "raw_json",
            "data.*",
        )
        .withColumn("event_ts", F.to_timestamp("event_time"))
    )
    return parsed


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 4 : Structured Streaming Kafka")
    parser.add_argument(
        "--mode",
        choices=["console-raw", "bronze-raw", "agg-city-status", "late-monitor", "all"],
        default="all",
    )
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--starting-offsets", default="latest", choices=["earliest", "latest"])
    parser.add_argument("--trigger", default="5 seconds", help="Intervalle micro-batch.")
    parser.add_argument("--watermark", default="10 minutes", help="Seuil de watermark sur event_time.")
    parser.add_argument("--duration", type=int, default=0, help="Arrêt auto après N secondes (0 = infini).")
    args = parser.parse_args()

    spark = build_spark_session(f"SahlPay-Part4-Streaming-{args.mode}")
    parsed_df = read_kafka_parsed(spark, args.bootstrap_servers, args.topic, args.starting_offsets)

    queries = []

    # 1. Sink console brut (outputMode="append")
    if args.mode in ("console-raw", "all"):
        q_console = (
            parsed_df
            .select("tx_id", "type", "payer_wallet", "payee_id", "city", "channel", "status", "amount_mad", "event_time")
            .writeStream
            .queryName("part4_console_raw")
            .format("console")
            .outputMode("append")
            .option("truncate", "false")
            .option("numRows", 10)
            .trigger(processingTime=args.trigger)
            .start()
        )
        queries.append(q_console)

    # 2. Sink JSON brut dans lake/bronze/transactions_raw/ avec checkpoint dédié
    if args.mode in ("bronze-raw", "all"):
        q_bronze = (
            parsed_df
            .select(
                "tx_id", "type", "payer_wallet", "payee_id", "device_id",
                "city", "channel", "status", "amount_mad", "event_time",
                "kafka_ingest_ts", "partition", "offset",
            )
            .writeStream
            .queryName("part4_bronze_json")
            .format("json")
            .outputMode("append")
            .option("path", PATH_BRONZE_STREAM)
            .option("checkpointLocation", f"{PATH_CHECKPOINTS}/part4_bronze_raw")
            .trigger(processingTime=args.trigger)
            .start()
        )
        queries.append(q_bronze)

    # 3. Nombre de transactions par ville et statut (complete) avec watermark 10 min
    #    Note : en mode "complete" + watermark, Spark conserve l'état agrégé complet
    #    mais les événements arrivant au-delà du watermark sur une fenêtre fermée
    #    (voir late-monitor et Partie 5 avec fenêtres temporelles) sont ignorés.
    if args.mode in ("agg-city-status", "all"):
        agg_df = (
            parsed_df
            .withWatermark("event_ts", args.watermark)
            .groupBy("city", "status")
            .agg(F.count("*").alias("tx_count"))
            .orderBy("city", "status")
        )
        q_agg = (
            agg_df
            .writeStream
            .queryName("part4_agg_city_status")
            .format("console")
            .outputMode("complete")
            .option("truncate", "false")
            .option("numRows", 50)
            .trigger(processingTime=args.trigger)
            .start()
        )
        queries.append(q_agg)

    # 4. Moniteur d'événements tardifs (pour documenter un retard > 10 min dans le rapport)
    if args.mode == "late-monitor":
        late_df = (
            parsed_df
            .withColumn(
                "delay_minutes",
                F.round((F.unix_timestamp("kafka_ingest_ts") - F.unix_timestamp("event_ts")) / 60.0, 2),
            )
            .withColumn(
                "watermark_status",
                F.when(F.col("delay_minutes") > 10.0, "DROPPED_BY_10MIN_WATERMARK")
                .when(F.col("delay_minutes") > 1.0, "LATE_ACCEPTED")
                .otherwise("ON_TIME"),
            )
            .filter(F.col("delay_minutes") > 1.0)
            .select("tx_id", "city", "status", "event_time", "kafka_ingest_ts", "delay_minutes", "watermark_status")
        )
        q_late = (
            late_df
            .writeStream
            .queryName("part4_late_monitor")
            .format("console")
            .outputMode("append")
            .option("truncate", "false")
            .option("numRows", 25)
            .trigger(processingTime=args.trigger)
            .start()
        )
        queries.append(q_late)

    print("=" * 70)
    print(f"PARTIE 4 — STREAMING ACTIF (mode={args.mode}, queries={len(queries)})")
    print(f"Topic: {args.topic} | Bootstrap: {args.bootstrap_servers} | Watermark: {args.watermark}")
    print(f"Bronze JSON: {PATH_BRONZE_STREAM}")
    print("Appuyez sur Ctrl+C pour arrêter proprement.")
    print("=" * 70)

    try:
        if args.duration > 0:
            spark.streams.awaitAnyTermination(args.duration)
            for q in queries:
                q.stop()
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nArrêt demandé. Fermeture des requêtes streaming...")
        for q in queries:
            q.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
