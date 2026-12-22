#!/usr/bin/env python3
"""
Partie 6 — Étape 1 : Préparation des tables sommets / arêtes pour GraphFrames et GraphX.

À partir de la couche Silver (silver/transactions_clean/ ou silver/transactions_history/),
génère en Parquet sous lake/gold/graph_input/ :
  - vertices/       (id, type, label, city)         -> wallets, devices, merchants
  - edges/          (src, dst, rel, tx_count, total_amount, avg_amount)
                      -> USES_DEVICE, PAYS, TRANSFERS_TO
  - vertex_id_map/  (id, vertex_id_long, type)      -> mapping stable Long pour GraphX
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (
    MERCHANT_SCHEMA,
    PATH_GRAPH_INPUT,
    PATH_MERCHANTS_RAW,
    PATH_SILVER_CLEAN,
    PATH_SILVER_HISTORY,
    build_spark_session,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 6.1 : Préparation du graphe")
    parser.add_argument(
        "--silver",
        default=PATH_SILVER_CLEAN,
        help="Chemin Parquet Silver (défaut: silver/transactions_clean).",
    )
    parser.add_argument(
        "--fallback-silver",
        default=PATH_SILVER_HISTORY,
        help="Fallback si silver/transactions_clean n'existe pas encore.",
    )
    parser.add_argument("--merchants", default=PATH_MERCHANTS_RAW)
    parser.add_argument("--output", default=PATH_GRAPH_INPUT)
    args = parser.parse_args()

    spark = build_spark_session("SahlPay-Part6-GraphPrep")

    print("=" * 70)
    print("PARTIE 6.1 — PRÉPARATION DES SOMMETS ET ARÊTES")
    print("=" * 70)

    # Lecture de la couche Silver (avec fallback propre vers transactions_history)
    try:
        tx_df = spark.read.parquet(args.silver)
        _ = tx_df.take(1)
        source_used = args.silver
    except Exception:
        print(f"[INFO] {args.silver} absent/vide, repli sur {args.fallback_silver}")
        tx_df = spark.read.parquet(args.fallback_silver)
        source_used = args.fallback_silver

    # On ne garde que les transactions valides et dédoublonnées pour le graphe
    valid_tx = (
        tx_df
        .dropDuplicates(["tx_id", "status"])
        .filter(F.col("status").isin("COMPLETED", "AUTHORIZED"))
        .cache()
    )
    print(f"Source Silver utilisée : {source_used} ({valid_tx.count()} tx COMPLETED/AUTHORIZED)")

    # Chargement référentiel merchants pour enrichir les sommets commerçants
    merchants_ref = (
        spark.read.schema(MERCHANT_SCHEMA).json(args.merchants)
        .select(
            F.col("merchant_id").alias("id"),
            F.lit("merchant").alias("type"),
            F.col("name").alias("label"),
            F.col("city"),
        )
    )

    # 1. Construction des sommets (wallets, devices, merchants)
    payer_wallets = valid_tx.select(
        F.col("payer_wallet").alias("id"),
        F.col("city"),
    )
    payee_wallets = (
        valid_tx.filter(F.col("type") == "P2P")
        .select(F.col("payee_id").alias("id"), F.col("city"))
    )
    wallets_v = (
        payer_wallets.unionByName(payee_wallets)
        .groupBy("id")
        .agg(F.first("city", ignorenulls=True).alias("city"))
        .withColumn("type", F.lit("wallet"))
        .withColumn("label", F.col("id"))
        .select("id", "type", "label", "city")
    )

    devices_v = (
        valid_tx.groupBy(F.col("device_id").alias("id"))
        .agg(F.first("city", ignorenulls=True).alias("city"))
        .withColumn("type", F.lit("device"))
        .withColumn("label", F.col("id"))
        .select("id", "type", "label", "city")
    )

    merchants_in_tx = (
        valid_tx.filter(F.col("type") == "P2M")
        .select(F.col("payee_id").alias("id"))
        .distinct()
    )
    merchants_v = merchants_ref.join(merchants_in_tx, "id", "inner")

    vertices_df = (
        wallets_v
        .unionByName(devices_v)
        .unionByName(merchants_v)
        .dropDuplicates(["id"])
        .cache()
    )

    # 2. Construction des arêtes agrégées (src, dst, rel, tx_count, total_amount, avg_amount)
    uses_device_e = (
        valid_tx
        .groupBy(
            F.col("payer_wallet").alias("src"),
            F.col("device_id").alias("dst"),
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("amount_mad"), 2).alias("total_amount"),
            F.round(F.avg("amount_mad"), 2).alias("avg_amount"),
        )
        .withColumn("rel", F.lit("USES_DEVICE"))
    )

    pays_e = (
        valid_tx.filter(F.col("type") == "P2M")
        .groupBy(
            F.col("payer_wallet").alias("src"),
            F.col("payee_id").alias("dst"),
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("amount_mad"), 2).alias("total_amount"),
            F.round(F.avg("amount_mad"), 2).alias("avg_amount"),
        )
        .withColumn("rel", F.lit("PAYS"))
    )

    transfers_e = (
        valid_tx.filter(F.col("type") == "P2P")
        .groupBy(
            F.col("payer_wallet").alias("src"),
            F.col("payee_id").alias("dst"),
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("amount_mad"), 2).alias("total_amount"),
            F.round(F.avg("amount_mad"), 2).alias("avg_amount"),
        )
        .withColumn("rel", F.lit("TRANSFERS_TO"))
    )

    raw_edges = (
        uses_device_e
        .unionByName(pays_e)
        .unionByName(transfers_e)
        .select("src", "dst", "rel", "tx_count", "total_amount", "avg_amount")
    )

    # 3. Exclusion des arêtes orphelines (src et dst doivent exister dans vertices)
    v_ids = vertices_df.select("id")
    edges_df = (
        raw_edges
        .join(v_ids.withColumnRenamed("id", "src"), "src", "left_semi")
        .join(v_ids.withColumnRenamed("id", "dst"), "dst", "left_semi")
        .cache()
    )

    orphan_count = raw_edges.count() - edges_df.count()
    print(f"Arêtes orphelines exclues : {orphan_count}")

    # 4. Mapping déterministe String id -> VertexId Long unique (partagé avec GraphX)
    id_window = Window.orderBy("type", "id")
    vertex_id_map = (
        vertices_df.select("id", "type")
        .withColumn("vertex_id_long", F.row_number().over(id_window).cast("long"))
        .select("id", "vertex_id_long", "type")
    )

    print("\n--- Sommets par type ---")
    vertices_df.groupBy("type").count().orderBy("type").show()
    print("--- Arêtes par type de relation ---")
    edges_df.groupBy("rel").count().orderBy("rel").show()

    # Export Parquet
    v_out = f"{args.output}/vertices"
    e_out = f"{args.output}/edges"
    m_out = f"{args.output}/vertex_id_map"

    vertices_df.write.mode("overwrite").parquet(v_out)
    edges_df.write.mode("overwrite").parquet(e_out)
    vertex_id_map.write.mode("overwrite").parquet(m_out)

    print(f"Export réussi :\n  - {v_out}\n  - {e_out}\n  - {m_out}")
    print("=" * 70)
    spark.stop()


if __name__ == "__main__":
    main()
