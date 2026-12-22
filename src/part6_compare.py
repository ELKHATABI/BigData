#!/usr/bin/env python3
"""
Partie 6 — Étape 5 : Comparaison directe des degrés GraphFrames vs GraphX
sur le même sous-graphe des transferts P2P.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (
    PATH_GRAPH_ANALYSIS,
    PATH_GRAPH_ANALYSIS_GRAPHX,
    build_spark_session,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Comparaison GraphFrames vs GraphX")
    parser.add_argument("--gf-degrees", default=f"{PATH_GRAPH_ANALYSIS}_degrees_transfers")
    parser.add_argument("--gx-metrics", default=PATH_GRAPH_ANALYSIS_GRAPHX)
    parser.add_argument("--out", default="metrics/part6_comparison.json")
    args = parser.parse_args()

    spark = build_spark_session("SahlPay-Part6-Compare")

    print("=" * 70)
    print("PARTIE 6.5 — COMPARAISON GRAPHFRAMES (PYSPARK) VS GRAPHX (SCALA)")
    print("=" * 70)

    gf = (
        spark.read.parquet(args.gf_degrees)
        .select(
            "id",
            F.col("total_degree").cast("int").alias("gf_total_deg"),
            F.col("in_degree").cast("int").alias("gf_in_deg"),
            F.col("out_degree").cast("int").alias("gf_out_deg"),
        )
    )
    gx = (
        spark.read.parquet(args.gx_metrics)
        .select(
            "id",
            F.col("total_degree").cast("int").alias("gx_total_deg"),
            F.col("in_degree").cast("int").alias("gx_in_deg"),
            F.col("out_degree").cast("int").alias("gx_out_deg"),
            "component_id",
            F.round("pagerank", 5).alias("pagerank"),
        )
    )

    joined = (
        gf.join(gx, "id", "full_outer")
        .fillna(0, subset=["gf_total_deg", "gf_in_deg", "gf_out_deg", "gx_total_deg", "gx_in_deg", "gx_out_deg"])
        .withColumn("diff_total", F.col("gf_total_deg") - F.col("gx_total_deg"))
        .withColumn("diff_in", F.col("gf_in_deg") - F.col("gx_in_deg"))
        .withColumn("diff_out", F.col("gf_out_deg") - F.col("gx_out_deg"))
        .cache()
    )

    total_compared = joined.count()
    mismatches = joined.filter(
        (F.col("diff_total") != 0) | (F.col("diff_in") != 0) | (F.col("diff_out") != 0)
    ).count()

    print(f"Sommets comparés    : {total_compared}")
    print(f"Divergences degrés  : {mismatches} (attendu : 0)")

    print("\n--- Top 10 wallets par degré entrant & PageRank (vue unifiée) ---")
    joined.orderBy(F.desc("gf_in_deg"), F.desc("pagerank")).show(10, truncate=False)

    result = {
        "vertices_compared": total_compared,
        "degree_mismatches": mismatches,
        "exact_match": mismatches == 0,
    }
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Résultat sauvegardé dans {out_path}")
    print("=" * 70)
    spark.stop()


if __name__ == "__main__":
    main()
