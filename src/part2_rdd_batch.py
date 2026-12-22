#!/usr/bin/env python3
"""
Partie 2 : Traitement batch avec SparkCore (API RDD bas niveau).

Prérequis :
  - Lancer producer.py --mode file --n 50000
  - Copier data/transactions_history.jsonl dans lake/bronze/history/
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import PATH_HISTORY_RAW, build_spark_session


def parse_line(line: str) -> dict | None:
    line = line.strip()
    if not line:
        return None
    try:
        return json.loads(line)
    except json.JSONDecodeError:
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 2 : SparkCore (RDD)")
    parser.add_argument("--input", default=PATH_HISTORY_RAW, help="Chemin du JSONL d'historique.")
    parser.add_argument("--metrics-out", default="metrics/part2_timings.json", help="Fichier JSON de métriques.")
    args = parser.parse_args()

    spark = build_spark_session("SahlPay-Part2-RDD")
    sc = spark.sparkContext

    print("=" * 70)
    print(f"PARTIE 2 — TRAITEMENT BATCH SPARKCORE (RDD) : {args.input}")
    print("=" * 70)

    t0 = time.perf_counter()

    # 1. Chargement en RDD et parsing JSON (transformations lazy)
    raw_rdd = sc.textFile(args.input)
    parsed_rdd = raw_rdd.map(parse_line).filter(lambda x: x is not None)

    # 2. Filtrage sur les transactions COMPLETED (transformation lazy)
    completed_rdd = parsed_rdd.filter(lambda tx: tx.get("status") == "COMPLETED").cache()

    total_completed = completed_rdd.count()  # ACTION
    print(f"\nNombre de transactions COMPLETED : {total_completed}")

    # 3. Montant total encaissé par ville avec map + reduceByKey
    t_total_start = time.perf_counter()
    total_by_city_rdd = (
        completed_rdd
        .map(lambda tx: (tx["city"], float(tx["amount_mad"])))
        .reduceByKey(lambda a, b: a + b)
    )
    total_by_city = total_by_city_rdd.collect()  # ACTION
    t_total_sec = time.perf_counter() - t_total_start

    # 4. Montant moyen par ville EN UN SEUL PASSAGE (somme, nombre)
    # 4a. Version reduceByKey
    t_avg_start = time.perf_counter()
    stats_reduce_rdd = (
        completed_rdd
        .map(lambda tx: (tx["city"], (float(tx["amount_mad"]), 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    )
    stats_reduce = stats_reduce_rdd.mapValues(lambda s: (s[0], s[1], s[0] / s[1])).collect()  # ACTION
    t_avg_reduce_sec = time.perf_counter() - t_avg_start

    # 4b. Version aggregateByKey (même résultat en un seul passage, combiners optimisés)
    t_agg_start = time.perf_counter()
    stats_agg_rdd = (
        completed_rdd
        .map(lambda tx: (tx["city"], float(tx["amount_mad"])))
        .aggregateByKey(
            (0.0, 0),
            lambda acc, val: (acc[0] + val, acc[1] + 1),          # seqOp (locale)
            lambda a, b: (a[0] + b[0], a[1] + b[1]),              # combOp (globale)
        )
    )
    stats_agg = stats_agg_rdd.mapValues(lambda s: (s[0], s[1], s[0] / s[1])).collect()  # ACTION
    t_avg_agg_sec = time.perf_counter() - t_agg_start

    print("\n--- Montant total et montant moyen par ville (reduceByKey en 1 passage) ---")
    print(f"{'Ville':<15} {'Nb tx':>8} {'Total (MAD)':>16} {'Moyenne (MAD)':>15}")
    print("-" * 58)
    for city, (s_amt, cnt, avg_amt) in sorted(stats_reduce, key=lambda x: -x[1][0]):
        print(f"{city:<15} {cnt:>8} {s_amt:>16,.2f} {avg_amt:>15,.2f}")

    # Vérification de cohérence entre les deux méthodes
    reduce_map = {c: round(v[2], 4) for c, v in stats_reduce}
    agg_map = {c: round(v[2], 4) for c, v in stats_agg}
    assert reduce_map == agg_map, "Divergence entre reduceByKey et aggregateByKey !"

    # 5. Top 5 des commerçants (P2M) par nombre de paiements validés
    t_top_start = time.perf_counter()
    top5_merchants = (
        completed_rdd
        .filter(lambda tx: tx.get("type") == "P2M")
        .map(lambda tx: (tx["payee_id"], 1))
        .reduceByKey(lambda a, b: a + b)
        .takeOrdered(5, key=lambda kv: -kv[1])  # ACTION
    )
    t_top_sec = time.perf_counter() - t_top_start

    print("\n--- Top 5 des commerçants (P2M) par nombre de paiements validés ---")
    for rank, (mid, cnt) in enumerate(top5_merchants, start=1):
        print(f"  {rank}. {mid} : {cnt} paiements COMPLETED")

    # 6. Lineage avec toDebugString() et classification lazy vs action
    print("\n--- Lineage RDD (total_by_city_rdd.toDebugString()) ---")
    print(total_by_city_rdd.toDebugString().decode("utf-8"))

    print("\n--- Lineage RDD (stats_reduce_rdd.toDebugString()) ---")
    print(stats_reduce_rdd.toDebugString().decode("utf-8"))

    print("\n--- Classification des opérations ---")
    print("  Transformations (lazy) : textFile, map, filter, reduceByKey, aggregateByKey, mapValues")
    print("  Actions (déclenchent)  : count, collect, takeOrdered")

    total_elapsed = time.perf_counter() - t0
    metrics = {
        "input": args.input,
        "completed_count": total_completed,
        "total_elapsed_sec": round(total_elapsed, 4),
        "city_total_reduceByKey_sec": round(t_total_sec, 4),
        "city_avg_reduceByKey_sec": round(t_avg_reduce_sec, 4),
        "city_avg_aggregateByKey_sec": round(t_avg_agg_sec, 4),
        "top5_merchants_sec": round(t_top_sec, 4),
        "city_count": len(total_by_city),
        "top5_merchants": [{"merchant_id": m, "count": c} for m, c in top5_merchants],
    }

    metrics_path = Path(args.metrics_out)
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    metrics_path.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nMétriques sauvegardées dans {metrics_path} (temps total : {total_elapsed:.3f} s)")
    print("Note : Pour capturer le DAG dans Spark UI, consultez http://localhost:4040 avant arrêt.")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    main()
