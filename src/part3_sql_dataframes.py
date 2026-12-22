#!/usr/bin/env python3
"""
Partie 3 : Spark SQL et DataFrames (schéma explicite, jointure merchants,
UDF vs expression native when/otherwise, écriture Parquet partitionnée,
analyse Catalyst avec explain(True)).
"""
from __future__ import annotations

import argparse
import io
import json
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (
    MERCHANT_SCHEMA,
    PATH_HISTORY_RAW,
    PATH_MERCHANTS_RAW,
    PATH_SILVER_HISTORY,
    TRANSACTION_SCHEMA,
    build_spark_session,
)


def classify_amount_band_py(amount: float | None) -> str:
    """UDF Python : micro (<50), standard (50..2000), eleve (>2000)."""
    if amount is None:
        return "inconnu"
    if amount < 50.0:
        return "micro"
    if amount <= 2000.0:
        return "standard"
    return "eleve"


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 3 : Spark SQL & DataFrames")
    parser.add_argument("--transactions", default=PATH_HISTORY_RAW, help="Chemin transactions_history.jsonl.")
    parser.add_argument("--merchants", default=PATH_MERCHANTS_RAW, help="Chemin merchants.json.")
    parser.add_argument("--output", default=PATH_SILVER_HISTORY, help="Chemin sortie Parquet Silver.")
    parser.add_argument("--metrics-out", default="metrics/part3_timings.json", help="Métriques JSON.")
    parser.add_argument("--explain-out", default="metrics/part3_explain.txt", help="Sortie explain(True).")
    args = parser.parse_args()

    spark = build_spark_session("SahlPay-Part3-SQL-DataFrames")

    print("=" * 70)
    print("PARTIE 3 — SPARK SQL & DATAFRAMES")
    print("=" * 70)

    t0 = time.perf_counter()

    # 1. Lecture avec schéma explicite (sans inferSchema)
    tx_df = (
        spark.read
        .schema(TRANSACTION_SCHEMA)
        .json(args.transactions)
        .withColumn("event_ts", F.to_timestamp("event_time"))
        .withColumn("date", F.to_date("event_ts"))
    )
    merchants_df = spark.read.schema(MERCHANT_SCHEMA).json(args.merchants)

    completed_df = tx_df.filter(F.col("status") == "COMPLETED").cache()
    completed_count = completed_df.count()
    print(f"Transactions COMPLETED chargées : {completed_count}")

    # 2a. Montant total & moyen par ville via API DataFrame
    t_df_start = time.perf_counter()
    city_df_res = (
        completed_df
        .groupBy("city")
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("amount_mad"), 2).alias("total_amount_mad"),
            F.round(F.avg("amount_mad"), 2).alias("avg_amount_mad"),
        )
        .orderBy(F.desc("total_amount_mad"))
    )
    city_df_rows = city_df_res.collect()
    t_df_sec = time.perf_counter() - t_df_start

    print("\n--- Montant total et moyen par ville (API DataFrame) ---")
    city_df_res.show(20, truncate=False)

    # 2b. Même calcul via Spark SQL
    completed_df.createOrReplaceTempView("transactions_completed")
    merchants_df.createOrReplaceTempView("merchants")

    t_sql_start = time.perf_counter()
    city_sql_res = spark.sql("""
        SELECT
            city,
            COUNT(*) AS tx_count,
            ROUND(SUM(amount_mad), 2) AS total_amount_mad,
            ROUND(AVG(amount_mad), 2) AS avg_amount_mad
        FROM transactions_completed
        GROUP BY city
        ORDER BY total_amount_mad DESC
    """)
    city_sql_rows = city_sql_res.collect()
    t_sql_sec = time.perf_counter() - t_sql_start

    print("--- Montant total et moyen par ville (Spark SQL) ---")
    city_sql_res.show(20, truncate=False)
    assert len(city_df_rows) == len(city_sql_rows)

    # 3. Jointure des paiements P2M au référentiel merchants
    p2m_joined_df = (
        completed_df
        .filter(F.col("type") == "P2M")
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

    by_cat_city_df = (
        p2m_joined_df
        .groupBy("city", "merchant_category")
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("amount_mad"), 2).alias("total_amount_mad"),
        )
        .orderBy("city", F.desc("total_amount_mad"))
    )

    print("--- Paiements P2M par ville et catégorie de commerçant (top 15) ---")
    by_cat_city_df.show(15, truncate=False)

    # 4. Comparaison UDF Python vs expression native Catalyst (when/otherwise)
    amount_band_udf = F.udf(classify_amount_band_py, StringType())

    t_udf_start = time.perf_counter()
    udf_counts = (
        completed_df
        .withColumn("amount_band", amount_band_udf(F.col("amount_mad")))
        .groupBy("amount_band")
        .count()
        .collect()
    )
    t_udf_sec = time.perf_counter() - t_udf_start

    t_native_start = time.perf_counter()
    native_expr = (
        F.when(F.col("amount_mad") < 50.0, "micro")
        .when(F.col("amount_mad") <= 2000.0, "standard")
        .otherwise("eleve")
    )
    native_counts = (
        completed_df
        .withColumn("amount_band", native_expr)
        .groupBy("amount_band")
        .count()
        .collect()
    )
    t_native_sec = time.perf_counter() - t_native_start

    print("\n--- Comparaison UDF Python vs when/otherwise (natif Catalyst) ---")
    print(f"  UDF Python     : {t_udf_sec:.4f} s -> {sorted((r['amount_band'], r['count']) for r in udf_counts)}")
    print(f"  when/otherwise : {t_native_sec:.4f} s -> {sorted((r['amount_band'], r['count']) for r in native_counts)}")
    if t_native_sec > 0:
        print(f"  Gain observé   : x{t_udf_sec / t_native_sec:.2f} plus rapide sans UDF")

    # 5. Écriture du résultat nettoyé et enrichi en Parquet partitionné par city
    enriched_df = (
        tx_df
        .dropDuplicates(["tx_id", "status"])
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

    print(f"\nÉcriture Parquet partitionnée par 'city' vers : {args.output}")
    (
        enriched_df
        .write
        .mode("overwrite")
        .partitionBy("city")
        .parquet(args.output)
    )
    print("Écriture Parquet terminée.")

    # 6. explain(True) sur la jointure pour inspecter Catalyst & la stratégie physique
    buf = io.StringIO()
    with redirect_stdout(buf):
        p2m_joined_df.explain(True)
    explain_text = buf.getvalue()

    explain_path = Path(args.explain_out)
    explain_path.parent.mkdir(parents=True, exist_ok=True)
    explain_path.write_text(explain_text, encoding="utf-8")

    print("\n--- explain(True) sur la jointure P2M ↔ merchants ---")
    print(explain_text)

    # Détection automatique de la stratégie de jointure physique
    join_strategy = "BroadcastHashJoin" if "BroadcastHashJoin" in explain_text else (
        "SortMergeJoin" if "SortMergeJoin" in explain_text else "Autre"
    )
    print(f"Stratégie de jointure physique détectée : {join_strategy}")

    total_elapsed = time.perf_counter() - t0
    metrics = {
        "completed_count": completed_count,
        "total_elapsed_sec": round(total_elapsed, 4),
        "dataframe_city_agg_sec": round(t_df_sec, 4),
        "sql_city_agg_sec": round(t_sql_sec, 4),
        "udf_amount_band_sec": round(t_udf_sec, 4),
        "native_when_otherwise_sec": round(t_native_sec, 4),
        "join_strategy": join_strategy,
        "output_parquet": args.output,
    }
    metrics_path = Path(args.metrics_out)
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    metrics_path.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Métriques sauvegardées dans {metrics_path}")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    main()
