#!/usr/bin/env python3
"""
Partie 1 : Vérification du cluster Spark Standalone et de l'accès MinIO.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import LAKE_ROOT, build_spark_session


def main() -> None:
    spark = build_spark_session("SahlPay-Part1-ClusterCheck")
    sc = spark.sparkContext

    print("=" * 70)
    print("PARTIE 1 — DIAGNOSTIC DU CLUSTER SPARK SAHLPAY.MA")
    print("=" * 70)
    print(f"Version Spark       : {spark.version}")
    print(f"Master              : {sc.master}")
    print(f"App Name            : {sc.appName}")
    print(f"App ID              : {sc.applicationId}")
    print(f"Cœurs disponibles   : {sc.defaultParallelism} (sc.defaultParallelism)")
    print(f"Data Lake (racine)  : {LAKE_ROOT}")

    # Test rapide de parallélisme distribué
    total = sc.parallelize(range(1, 1001), numSlices=max(2, sc.defaultParallelism)).sum()
    print(f"Test distribué      : sum(1..1000) = {total} (attendu : 500500)")

    # Test d'accès au bucket MinIO (si LAKE_ROOT est s3a://)
    if LAKE_ROOT.startswith("s3a://"):
        try:
            hadoop_conf = sc._jsc.hadoopConfiguration()
            fs = sc._jvm.org.apache.hadoop.fs.FileSystem.get(
                sc._jvm.java.net.URI(LAKE_ROOT), hadoop_conf
            )
            exists = fs.exists(sc._jvm.org.apache.hadoop.fs.Path(LAKE_ROOT))
            print(f"Accès MinIO S3A     : OK (bucket accessible = {exists})")
        except Exception as exc:
            print(f"Accès MinIO S3A     : ÉCHEC ({exc})")
    else:
        print(f"Accès local         : OK (existe = {os.path.exists(LAKE_ROOT)})")

    print("=" * 70)
    spark.stop()


if __name__ == "__main__":
    main()
