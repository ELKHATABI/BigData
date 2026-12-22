#!/usr/bin/env python3
"""
Partie 6 — Étape 2 : Analyse de graphes avec GraphFrames (PySpark).

  - Charge vertices & edges depuis lake/gold/graph_input/
  - Contrôle les effectifs par type et l'absence d'arêtes orphelines
  - Recherche des motifs avec find() :
      * Appareils partagés : (a)-[e1]->(d); (b)-[e2]->(d)
      * Transferts circulaires : (a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)
      * Chaînes compte -> compte -> commerçant : (a)-[e1]->(b); (b)-[e2]->(m)
  - Calcule inDegrees / outDegrees sur le sous-graphe des transferts (P2P)
  - Applique des seuils explicites de détection d'anomalies
  - Vérifie le rappel sur data/fraud_ground_truth.json & estime les faux positifs
  - Écrit les résultats en Parquet sous lake/gold/graph_analysis/ (partitionnés par anomaly_type)
  - Exporte une visualisation PNG d'un sous-graphe suspect dans outputs/suspect_subgraph.png
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (
    PATH_GRAPH_ANALYSIS,
    PATH_GRAPH_INPUT,
    build_spark_session,
)

# Seuils explicites de détection d'anomalies (documentés dans le rapport)
THRESHOLD_SHARED_DEVICE_ACCOUNTS = 4     # >= 4 comptes distincts sur un même appareil
THRESHOLD_COLLECTOR_IN_DEGREE = 15       # >= 15 expéditeurs distincts vers un même compte
THRESHOLD_COLLECTOR_MAX_AVG_AMOUNT = 60.0  # montant moyen faible (MAD) typique de smurfing


def canonical_cycle_key(a: str, b: str, c: str) -> str:
    rotations = [(a, b, c), (b, c, a), (c, a, b)]
    best = min(rotations)
    return "->".join(best) + f"->{best[0]}"


def save_subgraph_plot(
    shared_rows: list[dict],
    cycle_rows: list[dict],
    collector_rows: list[dict],
    output_path: Path,
) -> None:
    """Génère une visualisation PNG d'un sous-graphe suspect avec networkx + matplotlib."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import networkx as nx
    except ImportError as exc:
        print(f"[WARN] Visualisation ignorée (matplotlib/networkx manquant : {exc})")
        return

    g = nx.DiGraph()
    node_colors = {}

    # 1er appareil partagé
    if shared_rows:
        sd = shared_rows[0]
        dev = sd["entity_id"]
        g.add_node(dev, kind="device")
        node_colors[dev] = "#e74c3c"
        for w in sd["details"].split(",")[:10]:
            w = w.strip()
            if w:
                g.add_node(w, kind="wallet")
                node_colors[w] = "#3498db"
                g.add_edge(w, dev, label="USES_DEVICE")

    # 1er cycle circulaire
    if cycle_rows:
        cyc = cycle_rows[0]["details"].split("->")
        for i in range(len(cyc) - 1):
            src, dst = cyc[i].strip(), cyc[i + 1].strip()
            g.add_node(src, kind="cycle")
            g.add_node(dst, kind="cycle")
            node_colors[src] = "#f39c12"
            node_colors[dst] = "#f39c12"
            g.add_edge(src, dst, label="TRANSFERS_TO")

    # 1er compte collecteur (échantillon de 8 expéditeurs pour la lisibilité)
    if collector_rows:
        col = collector_rows[0]
        target = col["entity_id"]
        g.add_node(target, kind="collector")
        node_colors[target] = "#9b59b6"
        for s in col["details"].split(",")[:8]:
            s = s.strip()
            if s:
                g.add_node(s, kind="wallet")
                node_colors.setdefault(s, "#1abc9c")
                g.add_edge(s, target, label="P2P")

    if g.number_of_nodes() == 0:
        print("[WARN] Aucun sous-graphe suspect à tracer.")
        return

    plt.figure(figsize=(12, 8))
    pos = nx.spring_layout(g, k=0.8, seed=42)
    colors = [node_colors.get(n, "#95a5a6") for n in g.nodes()]
    nx.draw_networkx_nodes(g, pos, node_color=colors, node_size=650, alpha=0.92)
    nx.draw_networkx_labels(g, pos, font_size=7.5, font_weight="bold")
    nx.draw_networkx_edges(g, pos, arrowstyle="-|>", arrowsize=14, edge_color="#555555", width=1.2)

    from matplotlib.patches import Patch
    legend_handles = [
        Patch(facecolor="#e74c3c", label="Appareil partagé"),
        Patch(facecolor="#f39c12", label="Cycle A→B→C→A"),
        Patch(facecolor="#9b59b6", label="Compte collecteur"),
        Patch(facecolor="#3498db", label="Wallet (appareil)"),
        Patch(facecolor="#1abc9c", label="Wallet (expéditeur)"),
    ]
    plt.legend(handles=legend_handles, loc="upper left", fontsize=8.5)
    plt.title("SahlPay.ma — Sous-graphe des structures inhabituelles détectées (GraphFrames)", fontsize=12)
    plt.axis("off")
    plt.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(output_path, dpi=150)
    plt.close()
    print(f"Visualisation sauvegardée : {output_path}")


def evaluate_against_ground_truth(
    detected_shared: set[str],
    detected_cycles: set[frozenset[str]],
    detected_collectors: set[str],
    gt_path: Path,
) -> dict:
    """Vérifie le rappel sur les scénarios injectés et estime les faux positifs."""
    if not gt_path.exists():
        print(f"[INFO] Fichier vérité terrain absent ({gt_path}) — évaluation ignorée.")
        return {}

    gt = json.loads(gt_path.read_text(encoding="utf-8"))
    gt_shared = {d["device_id"] for d in gt.get("shared_devices", [])}
    gt_cycles = {frozenset(r["wallets"]) for r in gt.get("circular_rings", [])}
    gt_collectors = {c["wallet_id"] for c in gt.get("collectors", [])}

    def stats(name: str, detected: set, truth: set) -> dict:
        tp = len(detected & truth)
        fp = len(detected - truth)
        fn = len(truth - detected)
        recall = (tp / len(truth)) if truth else 0.0
        precision = (tp / len(detected)) if detected else 0.0
        print(f"  {name:<18} | TP={tp}/{len(truth)} | FP={fp} | FN={fn} | Rappel={recall:.1%} | Précision={precision:.1%}")
        return {"tp": tp, "fp": fp, "fn": fn, "truth_count": len(truth), "recall": round(recall, 4), "precision": round(precision, 4)}

    print("\n--- Évaluation face aux scénarios injectés par producer.py ---")
    return {
        "shared_devices": stats("shared_device", detected_shared, gt_shared),
        "circular_rings": stats("circular_ring", detected_cycles, gt_cycles),
        "collectors": stats("collector", detected_collectors, gt_collectors),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 6.2 : Analyse GraphFrames")
    parser.add_argument("--input", default=PATH_GRAPH_INPUT)
    parser.add_argument("--output", default=PATH_GRAPH_ANALYSIS)
    parser.add_argument("--ground-truth", default="data/fraud_ground_truth.json")
    parser.add_argument("--plot-out", default="outputs/suspect_subgraph.png")
    parser.add_argument("--metrics-out", default="metrics/part6_graphframes_metrics.json")
    args = parser.parse_args()

    spark = build_spark_session("SahlPay-Part6-GraphFrames")

    print("=" * 70)
    print("PARTIE 6.2 — ANALYSE DE GRAPHES AVEC GRAPHFRAMES (PYSPARK)")
    print("=" * 70)

    t0 = time.perf_counter()

    vertices = spark.read.parquet(f"{args.input}/vertices").cache()
    edges = spark.read.parquet(f"{args.input}/edges").cache()

    g = GraphFrame(vertices, edges)

    # Contrôle effectifs & absence d'arêtes orphelines
    v_counts = {r["type"]: r["count"] for r in vertices.groupBy("type").count().collect()}
    e_counts = {r["rel"]: r["count"] for r in edges.groupBy("rel").count().collect()}
    v_ids = vertices.select("id")
    orphan_src = edges.join(v_ids.withColumnRenamed("id", "src"), "src", "left_anti").count()
    orphan_dst = edges.join(v_ids.withColumnRenamed("id", "dst"), "dst", "left_anti").count()

    print(f"Sommets par type : {v_counts}")
    print(f"Arêtes par type  : {e_counts}")
    print(f"Arêtes orphelines: src={orphan_src}, dst={orphan_dst}")

    # 1. Motif : appareils partagés par plusieurs comptes ((a)-[e1]->(d); (b)-[e2]->(d))
    shared_pairs = (
        g.find("(a)-[e1]->(d); (b)-[e2]->(d)")
        .filter(
            (F.col("e1.rel") == "USES_DEVICE")
            & (F.col("e2.rel") == "USES_DEVICE")
            & (F.col("d.type") == "device")
            & (F.col("a.id") < F.col("b.id"))
        )
    )
    shared_devices_df = (
        edges.filter(F.col("rel") == "USES_DEVICE")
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
    print(f"\nPaires (motif find) d'appareils partagés détectées : {shared_pairs.count()}")
    print(f"Appareils >= {THRESHOLD_SHARED_DEVICE_ACCOUNTS} comptes distincts :")
    shared_devices_df.select("device_id", "account_count", "total_tx", "total_amount").show(15, truncate=False)

    # 2. Motif : transferts circulaires A -> B -> C -> A
    t_motif_start = time.perf_counter()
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
        .select(
            F.col("a.id").alias("a"),
            F.col("b.id").alias("b"),
            F.col("c.id").alias("c"),
            (F.col("e1.total_amount") + F.col("e2.total_amount") + F.col("e3.total_amount")).alias("cycle_amount"),
        )
        .collect()
    )
    seen_cycles = {}
    for r in cycles_raw:
        key = canonical_cycle_key(r["a"], r["b"], r["c"])
        seen_cycles[key] = (frozenset([r["a"], r["b"], r["c"]]), float(r["cycle_amount"]))

    print(f"Transferts circulaires uniques (A->B->C->A) : {len(seen_cycles)}")
    for k, (_, amt) in sorted(seen_cycles.items()):
        print(f"  - {k} (volume cumulé : {amt:,.2f} MAD)")

    # 3. Motif : chaînes compte -> compte -> commerçant
    chain_count = (
        g.find("(a)-[e1]->(b); (b)-[e2]->(m)")
        .filter(
            (F.col("e1.rel") == "TRANSFERS_TO")
            & (F.col("e2.rel") == "PAYS")
            & (F.col("m.type") == "merchant")
        )
        .count()
    )
    print(f"Chaînes wallet -> wallet -> merchant : {chain_count}")
    t_motif_sec = time.perf_counter() - t_motif_start

    # 4. Degrés sur le sous-graphe des transferts P2P (pour comparaison exacte avec GraphX)
    t_deg_start = time.perf_counter()
    transfer_edges = edges.filter(F.col("rel") == "TRANSFERS_TO")
    wallet_vertices = vertices.filter(F.col("type") == "wallet")
    g_transfers = GraphFrame(wallet_vertices, transfer_edges)

    in_deg = g_transfers.inDegrees.withColumnRenamed("inDegree", "in_degree")
    out_deg = g_transfers.outDegrees.withColumnRenamed("outDegree", "out_degree")
    deg_df = (
        g_transfers.degrees.withColumnRenamed("degree", "total_degree")
        .join(in_deg, "id", "left")
        .join(out_deg, "id", "left")
        .fillna(0)
        .cache()
    )
    deg_df.orderBy(F.desc("in_degree")).show(10, truncate=False)
    t_deg_sec = time.perf_counter() - t_deg_start

    # Export des degrés GraphFrames pour rapprochement avec GraphX (part6_compare.py)
    deg_df.write.mode("overwrite").parquet(f"{args.output}_degrees_transfers")

    # 5. Repérage des comptes collecteurs (fort in_degree + faible montant moyen)
    collectors_df = (
        transfer_edges
        .groupBy(F.col("dst").alias("wallet_id"))
        .agg(
            F.countDistinct("src").alias("sender_count"),
            F.sum("tx_count").alias("total_tx"),
            F.round(F.sum("total_amount"), 2).alias("total_amount"),
            F.round(F.sum("total_amount") / F.sum("tx_count"), 2).alias("avg_tx_amount"),
            F.collect_set("src").alias("senders"),
        )
        .filter(
            (F.col("sender_count") >= THRESHOLD_COLLECTOR_IN_DEGREE)
            & (F.col("avg_tx_amount") <= THRESHOLD_COLLECTOR_MAX_AVG_AMOUNT)
        )
        .orderBy(F.desc("sender_count"))
    )
    print(f"\nComptes collecteurs (in_degree >= {THRESHOLD_COLLECTOR_IN_DEGREE}, moyenne <= {THRESHOLD_COLLECTOR_MAX_AVG_AMOUNT} MAD) :")
    collectors_df.select("wallet_id", "sender_count", "total_tx", "total_amount", "avg_tx_amount").show(15, truncate=False)

    # 6. Assemblage de la liste motivée des anomalies & export Parquet partitionné par anomaly_type
    anomaly_rows = []
    shared_plot_rows = []
    detected_shared = set()
    for r in shared_devices_df.collect():
        detected_shared.add(r["device_id"])
        row = {
            "anomaly_type": "shared_device",
            "entity_id": r["device_id"],
            "metric_value": float(r["account_count"]),
            "total_amount": float(r["total_amount"]),
            "tx_count": int(r["total_tx"]),
            "reason": f"Appareil utilisé par {r['account_count']} comptes distincts (seuil={THRESHOLD_SHARED_DEVICE_ACCOUNTS})",
            "details": ",".join(sorted(r["wallets"])),
        }
        anomaly_rows.append(row)
        shared_plot_rows.append(row)

    cycle_plot_rows = []
    detected_cycles = set()
    for key, (nodes_set, amt) in sorted(seen_cycles.items()):
        detected_cycles.add(nodes_set)
        row = {
            "anomaly_type": "circular_transfer",
            "entity_id": key,
            "metric_value": 3.0,
            "total_amount": round(amt, 2),
            "tx_count": 3,
            "reason": "Cycle fermé de transferts P2P A->B->C->A",
            "details": key,
        }
        anomaly_rows.append(row)
        cycle_plot_rows.append(row)

    collector_plot_rows = []
    detected_collectors = set()
    for r in collectors_df.collect():
        detected_collectors.add(r["wallet_id"])
        row = {
            "anomaly_type": "collector_account",
            "entity_id": r["wallet_id"],
            "metric_value": float(r["sender_count"]),
            "total_amount": float(r["total_amount"]),
            "tx_count": int(r["total_tx"]),
            "reason": f"Reçoit des virements de {r['sender_count']} comptes (moy. {r['avg_tx_amount']} MAD <= {THRESHOLD_COLLECTOR_MAX_AVG_AMOUNT})",
            "details": ",".join(sorted(r["senders"])),
        }
        anomaly_rows.append(row)
        collector_plot_rows.append(row)

    anomaly_schema = StructType([
        StructField("anomaly_type", StringType(), False),
        StructField("entity_id", StringType(), False),
        StructField("metric_value", DoubleType(), False),
        StructField("total_amount", DoubleType(), False),
        StructField("tx_count", LongType(), False),
        StructField("reason", StringType(), False),
        StructField("details", StringType(), False),
    ])

    anomalies_df = spark.createDataFrame(anomaly_rows, schema=anomaly_schema)
    (
        anomalies_df
        .write
        .mode("overwrite")
        .partitionBy("anomaly_type")
        .parquet(args.output)
    )
    print(f"\nAnomalies exportées (partitionnées par anomaly_type) dans : {args.output}")

    # 7. Évaluation face à la vérité terrain
    eval_stats = evaluate_against_ground_truth(
        detected_shared, detected_cycles, detected_collectors, Path(args.ground_truth)
    )

    # 8. Visualisation PNG
    save_subgraph_plot(shared_plot_rows, cycle_plot_rows, collector_plot_rows, Path(args.plot_out))

    elapsed = time.perf_counter() - t0
    metrics = {
        "total_elapsed_sec": round(elapsed, 4),
        "motif_search_sec": round(t_motif_sec, 4),
        "degrees_sec": round(t_deg_sec, 4),
        "vertices_by_type": v_counts,
        "edges_by_type": e_counts,
        "chain_w_w_m_count": chain_count,
        "anomalies_total": len(anomaly_rows),
        "thresholds": {
            "shared_device_accounts": THRESHOLD_SHARED_DEVICE_ACCOUNTS,
            "collector_in_degree": THRESHOLD_COLLECTOR_IN_DEGREE,
            "collector_max_avg_amount_mad": THRESHOLD_COLLECTOR_MAX_AVG_AMOUNT,
        },
        "ground_truth_eval": eval_stats,
    }
    mp = Path(args.metrics_out)
    mp.parent.mkdir(parents=True, exist_ok=True)
    mp.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Métriques GraphFrames sauvegardées : {mp} ({elapsed:.3f} s)")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    main()
