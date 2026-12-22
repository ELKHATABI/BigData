# SahlPay.ma — Plateforme Big Data & Détection de Fraude

Projet **Écosystème Big Data 2** (5ème année EMSI, 2026–2027) : suivi des paiements en temps réel et détection de structures inhabituelles avec **Apache Spark 3.5**, **Apache Kafka (KRaft)**, **MinIO (S3A)**, **Delta Lake**, **GraphFrames** et **GraphX (Scala)**.

## 1. Architecture & Organisation du dépôt

```text
producer.py → Kafka (topic: transactions, 3 partitions)
            → Spark Structured Streaming (1 Master + 2 Workers)
            → MinIO (s3a://lake : Bronze → Silver → Gold Delta Lake)
            → GraphFrames (PySpark) & GraphX (Scala)
```

```text
.
├── docker-compose.yml              # Kafka KRaft, Spark 3.5 (1M+2W), MinIO, JupyterLab
├── Dockerfile.spark                # Image Spark 3.5.3 + JARs (S3A, Kafka, Delta, GraphFrames)
├── .env.example                    # Variables d'environnement
├── producer.py                     # Générateur de transactions (--mode file / --mode kafka)
├── data/
│   ├── merchants.json              # Référentiel statique (300 commerçants marocains)
│   ├── transactions_history.jsonl  # Historique batch généré (~51 000 événements)
│   └── fraud_ground_truth.json     # Vérité terrain des scénarios injectés (évaluation P6)
├── notebooks/                      # Notebooks prêts à ouvrir dans VS Code / JupyterLab
│   ├── 01_batch_parties_1_2_3.ipynb# Jalon 1 : Cluster, RDD, SQL/DataFrames, graphique
│   ├── 02_streaming_parties_4_5.ipynb# Jalon 2 : Kafka Streaming, watermark, Delta Gold
│   └── 03_graphes_partie_6.ipynb   # Jalon 2 : GraphFrames, anomalies, PNG & GraphX
├── scripts/
│   ├── generate_merchants.py       # Régénération de merchants.json
│   ├── upload_history_to_minio.py  # Copie vers lake/bronze/history/
│   └── run_batch.ps1               # Exécution rapide du Jalon 1 (Parties 1–3)
├── src/
│   ├── common.py                   # SparkSession, schémas explicites, chemins S3A
│   ├── part1_cluster_check.py      # Partie 1 : diagnostic cluster & MinIO
│   ├── part2_rdd_batch.py          # Partie 2 : SparkCore (RDD, lineage, DAG)
│   ├── part3_sql_dataframes.py     # Partie 3 : DataFrames, SQL, UDF vs natif, explain(True)
│   ├── part4_streaming_kafka.py    # Partie 4 : Structured Streaming & watermark
│   ├── part5_production_pipeline.py# Partie 5 : dédoublonnage, fenêtrage, Delta Gold, reprise
│   ├── part6_graph_prep.py         # Partie 6.1 : sommets, arêtes, mapping Long
│   ├── part6_graphframes.py        # Partie 6.2–6.3 & 6.6–6.7 : motifs, anomalies, plot PNG
│   └── part6_compare.py            # Partie 6.5 : rapprochement degrés GraphFrames vs GraphX
├── graphx-scala/
│   ├── build.sbt                   # Build Scala/sbt (Spark 3.5.3 + GraphX)
│   ├── project/build.properties
│   ├── src/main/scala/ma/sahlpay/graph/SahlPayGraphX.scala
│   └── run_graphx.sh               # Lance via spark-submit (JAR) ou spark-shell
└── rapport/
    └── rapport_template.md         # Trame du rapport PDF (10 pages max)
```

## 2. Versions compatibles & dépendances

| Composant | Version | Remarque |
| :--- | :--- | :--- |
| Apache Spark | `3.5.3` | Standalone (1 Master + 2 Workers) |
| Scala | `2.12.18` | Compatible Spark 3.5 & GraphFrames |
| Java | `17` | Image officielle `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` |
| Hadoop AWS / AWS SDK | `3.3.4` / `1.12.262` | Connecteur S3A pour MinIO |
| Apache Kafka | `3.8.0` (mode KRaft) | Sans ZooKeeper, 3 partitions |
| Spark-Kafka connector | `spark-sql-kafka-0-10_2.12:3.5.3` | Structured Streaming |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` | Table Gold ACID + `DESCRIBE HISTORY` |
| GraphFrames | `0.8.3-spark3.5-s_2.12` | Package spark-packages (+ `scala-logging_2.12:3.9.4`) |
| MinIO | `RELEASE.2024-10-13T13-34-11Z` | Bucket `lake` (ports `9000` API / `9001` Console) |

## 3. Démarrage de l'environnement (Partie 1)

```powershell
# 1. Démarrer toute la stack (build de l'image Spark la première fois)
docker compose up -d --build

# 2. Vérifier l'état des conteneurs et des services
docker compose ps
```

Interfaces Web disponibles :
- **Spark Master UI** : http://localhost:8080 (doit afficher **2 Workers** actifs)
- **Spark Worker 1 / 2** : http://localhost:8081 et http://localhost:8082
- **MinIO Console** : http://localhost:9001 (`minioadmin` / `minioadmin`, bucket `lake`)
- **JupyterLab** : http://localhost:8888
- **Spark Application UI** : http://localhost:4040 (pendant l'exécution d'un job)

## 4. Exécution via Notebooks (VS Code ou JupyterLab) — Recommandé

Les 3 notebooks dans `notebooks/` s'exécutent avec le bouton **Run All / Tout exécuter** en haut de VS Code ou de JupyterLab :

- **Via JupyterLab (Docker, zéro config Spark)** : ouvrez `http://localhost:8888` puis `notebooks/`.
- **Via VS Code connecté au cluster Docker** :
  1. Installez l'extension **Jupyter** dans VS Code.
  2. Ouvrez un fichier `.ipynb` dans `notebooks/`.
  3. Cliquez sur **Select Kernel** (en haut à droite) → **Existing Jupyter Server** → `http://localhost:8888`.
  4. Cliquez sur **Run All** en haut du notebook.

> Note : `01_batch_parties_1_2_3.ipynb` détecte automatiquement s'il tourne dans Docker (`spark://spark-master:7077` + MinIO `s3a://lake`) ou en local (`local[*]` + `./data/`).

## 5. Exécution par scripts (CLI)

### Jalon 1 — Batch (Parties 1, 2 et 3)

```powershell
# (Déjà générés dans data/, régénérables si besoin)
python scripts/generate_merchants.py
python producer.py --mode file --n 50000

# Lancer upload MinIO + Parties 1, 2 et 3
.\scripts\run_batch.ps1
```

Ou individuellement :
```powershell
docker exec sahlpay-jupyter python /workspace/scripts/upload_history_to_minio.py
docker exec sahlpay-jupyter python /workspace/src/part1_cluster_check.py
docker exec sahlpay-jupyter python /workspace/src/part2_rdd_batch.py
docker exec sahlpay-jupyter python /workspace/src/part3_sql_dataframes.py
```

Les métriques et le plan `explain(True)` sont enregistrés dans `metrics/`.

### Jalon 2 — Streaming & Graphes (Parties 4, 5 et 6)

#### Partie 4 : Structured Streaming depuis Kafka
```powershell
# Terminal 1 : producteur Kafka (20 événements/s)
docker exec -it sahlpay-jupyter python /workspace/producer.py --mode kafka --rate 20 --bootstrap-servers kafka:9092 --topic transactions

# Terminal 2 : consumer streaming (console + Bronze JSON + agrégation)
docker exec -it sahlpay-jupyter python /workspace/src/part4_streaming_kafka.py --mode all --starting-offsets earliest

# Option : observer les événements tardifs > 10 min (watermark)
docker exec -it sahlpay-jupyter python /workspace/src/part4_streaming_kafka.py --mode late-monitor --starting-offsets earliest
```

#### Partie 5 : Pipeline de production & Delta Lake
```powershell
# Lancer le pipeline complet (Silver Parquet + Gold Delta + Sliding + Session)
docker exec -it sahlpay-jupyter python /workspace/src/part5_production_pipeline.py

# Vérifier la table Delta Gold et son historique (DESCRIBE HISTORY)
docker exec sahlpay-jupyter python /workspace/src/part5_production_pipeline.py --verify-gold

# Vérifier la reprise après panne (comptages, doublons, derniers offsets checkpointés)
docker exec sahlpay-jupyter python /workspace/src/part5_production_pipeline.py --verify-recovery

# Vérifier les consumer groups côté Kafka
docker exec sahlpay-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

#### Partie 6 : Analyse de graphes (GraphFrames & GraphX)
```powershell
# 6.1 Préparer sommets, arêtes & mapping numérique Long
docker exec sahlpay-jupyter python /workspace/src/part6_graph_prep.py

# 6.2 Analyse GraphFrames (motifs, anomalies, évaluation vérité terrain, PNG)
docker exec sahlpay-jupyter python /workspace/src/part6_graphframes.py

# 6.4 Analyse GraphX en Scala (via spark-shell ou JAR sbt)
docker exec sahlpay-jupyter bash /workspace/graphx-scala/run_graphx.sh

# 6.5 Comparer les degrés GraphFrames vs GraphX
docker exec sahlpay-jupyter python /workspace/src/part6_compare.py
```

Compilation `sbt` optionnelle (si `sbt` est installé) :
```bash
cd graphx-scala && sbt clean package
```

## 5. Commandes de preuves & captures obligatoires

```powershell
# Arborescence complète du Data Lake dans MinIO (Bronze / Silver / Gold)
docker run --rm --network sahlpay-bigdata_sahlpay-net minio/mc:RELEASE.2024-10-08T09-37-26Z `
  /bin/sh -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc ls --recursive local/lake/"

# État du topic Kafka (3 partitions)
docker exec sahlpay-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic transactions
```

## 6. Arrêt propre

```powershell
docker compose down          # Conserve les volumes kafka_data et minio_data
# docker compose down -v     # Supprime aussi les volumes
```
