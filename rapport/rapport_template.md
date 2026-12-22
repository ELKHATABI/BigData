# Rapport de Projet — Écosystème Big Data 2 : SahlPay.ma

**Filière** : 5ème année EMSI — Année universitaire 2026–2027  
**Binôme** : `<Nom Prénom 1>` & `<Nom Prénom 2>`  
**Dépôt Git** : `<URL du dépôt>`

---

## 1. Partie 1 — Mise en place du cluster et positionnement Spark

### 1.1 Architecture déployée
Le cluster est déployé via `docker-compose.yml` et regroupe :
- **Apache Kafka 3.8.0 (mode KRaft)** : bus d'événements distribué avec le topic `transactions` (3 partitions), sans dépendance ZooKeeper.
- **Apache Spark 3.5.3 (Standalone)** : 1 Master (`spark://spark-master:7077`) et 2 Workers (2 cœurs / 2 Go RAM chacun).
- **MinIO** : stockage objet compatible S3 hébergeant le bucket `lake` structuré en couches Bronze, Silver, Gold et Checkpoints.
- **JupyterLab** : environnement interactif PySpark connecté au Master.

> `[CAPTURE 1 : Spark Master UI (http://localhost:8080) affichant les 2 Workers actifs + Console MinIO avec le bucket lake]`

### 1.2 Rôles des composants Spark dans notre déploiement
- **Driver** : processus exécutant la fonction `main()` (dans `sahlpay-jupyter`). Il héberge la `SparkSession`, construit le graphe d'exécution (DAG), découpe les jobs en *stages* et *tasks*, puis collecte les résultats finaux.
- **Cluster Manager (Spark Standalone Master)** : alloue et supervise les ressources (cœurs CPU et mémoire) des deux Workers auprès des applications.
- **Executors** : processus JVM lancés sur `spark-worker-1` et `spark-worker-2` chargés d'exécuter les tâches sur les partitions de données et de mettre en cache les RDD/DataFrames.
- **SparkContext (`sc`)** : point d'entrée bas niveau créé par la `SparkSession`. Il maintient la connexion au Master, négocie les Executors et coordonne l'envoi des tâches (`sc.defaultParallelism` = 4 cœurs cumulés).

### 1.3 Deux limites de MapReduce/Hadoop corrigées par Spark
1. **Écritures disque intermédiaires systématiques** : MapReduce écrit le résultat de chaque étape Map et Reduce sur HDFS. Pour un pipeline multi-étapes (parsing → filtrage → agrégations → jointure `merchants` → détection de motifs), cela génère de lourdes entrées/sorties. Spark conserve les données intermédiaires en mémoire via son moteur DAG.
2. **Absence de streaming faible latence unifié** : MapReduce est conçu uniquement pour le batch. Pour suivre en quasi temps réel les paiements et taux de rejet de SahlPay.ma, Spark fournit **Structured Streaming**, **Spark SQL** et **GraphX** sur un moteur distribué unique.

---

## 2. Partie 2 — Traitement batch avec SparkCore (RDD)

- Source : `transactions_history.jsonl` (~51 112 événements générés avec `producer.py --mode file --n 50000`, incluant ~5 % de retards, ~2 % de doublons et les scénarios de fraude).
- Opérations : `sc.textFile()`, `map(json.loads)`, `filter(status == "COMPLETED")`, `reduceByKey` et `aggregateByKey` en **un seul passage** (`(somme, nombre)`), `takeOrdered(5)` pour le top 5 commerçants.

> `[TABLEAU : Montant total et montant moyen par ville + Top 5 commerçants — copier depuis la sortie de src/part2_rdd_batch.py]`

> `[CAPTURE 2 : DAG et stages Spark UI (Partie 2) + extrait toDebugString()]`

### Analyse théorique : lazy vs actions, shuffle & tolérance aux pannes
- **Transformations (lazy)** : `textFile`, `map`, `filter`, `reduceByKey`, `aggregateByKey`, `mapValues` ne déclenchent aucun calcul immédiat ; elles construisent le graphe de lineage.
- **Actions** : `count`, `collect`, `takeOrdered` matérialisent le plan et soumettent un job au DAG Scheduler.
- **Shuffle provoqué par `reduceByKey`** : contrairement à `groupByKey`, `reduceByKey` effectue une pré-agrégation locale (*combine*) sur chaque partition avant de redistribuer les clés sur le réseau entre les partitions/stages. Cela crée une frontière de *stage* (dépendance *wide*), mais réduit fortement le volume transféré.
- **Tolérance aux pannes via le lineage** : en cas de perte d'un Executor ou d'une partition, Spark n'a pas besoin de dupliquer toute la donnée en mémoire : il relit les partitions sources affectées et rejoue uniquement la chaîne de transformations enregistrée dans le lineage.

---

## 3. Partie 3 — Spark SQL et DataFrames

> `[TABLEAU : Comparaison des temps d'exécution Partie 2 (RDD) vs Partie 3 (DataFrame, SQL, UDF vs when/otherwise)]`

> `[CAPTURE 3 : Sortie de explain(True) sur la jointure P2M ↔ merchants + DAG Spark UI Partie 3 + fichiers Parquet partitionnés par city dans MinIO]`

### 3.1 UDF Python vs expression native `when/otherwise`
L'expression native `when/otherwise` est exécutée directement dans la JVM par le moteur **Catalyst/Tungsten** (génération de bytecode, format binaire off-heap). À l'inverse, une UDF Python est une « boîte noire » : Spark doit sérialiser chaque ligne vers un processus Python externe, exécuter la fonction, puis désérialiser le résultat — ce qui pénalise fortement les performances.

### 3.2 Analyse du plan d'exécution (`explain(True)`)
- **Plan logique analysé / optimisé** : Catalyst applique le *predicate pushdown* (`status = 'COMPLETED'`, `type = 'P2M'`), le *column pruning* et le réordonnancement des filtres avant la jointure.
- **Stratégie de jointure physique** : la table `merchants` (300 lignes, < 10 Mo) étant très petite, Spark choisit une **`BroadcastHashJoin`** (diffusion de `merchants` sur tous les Executors sans shuffle des transactions). Si `merchants` dépassait le seuil `autoBroadcastJoinThreshold`, Spark utiliserait un `SortMergeJoin`.

### 3.3 Comparaison RDD vs DataFrame vs Dataset
| Critère | RDD | DataFrame | Dataset (Scala/Java) |
| :--- | :--- | :--- | :--- |
| Typage | Statique (objet JVM/Python) | Dynamique (schéma `StructType`) | Statique + schéma |
| Optimisation Catalyst | Non | Oui | Oui |
| Gestion mémoire Tungsten | Non | Oui (off-heap binaire) | Oui |
| Usage recommandé | Logique bas niveau non structurée | Analytics SQL / ETL / PySpark | Applications typées Scala/Java |

---

## 4. Partie 4 — Structured Streaming depuis Kafka

> `[CAPTURE 4 : Sink console montrant plusieurs micro-batches successifs + fichiers JSON dans lake/bronze/transactions_raw/]`

### 4.1 Modèle conceptuel, modes d'exécution et modes de sortie
- **Modèle `source → transformation → sink` (table infinie)** : le flux Kafka est modélisé comme une table à laquelle de nouvelles lignes sont continuellement ajoutées. Chaque micro-batch applique les transformations de manière incrémentale.
- **Micro-batch (`trigger(processingTime=...)`) vs Continu (`trigger(continuous=...)`)** : le micro-batch regroupe les événements par intervalles (latence ~100 ms à quelques secondes, supporte agrégations/watermarks/Delta Lake). Le mode continu vise une latence milliseconde, mais ne supporte que des opérations *stateless* simples.
- **Modes de sortie** :
  - `append` : écrit uniquement les nouvelles lignes définitives (non modifiables).
  - `update` : écrit uniquement les lignes ajoutées ou modifiées lors du micro-batch.
  - `complete` : réécrit la totalité de la table de résultat agrégée à chaque micro-batch.

### 4.2 Watermark de 10 minutes et événement en retard de 15 minutes
> `[EXEMPLE TIRÉ DE VOS LOGS (mode late-monitor) : tx_id, event_time, kafka_ingest_ts, retard mesuré en minutes et statut DROPPED_BY_10MIN_WATERMARK]`

Avec un watermark de 10 minutes, Spark suit `max(event_time) - 10 min`. Un événement arrivant avec 15 minutes de retard par rapport au temps maximal déjà observé est considéré comme trop tardif pour les fenêtres déjà fermées et est donc écarté afin de borner la taille de l'état conservé en mémoire.

---

## 5. Partie 5 — Pipeline de production Spark–Kafka

> `[CAPTURE 5 : mc ls --recursive local/lake/ (Bronze / Silver / Gold)]`  
> `[CAPTURE 6 : DESCRIBE HISTORY sur lake/gold/kpi_city_10min/]`  
> `[CAPTURE 7 : kafka-consumer-groups.sh --describe + extrait checkpoints/.../offsets + comptage avant/après redémarrage]`

### 5.1 Garantie *exactly-once* de bout en bout
Le pipeline repose sur trois piliers complémentaires :
1. **Source rejouable** : Kafka conserve les messages et leurs offsets par partition ; Spark peut relire tout offset en cas de panne.
2. **Checkpoint durable** : Spark enregistre dans `lake/checkpoints/.../offsets/` et `commits/` les plages d'offsets traitées et l'état agrégé (*state store*).
3. **Sink idempotent ou transactionnel** : Delta Lake utilise un journal de transactions ACID (`_delta_log`) qui garantit qu'un même micro-batch ne peut être validé deux fois.

Un **sink console** n'est pas transactionnel ni idempotent : en cas de reprise, les lignes affichées peuvent apparaître en double, il ne convient donc qu'au débogage.

---

## 6. Partie 6 — Analyse de graphes avec GraphX et GraphFrames

### 6.1 Modèle du graphe
- **Sommets (`vertices`)** : `id`, `type` (`wallet`, `device`, `merchant`), `label`, `city`.
- **Arêtes (`edges`)** : `src`, `dst`, `rel` (`USES_DEVICE`, `PAYS`, `TRANSFERS_TO`), `tx_count`, `total_amount`, `avg_amount`.
- **Mapping GraphX** : `vertex_id_map` associe de manière déterministe chaque `id` texte à un `VertexId` (`Long`) unique. Les arêtes orphelines sont exclues avant la construction.

> `[CAPTURE 8 : Motif GraphFrames (appareil partagé / cycle) + résultat GraphX (PageRank & composantes connexes)]`  
> `[CAPTURE 9 : outputs/suspect_subgraph.png — visualisation d'un sous-graphe suspect]`  
> `[TABLEAU : Rapprochement des degrés GraphFrames vs GraphX (0 divergence attendue) + temps d'exécution]`

### 6.2 Seuils de détection, évaluation vérité terrain et limites
| Anomalie | Seuil explicite | TP / Injectés | Faux positifs |
| :--- | :--- | :---: | :---: |
| Appareil partagé (`shared_device`) | `>= 4` comptes distincts / appareil | `<à compléter>` | `<à compléter>` |
| Transfert circulaire (`circular_transfer`) | Cycle dirigé `A→B→C→A` (sommets distincts) | `<à compléter>` | `<à compléter>` |
| Compte collecteur (`collector_account`) | `in_degree >= 15` et montant moy. `<= 60 MAD` | `<à compléter>` | `<à compléter>` |

> **Interprétation conformité** : un score élevé de **centralité** (degré ou PageRank) ou un appareil partagé constitue un **indicateur de structure**, jamais une preuve automatique de fraude (ex. : téléphone familial partagé, commerçant informel, tontine). Toute alerte doit être revue par un analyste conformité.

### 6.3 Versions compatibles & lancement GraphX / GraphFrames
- **Spark** `3.5.3` / **Scala** `2.12.18` / **GraphFrames** `0.8.3-spark3.5-s_2.12` (JAR pré-installé dans `/opt/spark/jars` via `Dockerfile.spark`).
- **Lancement GraphX** : `docker exec sahlpay-jupyter bash /workspace/graphx-scala/run_graphx.sh` (ou `cd graphx-scala && sbt package` puis `spark-submit`).

---

## 7. Conclusion & perspectives
Cette preuve de concept démontre la complémentarité d'une architecture **Kafka + Spark + MinIO/Delta + GraphFrames/GraphX** autour de PostgreSQL sans le surcharger. Pistes d'évolution : tableau de bord conformité (Superset/Grafana sur Trino/DuckDB), alerting en temps réel, et enrichissement par scoring MLlib sur les features de graphe.
