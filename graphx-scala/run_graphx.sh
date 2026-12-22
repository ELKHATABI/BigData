#!/usr/bin/env bash
# Exécute l'analyse GraphX en Scala directement dans le conteneur Spark.
# Utilise le JAR sbt s'il est compilé, sinon lance via spark-shell (sans nécessiter sbt).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MASTER="${SPARK_MASTER_URL:-spark://spark-master:7077}"
JAR_PATH="${SCRIPT_DIR}/target/scala-2.12/sahlpay-graphx_2.12-1.0.0.jar"

if [[ -f "${JAR_PATH}" ]]; then
  echo "[INFO] Lancement via spark-submit (${JAR_PATH})..."
  spark-submit \
    --master "${MASTER}" \
    --class ma.sahlpay.graph.SahlPayGraphX \
    "${JAR_PATH}" \
    "$@"
else
  echo "[INFO] JAR sbt absent — exécution via spark-shell..."
  TMP_SCALA="$(mktemp /tmp/sahlpay_graphx_XXXXXX.scala)"
  trap 'rm -f "${TMP_SCALA}"' EXIT
  grep -v '^package ' "${SCRIPT_DIR}/src/main/scala/ma/sahlpay/graph/SahlPayGraphX.scala" > "${TMP_SCALA}"
  printf '\nSahlPayGraphX.main(Array())\nSystem.exit(0)\n' >> "${TMP_SCALA}"
  spark-shell --master "${MASTER}" --name "SahlPay-Part6-GraphX-Shell" -i "${TMP_SCALA}"
fi
