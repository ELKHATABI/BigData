# Lance le Jalon 1 (Parties 1, 2 et 3) dans le conteneur Jupyter/Spark
Write-Host "=== 1. Copie de l'historique vers MinIO ===" -ForegroundColor Cyan
docker exec sahlpay-jupyter python /workspace/scripts/upload_history_to_minio.py

Write-Host "`n=== 2. Partie 1 : Diagnostic du cluster Spark ===" -ForegroundColor Cyan
docker exec sahlpay-jupyter python /workspace/src/part1_cluster_check.py

Write-Host "`n=== 3. Partie 2 : SparkCore (RDD) ===" -ForegroundColor Cyan
docker exec sahlpay-jupyter python /workspace/src/part2_rdd_batch.py

Write-Host "`n=== 4. Partie 3 : Spark SQL & DataFrames ===" -ForegroundColor Cyan
docker exec sahlpay-jupyter python /workspace/src/part3_sql_dataframes.py

Write-Host "`nJalon 1 termine ! Metriques disponibles dans ./metrics/" -ForegroundColor Green
