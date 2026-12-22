#!/usr/bin/env bash
# Lance l'analyse GraphX (Scala) dans le conteneur jupyter, sur le cluster Spark.
#
#   docker compose exec jupyter bash graphx/run_graphx.sh                 # sur le cluster (2 coeurs)
#   docker compose exec -e MASTER=local[2] jupyter bash graphx/run_graphx.sh   # si le cluster est occupe
#
# Le cluster a 4 coeurs : si le pipeline streaming (2 coeurs) et un notebook (2 coeurs) tournent deja,
# une 3e application attend des ressources indefiniment. Dans ce cas utiliser MASTER=local[2].
set -euo pipefail
cd "$(dirname "$0")"

MASTER="${MASTER:-${SPARK_MASTER_URL:-spark://spark-master:7077}}"
CONF=(--master "$MASTER" --name "SahlPay-Partie6-GraphX"
      --conf spark.sql.session.timeZone=UTC
      --conf spark.sql.shuffle.partitions=8
      --conf spark.cores.max=2)

if [[ "${SAHLPAY_LOCAL:-0}" != "1" ]]; then
  CONF+=(--conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0
         --conf spark.executor.memory=1g
         --conf spark.hadoop.fs.s3a.endpoint="${MINIO_ENDPOINT:-http://minio:9000}"
         --conf spark.hadoop.fs.s3a.access.key="${MINIO_ROOT_USER:-minioadmin}"
         --conf spark.hadoop.fs.s3a.secret.key="${MINIO_ROOT_PASSWORD:-minioadmin}"
         --conf spark.hadoop.fs.s3a.path.style.access=true
         --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false
         --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem
         --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider)
fi

echo "spark-shell ${CONF[*]} -i GraphXAnalysis.scala"
exec spark-shell "${CONF[@]}" -i GraphXAnalysis.scala
