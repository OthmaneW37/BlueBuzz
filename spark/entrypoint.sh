#!/usr/bin/env bash
# Injecte les secrets (.env) dans la conf Spark au démarrage, puis lance le rôle.
#   spark/entrypoint.sh master | worker | <commande…>
set -euo pipefail
CONF=/opt/spark/conf/spark-defaults.conf
if [ -n "${METASTORE_DB_PASSWORD:-}" ] && ! grep -q ConnectionPassword "$CONF"; then
  echo "spark.hadoop.javax.jdo.option.ConnectionPassword ${METASTORE_DB_PASSWORD}" >> "$CONF"
fi
case "${1:-}" in
  master) exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master \
               --host spark-master --port 7077 --webui-port 8081 ;;
  worker) exec /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker \
               --webui-port 8082 spark://spark-master:7077 ;;
  *)      exec "$@" ;;
esac
