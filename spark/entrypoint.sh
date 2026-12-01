#!/usr/bin/env bash
# Injecte les secrets (.env) dans la conf Spark au démarrage, puis lance le rôle.
#   spark/entrypoint.sh master | worker | <commande…>
set -euo pipefail
CONF=/opt/spark/conf/spark-defaults.conf
if [ -n "${METASTORE_DB_PASSWORD:-}" ] && ! grep -q ConnectionPassword "$CONF"; then
  echo "spark.hadoop.javax.jdo.option.ConnectionPassword ${METASTORE_DB_PASSWORD}" >> "$CONF"
fi
case "${1:-}" in
  master)
    # Redémarrage automatique des jobs de streaming (ex. AUTOSTART_STREAMS=pipeline)
    # après un redémarrage du conteneur / de Docker. Vide = rien n'est lancé.
    if [ -n "${AUTOSTART_STREAMS:-}" ]; then
      mkdir -p /lakehouse/logs   # volume neuf (nouveau PC) : sinon la redirection échoue et rien ne démarre
      ( sleep "${AUTOSTART_DELAY_S:-45}"
        for j in $AUTOSTART_STREAMS; do /app/bin/stream start "$j"; done ) \
        >> /lakehouse/logs/autostart.log 2>&1 &
    fi
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master \
               --host spark-master --port 7077 --webui-port 8081 ;;
  worker) exec /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker \
               --webui-port 8082 spark://spark-master:7077 ;;
  *)      exec "$@" ;;
esac
