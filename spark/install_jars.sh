#!/usr/bin/env bash
# Résout des coordonnées Maven via Ivy (spark-submit --packages) et copie dans
# /opt/spark/jars uniquement les jars absents (Spark fournit déjà les siens).
set -euo pipefail
PKGS="$1"
IVY=/tmp/ivy
echo 'print("resolved")' > /tmp/noop.py
for i in 1 2 3 4 5; do
  /opt/spark/bin/spark-submit --master 'local[1]' --conf spark.jars.ivy=$IVY \
      --packages "$PKGS" /tmp/noop.py && break
  echo "résolution Maven échouée (essai $i), nouvel essai…"; sleep 10
done
for j in $IVY/jars/*.jar; do
  base=$(basename "$j")
  name=${base#*_}                       # ivy : <groupId>_<artifact>-<version>.jar
  art=$(echo "$name" | sed -E 's/-[0-9][^-]*(-[A-Za-z0-9.]+)?\.jar$//')
  if ls /opt/spark/jars/"$art"-[0-9]*.jar >/dev/null 2>&1; then
    echo "déjà fourni par Spark : $name"
  else
    cp "$j" /opt/spark/jars/"$name"; echo "ajouté : $name"
  fi
done
rm -rf $IVY /tmp/noop.py
