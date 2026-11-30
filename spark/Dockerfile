# Image Spark BlueBuzz : Spark 3.5.10 + Delta 3.3.3 + Kafka + metastore Postgres + GX
# Base officielle : https://hub.docker.com/r/apache/spark
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root
ARG DELTA_VERSION=3.3.3
ARG SPARK_VERSION=3.5.10
ARG POSTGRES_JDBC_VERSION=42.7.15

# 1) Jars : résolution Maven (Ivy) avec dépendances transitives exactes, au build
#    (pas de --packages à l'exécution : démarrage hors-ligne et reproductible)
COPY spark/install_jars.sh /tmp/install_jars.sh
RUN bash /tmp/install_jars.sh \
      "io.delta:delta-spark_2.12:${DELTA_VERSION},org.apache.spark:spark-sql-kafka-0-10_2.12:${SPARK_VERSION},org.postgresql:postgresql:${POSTGRES_JDBC_VERSION}" \
    && rm /tmp/install_jars.sh

# 2) Paquets Python épinglés (pyspark vient de l'image : /opt/spark/python)
COPY spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    && pip install --no-cache-dir --no-deps delta-spark==${DELTA_VERSION} \
    && rm /tmp/requirements.txt

COPY spark/conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY spark/conf/hive-site.xml /opt/spark/conf/hive-site.xml
COPY spark/conf/log4j2.properties /opt/spark/conf/log4j2.properties
COPY spark/entrypoint.sh /opt/bluebuzz-entrypoint.sh

ENV PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYSPARK_PYTHON=python3 PATH=/opt/spark/bin:/opt/spark/sbin:$PATH \
    SPARK_NO_DAEMONIZE=true
RUN ln -sf $(ls /opt/spark/python/lib/py4j-*-src.zip) /opt/spark/python/lib/py4j-src.zip \
    && chmod +x /opt/bluebuzz-entrypoint.sh \
    && mkdir -p /lakehouse /app && chown -R spark:spark /lakehouse /app /opt/spark/conf
WORKDIR /app
USER spark
ENTRYPOINT ["/opt/bluebuzz-entrypoint.sh"]
CMD ["master"]
