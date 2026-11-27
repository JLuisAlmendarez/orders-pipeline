# Imagen oficial de Spark 3.5.9 con Java 17 y Python 3.
FROM apache/spark:3.5.9-java17-python3

USER root

RUN mkdir -p /opt/spark/ivy /opt/spark/metastore \
    && chown -R spark:spark /opt/spark/ivy /opt/spark/metastore
USER spark
