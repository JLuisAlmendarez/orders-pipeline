# Imagen de Spark 3.5.9 (Java 17, Python 3) con los jars de Delta, Kafka y S3 ya incluidos.
FROM apache/spark:3.5.9-java17-python3

USER root

# Paquetes que necesita el pipeline. Las versiones deben ser compatibles entre sí:
#   Delta 3.3.x va con Spark 3.5.x; el conector de Kafka lleva la misma versión que Spark;
#   hadoop-aws coincide con el Hadoop que trae Spark 3.5 (3.3.4).
ARG SPARK_PACKAGES="io.delta:delta-spark_2.12:3.3.3,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,org.apache.hadoop:hadoop-aws:3.3.4"

# 1. Spark resuelve los paquetes y sus dependencias (igual que con --packages), una sola vez, al construir.
# 2. Se copian a /opt/spark/jars, donde los ven el driver, los executors y el Thrift Server.
#    Los jars que Spark ya trae (por ejemplo snappy-java o hadoop-client) no se copian, para no duplicar versiones.
RUN set -eux; \
    echo ':quit' | /opt/spark/bin/spark-shell --master 'local[1]' \
        --conf spark.jars.ivy=/tmp/ivy --packages "$SPARK_PACKAGES" > /tmp/resolve.log 2>&1 \
        || (tail -50 /tmp/resolve.log; exit 1); \
    for jar in /tmp/ivy/jars/*.jar; do \
        name=$(basename "$jar"); name=${name#*_}; \
        artifact=$(echo "$name" | sed -E 's/-[0-9][^-]*\.jar$//'); \
        if ls /opt/spark/jars/"$artifact"-[0-9]*.jar > /dev/null 2>&1; then \
            echo "ya incluido en Spark: $artifact"; \
        else \
            cp "$jar" "/opt/spark/jars/$name"; echo "agregado: $name"; \
        fi; \
    done; \
    rm -rf /tmp/ivy /tmp/resolve.log /root/.ivy2

# Carpeta del metastore del Thrift Server (se monta como volumen; dueño "spark" para poder escribir).
RUN mkdir -p /opt/spark/metastore && chown -R spark:spark /opt/spark/metastore

USER spark
