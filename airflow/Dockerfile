# Imagen de Airflow 3.4.0 con dbt, Java 17 y Spark 3.5.9.
FROM apache/airflow:3.4.0-python3.12

# ---------- Java y Spark ----------
# Para lanzar spark-submit, Airflow necesita Java y Spark. Se copian de la imagen de Spark del proyecto
# (el contexto "spark" lo define docker-compose.yml), así los jars de Delta, Kafka y S3 y la versión
# de Spark son exactamente los mismos que usa el clúster.
COPY --from=spark --chown=airflow:0 /opt/java/openjdk /opt/java/openjdk
COPY --from=spark --chown=airflow:0 /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark
ENV PATH="${PATH}:${JAVA_HOME}/bin:${SPARK_HOME}/bin"

# ---------- Conector de Spark para Airflow ----------
# Se instala con el archivo de "constraints" de Airflow 3.4.0, que fija versiones compatibles
# para no romper ninguna dependencia de Airflow.
RUN pip install --no-cache-dir "apache-airflow==3.4.0" apache-airflow-providers-apache-spark \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"

# ---------- dbt ----------
# dbt va en su propio entorno virtual: dbt y Airflow comparten muchas librerías de Python,
# y si se instalan juntos las versiones pueden chocar y romper Airflow.
# El build parte de la raíz del repo (ver docker-compose.yml), así usa el mismo requirements.txt que tu .venv.
COPY dbt/requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt
ENV PATH="${PATH}:/home/airflow/dbt-venv/bin"

USER airflow
