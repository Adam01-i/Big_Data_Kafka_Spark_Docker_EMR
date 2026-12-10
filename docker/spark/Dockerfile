# syntax=docker/dockerfile:1
# Image unique pour Spark Master, Workers, job streaming et producteur (même Python/Spark/XGBoost
# partout => pas de PYTHON_VERSION_MISMATCH entre driver et executors).
# Cible "jupyter" : ajoute JupyterLab au-dessus (build context = racine du projet).
FROM python:3.11-slim-bookworm AS spark

ARG SPARK_VERSION=3.5.8
ARG SCALA_VERSION=2.12
# Versions des dépendances du connecteur Kafka pour Spark 3.5.x
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps tini ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java

ENV JAVA_HOME=/usr/lib/jvm/java

COPY docker/spark/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir --timeout 300 --retries 10 \
    -r /tmp/requirements-spark.txt \
    "pyspark==${SPARK_VERSION}"

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}" \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH=/app \
    PYTHONUNBUFFERED=1

# Connecteur Kafka pré-installé dans les JARs (pas de téléchargement --packages à l'exécution).
# curl -f : le build échoue explicitement si une version n'existe pas sur Maven Central.
RUN set -eux; cd "${SPARK_HOME}/jars"; M=https://repo1.maven.org/maven2; \
    curl -fSLO "$M/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar"; \
    curl -fSLO "$M/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar"; \
    curl -fSLO "$M/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar"; \
    curl -fSLO "$M/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar"; \
    ls -1 | grep -E 'kafka|commons-pool2'

COPY docker/spark/spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf

WORKDIR /app
ENTRYPOINT ["tini", "--"]
CMD ["bash"]

# ---------------------------------------------------------------------------
FROM spark AS jupyter
RUN pip install --no-cache-dir jupyterlab==4.2.5 ipykernel==6.29.5 matplotlib==3.8.4
EXPOSE 8888
WORKDIR /app/notebooks
