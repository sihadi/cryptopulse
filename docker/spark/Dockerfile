# Image Spark CryptoPulse : Spark 4.2.1 (Scala 2.13, Java 17) + jars Delta / Kafka / S3A / OpenLineage
# + environnement Python 3.12 commun (jobs, tests, CI locale).
ARG SPARK_IMAGE=apache/spark:4.2.1-scala2.13-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

USER root
ARG DELTA_ARTIFACT=io.delta:delta-spark_4.2_2.13:4.4.1
ARG SPARK_KAFKA_ARTIFACT=org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1
ARG OPENLINEAGE_ARTIFACT=io.openlineage:openlineage-spark_2.13:1.55.0
ARG POSTGRES_JDBC_ARTIFACT=org.postgresql:postgresql:42.7.7

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates make git \
 && rm -rf /var/lib/apt/lists/*

# 1) hadoop-aws doit avoir EXACTEMENT la version du Hadoop embarqué (CAHIER_DES_CHARGES.md 2.1.3) :
#    on la lit dans hadoop-client-api-*.jar puis on résout tous les jars via Ivy (spark-submit --packages).
COPY docker/spark/install_jars.py /tmp/install_jars.py
RUN HADOOP_VERSION=$(ls /opt/spark/jars/hadoop-client-api-*.jar | sed -E 's/.*hadoop-client-api-(.*)\.jar/\1/') \
 && echo "Hadoop embarqué : ${HADOOP_VERSION}" \
 && echo "${HADOOP_VERSION}" > /opt/spark/HADOOP_VERSION \
 && echo "" > /tmp/noop.py \
 && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy \
      --packages "${DELTA_ARTIFACT},${SPARK_KAFKA_ARTIFACT},${OPENLINEAGE_ARTIFACT},${POSTGRES_JDBC_ARTIFACT},org.apache.hadoop:hadoop-aws:${HADOOP_VERSION}" \
      /tmp/noop.py \
 && python3 /tmp/install_jars.py /tmp/ivy/jars /opt/spark/jars \
 && rm -rf /tmp/ivy /tmp/noop.py /tmp/install_jars.py

# 2) Python 3.12 (exigé par la stack) dans un venv, quel que soit le Python de l'image de base.
COPY --from=ghcr.io/astral-sh/uv:0.8.0 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python VIRTUAL_ENV=/opt/venv
RUN uv python install 3.12 && uv venv --python 3.12 /opt/venv
ENV PATH=/opt/venv/bin:/opt/spark/bin:${PATH} \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    PYTHONPATH=/opt/spark/python:/opt/cryptopulse \
    SPARK_HOME=/opt/spark

COPY docker/spark/requirements.txt /tmp/requirements.txt
RUN PY4J=$(ls /opt/spark/python/lib/py4j-*.zip) \
 && uv pip install --python /opt/venv/bin/python -r /tmp/requirements.txt \
 && uv pip install --python /opt/venv/bin/python --no-deps delta-spark==4.4.1 \
 && echo "/opt/spark/python" > /opt/venv/lib/python3.12/site-packages/spark.pth \
 && echo "${PY4J}" >> /opt/venv/lib/python3.12/site-packages/spark.pth \
 && rm /tmp/requirements.txt

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
RUN mkdir -p /opt/cryptopulse /opt/spark/work /opt/spark/logs \
 && chown -R spark:spark /opt/cryptopulse /opt/spark/work /opt/spark/logs /opt/venv

WORKDIR /opt/cryptopulse
USER spark
