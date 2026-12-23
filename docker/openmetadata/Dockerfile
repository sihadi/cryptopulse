# CryptoPulse — image d'ingestion OpenMetadata (P8).
# Installe openmetadata-ingestion 2.1.0.1 et expose le binaire `metadata` pour lancer
# les workflows de gouvernance (governance/openmetadata/ingestion/*.yml).
FROM python:3.12-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        default-libmysqlclient-dev \
        build-essential \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir "openmetadata-ingestion[airflow,kafka,mlflow,postgres,superset,trino]==2.1.0.1"

WORKDIR /opt/cryptopulse
COPY governance/openmetadata /opt/cryptopulse/governance/openmetadata

ENV PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["metadata"]
