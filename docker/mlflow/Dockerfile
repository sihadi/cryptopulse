# Serveur MLflow 3.18.0 : métadonnées dans PostgreSQL (base mlflow), artefacts dans le bucket S3 mlflow.
# Le serveur relaie les artefacts (--serve-artifacts) : les clients Spark n'ont besoin ni de boto3 ni de clés S3.
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY docker/mlflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && apt-get update \
    && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
EXPOSE 5000
