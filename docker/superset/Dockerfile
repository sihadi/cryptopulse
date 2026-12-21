# Superset 6.1.0 + pilotes Trino et PostgreSQL. Contexte de build = racine du dépôt.
ARG SUPERSET_IMAGE=apache/superset:6.1.0
FROM ${SUPERSET_IMAGE}
USER root
RUN uv pip install --no-cache "trino[sqlalchemy]==0.335.0" "psycopg2-binary==2.9.10"
USER superset
COPY docker/superset/superset_config.py /app/pythonpath/superset_config.py
COPY docker/superset/bootstrap.sh docker/superset/import_dashboards.py /app/
