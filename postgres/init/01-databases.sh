#!/bin/bash
# Bases PostgreSQL 17 : cryptopulse_invest (clients, serving, vault, rgpd — schémas ajoutés par phase)
# + métastores des outils. Exécuté une seule fois, au premier démarrage du volume.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-SQL
  CREATE ROLE metastore LOGIN PASSWORD '${METASTORE_DB_PASSWORD}';
  CREATE DATABASE metastore OWNER metastore;
  CREATE DATABASE airflow OWNER ${POSTGRES_USER};
  CREATE DATABASE mlflow OWNER ${POSTGRES_USER};
  CREATE DATABASE superset OWNER ${POSTGRES_USER};
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-SQL
  CREATE SCHEMA IF NOT EXISTS serving;
  CREATE SCHEMA IF NOT EXISTS vault;
  CREATE SCHEMA IF NOT EXISTS ops;
SQL
