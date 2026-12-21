#!/bin/bash
# Prépare Superset (base, compte admin, 4 tableaux de bord) puis lance le serveur : aucune action manuelle.
set -euo pipefail
superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname CryptoPulse \
  --email admin@cryptopulse.local --password "$SUPERSET_ADMIN_PASSWORD" || true
superset init
for zip in /opt/dashboards/*.zip; do
  superset import-dashboards -p "$zip" -u admin && echo "[superset] importé : $(basename "$zip")"
done
exec gunicorn --bind 0.0.0.0:8088 --workers 1 --worker-class gthread --threads 8 --timeout 180 \
  --access-logfile - "superset.app:create_app()"
