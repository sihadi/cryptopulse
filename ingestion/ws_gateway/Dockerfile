# Passerelle d'ingestion temps réel : WebSocket (et repli REST) -> Kafka. Contexte de build = racine du dépôt.
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY ingestion/ws_gateway/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && useradd -u 10001 -m ingest
COPY cryptopulse/__init__.py cryptopulse/envelope.py /app/cryptopulse/
COPY ingestion /app/ingestion
USER ingest
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=5s --start-period=60s --retries=5 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if b'events_total' in urllib.request.urlopen('http://localhost:8000/metrics', timeout=3).read() else 1)"
CMD ["python", "-m", "ingestion.ws_gateway.main"]
