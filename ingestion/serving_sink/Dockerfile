# Prix, primes et liquidations en direct : Kafka -> PostgreSQL serving.*. Contexte de build = racine du dépôt.
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY ingestion/serving_sink/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && useradd -u 10001 -m sink
COPY cryptopulse/__init__.py cryptopulse/envelope.py cryptopulse/serving.py /app/cryptopulse/
COPY ingestion/__init__.py /app/ingestion/__init__.py
COPY ingestion/serving_sink /app/ingestion/serving_sink
USER sink
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=5s --start-period=60s --retries=5 \
  CMD python -c "import os,sys,time; sys.exit(0 if time.time() - os.path.getmtime('/tmp/heartbeat') < 60 else 1)"
CMD ["python", "-m", "ingestion.serving_sink.main"]
