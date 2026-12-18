# Simulateur de la plateforme d'investissement (clients Faker, ordres au prix Binance réel). Contexte = racine du dépôt.
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY ingestion/order_simulator/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && useradd -u 10001 -m simulator
COPY ingestion/__init__.py /app/ingestion/__init__.py
COPY ingestion/order_simulator /app/ingestion/order_simulator
USER simulator
# Sain = la boucle d'ordres a tourné dans la dernière minute (création initiale des clients : start-period).
HEALTHCHECK --interval=20s --timeout=5s --start-period=600s --retries=5 \
  CMD python -c "import os,sys,time; sys.exit(0 if time.time() - os.path.getmtime('/tmp/heartbeat') < 60 else 1)"
CMD ["python", "-m", "ingestion.order_simulator.main"]
