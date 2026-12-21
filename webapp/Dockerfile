# Application web CryptoPulse. Contexte de build = racine du dépôt.
FROM python:3.12-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY webapp/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && useradd -u 10001 -m web && mkdir /data && chown web /data
COPY webapp /app/webapp
USER web
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=5s --start-period=120s --start-interval=3s --retries=5 \
  CMD python -S -c "import urllib.request as u; u.urlopen('http://localhost:8000/healthz', timeout=4)"
CMD ["uvicorn", "webapp.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
