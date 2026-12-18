"""Métriques Prometheus de l'ingestion (CAHIER_DES_CHARGES.md 6.1), exposées sur :8000/metrics."""

from __future__ import annotations

import time

from prometheus_client import Counter, Gauge, start_http_server

EVENTS = Counter("events_total", "Événements publiés dans Kafka", ["source", "source_type", "topic"])
RECONNECTS = Counter("ws_reconnects_total", "Reconnexions WebSocket", ["source"])
ERRORS = Counter("produce_errors_total", "Échecs de livraison Kafka", ["source"])
LAST_EVENT_TS = Gauge("last_event_timestamp_seconds", "Horodatage (s) du dernier événement reçu", ["source"])
LAST_EVENT_AGE = Gauge("last_event_age_seconds", "Âge (s) du dernier événement reçu", ["source"])
FALLBACK_ACTIVE = Gauge("rest_fallback_active", "1 si la source est servie par le repli REST", ["source"])


def mark_event(source: str) -> None:
    LAST_EVENT_TS.labels(source).set(time.time())


def refresh_ages() -> None:
    """Met à jour last_event_age_seconds à partir du dernier horodatage connu de chaque source."""
    now = time.time()
    for metric in LAST_EVENT_TS.collect():
        for sample in metric.samples:
            LAST_EVENT_AGE.labels(sample.labels["source"]).set(now - sample.value)


def serve(port: int = 8000) -> None:
    start_http_server(port)
