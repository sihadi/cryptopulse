"""Production Kafka commune à la passerelle WebSocket et au repli REST.

`acks=all` + `enable.idempotence=true` (CAHIER_DES_CHARGES.md 6.1) : pas de doublon ni de perte côté producteur, même en
cas de nouvel essai réseau. Clé = symbol (ordre garanti par symbole dans une partition).
"""

from __future__ import annotations

import logging
import os

from cryptopulse.envelope import to_kafka, topic_for

log = logging.getLogger(__name__)


class KafkaSink:
    def __init__(self, bootstrap: str | None = None, producer=None):
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer({
                "bootstrap.servers": bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 20,
                "compression.type": "lz4",
                "client.id": os.environ.get("HOSTNAME", "ingestion"),
            })
        self.producer = producer

    def send(self, envelope: dict) -> str:
        """Publie une enveloppe sur son topic ; retourne le topic."""
        from ingestion.ws_gateway import metrics

        topic = topic_for(envelope["asset_class"], envelope["event_type"], envelope["source"])
        key, value = to_kafka(envelope)
        source = envelope["source"]

        def on_delivery(err, _msg):
            if err is not None:
                metrics.ERRORS.labels(source).inc()
                log.error("livraison Kafka échouée (%s) : %s", topic, err)

        self.producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
        self.producer.poll(0)  # déclenche les callbacks de livraison
        metrics.EVENTS.labels(source, envelope["source_type"], topic).inc()
        metrics.mark_event(source)
        return topic

    def flush(self, timeout: float = 10.0) -> int:
        return self.producer.flush(timeout)
