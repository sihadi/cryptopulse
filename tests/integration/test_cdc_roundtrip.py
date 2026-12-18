"""P1 — CDC Debezium : une écriture dans PostgreSQL arrive dans `cdc.public.*` (EX-02, CAHIER_DES_CHARGES.md 6.3).

`make itest -k cdc`, depuis le conteneur `dev`, socle + order-simulator + connecteur démarrés.
On insère un ordre marqué (statut unique), on le relit dans `cdc.public.orders`, puis on le supprime.
"""

from __future__ import annotations

import json
import os
import time
import uuid

import pytest

from cryptopulse.config import Settings

pytestmark = pytest.mark.cdc

WAIT_SECONDS = 120


def _pg():
    import psycopg

    return psycopg.connect(host=os.environ.get("PGHOST", "postgres"), user=os.environ["POSTGRES_USER"],
                           password=os.environ["POSTGRES_PASSWORD"],
                           dbname=os.environ.get("POSTGRES_DB", "cryptopulse_invest"), autocommit=True)


def _consumer(topic: str):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": Settings().kafka_bootstrap,
                         "group.id": f"itest-cdc-{uuid.uuid4().hex[:8]}", "enable.auto.commit": False})
    meta = consumer.list_topics(topic, timeout=10).topics[topic]
    assert meta.error is None, f"topic {topic} absent : {meta.error}"
    parts = []
    for p in meta.partitions:
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        parts.append(TopicPartition(topic, p, high))
    consumer.assign(parts)
    return consumer


def test_insert_is_captured_in_cdc_topic():
    marker = f"ITEST-{uuid.uuid4().hex[:8]}"
    consumer = _consumer("cdc.public.orders")
    try:
        with _pg() as conn:
            client_id = conn.execute("SELECT min(client_id) FROM public.clients").fetchone()[0]
            assert client_id is not None, "aucun client : order-simulator n'a pas tourné"
            order_id = conn.execute(
                "INSERT INTO public.orders (client_id, symbol, side, qty, price, status) "
                "VALUES (%s, 'BTCUSDT', 'BUY', 0.001, 1, %s) RETURNING order_id", (client_id, marker)).fetchone()[0]
        deadline, found = time.time() + WAIT_SECONDS, None
        while time.time() < deadline and found is None:
            msg = consumer.poll(1.0)
            if msg is None or msg.error() is not None or msg.value() is None:
                continue
            event = json.loads(msg.value())
            if (event.get("after") or {}).get("status") == marker:
                found = (json.loads(msg.key()), event)
        assert found is not None, f"ordre {order_id} absent de cdc.public.orders après {WAIT_SECONDS} s"
        key, event = found
        assert key == {"order_id": order_id}
        assert event["op"] == "c" and event["source"]["table"] == "orders"
        assert event["after"]["qty"] == "0.0010000000"  # décimal en chaîne (decimal.handling.mode=string)
    finally:
        consumer.close()
        with _pg() as conn:
            conn.execute("DELETE FROM public.orders WHERE status = %s", (marker,))


def test_snapshot_contains_clients():
    """Le snapshot initial publie les clients existants (lecture depuis le début du topic)."""
    from confluent_kafka import Consumer

    consumer = Consumer({"bootstrap.servers": Settings().kafka_bootstrap, "auto.offset.reset": "earliest",
                         "group.id": f"itest-cdc-{uuid.uuid4().hex[:8]}", "enable.auto.commit": False})
    consumer.subscribe(["cdc.public.clients"])
    try:
        deadline = time.time() + WAIT_SECONDS
        while time.time() < deadline:
            msg = consumer.poll(1.0)
            if msg is not None and msg.error() is None and msg.value() is not None:
                event = json.loads(msg.value())
                assert event["op"] in {"r", "c", "u"} and "client_id" in event["after"]
                return
        pytest.fail("cdc.public.clients vide")
    finally:
        consumer.close()
