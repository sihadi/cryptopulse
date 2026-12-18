"""P1 — Chaque topic `raw.*` et `cdc.*` reçoit au moins un message en 60 s (CAHIER_DES_CHARGES.md section 9 ; EX-01).

Exception : `raw.sentiment` (Fear & Greed, publié par NiFi toutes les heures) — on accepte son dernier message
s'il a moins de 2 h (OPEN_QUESTIONS Q-17).

`make itest -k topics`, depuis le conteneur `dev`, socle + ws-gateway démarrés.
Les topics dont la source n'est pas encore écrite sont marqués xfail (strict) : le test devient rouge le jour où
ils reçoivent des données sans qu'on ait retiré le marqueur — la liste ci-dessous reste donc honnête.
"""

from __future__ import annotations

import json
import time
import uuid

import pytest

from cryptopulse.config import Settings
from cryptopulse.envelope import CDC_TOPICS, ENVELOPE_FIELDS, RAW_TOPICS

pytestmark = pytest.mark.topics

WAIT_SECONDS = 60
# ws-gateway : Binance spot (trades + book, BTC/ETH/SOL + PAXG), Binance Futures (mark price, liquidations, perps
# XAU/XAG), Coinbase, Kraken, mempool.space. NiFi (scripts/nifi_flows.py) : raw.crypto.oi, raw.gold.spot, raw.sentiment.
IMPLEMENTED = set(RAW_TOPICS)
# Topics à cadence lente : âge maximal (s) du dernier message accepté.
SLOW_TOPICS = {"raw.sentiment": 2 * 3600}


def _first_message(topic: str, timeout: float, max_age: float | None = None):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": Settings().kafka_bootstrap,
        "group.id": f"itest-{uuid.uuid4().hex[:8]}",
        "enable.auto.commit": False,
    })
    try:
        meta = consumer.list_topics(topic, timeout=10).topics[topic]
        assert meta.error is None, f"topic {topic} absent : {meta.error}"
        # On ne lit que ce qui arrive APRÈS le début du test (offset de fin de chaque partition) ; pour un topic
        # lent, on part du dernier message existant et on vérifie son âge.
        parts = []
        for p in meta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            parts.append(TopicPartition(topic, p, max(low, high - 1) if max_age else high))
        consumer.assign(parts)
        started = time.time()
        deadline = started + timeout
        while time.time() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error() is not None:
                continue
            if max_age is None or msg.timestamp()[1] / 1000 >= started - max_age:
                return msg
        return None
    finally:
        consumer.close()


@pytest.mark.parametrize("topic", [
    t if t in IMPLEMENTED else pytest.param(t, marks=pytest.mark.xfail(strict=True, reason="source pas encore écrite"))
    for t in RAW_TOPICS
])
def test_topic_receives_data(topic):
    msg = _first_message(topic, WAIT_SECONDS, SLOW_TOPICS.get(topic))
    assert msg is not None, f"aucun message sur {topic} en {WAIT_SECONDS} s"
    envelope = json.loads(msg.value())
    assert set(envelope) == set(ENVELOPE_FIELDS)  # l'ordre des champs JSON ne fait pas partie du contrat
    assert msg.key().decode() == envelope["symbol"]


@pytest.mark.parametrize("topic", CDC_TOPICS)
def test_cdc_topic_receives_data(topic):
    """Debezium (format natif, pas l'enveloppe 5.1) : l'order-simulator écrit en continu dans les trois tables."""
    msg = _first_message(topic, WAIT_SECONDS)
    assert msg is not None, f"aucun message sur {topic} en {WAIT_SECONDS} s"
    if msg.value() is not None:  # tombstone après suppression
        assert {"before", "after", "op", "source"} <= set(json.loads(msg.value()))
