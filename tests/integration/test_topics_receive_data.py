"""P1 — Chaque topic `raw.*` reçoit au moins un message en 60 s (CAHIER_DES_CHARGES.md section 9 ; EX-01).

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
from cryptopulse.envelope import ENVELOPE_FIELDS, RAW_TOPICS

pytestmark = pytest.mark.topics

WAIT_SECONDS = 60
# ws-gateway : Binance spot (trades + book, BTC/ETH/SOL + PAXG), Binance Futures (mark price, liquidations, perps
# XAU/XAG), Coinbase, Kraken, mempool.space. Restent les flux NiFi : raw.crypto.oi, raw.gold.spot, raw.sentiment.
IMPLEMENTED = {
    "raw.crypto.trades", "raw.crypto.book", "raw.crypto.funding", "raw.crypto.liquidations",
    "raw.onchain.btc", "raw.gold.perp", "raw.gold.token",
}


def _first_message(topic: str, timeout: float):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": Settings().kafka_bootstrap,
        "group.id": f"itest-{uuid.uuid4().hex[:8]}",
        "enable.auto.commit": False,
    })
    try:
        meta = consumer.list_topics(topic, timeout=10).topics[topic]
        assert meta.error is None, f"topic {topic} absent : {meta.error}"
        # On ne lit que ce qui arrive APRÈS le début du test (offset de fin de chaque partition).
        parts = []
        for p in meta.partitions:
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            parts.append(TopicPartition(topic, p, high))
        consumer.assign(parts)
        deadline = time.time() + timeout
        while time.time() < deadline:
            msg = consumer.poll(1.0)
            if msg is not None and msg.error() is None:
                return msg
        return None
    finally:
        consumer.close()


@pytest.mark.parametrize("topic", [
    t if t in IMPLEMENTED else pytest.param(t, marks=pytest.mark.xfail(strict=True, reason="source pas encore écrite"))
    for t in RAW_TOPICS
])
def test_topic_receives_data(topic):
    msg = _first_message(topic, WAIT_SECONDS)
    assert msg is not None, f"aucun message sur {topic} en {WAIT_SECONDS} s"
    envelope = json.loads(msg.value())
    assert tuple(envelope) == ENVELOPE_FIELDS
    assert msg.key().decode() == envelope["symbol"]
