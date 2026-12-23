"""P1 — Enveloppe Kafka commune (CAHIER_DES_CHARGES.md 5.1) et liste des topics (EX-01, EX-19)."""

import hashlib
import json
import re
from pathlib import Path

import pytest

from cryptopulse.envelope import (
    CDC_TOPICS,
    ENVELOPE_FIELDS,
    RAW_TOPICS,
    make_envelope,
    make_event_id,
    normalize_symbol,
    to_kafka,
    topic_for,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def _env(**over):
    args = dict(source="binance", source_type="ws", asset_class="crypto", symbol="btcusdt", event_type="trade",
                event_ts=1764590000123, native_id=42, payload={"t": 42}, ingest_ts=1764590000456)
    args.update(over)
    return make_envelope(**args)


@pytest.mark.parametrize("raw, expected", [
    ("BTCUSDT", "BTCUSDT"), ("btcusdt", "BTCUSDT"), ("BTC-USD", "BTCUSD"), ("BTC/USD", "BTCUSD"),
    ("XBT/USD", "BTCUSD"), ("PAXG/USD", "PAXGUSD"),
])
def test_normalize_symbol(raw, expected):
    assert normalize_symbol(raw) == expected


def test_envelope_has_exactly_the_contract_fields():
    env = _env()
    assert tuple(env) == ENVELOPE_FIELDS
    assert env["symbol"] == "BTCUSDT"
    assert env["event_id"] == hashlib.sha1(b"binance|BTCUSDT|42").hexdigest()
    assert env["payload"] == {"t": 42}  # payload intact


def test_event_id_is_deterministic_across_source_types():
    """Le même trade reçu par WS puis par REST a le même event_id (dédoublonnage Silver)."""
    assert _env(source_type="ws")["event_id"] == _env(source_type="rest")["event_id"]
    assert make_event_id("binance", "BTCUSDT", 1) != make_event_id("binance", "BTCUSDT", 2)


@pytest.mark.parametrize("field, value", [("source", "ftx"), ("source_type", "fax"), ("asset_class", "stock"),
                                          ("event_type", "quote")])
def test_envelope_rejects_unknown_values(field, value):
    with pytest.raises(ValueError):
        _env(**{field: value})


def test_to_kafka_key_is_symbol_and_value_is_json():
    key, value = to_kafka(_env())
    assert key == b"BTCUSDT"
    assert json.loads(value)["event_id"] == _env()["event_id"]


def test_topic_routing():
    assert topic_for("crypto", "trade") == "raw.crypto.trades"
    assert topic_for("gold", "trade") == "raw.gold.token"
    assert topic_for("gold", "trade", "binance_futures") == "raw.gold.perp"  # perpétuel XAUUSDT
    assert topic_for("silver", "mark_price", "binance_futures") == "raw.gold.perp"
    assert topic_for("gold", "liquidation", "binance_futures") == "raw.crypto.liquidations"
    assert topic_for("onchain", "block", "mempool") == "raw.onchain.btc"
    with pytest.raises(ValueError):
        topic_for("crypto", "cdc")


def test_create_topics_script_matches_raw_topics():
    script = (REPO_ROOT / "docker/kafka/create-topics.sh").read_text(encoding="utf-8")
    topics = re.search(r'^TOPICS="([^"]+)"', script, re.M).group(1).split()
    assert tuple(topics) == RAW_TOPICS + CDC_TOPICS
    assert "--partitions 3" in script and "retention.ms=604800000" in script
