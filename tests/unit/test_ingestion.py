"""P1 — Passerelle WebSocket Binance et repli REST (sans réseau ni Kafka : faux producteur)."""

import json

import pytest

pytest.importorskip("prometheus_client")

from ingestion.kafka_sink import KafkaSink  # noqa: E402
from ingestion.rest_fallback.binance_rest import new_trades, poll_once  # noqa: E402
from ingestion.ws_gateway import binance  # noqa: E402
from ingestion.ws_gateway.main import BACKOFF_MAX, next_backoff, rest_forced  # noqa: E402

WS_TRADE = {"stream": "btcusdt@trade", "data": {"e": "trade", "E": 1764590000200, "s": "BTCUSDT", "t": 5001,
                                                "p": "95000.10", "q": "0.002", "T": 1764590000123, "m": True}}
REST_TRADE = {"id": 5001, "price": "95000.10", "qty": "0.002", "quoteQty": "190.0002", "time": 1764590000123,
              "isBuyerMaker": True, "isBestMatch": True}


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append((topic, key, json.loads(value)))
        on_delivery(None, None)

    def poll(self, _):
        return 0

    def flush(self, _=None):
        return 0


def test_ws_trade_to_envelope():
    env = binance.parse_ws_message(WS_TRADE)
    assert env["symbol"] == "BTCUSDT" and env["event_type"] == "trade" and env["source_type"] == "ws"
    assert env["event_ts"] == 1764590000123  # heure du trade (T), pas celle de l'événement (E)
    assert env["payload"] == WS_TRADE["data"]


def test_ws_non_trade_messages_are_ignored():
    assert binance.parse_ws_message({"result": None, "id": 1}) is None


def test_ws_and_rest_give_same_event_id():
    assert binance.parse_ws_message(WS_TRADE)["event_id"] == binance.parse_rest_trade("BTCUSDT", REST_TRADE)["event_id"]


def test_paxg_is_routed_as_gold():
    env = binance.parse_rest_trade("PAXGUSDT", REST_TRADE)
    assert env["asset_class"] == "gold"
    sink = KafkaSink(producer=FakeProducer())
    assert sink.send(env) == "raw.gold.token"


def test_sink_sends_to_trades_topic_with_symbol_key():
    producer = FakeProducer()
    KafkaSink(producer=producer).send(binance.parse_ws_message(WS_TRADE))
    topic, key, value = producer.sent[0]
    assert (topic, key) == ("raw.crypto.trades", b"BTCUSDT")
    assert value["payload"]["t"] == 5001


def test_rest_only_new_trades_in_order():
    trades = [{"id": 3}, {"id": 1}, {"id": 2}]
    assert [t["id"] for t in new_trades(trades, None)] == [1, 2, 3]
    assert [t["id"] for t in new_trades(trades, 2)] == [3]


def test_rest_poll_once_publishes_and_advances_cursor():
    class Resp:
        def raise_for_status(self):
            pass

        def json(self):
            return [REST_TRADE, {**REST_TRADE, "id": 5002}]

    class Session:
        def get(self, *_a, **_k):
            return Resp()

    producer = FakeProducer()
    last = poll_once(Session(), KafkaSink(producer=producer), "BTCUSDT", 5001)
    assert last == 5002 and len(producer.sent) == 1


def test_backoff_is_exponential_and_capped():
    b, seen = 1.0, []
    for _ in range(8):
        seen.append(b)
        b = next_backoff(b)
    assert seen[:5] == [1.0, 2.0, 4.0, 8.0, 16.0] and max(seen) == BACKOFF_MAX


def test_rest_fallback_flag(monkeypatch):
    monkeypatch.delenv("USE_REST_FALLBACK", raising=False)
    assert not rest_forced("binance")
    monkeypatch.setenv("USE_REST_FALLBACK_BINANCE", "true")
    assert rest_forced("binance")
