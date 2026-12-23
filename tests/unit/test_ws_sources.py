"""P1 — Parseurs des plateformes WebSocket et routage vers les topics raw.* (EX-01).

Messages d'exemple au format documenté par chaque plateforme (champs réduits à ceux utilisés).
"""

import pytest

pytest.importorskip("prometheus_client")

from cryptopulse.envelope import make_event_id, topic_for  # noqa: E402
from ingestion.ws_gateway import binance, binance_futures, coinbase, kraken, mempool  # noqa: E402
from ingestion.ws_gateway.main import SOURCES, as_list, selected_sources  # noqa: E402


def _topic(env):
    return topic_for(env["asset_class"], env["event_type"], env["source"])


@pytest.fixture(autouse=True)
def _reset_book_sampling():
    binance._last_book_ms.clear()


def test_binance_book_is_sampled_per_symbol():
    """Q-22 : au plus un bookTicker par symbole et par seconde, seulement pour les symboles suivis."""
    assert binance._keep_book("BTCUSDT", now=10_000)
    assert not binance._keep_book("BTCUSDT", now=10_500)
    assert binance._keep_book("ETHUSDT", now=10_500)
    assert binance._keep_book("BTCUSDT", now=11_000)
    assert not binance._keep_book("SOLUSDT", now=20_000)  # pas dans BINANCE_BOOK_SYMBOLS par défaut


def test_binance_book_ticker_goes_to_book_topic():
    msg = {"stream": "btcusdt@bookTicker",
           "data": {"u": 105658977281, "s": "BTCUSDT", "b": "45600.1", "B": "1.2", "a": "45600.2", "A": "0.5"}}
    env = binance.parse_ws_message(msg)
    assert env["event_type"] == "book" and _topic(env) == "raw.crypto.book"
    assert env["event_id"] == make_event_id("binance", "BTCUSDT", 105658977281)
    paxg = binance.parse_ws_message({"stream": "paxgusdt@bookTicker", "data": {**msg["data"], "s": "PAXGUSDT"}})
    assert _topic(paxg) == "raw.gold.token"


def test_binance_streams_include_trades_and_book():
    assert "btcusdt@trade" in binance.WS_URLS[0] and "btcusdt@bookTicker" in binance.WS_URLS[0]


@pytest.mark.parametrize("symbol, topic, asset_class", [
    ("BTCUSDT", "raw.crypto.funding", "crypto"),
    ("XAUUSDT", "raw.gold.perp", "gold"),
    ("XAGUSDT", "raw.gold.perp", "silver"),
])
def test_futures_mark_price_routing(symbol, topic, asset_class):
    msg = {"stream": f"{symbol.lower()}@markPrice@1s",
           "data": {"e": "markPriceUpdate", "E": 1797630602000, "s": symbol, "p": "45664.4", "i": "45660.0",
                    "r": "0.0001", "T": 1797638400000}}
    env = binance_futures.parse_ws_message(msg)
    assert (env["event_type"], env["asset_class"], _topic(env)) == ("mark_price", asset_class, topic)
    assert env["event_ts"] == 1797630602000


def test_futures_gold_agg_trade_goes_to_perp():
    msg = {"data": {"e": "aggTrade", "E": 1, "a": 987, "s": "XAUUSDT", "p": "3663.2", "q": "0.5", "T": 1797630602123}}
    env = binance_futures.parse_ws_message(msg)
    assert (env["event_type"], _topic(env), env["event_ts"]) == ("trade", "raw.gold.perp", 1797630602123)
    assert env["event_id"] == make_event_id("binance_futures", "XAUUSDT", 987)


def test_futures_liquidation_goes_to_liquidations_even_for_metals():
    order = {"s": "XAUUSDT", "S": "SELL", "q": "2", "p": "3600", "ap": "3601.5", "X": "FILLED", "T": 1797630602999}
    env = binance_futures.parse_ws_message({"data": {"e": "forceOrder", "E": 1797630603000, "o": order}})
    assert (env["event_type"], _topic(env), env["event_ts"]) == ("liquidation", "raw.crypto.liquidations",
                                                                 1797630602999)
    btc = binance_futures.parse_ws_message({"data": {"e": "forceOrder", "E": 1, "o": {**order, "s": "BTCUSDT"}}})
    assert _topic(btc) == "raw.crypto.liquidations"


def test_futures_streams_cover_brief():
    url = binance_futures.WS_URLS[0]
    for stream in ("btcusdt@markPrice@1s", "ethusdt@markPrice@1s", "xauusdt@markPrice@1s", "xauusdt@aggTrade",
                   "xagusdt@aggTrade", "!forceOrder@arr"):
        assert stream in url


def test_coinbase_match_normalized_and_routed():
    msg = {"type": "match", "trade_id": 864610876, "product_id": "BTC-USD", "price": "45636.4", "size": "0.01",
           "side": "buy", "time": "2026-12-18T20:30:02.123456Z"}
    env = coinbase.parse_ws_message(msg)
    assert (env["symbol"], _topic(env)) == ("BTCUSD", "raw.crypto.trades")
    assert env["event_ts"] == 1797625802123
    paxg = coinbase.parse_ws_message({**msg, "product_id": "PAXG-USD"})
    assert (paxg["symbol"], _topic(paxg)) == ("PAXGUSD", "raw.gold.token")
    assert coinbase.parse_ws_message({"type": "subscriptions", "channels": []}) is None


def test_kraken_update_yields_one_envelope_per_trade():
    msg = {"channel": "trade", "type": "update", "data": [
        {"symbol": "BTC/USD", "side": "buy", "price": 45643.3, "qty": 0.1, "trade_id": 1, "timestamp":
            "2026-12-18T20:30:02.000000Z"},
        {"symbol": "PAXG/USD", "side": "sell", "price": 3633.4, "qty": 1.0, "trade_id": 7, "timestamp":
            "2026-12-18T20:30:03.000000Z"},
    ]}
    envs = kraken.parse_ws_message(msg)
    assert [(e["symbol"], _topic(e)) for e in envs] == [("BTCUSD", "raw.crypto.trades"),
                                                       ("PAXGUSD", "raw.gold.token")]
    assert kraken.parse_ws_message({"channel": "heartbeat"}) == []


def test_mempool_blocks_and_stats():
    msg = {"blocks": [{"id": "00000000abc", "height": 900000, "timestamp": 1797630000}],
           "mempoolInfo": {"size": 1234}, "fees": {"fastestFee": 1}}
    envs = mempool.parse_ws_message(msg)
    block, stats = envs
    assert (block["event_type"], block["event_ts"], _topic(block)) == ("block", 1797630000000, "raw.onchain.btc")
    assert block["event_id"] == make_event_id("mempool", "BTC", "00000000abc")
    assert stats["event_type"] == "stats" and set(stats["payload"]) == {"mempoolInfo", "fees"}
    assert mempool.parse_ws_message({"pong": True}) == []


def test_gateway_runs_one_coroutine_per_platform():
    assert [s.name for s in SOURCES] == ["binance", "binance_futures", "coinbase", "kraken", "mempool"]
    assert [s.name for s in selected_sources("coinbase, kraken")] == ["coinbase", "kraken"]
    assert len(selected_sources("")) == len(SOURCES)
    assert as_list(None) == [] and as_list({"a": 1}) == [{"a": 1}]
