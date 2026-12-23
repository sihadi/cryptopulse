"""P7 — Affichage en direct : lecture des enveloppes, primes, métriques et provisioning Grafana (EX-14)."""

import json
import re
from pathlib import Path

import yaml

from cryptopulse.envelope import RAW_TOPICS, make_envelope
from cryptopulse.metrics import exposition, push
from cryptopulse.supervision import progress_metrics
from ingestion.serving_sink.state import BTC, XAU, parse_liquidation, parse_price, premiums

ROOT = Path(__file__).resolve().parents[2]
GRAFANA = ROOT / "grafana/provisioning"


def env(source, symbol, event_type, payload, asset_class="crypto"):
    return make_envelope(source=source, source_type="ws", asset_class=asset_class, symbol=symbol,
                         event_type=event_type, event_ts=1_700_000_000_000, native_id=1, payload=payload)


def test_prices_from_every_source():
    assert parse_price(env("binance", "BTCUSDT", "trade", {"p": "100.5"})) == (BTC, "crypto", 100.5, 1_700_000_000.0)
    assert parse_price(env("binance_futures", "XAUUSDT", "trade", {"p": "4000"}, "gold"))[0][1] == "perp"
    assert parse_price(env("coinbase", "BTC-USD", "trade", {"price": "101"}))[0] == ("coinbase", "spot", "BTCUSD")
    assert parse_price(env("gold_api", "XAU", "spot", {"price": 4000.0}, "gold"))[0] == XAU


def test_invalid_prices_are_ignored():
    for bad in ("-1", "0", "abc", None, "nan", "inf"):
        assert parse_price(env("binance", "BTCUSDT", "trade", {"p": bad})) is None
    assert parse_price(env("binance", "BTCUSDT", "book", {"b": "1"})) is None


def test_liquidation_uses_average_price():
    order = {"S": "SELL", "ap": "10", "p": "9", "q": "3"}
    assert parse_liquidation(env("binance_futures", "BTCUSDT", "liquidation", {"o": order}))[3:] == ("SELL", 10, 3, 30)
    order["ap"] = "0"
    assert parse_liquidation(env("binance_futures", "BTCUSDT", "liquidation", {"o": order}))[4] == 9
    assert parse_liquidation(env("binance_futures", "BTCUSDT", "liquidation", {"o": {**order, "S": "?"}})) is None


def test_coin_margined_liquidations_count_contracts():
    order = {"S": "SELL", "ap": "44490", "q": "403"}  # 403 contrats de 100 USD, pas 403 bitcoins
    for symbol, usd in (("BTCUSD_PERP", 40300), ("ETHUSD_270326", 4030), ("BTCUSD1", 44490 * 403)):
        assert parse_liquidation(env("binance_futures", symbol, "liquidation", {"o": order}))[-1] == usd


def test_premiums_need_recent_quotes_on_both_sides():
    last = {BTC: ("crypto", 100.0, 1000.0), ("coinbase", "spot", "BTCUSD"): ("crypto", 101.0, 1000.0),
            ("binance", "spot", "PAXGUSDT"): ("gold", 4040.0, 1000.0), XAU: ("gold", 4000.0, 700.0)}
    assert set(premiums(last, 1010.0)) == {"btc_premium_coinbase"}  # or spot trop ancien
    last[XAU] = ("gold", 4000.0, 1000.0)
    assert abs(premiums(last, 1010.0)["paxg_premium_vs_spot"] - 0.01) < 1e-12


def test_metrics_format(monkeypatch):
    assert exposition({"a": 1}, {"q": "x"}) == 'a{q="x"} 1.0\n'
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    assert push("job", "a 1\n") is False
    progress = {"name": "bronze", "timestamp": "2026-12-21T00:00:00.000Z", "numInputRows": 5, "batchDuration": 1500,
                "sources": [{"metrics": {"maxOffsetsBehindLatest": "42"}}]}
    body = progress_metrics("bronze-stream", [progress, {**progress, "name": "silver", "sources": []}], 1.0)
    assert body.count("stream_kafka_lag{") == 1 and "stream_batch_duration_seconds" in body and "} 42.0\n" in body


def test_grafana_provisioning_is_consistent():
    sources = yaml.safe_load((GRAFANA / "datasources/cryptopulse.yml").read_text("utf-8"))
    uids = {d["uid"] for d in sources["datasources"]}
    dashboards = [json.loads(p.read_text("utf-8")) for p in (GRAFANA / "dashboards/json").glob("*.json")]
    assert len(dashboards) == 2
    for panel in (p for d in dashboards for p in d["panels"]):
        assert panel["datasource"]["uid"] in uids, panel["title"]
    business = next(d for d in dashboards if d["uid"] == "marches-temps-reel")
    assert business["refresh"] == "5s"
    rules = yaml.safe_load((GRAFANA / "alerting/cryptopulse.yml").read_text("utf-8"))["groups"][0]["rules"]
    assert {"source-muette", "or-spot-muet", "lag-kafka", "quarantaine", "choc-volatilite"} <= {r["uid"] for r in rules}
    assert all(r["data"][0]["datasourceUid"] in uids for r in rules)
    silent_gold = next(r for r in rules if r["uid"] == "or-spot-muet")
    assert "or vector(0)" in silent_gold["data"][0]["model"]["expr"]  # aucune cotation reçue = alerte, pas « Normal »


def test_sink_reads_existing_topics():
    source = (ROOT / "ingestion/serving_sink/main.py").read_text("utf-8")
    assert set(re.findall(r'"(raw\.[a-z.]+)"', source)) <= set(RAW_TOPICS)
