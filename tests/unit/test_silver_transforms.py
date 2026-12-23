"""P3 — Transformations Silver (EX-04, EX-17, EX-19) : typage, côté taker, PII absentes. Spark local, ANSI actif."""

import json
import secrets
from datetime import UTC, date, datetime

from pyspark.sql import functions as F

from cryptopulse.envelope import make_envelope
from cryptopulse.privacy import pseudonym
from cryptopulse.transforms import silver as S
from cryptopulse.transforms.bronze import KEYS_SCHEMA, cdc_columns, encrypt_cdc_pii, kafka_to_bronze

TS = 1797674400000  # 2026-12-19 10:00:00 UTC
KAFKA_TS = datetime(2026, 12, 19, 10, 0, 1, tzinfo=UTC)
KAFKA_SCHEMA = "key binary, value binary, topic string, partition int, offset long, timestamp timestamp"


def _env(source, symbol, event_type, native_id, payload, asset_class="crypto", ts=TS):
    return make_envelope(source=source, source_type="ws", asset_class=asset_class, symbol=symbol,
                         event_type=event_type, event_ts=ts, native_id=native_id, payload=payload)


def _bronze(spark, envelopes):
    rows = [(e["symbol"].encode(), json.dumps(e).encode(), "raw.test", 0, i, KAFKA_TS) for i, e in enumerate(envelopes)]
    return kafka_to_bronze(spark.createDataFrame(rows, KAFKA_SCHEMA), "bronze-run")


def test_trades_normalize_every_exchange(spark_local):
    envs = [
        _env("binance", "BTCUSDT", "trade", 1,
             {"s": "BTCUSDT", "t": 1, "p": "77000.5", "q": "0.1", "T": TS, "m": True}),
        _env("binance", "BTCUSDT", "trade", 2, {"id": 2, "price": "77001", "qty": "0.2", "quoteQty": "15400.2",
                                                "time": TS + 200, "isBuyerMaker": False}, ts=TS + 200),
        _env("coinbase", "BTCUSD", "trade", 9, {"trade_id": 9, "price": "77010", "size": "0.3", "side": "buy"}),
        _env("kraken", "BTCUSD", "trade", 5, {"trade_id": 5, "price": 77020.0, "qty": 0.4, "side": "sell"}),
        _env("binance_futures", "XAUUSDT", "trade", 7, {"a": 7, "s": "XAUUSDT", "p": "3650", "q": "1", "m": False},
             asset_class="gold"),
    ]
    rows = {(r.exchange, r.trade_id): r for r in S.trades(_bronze(spark_local, envs), "silver-run").collect()}
    b1, b2 = rows[("binance", "1")], rows[("binance", "2")]
    assert b1.side == "SELL" and b1.price == 77000.5 and b1.market == "spot"  # m=true : acheteur maker → vente taker
    assert b2.side == "BUY" and b2.quote_qty == 15400.2
    assert b2.ret_1s_abs is not None and abs(b2.ret_1s_abs - (77001 / 77000.5 - 1)) < 1e-12
    assert rows[("coinbase", "9")].side == "SELL"  # Coinbase : side = côté du maker
    assert rows[("kraken", "5")].side == "SELL" and rows[("kraken", "5")].qty == 0.4
    gold = rows[("binance", "7")]
    assert gold.market == "perp" and gold.asset_class == "gold" and gold.side == "BUY"
    assert all(r._pipeline_run_id == "silver-run" and r.raw for r in rows.values())


def test_unparseable_values_become_null_not_errors(spark_local):
    env = _env("binance", "BTCUSDT", "trade", 3, {"t": 3, "p": "pas-un-prix", "q": "0.1", "m": "?"})
    row = S.trades(_bronze(spark_local, [env]), "r").collect()[0]
    assert row.price is None and row.side is None and row.quote_qty is None


def test_other_market_tables(spark_local):
    envs = [
        _env("binance", "BTCUSDT", "book", 11,
             {"u": 11, "s": "BTCUSDT", "b": "77000", "B": "1", "a": "77001", "A": "2"}),
        _env("binance_futures", "BTCUSDT", "mark_price", "mark|1",
             {"e": "markPriceUpdate", "s": "BTCUSDT", "p": "77005", "i": "77003", "r": "0.0001", "T": TS + 3600000}),
        _env("binance_futures", "ETHUSDT", "liquidation", "liq|1",
             {"e": "forceOrder", "o": {"s": "ETHUSDT", "S": "SELL", "q": "2", "p": "2900", "ap": "2895", "T": TS}}),
        _env("binance_futures", "BTCUSD_PERP", "liquidation", "liq|2",
             {"e": "forceOrder", "o": {"s": "BTCUSD_PERP", "S": "SELL", "q": "403", "p": "44490", "T": TS}}),
        _env("gold_api", "XAU", "spot", "x", {"name": "Gold", "price": 3657.75, "symbol": "XAU"}, asset_class="gold"),
        make_envelope(source="alternative_me", source_type="rest", asset_class="sentiment", symbol="FNG",
                      event_type="fng", event_ts=TS, native_id="f",
                      payload={"data": [{"value": "12", "value_classification": "Extreme Fear"}]}),
    ]
    bronze = _bronze(spark_local, envs)
    book = S.book_ticks(bronze, "r").collect()[0]
    assert (book.bid, book.ask, book.ask_qty) == (77000.0, 77001.0, 2.0)
    fund = S.funding(bronze, "r").collect()[0]
    assert fund.funding_rate == 0.0001 and fund.index_price == 77003.0
    liq = {r.symbol: r for r in S.liquidations(bronze, "r").collect()}
    eth = liq["ETHUSDT"]
    assert eth.side == "SELL" and eth.price == 2895.0 and eth.quote_qty == 5790.0
    assert liq["BTCUSD_PERP"].quote_qty == 40300.0  # quantité en contrats de 100 USD
    spot = S.gold_spot(bronze, "r").collect()[0]
    assert spot.price == 3657.75 and spot.source == "gold_api"
    assert spot.market_closed is True  # TS = samedi 19/12/2026 10:00 UTC : or spot fermé
    fng = S.sentiment(bronze, "r").collect()[0]
    assert fng.fng_value == 12 and fng.day == date(2026, 12, 19)


def test_market_closed_weekend(spark_local):
    df = spark_local.createDataFrame(
        [(datetime(2026, 12, 18, 20, 59, tzinfo=UTC),), (datetime(2026, 12, 18, 21, 0, tzinfo=UTC),),
         (datetime(2026, 12, 19, 12, 0, tzinfo=UTC),), (datetime(2026, 12, 20, 21, 59, tzinfo=UTC),),
         (datetime(2026, 12, 20, 22, 0, tzinfo=UTC),)], "ts timestamp")
    got = [r.c for r in df.select(S.market_closed(F.col("ts")).alias("c")).collect()]
    assert got == [False, True, True, True, False]


def _cdc(spark, key):
    after = {"client_id": 42, "full_name": "Jeanne Martin", "email": "jeanne@example.org", "phone": "+33 6",
             "birth_date": 7305, "country": "FR", "risk_profile": "balanced",  # 1990-01-01
             "created_at": "2026-12-19T10:00:00Z", "updated_at": "2026-12-19T10:00:00Z"}
    msg = lambda a, op: json.dumps({"before": None, "after": a, "op": op, "ts_ms": TS, "source": {"table": "clients"}})  # noqa: E731
    order = {"order_id": 1, "client_id": 42, "symbol": "BTCUSDT", "side": "BUY", "qty": "0.1", "price": "77000",
             "status": "FILLED", "created_at": "2026-12-19T10:00:00Z"}
    rows = [(b"42", msg(after, "r").encode(), "cdc.public.clients", 0, 0, KAFKA_TS),
            (b"1", json.dumps({"before": None, "after": order, "op": "c", "ts_ms": TS}).encode(),
             "cdc.public.orders", 0, 1, KAFKA_TS)]
    keys = spark.createDataFrame([(42, key)], KEYS_SCHEMA)
    return cdc_columns(spark.createDataFrame(rows, KAFKA_SCHEMA)), keys


def test_clients_have_no_pii_and_age_band(spark_local):
    key = secrets.token_bytes(32)
    raw_cdc, keys = _cdc(spark_local, key)
    bronze_cdc = encrypt_cdc_pii(raw_cdc, keys, "bronze-run")
    out = S.clients(bronze_cdc, keys, "secret", "silver-run")
    assert not {"full_name", "email", "phone", "birth_date", "client_id"} & set(out.columns)
    row = out.collect()[0]
    assert row.client_pseudo_id == pseudonym(42, "secret") and row.age_band == "30-39" and row.country == "FR"
    assert row.raw is None and row.is_deleted is False
    order = S.orders(bronze_cdc, "secret", "silver-run").collect()[0]
    assert order.client_pseudo_id == row.client_pseudo_id and str(order.price) == "77000.0000000000"


def test_latest_per_key_keeps_newest(spark_local):
    df = spark_local.createDataFrame(
        [("a", datetime(2026, 1, 1, tzinfo=UTC), 0, 1, "old"), ("a", datetime(2026, 1, 2, tzinfo=UTC), 0, 2, "new")],
        "k string, event_ts timestamp, _kafka_partition int, _kafka_offset long, v string")
    assert [r.v for r in S.latest_per_key(df, ("k",)).collect()] == ["new"]
