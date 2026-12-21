"""P4 — transformations Gold : bougies, indicateurs, sessions, transversal or, liquidations, VaR, réconciliation."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import functions as F

from cryptopulse.transforms.gold_cross_asset import cross_pdf, liquidations_1m
from cryptopulse.transforms.gold_market import indicators_pdf, market_session, ohlcv_1m, reconciliation_report
from cryptopulse.transforms.gold_risk import client_risk, daily_returns, risk_history

M0 = datetime(2026, 12, 18, 10, 0)
TRADE_SCHEMA = "symbol string, exchange string, asset_class string, trade_id string, price double, qty double, " \
               "quote_qty double, side string, event_ts timestamp"


def test_ohlcv_open_close_follow_time_order(spark_local):
    rows = [("BTCUSDT", "binance", "crypto", str(i), p, q, p * q, s, M0 + timedelta(seconds=sec))
            for i, (p, q, s, sec) in enumerate([(101.0, 1.0, "SELL", 30), (100.0, 2.0, "BUY", 5),
                                                (104.0, 1.0, "BUY", 50), (99.0, 4.0, "SELL", 20)])]
    bar = ohlcv_1m(spark_local.createDataFrame(rows, TRADE_SCHEMA), "batch", "r").first()
    assert (bar.open, bar.high, bar.low, bar.close) == (100.0, 104.0, 99.0, 104.0)
    assert bar.volume == 8.0 and bar.trades == 4 and bar.minute == M0
    assert bar.vwap == pytest.approx((101 + 200 + 104 + 396) / 8)
    assert bar.taker_buy_ratio == pytest.approx(3 / 8)


def test_indicators_pdf_bounds_and_past_only():
    n = 80
    close = 100 + np.cumsum(np.where(np.arange(n) % 3 == 0, -0.5, 1.0))
    pdf = pd.DataFrame({"symbol": "BTCUSDT", "exchange": "binance", "asset_class": "crypto",
                        "minute": pd.date_range("2026-12-18", periods=n, freq="min"),
                        "close": close, "high": close + 0.5, "low": close - 0.5})
    out = indicators_pdf(pdf)
    assert out["rsi_14"].dropna().between(0, 100).all() and out["rsi_14"].iloc[:13].isna().all()
    assert out["rv_60"].iloc[:60].isna().all() and out["rv_60"].iloc[-1] > 0
    assert (out["bb_upper"].dropna() >= out["bb_lower"].dropna()).all()
    # fenêtres passées uniquement : modifier le futur ne change pas le passé
    changed = pdf.copy()
    changed.loc[n - 1, ["close", "high", "low"]] = [1e6, 1e6, 1e6]
    pd.testing.assert_frame_equal(indicators_pdf(changed).iloc[: n - 1], out.iloc[: n - 1])


def test_market_session(spark_local):
    ts = ["2026-12-18 03:00:00", "2026-12-18 09:00:00", "2026-12-18 15:00:00", "2026-12-18 22:00:00",
          "2026-12-19 12:00:00"]
    df = spark_local.createDataFrame([(t,) for t in ts], "t string")
    df = df.select(market_session(F.col("t").cast("timestamp")))
    assert [r[0] for r in df.collect()] == ["Asie", "Europe", "US", "Nuit", "Week-end"]


def test_cross_pdf_forward_fills_spot_and_premiums():
    pdf = pd.DataFrame({"minute": pd.date_range("2026-12-18", periods=3, freq="min"),
                        "btc": [77000.0, 77100.0, 77200.0], "btc_coinbase": [77077.0, np.nan, np.nan],
                        "paxg": [3640.0, 3650.0, 3660.0], "xau_spot": [3600.0, np.nan, np.nan],
                        "gold_market_closed": [False, False, False]})
    out = cross_pdf(pdf)
    assert out["xau_spot"].tolist() == [3600.0] * 3
    assert out["paxg_premium_vs_spot"].iloc[2] == pytest.approx(3660 / 3600 - 1)
    assert out["btc_premium_coinbase"].iloc[0] == pytest.approx(0.001)
    assert out["btc_xau_ratio"].iloc[1] == pytest.approx(77100 / 3600)


def test_liquidations_sides_and_cascade(spark_local):
    rows = [("BTCUSDT", "SELL" if i % 2 else "BUY", 1000.0 + i, M0 + timedelta(minutes=i)) for i in range(30)]
    rows.append(("BTCUSDT", "SELL", 500000.0, M0 + timedelta(minutes=30)))
    df = spark_local.createDataFrame(rows, "symbol string, side string, quote_qty double, event_ts timestamp")
    out = {r.minute: r for r in liquidations_1m(df, "batch", "r").collect()}
    assert out[M0 + timedelta(minutes=1)].long_liq_usd == 1001.0 and out[M0].short_liq_usd == 1000.0
    assert out[M0 + timedelta(minutes=30)].cascade_flag and not out[M0 + timedelta(minutes=29)].cascade_flag


def test_client_risk_var_is_loss_quantile(spark_local):
    positions = spark_local.createDataFrame(
        [("a" * 64, "BTCUSDT", 1.0, False), ("b" * 64, "BTCUSDT", 0.1, False), ("b" * 64, "PAXGUSDT", 1.0, False)],
        "client_pseudo_id string, symbol string, qty double, is_deleted boolean")
    prices = spark_local.createDataFrame([("BTCUSDT", 100000.0), ("PAXGUSDT", 4000.0)], "symbol string, price double")
    days = [date(2026, 11, 1) + timedelta(days=i) for i in range(20)]
    rets = spark_local.createDataFrame(
        [("BTCUSDT", d, (-0.10 if i == 3 else 0.01)) for i, d in enumerate(days)]
        + [("PAXGUSDT", d, 0.0) for d in days], "symbol string, day date, ret double")
    risk = {r.client_pseudo_id: r for r in client_risk(positions, prices, rets, date(2026, 12, 18), "r").collect()}
    assert risk["a" * 64].var_95_1d == pytest.approx(10000.0) and risk["a" * 64].rank == 1
    assert risk["b" * 64].var_95_1d == pytest.approx(1000.0) and risk["b" * 64].exposure_usd == pytest.approx(14000)
    assert risk["b" * 64].exposure_by_asset == {"BTCUSDT": 10000.0, "PAXGUSDT": 4000.0}


def test_daily_returns_skip_gaps_and_use_archives(spark_local):
    schema = "symbol string, exchange string, minute timestamp, close double"
    def bar(day, close, exchange="binance"):
        return ("BTCUSDT", exchange, datetime(2026, 11, day, 23, 59), close)
    klines = spark_local.createDataFrame([bar(1, 100.0), bar(2, 110.0), bar(3, 99.0)], schema)
    gold = spark_local.createDataFrame([bar(3, 500.0), bar(20, 200.0), bar(21, 210.0), bar(21, 1.0, "kraken")], schema)
    rets = {r.day.day: r.ret for r in daily_returns(risk_history(gold, klines)).collect()}
    assert rets == {2: pytest.approx(0.10), 3: pytest.approx(-0.10), 21: pytest.approx(0.05)}  # rien pour le 20


def test_reconciliation_report_counts(spark_local):
    schema = "symbol string, exchange string, minute timestamp, close double, volume double, trades long"
    batch = spark_local.createDataFrame(
        [("BTCUSDT", "binance", M0 + timedelta(minutes=i), 100.0 + i, 10.0, 5) for i in range(3)], schema)
    speed = spark_local.createDataFrame(
        [("BTCUSDT", "binance", M0 + timedelta(minutes=i), 100.5 + i, 9.0, 4) for i in range(2)], schema)
    r = reconciliation_report(speed, batch, date(2026, 12, 18), "r").first()
    assert (r.minutes_compared, r.minutes_batch, r.missing_minutes_speed) == (2, 3, 1)
    assert r.close_mae == pytest.approx(0.5)
    assert r.volume_diff_pct == pytest.approx(100 * (18 - 30) / 30)
    assert r.trades_diff_pct == pytest.approx(100 * (8 - 15) / 15)
