"""P4 — Lambda : speed et batch produisent les mêmes Silver et Gold à partir des mêmes trades (EX-08).

Les mêmes trades Binance arrivent par les deux chemins :
- speed : enveloppe WebSocket 5.1 → `kafka_to_bronze` → `transforms.silver.trades` ;
- batch : ligne CSV de l'archive quotidienne → `bronze.batch_binance_trades` → `transforms.silver.trades_from_archive`.
Puis la même `transforms.gold_market.ohlcv_1m` / `indicators_1m`. Seule `layer_source` diffère.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

from cryptopulse.archives import line_event_id
from cryptopulse.envelope import make_envelope
from cryptopulse.transforms import silver as S
from cryptopulse.transforms.bronze import BATCH_LINES_SCHEMA, kafka_to_bronze
from cryptopulse.transforms.gold_market import indicators_1m, ohlcv_1m

KAFKA_SCHEMA = "key binary, value binary, topic string, partition int, offset long, timestamp timestamp"
T0 = 1797552000000  # 2026-12-18 00:00:00 UTC (ms)
MINUTES = 40
TS_KAFKA, TS_LOAD = datetime(2026, 12, 18, tzinfo=UTC), datetime(2026, 12, 19, tzinfo=UTC)


def _trades():
    """40 minutes × 3 trades × 2 symboles ; prix et quantités exactement représentables (quote = prix × qté)."""
    out, tid = [], 1000
    for sym, base in (("BTCUSDT", 77000.0), ("PAXGUSDT", 3600.0)):
        for m in range(MINUTES):
            for k in range(3):
                price = base + ((m * 7 + k * 3) % 23) - 11 + 0.5 * k
                qty = (1, 0.5, 0.25)[k]
                out.append((sym, tid, price, qty, T0 + m * 60000 + k * 15000, k == 1))
                tid += 1
    return out


def _speed(spark, trades):
    rows = []
    for i, (sym, tid, price, qty, ms, maker) in enumerate(trades):
        cls = "gold" if sym.startswith("PAXG") else "crypto"
        env = make_envelope(source="binance", source_type="ws", asset_class=cls, symbol=sym,
                            event_type="trade", event_ts=ms, native_id=tid,
                            payload={"e": "trade", "t": tid, "p": f"{price}", "q": f"{qty}", "T": ms, "m": maker})
        rows.append((sym.encode(), json.dumps(env).encode(), "raw.crypto.trades", 0, i, TS_KAFKA))
    return S.trades(kafka_to_bronze(spark.createDataFrame(rows, KAFKA_SCHEMA), "run-b"), "run-s")


def _batch(spark, trades):
    rows = []
    for i, (sym, tid, price, qty, ms, maker) in enumerate(trades, start=1):
        line = f"{tid},{price},{qty},{price * qty},{ms * 1000},{maker},True"  # time en µs (archives depuis 2025)
        rows.append((line_event_id("binance", sym, line), sym, line, "binance_spot_trades", "binance", "file",
                     f"data/landing/binance_spot_trades/{sym}/{sym}-trades-2026-12-18.zip", "sha", i,
                     TS_LOAD, TS_LOAD, "run-bb", date(2026, 12, 19)))
    return S.trades_from_archive(spark.createDataFrame(rows, BATCH_LINES_SCHEMA), "run-s")


def _rows(df, drop=("layer_source", "_gold_ts", "_pipeline_run_id")):
    cols = [c for c in df.columns if c not in drop]
    return sorted(tuple(r) for r in df.select(*cols).collect())


def test_same_event_ids_and_silver_columns(spark_local):
    trades = _trades()
    speed, batch = _speed(spark_local, trades), _batch(spark_local, trades)
    business = [c for c in S.TRADES_COLUMNS if c != "ts_lag_s"] + ["event_id"]
    assert _rows(speed.select(*business), ()) == _rows(batch.select(*business), ())
    assert speed.count() == len(trades)


def test_same_ohlcv_and_indicators(spark_local):
    trades = _trades()
    speed_bars = ohlcv_1m(_speed(spark_local, trades), "speed", "r1")
    batch_bars = ohlcv_1m(_batch(spark_local, trades), "batch", "r2")
    assert speed_bars.count() == 2 * MINUTES
    assert _rows(speed_bars) == _rows(batch_bars)
    assert {r.layer_source for r in speed_bars.collect()} == {"speed"}
    speed_ind = indicators_1m(speed_bars, "speed", "r1")
    batch_ind = indicators_1m(batch_bars, "batch", "r2")
    assert _rows(speed_ind) == _rows(batch_ind)
    last = speed_ind.where("symbol = 'BTCUSDT'").orderBy("minute", ascending=False).first()
    assert last.rsi_14 is not None and 0 <= last.rsi_14 <= 100 and last.macd_signal is not None
