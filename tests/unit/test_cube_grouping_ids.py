"""P4 — cube Spark SQL `spark/sql/cube_market_daily.sql` : CUBE sur 4 dimensions + GROUPING_ID (EX-09)."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import pytest

SQL = Path(__file__).resolve().parents[2] / "spark" / "sql" / "cube_market_daily.sql"
M0 = datetime(2026, 12, 18, 9, 0)  # vendredi 09:00 UTC : session Europe


@pytest.fixture()
def gold_tables(spark_local):
    spark_local.sql("CREATE DATABASE IF NOT EXISTS gold")
    rows = []
    for sym, ex, cls in (("BTCUSDT", "binance", "crypto"), ("BTCUSD", "coinbase", "crypto"),
                         ("PAXGUSDT", "binance", "gold")):
        for i in range(3):
            rows.append((sym, ex, cls, M0 + timedelta(minutes=i), 100.0, 101.0, 1000.0, 10))
    (spark_local.createDataFrame(rows, "symbol string, exchange string, asset_class string, minute timestamp, "
                                 "open double, close double, quote_volume double, trades long")
     .write.mode("overwrite").saveAsTable("gold.ohlcv_1m"))
    (spark_local.createDataFrame([("BTCUSDT", M0, 5000.0, 0.0)],
                                 "symbol string, minute timestamp, long_liq_usd double, short_liq_usd double")
     .write.mode("overwrite").saveAsTable("gold.liquidations_1m"))
    (spark_local.createDataFrame([("BTCUSDT", "binance", M0, "rouge"),
                                  ("BTCUSDT", "binance", M0 + timedelta(minutes=1), "orange")],
                                 "symbol string, exchange string, minute timestamp, alert_level string")
     .write.mode("overwrite").saveAsTable("gold.predictions_vol_shock"))
    (spark_local.createDataFrame([("BTCUSDT", M0, True), ("BTCUSDT", M0 + timedelta(minutes=1), True),
                                  ("PAXGUSDT", M0, False)], "symbol string, minute timestamp, is_anomaly boolean")
     .write.mode("overwrite").saveAsTable("gold.anomalies"))
    yield
    spark_local.sql("DROP DATABASE gold CASCADE")


def test_cube_has_all_grouping_sets_and_totals(spark_local, gold_tables):
    cube = spark_local.sql(SQL.read_text(encoding="utf-8"))
    ids = {r.grouping_id for r in cube.select("grouping_id").distinct().collect()}
    assert ids == set(range(16))  # 2^4 combinaisons de (asset_class, symbol, exchange, market_session)
    total = cube.where("grouping_id = 15").first()
    assert total.asset_class is None and total.symbol is None and total.market_session is None
    assert total.quote_volume_usd == 9000.0 and total.trades == 90 and total.liq_usd == 5000.0
    assert total.shock_alerts == 1 and total.anomalies == 2
    detail = cube.where("grouping_id = 0 AND symbol = 'BTCUSDT'").first()
    assert detail.market_session == "Europe" and detail.return_pct == pytest.approx(100 * (1.01 ** 3 - 1))
    by_class = {r.asset_class: r.quote_volume_usd for r in cube.where("grouping_id = 7").collect()}
    assert by_class == {"crypto": 6000.0, "gold": 3000.0}
