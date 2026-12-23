"""Lambda — réconciliation speed / batch d'un jour dans `gold.ohlcv_1m` (CAHIER_DES_CHARGES.md 6.9 ; EX-08).

1. bougies batch du jour `ds` = `transforms.gold_market.ohlcv_1m` sur `silver.trades` (archives chargées par
   `silver_batch.py`), pour les marchés couverts par les archives (Binance spot) ;
2. bougies speed du même jour = lignes `layer_source='speed'` de `gold.ohlcv_1m` ;
3. rapport par (symbole, plateforme) → `gold.reconciliation_report` ;
4. MERGE : les lignes batch remplacent les lignes speed (et comblent les minutes manquantes).

    python spark/jobs/gold_reconcile.py --day 2026-12-18
"""

from __future__ import annotations

import argparse
import os
import uuid
from datetime import date, timedelta

from pyspark.sql import functions as F

from cryptopulse.audit import pipeline_run
from cryptopulse.config import BATCH_CONF, get_spark
from cryptopulse.delta_io import upsert
from cryptopulse.transforms.gold_market import OHLCV_KEYS, ohlcv_1m, reconciliation_report

OHLCV, REPORT = "gold.ohlcv_1m", "gold.reconciliation_report"
BATCH_MARKETS = {"exchange": "binance", "market": "spot"}  # ce que couvrent les archives Binance
OHLCV_SCHEMA = (
    "symbol string, exchange string, asset_class string, minute timestamp, open double, high double, "
    "low double, close double, volume double, quote_volume double, trades bigint, vwap double, "
    "taker_buy_ratio double, layer_source string, _gold_ts timestamp, _pipeline_run_id string"
)


def day_range(day: date):
    """Bornes [day, day + 1[ en colonnes timestamp."""
    return F.lit(f"{day:%Y-%m-%d} 00:00:00").cast("timestamp"), F.lit(f"{day + timedelta(days=1)} 00:00:00").cast(
        "timestamp")


def day_prune(day: date, col: str = "t.minute") -> str:
    """Prédicat SQL sur la cible d'un MERGE : ne relire que les fichiers du jour."""
    return f"{col} >= TIMESTAMP'{day}' AND {col} < TIMESTAMP'{day + timedelta(days=1)}'"


def run(spark, day: date, run_id: str, symbols: list[str]) -> dict:
    start, end = day_range(day)
    trades = spark.table("silver.trades").where(
        (F.col("event_date") == F.lit(day)) & (F.col("exchange") == BATCH_MARKETS["exchange"])
        & (F.col("market") == BATCH_MARKETS["market"]) & F.col("symbol").isin(*symbols))
    batch = ohlcv_1m(trades, "batch", run_id).persist()
    try:
        # Première installation sans flux : `gold.ohlcv_1m` n'existe pas encore, le speed layer est vide.
        speed_all = spark.table(OHLCV) if spark.catalog.tableExists(OHLCV) else spark.createDataFrame([], OHLCV_SCHEMA)
        speed = speed_all.where((F.col("minute") >= start) & (F.col("minute") < end)
                                & (F.col("layer_source") == "speed")).join(
            batch.select("symbol", "exchange").distinct(), ["symbol", "exchange"])
        n_speed = speed.count()
        report = reconciliation_report(speed, batch, day, run_id)
        report_exists = spark.catalog.tableExists(REPORT) and spark.table(REPORT).where(
            F.col("day") == F.lit(day)).limit(1).count() > 0
        if n_speed or not report_exists:  # rejouer le jour après le MERGE ne doit pas effacer le rapport d'origine
            upsert(spark, REPORT, report, ["day", "symbol", "exchange"])
        upsert(spark, OHLCV, batch, OHLCV_KEYS, prune=day_prune(day))
        out = {"batch_minutes": batch.count(), "speed_minutes": n_speed}
    finally:
        batch.unpersist()
    print(f"[gold_reconcile] {day} {out}", flush=True)
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--day", required=True, type=date.fromisoformat)
    ap.add_argument("--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT", "PAXGUSDT"])
    args = ap.parse_args(argv)
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"gold_reconcile-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-gold-reconcile", extra_conf=BATCH_CONF)
    with pipeline_run(spark, "gold_reconcile", run_id, args.day) as details:
        details["result"] = run(spark, args.day, run_id, args.symbols)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
