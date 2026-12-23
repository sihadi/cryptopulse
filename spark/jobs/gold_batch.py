"""Gold batch d'un jour + rejeu du speed layer (CAHIER_DES_CHARGES.md 6.6, 6.8, 6.11 ; EX-07, EX-08).

- `speed_replay(ds)` : recalcule les bougies SPEED du jour depuis `bronze.market_events` avec exactement le
  chemin du flux (`transforms.silver.trades` → même suite GX → `transforms.gold_market.ohlcv_1m`), sans
  remplacer une ligne batch. Sert quand `silver_stream` / `gold_stream` ne tournaient pas ce jour-là (Q-38) ;
- `run(ds)` : après `gold_reconcile.py`, recalcule pour le jour les indicateurs, le transversal crypto × or,
  les liquidations par minute et le risque clients (VaR 95 % 1 jour, top 20), avec la veille comme contexte.

    python spark/jobs/gold_batch.py --day 2026-12-18 [--speed-replay]
"""

from __future__ import annotations

import argparse
import os
import uuid
from datetime import date, timedelta

from pyspark.sql import functions as F

from cryptopulse.audit import pipeline_run
from cryptopulse.config import BATCH_CONF, get_spark, table_location
from cryptopulse.delta_io import upsert
from cryptopulse.quality import validate
from cryptopulse.transforms import silver as S
from cryptopulse.transforms.gold_cross_asset import cross_asset_1m, liquidations_1m
from cryptopulse.transforms.gold_market import OHLCV_KEYS, indicators_1m, ohlcv_1m, ohlcv_from_klines
from cryptopulse.transforms.gold_risk import client_risk, daily_returns, last_prices, risk_history

OHLCV = "gold.ohlcv_1m"
KLINES = "bronze.batch_binance_klines"  # 250 jours de rendements pour la VaR (Q-52)


def _in_day(col: str, day: date):
    return (F.col(col) >= F.lit(f"{day} 00:00:00").cast("timestamp")) & (
        F.col(col) < F.lit(f"{day + timedelta(days=1)} 00:00:00").cast("timestamp"))


def _prune(day: date, col: str = "t.minute") -> str:
    return f"{col} >= TIMESTAMP'{day}' AND {col} < TIMESTAMP'{day + timedelta(days=1)}'"


def speed_replay(spark, day: date, run_id: str) -> int:
    bronze = spark.table("bronze.market_events").where(
        F.col("ingest_date").between(F.lit(day), F.lit(day + timedelta(days=1))) & (F.col("event_type") == "trade"))
    trades = S.trades(bronze, run_id).where(_in_day("event_ts", day)).dropDuplicates(["event_id"]).persist()
    try:
        good = validate(trades, "trades", run_id).good
        bars = ohlcv_1m(good, "speed", run_id)
        upsert(spark, OHLCV, bars, OHLCV_KEYS, protect_batch=True, prune=_prune(day))
        n = spark.table(OHLCV).where(_in_day("minute", day) & (F.col("layer_source") == "speed")).count()
    finally:
        trades.unpersist()
    print(f"[gold_batch] {day} rejeu speed : {n} bougies speed", flush=True)
    return n


def _silver(spark, table: str, day: date):
    """Table Silver sur [veille, jour] (contexte des fenêtres) ; None si elle n'existe pas encore."""
    if not spark.catalog.tableExists(f"silver.{table}"):
        return None
    return spark.table(f"silver.{table}").where(F.col("event_date").between(F.lit(day - timedelta(days=1)),
                                                                           F.lit(day)))


def run(spark, day: date, run_id: str) -> dict[str, int]:
    out: dict[str, int] = {}
    context = spark.table(OHLCV).where(_in_day("minute", day - timedelta(days=1)) | _in_day("minute", day)).persist()
    try:
        ind = indicators_1m(context, "batch", run_id).where(_in_day("minute", day))
        upsert(spark, "gold.indicators_1m", ind, OHLCV_KEYS, prune=_prune(day))
        out["indicators"] = spark.table("gold.indicators_1m").where(_in_day("minute", day)).count()

        gold_spot = _silver(spark, "gold_spot", day)
        if gold_spot is None:
            gold_spot = spark.createDataFrame([], "symbol string, price double, event_ts timestamp")
        cross = cross_asset_1m(context, gold_spot, "batch", run_id).where(_in_day("minute", day))
        upsert(spark, "gold.cross_asset_1m", cross, ["minute"], prune=_prune(day))
        out["cross_asset"] = spark.table("gold.cross_asset_1m").where(_in_day("minute", day)).count()

        liqs = _silver(spark, "liquidations", day)
        if liqs is not None:
            upsert(spark, "gold.liquidations_1m", liquidations_1m(liqs, "batch", run_id).where(_in_day("minute", day)),
                   ["symbol", "minute"], prune=_prune(day))
            out["liquidations"] = spark.table("gold.liquidations_1m").where(_in_day("minute", day)).count()

        if spark.catalog.tableExists("silver.positions"):
            end = F.lit(f"{day + timedelta(days=1)} 00:00:00").cast("timestamp")
            gold = spark.table(OHLCV).where(F.col("minute") < end)
            klines = (ohlcv_from_klines(spark.table(KLINES), run_id).where(F.col("minute") < end)
                      if spark.catalog.tableExists(KLINES) else None)
            risk = client_risk(spark.table("silver.positions"), last_prices(gold),
                               daily_returns(risk_history(gold, klines)), day, run_id)
            if spark.catalog.tableExists("gold.client_risk"):  # top 20 du jour remplacé en bloc
                (risk.write.format("delta").mode("overwrite").option("replaceWhere", f"day = DATE'{day}'")
                 .saveAsTable("gold.client_risk"))
            else:
                (risk.write.format("delta").partitionBy("day")
                 .option("path", table_location("gold", "client_risk")).saveAsTable("gold.client_risk"))
            out["client_risk"] = spark.table("gold.client_risk").where(F.col("day") == F.lit(day)).count()
    finally:
        context.unpersist()
    print(f"[gold_batch] {day} {out}", flush=True)
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--day", required=True, type=date.fromisoformat)
    ap.add_argument("--speed-replay", action="store_true", help="rejoue le speed layer du jour avant tout")
    args = ap.parse_args(argv)
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"gold_batch-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-gold-batch", extra_conf=BATCH_CONF)
    with pipeline_run(spark, "gold_batch", run_id, args.day) as details:
        if args.speed_replay:
            speed_replay(spark, args.day, run_id)
        details["result"] = run(spark, args.day, run_id)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
