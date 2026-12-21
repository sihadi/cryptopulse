"""Speed layer — Silver → Gold en continu (CAHIER_DES_CHARGES.md 6.6 ; EX-07, EX-08).

Une requête `foreachBatch` (trigger 30 s) sur `silver.trades` : pour chaque micro-lot, les minutes touchées
(symbole, plateforme, minute) sont recalculées EN ENTIER depuis `silver.trades` (un micro-lot ne contient qu'une
partie des trades d'une minute), avec les mêmes fonctions que le batch (`transforms.gold_market`) ; MERGE dans
`gold.ohlcv_1m` avec `layer_source='speed'` sans jamais remplacer une ligne batch. Les indicateurs des séries
touchées sont recalculés avec 70 min de contexte (fenêtres jusqu'à 60 min) puis seules les minutes touchées sont
écrites. Le transversal crypto × or, les liquidations et le risque sont recalculés par `gold_batch.py` ; les tables
`serving.*` de Grafana sont remplies par `ingestion/serving_sink` et `scoring_stream.py` (Q-51).
"""

from __future__ import annotations

import os
import uuid
from datetime import timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cryptopulse.config import checkpoint_location, get_spark
from cryptopulse.delta_io import upsert
from cryptopulse.supervision import start_watchdog
from cryptopulse.transforms.gold_market import OHLCV_KEYS, indicators_1m, ohlcv_1m

QUERY = "gold_stream"
TRIGGER = os.environ.get("GOLD_TRIGGER", "30 seconds")
CONTEXT_MINUTES = 70


def gold_writer(run_id: str):
    def write(batch: DataFrame, batch_id: int) -> None:
        spark = batch.sparkSession
        touched = batch.select("symbol", "exchange", F.date_trunc("minute", "event_ts").alias("minute")).distinct()
        bounds = touched.agg(F.min("minute").alias("lo"), F.max("minute").alias("hi")).first()
        if bounds.lo is None:
            return
        lo, hi = bounds.lo, bounds.hi + timedelta(minutes=1)
        days = [lo.date() + timedelta(days=i) for i in range((hi.date() - lo.date()).days + 1)]
        trades = spark.table("silver.trades").where(
            F.col("event_date").isin(*days) & (F.col("event_ts") >= F.lit(lo)) & (F.col("event_ts") < F.lit(hi)))
        bars = ohlcv_1m(trades, "speed", run_id).join(touched, OHLCV_KEYS, "left_semi")
        prune = f"t.minute >= TIMESTAMP'{lo:%Y-%m-%d %H:%M:%S}' AND t.minute < TIMESTAMP'{hi:%Y-%m-%d %H:%M:%S}'"
        upsert(spark, "gold.ohlcv_1m", bars, OHLCV_KEYS, protect_batch=True, prune=prune)

        series = touched.select("symbol", "exchange").distinct()
        context = spark.table("gold.ohlcv_1m").where(
            F.col("minute") >= F.lit(lo - timedelta(minutes=CONTEXT_MINUTES))).join(series, ["symbol", "exchange"])
        ind = indicators_1m(context, "speed", run_id).join(touched, OHLCV_KEYS, "left_semi")
        upsert(spark, "gold.indicators_1m", ind, OHLCV_KEYS, protect_batch=True, prune=prune)
        print(f"[gold_stream] batch={batch_id} minutes {lo:%H:%M}→{hi:%H:%M}", flush=True)

    return write


def start(spark, run_id: str):
    """Démarre la requête speed Silver → Gold dans la session donnée (aussi utilisée par `scoring_stream.py`)."""
    query = (spark.readStream.format("delta").option("maxFilesPerTrigger", os.environ.get("GOLD_MAX_FILES", "1000"))
             .option("startingVersion", "latest").table("silver.trades")
             .writeStream.queryName(QUERY).foreachBatch(gold_writer(run_id))
             .option("checkpointLocation", checkpoint_location(QUERY)).trigger(processingTime=TRIGGER).start())
    print(f"[gold_stream] démarré run_id={run_id} silver.trades -> gold.ohlcv_1m, gold.indicators_1m", flush=True)
    return query


def main() -> None:
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"gold_stream-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-gold-stream", extra_conf={
        "spark.cores.max": os.environ.get("STREAM_CORES_MAX", "1"),
        "spark.executor.memory": os.environ.get("STREAM_EXECUTOR_MEMORY", "1g"),
    })
    start(spark, run_id)
    start_watchdog(spark, "gold-stream")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
