"""Lambda — tout le batch layer d'un jour dans UNE session Spark (CAHIER_DES_CHARGES.md 6.8–6.10 ; EX-08, EX-09).

Ordre : archives → Bronze (`bronze_batch`), rejeu du speed layer du jour si demandé (`gold_batch.speed_replay`),
Bronze → Silver (`silver_batch`), réconciliation speed/batch (`gold_reconcile`), Gold batch (`gold_batch`), cube.
Chaque étape reste un job autonome (tâches Airflow, P6) ; les enchaîner ici évite un démarrage de Spark par étape
(plusieurs minutes chacun sur le disque de développement, Q-12).

    python spark/jobs/batch_day.py --day 2026-12-18 --speed-replay
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bronze_batch  # noqa: E402
import cube  # noqa: E402
import gold_batch  # noqa: E402
import gold_reconcile  # noqa: E402
import silver_batch  # noqa: E402

from cryptopulse.config import get_spark  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--day", type=date.fromisoformat, default=datetime.now(UTC).date() - timedelta(days=1))
    ap.add_argument("--speed-replay", action="store_true", help="recalcule le speed layer du jour depuis Bronze")
    ap.add_argument("--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT", "PAXGUSDT"])
    ap.add_argument("--from-step", default=None,
                    help="reprend à cette étape (les précédentes sont idempotentes mais longues), ex. silver_batch")
    args = ap.parse_args(argv)
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"batch_day-{uuid.uuid4().hex[:12]}"
    # Un jour de trades BTC tient en plusieurs millions de lignes : 2 Go de driver en local[2] et 8 partitions de
    # shuffle faisaient échouer le MERGE silver.trades (OutOfMemoryError, Q-38).
    spark = get_spark("cryptopulse-batch-day", extra_conf={
        "spark.driver.memory": os.environ.get("BATCH_DRIVER_MEMORY", "3500m"),
        "spark.sql.shuffle.partitions": os.environ.get("BATCH_SHUFFLE_PARTITIONS", "48"),
    })
    steps = [
        ("bronze_batch", lambda: bronze_batch.run(spark, ["binance_spot_trades"], run_id)),
        *([("speed_replay", lambda: gold_batch.speed_replay(spark, args.day, run_id))] if args.speed_replay else []),
        ("silver_batch", lambda: silver_batch.run(spark, args.day, run_id)),
        ("gold_reconcile", lambda: gold_reconcile.run(spark, args.day, run_id, args.symbols)),
        ("gold_batch", lambda: gold_batch.run(spark, args.day, run_id)),
        ("cube", lambda: cube.run(spark)),
    ]
    names = [n for n, _ in steps]
    if args.from_step:
        if args.from_step not in names:
            ap.error(f"--from-step : étape inconnue {args.from_step!r} ({', '.join(names)})")
        steps = steps[names.index(args.from_step):]
    for name, step in steps:
        t0 = time.time()
        step()
        print(f"[batch_day] {args.day} étape {name} terminée en {time.time() - t0:.0f} s", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
