"""Batch layer — archives Bronze → Silver pour un jour (CAHIER_DES_CHARGES.md 6.8 ; EX-04, EX-06, EX-08).

Mêmes fonctions que le flux : `transforms.silver.trades_from_archive` produit le schéma de `transforms.silver.trades`
(même `event_id` qu'en direct), puis même suite Great Expectations et même MERGE insert-only sur `event_id` que
`silver_stream.py` : un trade reçu en direct ET lu dans l'archive n'existe qu'une fois dans `silver.trades`.
Quarantaine et `ops.dq_results` : ajouts idempotents par jour (rejouer le jour n'écrit pas deux fois).

    python spark/jobs/silver_batch.py --day 2026-12-18
"""

from __future__ import annotations

import argparse
import os
import shutil
import tempfile
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date

from pyspark.sql import functions as F

from cryptopulse.audit import pipeline_run
from cryptopulse.config import BATCH_CONF, get_spark
from cryptopulse.delta_io import append_once, merge_insert_only
from cryptopulse.quality import DQ_RESULTS_SCHEMA, validate
from cryptopulse.transforms import silver as S

QUARANTINE, DQ_RESULTS = "silver.quarantine", "ops.dq_results"
MAX_QUARANTINE_RATE = 0.05  # CAHIER_DES_CHARGES.md 6 : au-delà, le DAG échoue


def check_quarantine(rows: int, quarantined: int, limit: float = MAX_QUARANTINE_RATE) -> None:
    """Échec si le lot est vide (archive absente de Bronze) ou si plus de `limit` des lignes sont en quarantaine."""
    if rows == 0:
        raise RuntimeError("aucune ligne d'archive pour ce jour")
    if quarantined / rows > limit:
        raise RuntimeError(f"quarantaine {quarantined}/{rows} = {quarantined / rows:.1%} > {limit:.0%}")


def day_archives(spark, day: date):
    """Lignes Bronze des archives du jour, par chemins exacts : Delta ne lit que les fichiers utiles (Q-50)."""
    bronze = spark.table("bronze.batch_binance_trades")
    names = [r[0] for r in bronze.select("_source_file").distinct().collect()]
    return bronze.where(F.col("_source_file").isin([n for n in names if n.endswith(f"-{day:%Y-%m-%d}.zip")]))


@contextmanager
def staged(spark, df, key: str = "event_id") -> Iterator:
    """`df` sans doublon de `key`, matérialisé en Parquet temporaire. Un `persist()` du lot prenait la mémoire du MERGE,
    et dédoublonner systématiquement triait des millions de lignes complètes pour rien (Q-50)."""
    local = tempfile.mkdtemp(prefix="silver_batch_") if spark.sparkContext.master.startswith("local") else None
    path = f"file://{local}/lot" if local else f"s3a://checkpoints/staging/{uuid.uuid4().hex}"
    try:
        df.write.parquet(path)
        lot = spark.read.parquet(path)
        total, distinct = lot.agg(F.count(F.lit(1)), F.countDistinct(key)).first()  # une clé NULL compte comme écart
        yield lot if total == distinct else lot.dropDuplicates([key])
    finally:
        if local:
            shutil.rmtree(local, ignore_errors=True)


def run(spark, day: date, run_id: str) -> dict[str, int]:
    """Trades spot des archives quotidiennes du jour `day` → `silver.trades` ; renvoie les décomptes."""
    parsed = S.trades_from_archive(day_archives(spark, day), run_id).where(F.to_date("event_ts") == F.lit(day))
    with staged(spark, parsed) as trades:
        v = validate(trades, "trades", run_id)
        version = int(f"{day:%Y%m%d}")
        if v.bad_count:
            append_once(v.bad, QUARANTINE, "silver_batch:trades", version)
        append_once(spark.createDataFrame(v.dq_rows, DQ_RESULTS_SCHEMA), DQ_RESULTS, "silver_batch:dq:trades", version)
        merge_insert_only(spark, "trades", v.good)
        out = {"rows": trades.count(), "quarantine": v.bad_count}
    print(f"[silver_batch] {day} silver.trades : {out}", flush=True)
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--day", required=True, type=date.fromisoformat)
    args = ap.parse_args(argv)
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"silver_batch-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-silver-batch", extra_conf=BATCH_CONF)
    with pipeline_run(spark, "silver_batch", run_id, args.day) as details:
        details.update(run(spark, args.day, run_id))
        check_quarantine(details["rows"], details["quarantine"])
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
