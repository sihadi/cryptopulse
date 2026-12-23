"""Chargement manuel des archives mensuelles dans Bronze (CAHIER_DES_CHARGES.md 8.1 ; EX-11, EX-18).

`{"months": 12, "symbols": ["BTCUSDT", "ETHUSDT", "PAXGUSDT"]}` : idempotent, les fichiers déjà valides sont sautés.
"""

from __future__ import annotations

from datetime import datetime

from cryptopulse_common import DEFAULT_ARGS, job

from airflow.sdk import DAG, Param

with DAG(
    dag_id="backfill_history",
    description="Archives Binance des N derniers mois → bronze.batch_*",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "months": Param(12, type="integer", minimum=1, maximum=72),
        "symbols": Param(["BTCUSDT", "ETHUSDT", "PAXGUSDT"], type="array", minItems=1,
                         items={"type": "string", "pattern": "^[A-Z0-9]{5,12}$"}),
    },
    tags=["cryptopulse", "batch"],
    doc_md=__doc__,
) as dag:
    (job("download_history", "python scripts/download_history.py --months {{ params.months }} "
                             "--datasets binance_spot_trades --symbols {{ params.symbols | join(' ') }}")
     >> job("bronze_batch", "python spark/jobs/bronze_batch.py --datasets binance_spot_trades"))
