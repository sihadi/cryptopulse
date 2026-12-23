"""Chaîne batch quotidienne de bout en bout (CAHIER_DES_CHARGES.md 8.1 ; EX-08, EX-11).

check_sources → batch_bronze → silver → gold → ml → serve → governance, à 02:15 UTC pour le jour précédent.
`ds` est le jour traité (intervalle de données classique) : `airflow dags test cryptopulse_end_to_end 2026-12-20`
traite le 20 décembre, comme l'exécution planifiée du 21 à 02:15.
"""

from __future__ import annotations

import sys
from datetime import date, datetime, timedelta

from cryptopulse_common import DEFAULT_ARGS, job, on_deadline

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, DeadlineAlert, DeadlineReference, SyncCallback, TaskGroup

AFTER_BRANCH = "none_failed_min_one_success"


def deadline(argv: list[str]) -> DeadlineAlert | None:
    """Alerte à 2 h, sauf sous `airflow dags test` : Airflow 3.4.0 y plante à la fin d'un run réussi (Q-48)."""
    if argv[1:3] == ["dags", "test"]:
        return None
    return DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=2),
        callback=SyncCallback(on_deadline, kwargs={"text": "cryptopulse_end_to_end dépasse 2 h"}),
    )


def choose_training(ds: str, dag_run=None, **_) -> str:
    """Entraînement le dimanche (run lancé le dimanche, donc jour traité = samedi) ou si `conf.train` est vrai."""
    runs_on_sunday = (date.fromisoformat(ds) + timedelta(days=1)).isoweekday() == 7
    forced = bool(((dag_run.conf if dag_run else None) or {}).get("train"))
    return "ml.features" if runs_on_sunday or forced else "ml.skip_training"


def choose_promotion(ti, **_) -> str:
    verdict = ti.xcom_pull(task_ids="ml.evaluate_vs_champion")
    if verdict not in ("promote", "keep"):
        raise ValueError(f"verdict inattendu de ml/promote.py : {verdict!r}")
    return "ml.promote_champion" if verdict == "promote" else "ml.keep_champion"


with DAG(
    dag_id="cryptopulse_end_to_end",
    description="Archives du jour → Bronze → Silver → Gold réconcilié → cube → ML → contrôles",
    schedule=CronDataIntervalTimetable("15 2 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 18),
    catchup=True,
    max_active_runs=1,
    max_active_tasks=1,  # une seule session Spark à la fois (portable 16 Go)
    default_args=DEFAULT_ARGS,
    deadline=deadline(sys.argv),
    tags=["cryptopulse", "batch"],
    doc_md=__doc__,
) as dag:
    with TaskGroup("check_sources") as check_sources:
        (job("test_sources", "python scripts/test_sources.py")
         >> job("enough_sources", "python scripts/dag_checks.py sources"))

    with TaskGroup("batch_bronze") as batch_bronze:
        (job("download_day", "python scripts/download_history.py --day {{ ds }}")
         >> job("bronze_batch", "python spark/jobs/bronze_batch.py --datasets binance_spot_trades"))

    with TaskGroup("silver") as silver:  # échoue si plus de 5 % du lot part en quarantaine
        job("silver_batch", "python spark/jobs/silver_batch.py --day {{ ds }}")

    with TaskGroup("gold") as gold:
        (job("gold_reconcile", "python spark/jobs/gold_reconcile.py --day {{ ds }}")
         >> job("gold_batch", "python spark/jobs/gold_batch.py --day {{ ds }}")
         >> job("cube", "python spark/jobs/cube.py"))

    with TaskGroup("ml") as ml:
        should_train = BranchPythonOperator(task_id="should_train", python_callable=choose_training)
        skip_training = EmptyOperator(task_id="skip_training")
        evaluate = job("evaluate_vs_champion", "python ml/promote.py evaluate", do_xcom_push=True)
        branch = BranchPythonOperator(task_id="branch_promotion", python_callable=choose_promotion)
        done = EmptyOperator(task_id="ml_done", trigger_rule=AFTER_BRANCH)
        should_train >> [f := job("features", "python ml/features.py"), skip_training]
        (f >> job("train", "python ml/train.py --no-promote") >> job("anomalies", "python ml/anomalies.py")
         >> evaluate >> branch)
        branch >> [job("promote_champion", "python ml/promote.py apply"),
                   EmptyOperator(task_id="keep_champion")] >> done
        skip_training >> done

    with TaskGroup("serve") as serve:
        job("trino_reads_gold", "python scripts/dag_checks.py serve --day {{ ds }}")

    with TaskGroup("governance") as governance:  # OpenMetadata et effacement RGPD : P8
        job("audit_runs", "python scripts/dag_checks.py audit --run-id \"$PIPELINE_RUN_ID\"")

    check_sources >> batch_bronze >> silver >> gold >> ml >> serve >> governance
