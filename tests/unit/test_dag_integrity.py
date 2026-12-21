"""P6 — les 3 DAG s'importent et respectent le cahier des charges 8.1 (EX-11). Lancé avec les paquets d'Airflow :
`make test-dags` (ailleurs, ce fichier est sauté car Airflow vit dans un environnement séparé, Q-45)."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow.sdk", reason="Airflow absent : make test-dags", exc_type=ImportError)

DAGS = Path(__file__).resolve().parents[2] / "airflow" / "dags"


@pytest.fixture(scope="module")
def dags():
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    return bag.dags


def test_three_dags_with_retries_and_alerts(dags):
    assert set(dags) == {"cryptopulse_end_to_end", "streaming_supervisor", "backfill_history"}
    for dag in dags.values():
        assert dag.tags and dag.doc_md
        for task in dag.tasks:
            assert task.on_failure_callback, task.task_id
    for name in ("cryptopulse_end_to_end", "backfill_history"):
        assert all(t.retries == 3 and t.retry_delay == timedelta(minutes=5) for t in dags[name].tasks)


def test_end_to_end_schedule_and_group_order(dags):
    dag = dags["cryptopulse_end_to_end"]
    assert dag.timetable.expression == "15 2 * * *" and dag.catchup
    assert dag.deadline and dag.deadline[0].interval == timedelta(hours=2)
    chain = ["check_sources.test_sources", "batch_bronze.bronze_batch", "silver.silver_batch", "gold.gold_reconcile",
             "gold.gold_batch", "gold.cube", "ml.should_train", "serve.trino_reads_gold", "governance.audit_runs"]
    for before, after in zip(chain, chain[1:], strict=False):
        assert after in dag.get_task(before).get_flat_relative_ids(upstream=False), f"{before} -> {after}"
    assert dag.get_task("ml.ml_done").trigger_rule == "none_failed_min_one_success"
    commands = {t.task_id: t.bash_command for t in dag.tasks if hasattr(t, "bash_command")}
    assert "--no-promote" in commands["ml.train"]


def test_job_commands_point_to_existing_scripts(dags):
    import re

    root = DAGS.parents[1]
    for dag in dags.values():
        for t in dag.tasks:
            if hasattr(t, "bash_command"):
                script = re.search(r"python (\S+\.py)", t.bash_command).group(1)
                assert (root / script).is_file(), f"{t.task_id} : {script}"


def test_branches(dags):
    e2e = dags["cryptopulse_end_to_end"]
    training = e2e.get_task("ml.should_train").python_callable
    assert training("2026-12-19") == "ml.features"  # samedi traité = run du dimanche
    assert training("2026-12-20") == "ml.skip_training"
    assert training("2026-12-20", dag_run=SimpleNamespace(conf={"train": True})) == "ml.features"
    promotion = e2e.get_task("ml.branch_promotion").python_callable
    assert promotion(SimpleNamespace(xcom_pull=lambda task_ids: "promote")) == "ml.promote_champion"
    assert promotion(SimpleNamespace(xcom_pull=lambda task_ids: "keep")) == "ml.keep_champion"
    with pytest.raises(ValueError):
        promotion(SimpleNamespace(xcom_pull=lambda task_ids: None))


def test_supervisor_reads_gateway_metrics(dags):
    fn = dags["streaming_supervisor"].get_task("ws_gateway").python_callable.__globals__["youngest_event_age"]
    text = '# HELP x\nlast_event_age_seconds{source="binance"} 2.5\nlast_event_age_seconds{source="kraken"} 40.0\n'
    assert fn(text) == 2.5
    with pytest.raises(RuntimeError):
        fn("")


def test_deadline_only_dropped_under_dags_test():
    from cryptopulse_end_to_end import deadline

    assert deadline(["airflow", "dags", "test", "cryptopulse_end_to_end", "2026-12-20"]) is None
    assert deadline(["airflow", "scheduler"]).interval == timedelta(hours=2)
