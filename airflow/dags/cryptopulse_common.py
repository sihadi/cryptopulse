"""Réglages communs aux DAG CryptoPulse (CAHIER_DES_CHARGES.md 8.1 ; EX-11).

Les jobs tournent dans un sous-processus (BashOperator) avec l'environnement Python de Spark, séparé de celui
d'Airflow (volume `airflow-deps`, Q-45) : ni conflit de paquets, ni connexion externe à configurer.
"""

from __future__ import annotations

import json
import os
import time
import urllib.request
from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator

REPO = os.environ.get("CRYPTOPULSE_HOME", "/opt/cryptopulse")
JOB_ENV = {
    "PYTHONPATH": f"/opt/spark/python:{REPO}:/opt/jobdeps",
    "SPARK_MASTER_URL": os.environ.get("AIRFLOW_SPARK_MASTER_URL", "local[2]"),
    "PIPELINE_RUN_ID": "airflow-{{ dag.dag_id }}-{{ run_id }}",
    "OPENLINEAGE_FILE": f"{REPO}/data/airflow/openlineage-spark.jsonl",
}


def notify(text: str) -> None:
    """Journal, métrique `airflow_alert_timestamp_seconds` (Pushgateway → règle d'alerte Grafana, Q-51) et, si
    `ALERT_WEBHOOK_URL` est renseignée, webhook externe."""
    print(f"[alerte] {text}", flush=True)
    gateway = os.environ.get("PUSHGATEWAY_URL")
    if gateway:
        body = f"airflow_alert_timestamp_seconds {time.time()}\n".encode()
        try:
            urllib.request.urlopen(f"{gateway}/metrics/job/airflow", data=body, timeout=5).close()
        except OSError as exc:
            print(f"[alerte] Pushgateway injoignable : {exc}", flush=True)
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if not url:
        return
    body = json.dumps({"title": "CryptoPulse / Airflow", "message": text, "state": "alerting"}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
    try:
        urllib.request.urlopen(req, timeout=10).close()
    except OSError as exc:  # une alerte perdue ne doit pas faire échouer le DAG
        print(f"[alerte] webhook injoignable : {exc}", flush=True)


def on_failure(context) -> None:
    ti = context["task_instance"]
    notify(f"échec {ti.dag_id}.{ti.task_id} (run {ti.run_id}) : {context.get('exception')}")


def on_deadline(**kwargs) -> None:
    notify(kwargs.get("text", "délai dépassé"))


DEFAULT_ARGS = {"owner": "cryptopulse", "retries": 3, "retry_delay": timedelta(minutes=5),
                "on_failure_callback": on_failure}


def job(task_id: str, command: str, **kwargs) -> BashOperator:
    """Commande lancée depuis la racine du dépôt ; `exec` transmet le signal d'arrêt au job."""
    return BashOperator(task_id=task_id, bash_command=f"cd {REPO} && exec {command}", env=JOB_ENV, append_env=True,
                        **kwargs)
