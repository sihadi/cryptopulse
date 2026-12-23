"""Supervision du speed layer toutes les 10 minutes (CAHIER_DES_CHARGES.md 8.1 ; EX-11).

Une tâche par service. Requête bloquée ou absente : redémarrage demandé au job (Docker relance le conteneur, Q-46).
Conteneur arrêté ou source muette : la tâche échoue et alerte, car Airflow ne peut pas démarrer un conteneur.
"""

from __future__ import annotations

import os
import re
import sys
import time
import urllib.request
from datetime import datetime

from cryptopulse_common import DEFAULT_ARGS, REPO, notify

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

SERVICES = ("bronze-stream", "silver-stream", "scoring-stream")  # scoring-stream porte aussi gold_stream (Q-39)
STALE_S = float(os.environ.get("STREAM_STALE_SECONDS", "2700"))
WS_METRICS_URL = os.environ.get("WS_METRICS_URL", "http://ws-gateway:8000/metrics")
WS_STALE_S = 300


def check_stream(service: str) -> str:
    if REPO not in sys.path:
        sys.path.append(REPO)  # après les paquets d'Airflow ; ce module n'utilise que la bibliothèque standard
    from cryptopulse import supervision

    verdict, reason = supervision.diagnose(supervision.read_state(service), time.time(), STALE_S)
    print(f"[supervisor] {service} : {verdict} ({reason})", flush=True)
    if verdict == "restart":
        supervision.request_restart(service)
        notify(f"redémarrage demandé pour {service} : {reason}")
    elif verdict == "down":
        raise RuntimeError(f"{service} arrêté : {reason} ; lancer `make stream`")
    return verdict


def youngest_event_age(metrics: str) -> float:
    ages = [float(v) for v in re.findall(r"^last_event_age_seconds(?:\{[^}]*\})?\s+(\S+)$", metrics, re.M)]
    if not ages:
        raise RuntimeError("ws-gateway n'expose aucune source")
    return min(ages)


def check_ws_gateway() -> float:
    with urllib.request.urlopen(WS_METRICS_URL, timeout=15) as resp:
        age = youngest_event_age(resp.read().decode())
    print(f"[supervisor] ws-gateway : dernier événement il y a {age:.0f} s", flush=True)
    if age > WS_STALE_S:
        raise RuntimeError(f"ws-gateway muet depuis {age:.0f} s")
    return age


with DAG(
    dag_id="streaming_supervisor",
    description="Vérifie ws-gateway et les requêtes streaming ; redémarre une requête bloquée",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 12, 21),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 0},  # la prochaine vérification a lieu dans 10 minutes
    tags=["cryptopulse", "streaming"],
    doc_md=__doc__,
) as dag:
    PythonOperator(task_id="ws_gateway", python_callable=check_ws_gateway)
    for name in SERVICES:
        PythonOperator(task_id=name.replace("-", "_"), python_callable=check_stream, op_args=[name])
