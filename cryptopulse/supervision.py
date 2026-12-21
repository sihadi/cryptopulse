"""Supervision des requêtes streaming entre leurs conteneurs et Airflow (CAHIER_DES_CHARGES.md 8.1 ; EX-11).

Airflow n'a pas accès au socket Docker (il donnerait les droits root sur la machine). Les deux côtés échangent des
fichiers dans `data/control/` (dépôt monté dans tous les conteneurs, dossier ignoré par Git, Q-46) :
- `start_watchdog`, dans le job : écrit `<service>.json` (date du dernier progrès de chaque requête) et arrête le
  processus si `<service>.restart` est demandé ; Docker relance alors le conteneur (`restart: unless-stopped`) ;
- `diagnose` et `request_restart`, dans le DAG `streaming_supervisor`.
"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

CONTROL_DIR = Path(os.environ.get("CONTROL_DIR", Path(__file__).resolve().parents[1] / "data" / "control"))
RESTART_EXIT_CODE = 75
HEARTBEAT_S = 15


def _parse_ts(value: str) -> float:
    from datetime import datetime

    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def query_states(spark, started_at: float) -> list[dict]:
    """Une entrée par requête active ; sans progrès encore publié, la référence est le démarrage du job."""
    out = []
    for q in spark.streams.active:
        p = q.lastProgress
        out.append({"name": q.name, "last_progress": _parse_ts(p["timestamp"]) if p else started_at})
    return out


def beat(service: str, queries: list[dict], started_at: float, now: float, directory: Path = CONTROL_DIR,
         expected: list[str] | None = None) -> bool:
    """Écrit l'état du service ; renvoie True si un redémarrage a été demandé (la demande est consommée)."""
    directory.mkdir(parents=True, exist_ok=True)
    tmp = directory / f"{service}.json.tmp"
    tmp.write_text(json.dumps({"service": service, "heartbeat": now, "started_at": started_at, "queries": queries,
                               "expected": expected or []}), encoding="utf-8")
    tmp.replace(directory / f"{service}.json")
    flag = directory / f"{service}.restart"
    if not flag.exists():
        return False
    requested = flag.stat().st_mtime
    flag.unlink(missing_ok=True)
    return requested >= started_at  # une demande antérieure au démarrage est déjà satisfaite


def start_watchdog(spark, service: str) -> threading.Thread:
    """À appeler une fois toutes les requêtes lancées : ce sont elles que le superviseur attendra ensuite."""
    started_at = time.time()
    expected = [q.name for q in spark.streams.active]

    def loop() -> None:
        while True:
            try:
                if beat(service, query_states(spark, started_at), started_at, time.time(),
                        expected=expected):
                    print(f"[supervision] redémarrage de {service} demandé par Airflow", flush=True)
                    os._exit(RESTART_EXIT_CODE)
            except Exception as exc:  # la supervision ne doit jamais arrêter le flux
                print(f"[supervision] {service} : {type(exc).__name__}: {exc}", flush=True)
            time.sleep(HEARTBEAT_S)

    t = threading.Thread(target=loop, name=f"watchdog-{service}", daemon=True)
    t.start()
    return t


def read_state(service: str, directory: Path = CONTROL_DIR) -> dict | None:
    try:
        return json.loads((directory / f"{service}.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None


def diagnose(state: dict | None, now: float, stale_s: float, down_s: float = 180) -> tuple[str, str]:
    """`ok`, `restart` (processus vivant mais requête absente ou bloquée) ou `down` (plus de battement)."""
    if state is None:
        return "down", "jamais démarré"
    age = now - state["heartbeat"]
    if age > down_s:
        return "down", f"aucun battement depuis {age:.0f} s"
    missing = set(state["expected"]) - {q["name"] for q in state["queries"]}
    if missing:
        return "restart", f"requêtes absentes : {sorted(missing)}"
    stuck = [q["name"] for q in state["queries"] if now - q["last_progress"] > stale_s]
    return ("restart", f"sans progrès depuis plus de {stale_s:.0f} s : {stuck}") if stuck else ("ok", "actif")


def request_restart(service: str, directory: Path = CONTROL_DIR) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{service}.restart").touch()
