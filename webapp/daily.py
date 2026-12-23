"""Données quotidiennes : vues Trino de `spark/sql/views`, relues toutes les heures et gardées sur disque.

Les pages ne font jamais attendre une requête Trino : elles lisent la dernière copie, même si Trino est arrêté.
Les requêtes passent une par une pour ne pas charger la machine.
"""

from __future__ import annotations

import json
import math
import os
import threading
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

QUERIES = {
    "gold_btc": "SELECT hour, btc_usd, btc_index, paxg_index, xauusdt_index, btc_xau_ratio, btc_xau_corr_24h "
                "FROM v_btc_vs_gold ORDER BY hour",
    "clients": "SELECT day, rank, client, asset, asset_exposure_usd, exposure_usd, var_95_1d_usd, var_95_1d_pct, "
               "history_days FROM v_top_risky_clients WHERE is_latest ORDER BY rank, asset",
    "models": "SELECT model, trained_at, auc_pr, auc_roc, f1, precision_score, recall_score "
              "FROM v_model_comparison ORDER BY auc_pr DESC",
    "predictions": "SELECT symbol, minute, proba, alert_level, outcome FROM v_model_performance ORDER BY minute",
}
REFRESH_SECONDS = 3600
RETRY_SECONDS = 180


def clean(value):
    """Valeur Trino -> JSON : dates ISO en UTC, décimaux en nombres, NaN et infinis en null."""
    if isinstance(value, datetime):
        value = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        value = float(value)
    return None if isinstance(value, float) and not math.isfinite(value) else value


class Store:
    """Copie des vues : {nom: {"updated_at", "rows"}} ; une requête en échec garde la copie précédente."""

    def __init__(self, path: Path, fetch):
        self.path, self.fetch, self.lock = path, fetch, threading.Lock()
        self.errors: dict[str, str] = {}
        try:
            self.data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            self.data = {}

    def refresh(self) -> bool:
        for name, sql in QUERIES.items():
            try:
                result = self.fetch(sql)
            except Exception as exc:  # Trino arrêté, lent ou vue absente : la page garde sa dernière copie
                self.errors[name] = type(exc).__name__
                print(f"[webapp] {name} : {type(exc).__name__} {str(exc)[:200]}", flush=True)
                continue
            with self.lock:
                self.errors.pop(name, None)
                self.data[name] = {"updated_at": clean(datetime.now(UTC)), "rows": result}
                self._save()
        return not self.errors

    def _save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data), encoding="utf-8")
        os.replace(tmp, self.path)

    def snapshot(self) -> dict:
        with self.lock:
            return {name: {**self.data.get(name, {"updated_at": None, "rows": []}), "error": self.errors.get(name)}
                    for name in QUERIES}

    def run_forever(self) -> None:
        while True:
            time.sleep(REFRESH_SECONDS if self.refresh() else RETRY_SECONDS)


def trino_fetch(sql: str) -> list[dict]:
    import trino

    conn = trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino"), port=8080, user="webapp", catalog="delta",
                               schema="gold", request_timeout=60)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        data = cur.fetchall()
        names = [c[0] for c in cur.description]
        return [{k: clean(v) for k, v in zip(names, r, strict=True)} for r in data]
    finally:
        conn.close()
