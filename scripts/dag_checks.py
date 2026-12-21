"""Contrôles légers (sans Spark) lancés par Airflow (CAHIER_DES_CHARGES.md 8.1 ; EX-11, EX-19).

    python scripts/dag_checks.py sources                      # au moins 80 % des sources du dernier rapport sont OK
    python scripts/dag_checks.py serve --day 2026-12-20       # Trino relit les tables Gold du jour
    python scripts/dag_checks.py audit --run-id <run Airflow> # chaque job du run est journalisé en succès
"""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MIN_SOURCES_OK = 0.8
BATCH_JOBS = {"bronze_batch", "silver_batch", "gold_reconcile", "gold_batch", "cube"}


def sources_rate(report: dict) -> float:
    results = report["results"]
    return sum(bool(r["ok"]) for r in results) / len(results) if results else 0.0


def missing_jobs(rows: list[tuple[str, str]], expected: set[str] = BATCH_JOBS) -> set[str]:
    """Jobs attendus sans ligne en succès (un essai raté suivi d'un succès est accepté)."""
    return expected - {job for job, status in rows if status == "success"}


def _query(sql: str, params: list) -> list:
    import trino

    from cryptopulse.config import Settings

    s = Settings()
    cur = trino.dbapi.connect(host=s.trino_host, port=s.trino_port, user="cryptopulse", catalog="delta").cursor()
    cur.execute(sql, params)
    return cur.fetchall()


def check_sources() -> None:
    rate = sources_rate(json.loads((ROOT / "sources_report.json").read_text(encoding="utf-8")))
    print(f"[dag_checks] sources OK : {rate:.0%}")
    if rate < MIN_SOURCES_OK:
        raise SystemExit(f"moins de {MIN_SOURCES_OK:.0%} des sources répondent")


def check_serve(day: date) -> None:
    queries = {
        "gold.ohlcv_1m (batch)": "SELECT count(*) FROM gold.ohlcv_1m WHERE layer_source = 'batch' "
                                 "AND date(minute) = ?",
        "gold.reconciliation_report": "SELECT count(*) FROM gold.reconciliation_report WHERE day = ?",
        "gold.cube_market_daily": "SELECT count(*) FROM gold.cube_market_daily WHERE date = ?",
    }
    counts = {name: _query(sql, [day])[0][0] for name, sql in queries.items()}
    print(f"[dag_checks] {day} {counts}")
    empty = [name for name, n in counts.items() if n == 0]
    if empty:
        raise SystemExit(f"aucune ligne pour {day} : {', '.join(empty)}")


def check_audit(run_id: str) -> None:
    rows = [tuple(r) for r in _query("SELECT job, status FROM ops.pipeline_runs WHERE run_id = ?", [run_id])]
    print(f"[dag_checks] {run_id} {sorted(rows)}")
    missing = missing_jobs(rows)
    if missing:
        raise SystemExit(f"jobs sans exécution réussie journalisée : {sorted(missing)}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="check", required=True)
    sub.add_parser("sources")
    sub.add_parser("serve").add_argument("--day", required=True, type=date.fromisoformat)
    sub.add_parser("audit").add_argument("--run-id", required=True)
    args = ap.parse_args(argv)
    if args.check == "sources":
        check_sources()
    elif args.check == "serve":
        check_serve(args.day)
    else:
        check_audit(args.run_id)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
