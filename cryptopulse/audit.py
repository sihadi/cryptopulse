"""Journal d'exécution des jobs batch : `ops.pipeline_runs` (CAHIER_DES_CHARGES.md 5.3 ; EX-19).

Chaque job ajoute une ligne (succès ou échec) dans sa propre session Spark, avec le `run_id` transmis par Airflow
(`PIPELINE_RUN_ID`) : le même identifiant se retrouve dans la colonne `_pipeline_run_id` des tables.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime

PIPELINE_RUNS = "ops.pipeline_runs"
SCHEMA = ("run_id string, job string, day date, status string, started_at timestamp, ended_at timestamp, "
          "details string, error string")


def _write(spark, row: tuple) -> None:
    from cryptopulse.delta_io import ensure_table

    df = spark.createDataFrame([row], SCHEMA)
    ensure_table(spark, PIPELINE_RUNS, df)
    df.write.format("delta").mode("append").saveAsTable(PIPELINE_RUNS)


@contextmanager
def pipeline_run(spark, job: str, run_id: str, day: date | None = None, write=_write) -> Iterator[dict]:
    """Journalise le bloc ; le dictionnaire rendu est enregistré dans `details`. L'erreur d'origine est relancée."""
    started, details = datetime.now(UTC).replace(tzinfo=None), {}

    def record(status: str, error: str | None) -> None:
        ended = datetime.now(UTC).replace(tzinfo=None)
        write(spark, (run_id, job, day, status, started, ended, str(details), error))

    try:
        yield details
    except Exception as exc:
        try:
            record("failed", f"{type(exc).__name__}: {exc}"[:1000])
        except Exception as audit_exc:  # le journal ne doit pas masquer l'erreur du job
            print(f"[audit] journalisation impossible : {audit_exc}", flush=True)
        raise
    record("success", None)
