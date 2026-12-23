"""P5 — modèle de choc de volatilité sur le socle démarré (CAHIER_DES_CHARGES.md section 9 ; EX-10, EX-12, EX-20).

`make itest -k ml`, après `make features train` et avec `scoring-stream` démarré.
1. Run MLflow complet : modèles comparés, AUC-PR test, baseline, ablation or, version Delta des features, commit Git.
2. `gold.predictions_vol_shock` reçoit une prédiction par symbole chaque minute (dernières minutes sans trou).
3. Chaque prédiction renvoie à une version enregistrée de `vol_shock_classifier` et à son run MLflow.
"""

from __future__ import annotations

import time

import pytest

from cryptopulse.config import Settings

pytestmark = pytest.mark.ml

MODEL = "vol_shock_classifier"


def _trino():
    import trino

    s = Settings()
    return trino.dbapi.connect(host=s.trino_host, port=s.trino_port, user="cryptopulse", catalog="delta",
                               schema="gold").cursor()


def _client():
    from mlflow import MlflowClient

    return MlflowClient()


def test_mlflow_run_logged():
    from ml.train import EXPERIMENT

    client = _client()
    exp = client.get_experiment_by_name(EXPERIMENT)
    assert exp is not None, f"expérience {EXPERIMENT} absente"
    runs = client.search_runs([exp.experiment_id], "tags.git_commit != ''", order_by=["start_time DESC"],
                              max_results=50)
    parents = [r for r in runs if "best_model" in r.data.params]
    assert parents, "aucun run d'entraînement complet"
    run = parents[0]
    for metric in ("best_test_auc_pr", "baseline_test_auc_pr", "ablation_gold_delta_auc_pr",
                   "best_test_auc_roc", "best_test_f1"):
        assert metric in run.data.metrics, metric
    assert "features_delta_version" in run.data.params and run.data.tags["git_commit"] != "unknown"
    children = client.search_runs([exp.experiment_id], f"tags.mlflow.parentRunId = '{run.info.run_id}'")
    names = {c.data.params.get("model", "") for c in children}
    assert {"baseline_rule", "logistic_regression", "random_forest"} <= names
    assert sum(n.startswith("gbt_d") and not n.endswith("_sans_or") for n in names) == 8


def test_predictions_every_minute_and_linked_to_run():
    cur = _trino()
    deadline = time.time() + 300
    rows = []
    while time.time() < deadline:
        cur.execute("""
            SELECT symbol, count(DISTINCT minute) AS minutes, max(minute) AS last_minute
            FROM predictions_vol_shock
            WHERE minute >= current_timestamp - INTERVAL '10' MINUTE
            GROUP BY symbol""")
        rows = cur.fetchall()
        if rows and all(r[1] >= 5 for r in rows):
            break
        time.sleep(30)
    assert rows, "aucune prédiction dans les 10 dernières minutes"
    for symbol, minutes, _last in rows:
        assert minutes >= 5, f"{symbol} : {minutes} minutes prédites sur 10"

    cur.execute("SELECT DISTINCT model_version, mlflow_run_id FROM predictions_vol_shock "
                "WHERE minute >= current_timestamp - INTERVAL '1' HOUR")
    client = _client()
    for version, run_id in cur.fetchall():
        mv = client.get_model_version(MODEL, version)
        assert mv.run_id == run_id, f"v{version} : run {run_id} != {mv.run_id}"
