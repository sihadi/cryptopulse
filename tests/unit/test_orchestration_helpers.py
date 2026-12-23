"""P6 — supervision des flux, journal d'exécution, seuils et promotion utilisés par les DAG (EX-11, EX-12, EX-19)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from cryptopulse import supervision as sup
from cryptopulse.audit import pipeline_run
from ml.promote import evaluate_candidate
from scripts.dag_checks import BATCH_JOBS, missing_jobs, sources_rate
from spark.jobs.silver_batch import check_quarantine

NOW = 1_800_000_000.0


def _state(heartbeat=NOW, progress=NOW, names=("a", "b"), expected=("a", "b")):
    return {"heartbeat": heartbeat, "started_at": NOW - 9000, "expected": list(expected),
            "queries": [{"name": n, "last_progress": progress} for n in names]}


@pytest.mark.parametrize("state, verdict", [
    (_state(), "ok"),
    (None, "down"),
    (_state(heartbeat=NOW - 600), "down"),
    (_state(names=("a",)), "restart"),
    (_state(progress=NOW - 4000), "restart"),
])
def test_diagnose(state, verdict):
    assert sup.diagnose(state, NOW, stale_s=2700)[0] == verdict


def test_restart_request_is_consumed_once_and_ignored_if_older_than_start(tmp_path):
    q = [{"name": "a", "last_progress": NOW}]
    assert not sup.beat("s", q, 0, NOW, tmp_path, ["a"])
    assert sup.read_state("s", tmp_path)["expected"] == ["a"]
    sup.request_restart("s", tmp_path)
    assert sup.beat("s", q, 0, NOW, tmp_path, ["a"])
    assert not sup.beat("s", q, 0, NOW, tmp_path, ["a"])
    sup.request_restart("s", tmp_path)
    assert not sup.beat("s", q, 4e9, NOW, tmp_path, ["a"])


def test_pipeline_run_records_success_and_failure():
    rows = []
    with pipeline_run(None, "job", "run", write=lambda _s, r: rows.append(r)) as details:
        details["rows"] = 3
    with pytest.raises(ValueError), pipeline_run(None, "job", "run", write=lambda _s, r: rows.append(r)):
        raise ValueError("boum")
    assert [r[3] for r in rows] == ["success", "failed"]
    assert rows[0][6] == "{'rows': 3}" and "boum" in rows[1][7]


def test_quarantine_gate():
    check_quarantine(100, 5)
    with pytest.raises(RuntimeError, match="6.0%"):
        check_quarantine(100, 6)
    with pytest.raises(RuntimeError, match="aucune ligne"):
        check_quarantine(0, 0)


def test_dag_checks():
    assert sources_rate({"results": [{"ok": True}] * 4 + [{"ok": False}]}) == 0.8
    assert missing_jobs([(j, "success") for j in BATCH_JOBS] + [("cube", "failed")]) == set()
    assert missing_jobs([("cube", "failed")], {"cube"}) == {"cube"}


@pytest.mark.parametrize("new, champion, promoted", [(0.30, 0.20, True), (0.15, 0.20, False)])
def test_evaluate_candidate_uses_latest_version_and_its_run(new, champion, promoted):
    class Client:
        def search_model_versions(self, _q):
            return [SimpleNamespace(version="9", run_id="r9"), SimpleNamespace(version="10", run_id="r10")]

        def get_run(self, run_id):
            assert run_id == "r10"
            return SimpleNamespace(data=SimpleNamespace(
                metrics={"best_test_auc_pr": new, "baseline_test_auc_pr": 0.1}))

        def get_model_version_by_alias(self, _n, _a):
            return SimpleNamespace(tags={"test_auc_pr": str(champion)})

    version, _reason, auc, base, ok = evaluate_candidate(Client(), "m")
    assert (version, auc, base, ok) == ("10", new, 0.1, promoted)
