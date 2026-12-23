"""Promotion dans le registre MLflow par alias (CAHIER_DES_CHARGES.md 2.1-7, 7.2 ; EX-12).

La nouvelle version reçoit l'alias `champion` si son AUC-PR test dépasse à la fois celle du champion actuel et celle
de la baseline règle. Sinon elle reste enregistrée (alias `challenger`) et la raison est notée en tag.
"""

from __future__ import annotations

import argparse

CHAMPION = "champion"
CHALLENGER = "challenger"
METRIC = "test_auc_pr"


def champion_score(client, name: str) -> float | None:
    try:
        mv = client.get_model_version_by_alias(name, CHAMPION)
    except Exception:  # pas encore de champion
        return None
    score = mv.tags.get(METRIC)
    return float(score) if score is not None else None


def decide(new: float, baseline: float, current: float | None) -> tuple[bool, str]:
    if not new > baseline:
        return False, f"AUC-PR {new:.4f} <= baseline {baseline:.4f}"
    if current is not None and not new > current:
        return False, f"AUC-PR {new:.4f} <= champion {current:.4f}"
    return True, f"AUC-PR {new:.4f} > baseline {baseline:.4f}" + (
        f" et > champion {current:.4f}" if current is not None else " (premier champion)")


def candidate(client, name: str, train_run_id: str | None = None):
    """Version à évaluer : celle du run d'entraînement donné, sinon la dernière enregistrée."""
    query = f"name='{name}'" + (f" and run_id='{train_run_id}'" if train_run_id else "")
    versions = client.search_model_versions(query)
    if not versions:
        raise RuntimeError(f"aucune version de {name}" + (f" pour le run {train_run_id}" if train_run_id else ""))
    return max(versions, key=lambda v: int(v.version))


def evaluate_candidate(client, name: str, train_run_id: str | None = None) -> tuple[str, str, float, float, bool]:
    """(version, raison, AUC-PR, baseline, promouvoir ?) d'après les métriques du run d'entraînement."""
    mv = candidate(client, name, train_run_id)
    metrics = client.get_run(mv.run_id).data.metrics
    new, base = metrics["best_test_auc_pr"], metrics["baseline_test_auc_pr"]
    ok, reason = decide(new, base, champion_score(client, name))
    return str(mv.version), reason, new, base, ok


def promote(name: str, version: str | int, new_auc_pr: float, baseline_auc_pr: float, client=None) -> dict:
    from mlflow import MlflowClient

    client = client or MlflowClient()
    version = str(version)
    current = champion_score(client, name)
    ok, reason = decide(new_auc_pr, baseline_auc_pr, current)
    client.set_model_version_tag(name, version, METRIC, f"{new_auc_pr:.6f}")
    client.set_model_version_tag(name, version, "baseline_test_auc_pr", f"{baseline_auc_pr:.6f}")
    client.set_model_version_tag(name, version, "promotion", reason)
    client.set_registered_model_alias(name, CHAMPION if ok else CHALLENGER, version)
    print(f"[promote] {name} v{version} -> {'champion' if ok else 'challenger'} : {reason}", flush=True)
    return {"version": version, "champion": ok, "reason": reason}


def main(argv: list[str] | None = None) -> int:
    """`evaluate` : dernière ligne imprimée = `promote` ou `keep` (lue par le branchement Airflow) ; `apply` : alias."""
    from mlflow import MlflowClient

    from ml.train import MODEL_NAME

    ap = argparse.ArgumentParser(description="Compare la dernière version entraînée au champion.")
    ap.add_argument("action", choices=["evaluate", "apply"])
    action = ap.parse_args(argv).action
    client = MlflowClient()
    version, reason, new, base, ok = evaluate_candidate(client, MODEL_NAME)
    if action == "apply":
        promote(MODEL_NAME, version, new, base, client)
    else:
        print(f"[promote] {MODEL_NAME} v{version} : {reason}", flush=True)
        print("promote" if ok else "keep", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
