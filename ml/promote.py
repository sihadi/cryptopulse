"""Promotion dans le registre MLflow par alias (CAHIER_DES_CHARGES.md 2.1-7, 7.2 ; EX-12).

La nouvelle version reçoit l'alias `champion` si son AUC-PR test dépasse à la fois celle du champion actuel et celle
de la baseline règle. Sinon elle reste enregistrée (alias `challenger`) et la raison est notée en tag.
"""

from __future__ import annotations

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
