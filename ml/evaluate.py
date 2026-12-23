"""Métriques du modèle de choc de volatilité (CAHIER_DES_CHARGES.md 7.2 ; EX-10, EX-12).

Calculées en numpy sur les prédictions du jeu de test (quelques dizaines de milliers de lignes, collectées) :
AUC-PR (principale), AUC-ROC, F1, précision, rappel, matrice de confusion, courbes PR / ROC (échantillonnées) et
part des chocs annoncés au moins 5 min avant leur début.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def _curve_points(y: np.ndarray, score: np.ndarray):
    order = np.argsort(-score, kind="mergesort")
    y, score = y[order], score[order]
    distinct = np.r_[np.where(np.diff(score))[0], len(y) - 1]
    tp = np.cumsum(y)[distinct]
    fp = (1 + distinct) - tp
    return tp, fp, score[distinct]


def auc_pr(y: np.ndarray, score: np.ndarray) -> float:
    """Précision moyenne (aire sous la courbe précision-rappel, en escalier comme scikit-learn)."""
    y = np.asarray(y, dtype=float)
    if y.sum() == 0:
        return float("nan")
    tp, fp, _ = _curve_points(y, np.asarray(score, dtype=float))
    precision = tp / (tp + fp)
    recall = tp / y.sum()
    return float(np.sum(np.diff(np.r_[0.0, recall]) * precision))


def auc_roc(y: np.ndarray, score: np.ndarray) -> float:
    y = np.asarray(y, dtype=float)
    pos, neg = y.sum(), len(y) - y.sum()
    if pos == 0 or neg == 0:
        return float("nan")
    tp, fp, _ = _curve_points(y, np.asarray(score, dtype=float))
    tpr, fpr = np.r_[0.0, tp / pos], np.r_[0.0, fp / neg]
    trapezoid = getattr(np, "trapezoid", None) or np.trapz  # numpy 2 renomme trapz
    return float(trapezoid(tpr, fpr))


def curves(y: np.ndarray, score: np.ndarray, points: int = 200) -> dict:
    """Courbes PR et ROC échantillonnées (artefact MLflow JSON)."""
    y = np.asarray(y, dtype=float)
    tp, fp, thr = _curve_points(y, np.asarray(score, dtype=float))
    pos, neg = max(y.sum(), 1.0), max(len(y) - y.sum(), 1.0)
    idx = np.unique(np.linspace(0, len(tp) - 1, min(points, len(tp))).astype(int))
    return {
        "threshold": thr[idx].round(6).tolist(),
        "precision": (tp / (tp + fp))[idx].round(6).tolist(),
        "recall": (tp / pos)[idx].round(6).tolist(),
        "fpr": (fp / neg)[idx].round(6).tolist(),
    }


def classification(y: np.ndarray, pred: np.ndarray) -> dict:
    y, pred = np.asarray(y, dtype=int), np.asarray(pred, dtype=int)
    tp = int(((y == 1) & (pred == 1)).sum())
    fp = int(((y == 0) & (pred == 1)).sum())
    fn = int(((y == 1) & (pred == 0)).sum())
    tn = int(((y == 0) & (pred == 0)).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": precision, "recall": recall, "f1": f1, "tp": tp, "fp": fp, "fn": fn, "tn": tn}


def early_warning_rate(pdf: pd.DataFrame, lead_min: int = 5, lookback: int = 15) -> float:
    """Part des chocs annoncés ≥ `lead_min` minutes avant leur début.

    Début de choc = minute où rv_15 (vol réalisée sur [t−14, t]) dépasse son seuil p95 alors qu'elle ne le dépassait
    pas la minute précédente. Annoncé = au moins une prédiction positive dans [début − lookback, début − lead_min].
    Colonnes attendues : symbol, minute, rv_15, p95_rv_15, pred.
    """
    hits = total = 0
    for _, g in pdf.sort_values("minute").groupby("symbol"):
        g = g.set_index("minute")
        above = (g["rv_15"] > g["p95_rv_15"]).astype(int)
        onsets = g.index[(above == 1) & (above.shift(fill_value=0) == 0)]
        preds = g["pred"]
        for o in onsets:
            window = preds[(preds.index >= o - pd.Timedelta(minutes=lookback))
                           & (preds.index <= o - pd.Timedelta(minutes=lead_min))]
            if len(window) == 0:
                continue
            total += 1
            hits += int(window.max() == 1)
    return hits / total if total else float("nan")


def best_f1_threshold(y: np.ndarray, score: np.ndarray) -> float:
    """Seuil qui maximise le F1 (choisi sur la validation, appliqué au test)."""
    tp, fp, thr = _curve_points(np.asarray(y, dtype=float), np.asarray(score, dtype=float))
    pos = max(float(np.sum(y)), 1.0)
    precision, recall = tp / (tp + fp), tp / pos
    f1 = np.where(precision + recall > 0, 2 * precision * recall / (precision + recall), 0)
    return float(thr[int(np.argmax(f1))])
