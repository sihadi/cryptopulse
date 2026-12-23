"""P5 — métriques d'évaluation et règle de promotion (CAHIER_DES_CHARGES.md 7.2 ; EX-10, EX-12). Pandas / numpy purs."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from ml import evaluate as E
from ml.promote import decide


def test_auc_pr_and_roc_on_known_cases():
    y = np.array([1, 0, 1, 0])
    assert E.auc_pr(y, np.array([0.9, 0.1, 0.8, 0.2])) == pytest.approx(1.0)
    assert E.auc_roc(y, np.array([0.9, 0.1, 0.8, 0.2])) == pytest.approx(1.0)
    assert E.auc_roc(y, np.array([0.1, 0.9, 0.2, 0.8])) == pytest.approx(0.0)
    # Précision moyenne : rangs 1 (positif) puis 3 (positif) → (1 + 2/3) / 2.
    assert E.auc_pr(np.array([1, 0, 1]), np.array([0.9, 0.8, 0.7])) == pytest.approx((1 + 2 / 3) / 2)


def test_classification_counts():
    m = E.classification(np.array([1, 1, 0, 0]), np.array([1, 0, 1, 0]))
    assert (m["tp"], m["fp"], m["fn"], m["tn"]) == (1, 1, 1, 1)
    assert m["f1"] == pytest.approx(0.5)


def test_early_warning_counts_alerts_5_to_15_min_before_onset():
    minutes = pd.date_range("2026-11-01", periods=60, freq="min")
    rv = np.where(np.arange(60) >= 40, 2.0, 0.5)               # choc qui commence à la minute 40
    pdf = pd.DataFrame({"symbol": "BTCUSDT", "minute": minutes, "rv_15": rv, "p95_rv_15": 1.0, "pred": 0})
    assert E.early_warning_rate(pdf) == 0.0
    pdf.loc[32, "pred"] = 1                                    # 8 min avant : annoncé
    assert E.early_warning_rate(pdf) == 1.0
    pdf.loc[32, "pred"], pdf.loc[38, "pred"] = 0, 1            # 2 min avant : trop tard
    assert E.early_warning_rate(pdf) == 0.0


def test_promotion_rule():
    assert decide(0.30, 0.20, None)[0]
    assert decide(0.30, 0.20, 0.25)[0]
    assert not decide(0.30, 0.35, None)[0]                     # pas mieux que la baseline
    assert not decide(0.30, 0.20, 0.31)[0]                     # pas mieux que le champion
