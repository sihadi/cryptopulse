"""P5 — aucune fuite du futur dans les features (CAHIER_DES_CHARGES.md 7.2 ; EX-10).

Pandas pur (mêmes fonctions que les jobs Spark, appelées par `applyInPandas`) :
- une feature à la minute t ne change pas quand on modifie ou supprime les minutes > t ;
- le label à t ne dépend que de ]t, t+15] (et du seuil passé) ;
- l'ensemble d'entraînement chronologique laisse un trou ≥ 15 min avant validation et test.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from ml.features import GOLD_FEATURES, HORIZON, MARKET_FEATURES, gold_context_pdf, series_features_pdf

N = 3000
T = 2200  # minute de référence (après le jour minimal d'historique du seuil p95)
SERIES_FEATURES = [c for c in MARKET_FEATURES if c not in ("hour_utc", "day_of_week")]


def series(seed: int = 7, n: int = N) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    close = 100 * np.exp(np.cumsum(rng.normal(0, 0.001, n) * (1 + 3 * (rng.random(n) < 0.03))))
    high = close * (1 + rng.random(n) * 0.001)
    low = close * (1 - rng.random(n) * 0.001)
    volume = rng.gamma(2.0, 5.0, n)
    return pd.DataFrame({
        "symbol": "BTCUSDT", "exchange": "binance", "asset_class": "crypto",
        "minute": pd.date_range("2026-11-01", periods=n, freq="min"),
        "open": close, "high": high, "low": low, "close": close, "volume": volume,
        "trades": rng.integers(10, 100, n).astype(float), "vwap": close,
        "taker_buy_ratio": rng.random(n),
    })


def at(df: pd.DataFrame, minute) -> pd.Series:
    return df.set_index("minute").loc[minute]


def test_market_features_ignore_the_future():
    full = series()
    t = full["minute"][T]
    base = series_features_pdf(full)
    truncated = series_features_pdf(full.iloc[: T + 1])
    shocked = full.copy()
    shocked.loc[T + 1:, ["close", "high", "low", "open", "vwap"]] *= 1.5
    shocked.loc[T + 1:, "volume"] *= 10
    changed = series_features_pdf(shocked)
    for other in (truncated, changed):
        a, b = at(base, t)[SERIES_FEATURES], at(other, t)[SERIES_FEATURES]
        pd.testing.assert_series_equal(a.astype(float), b.astype(float), check_names=False)


def test_label_uses_only_next_15_minutes():
    full = series()
    t = full["minute"][T]
    base = at(series_features_pdf(full), t)
    assert not pd.isna(base["label"]) and not pd.isna(base["future_rv_15"])

    beyond = full.copy()                       # au-delà de t+15 : le label de t ne bouge pas
    beyond.loc[T + HORIZON + 1:, "close"] *= 2
    after = at(series_features_pdf(beyond), t)
    assert after["future_rv_15"] == pytest.approx(base["future_rv_15"])
    assert after["label"] == base["label"]

    inside = full.copy()                       # dans ]t, t+15] : la vol future change
    inside.loc[T + 5, "close"] *= 1.05
    assert at(series_features_pdf(inside), t)["future_rv_15"] > base["future_rv_15"]


def test_label_null_without_future_or_history():
    out = series_features_pdf(series())
    assert out["label"].iloc[-HORIZON:].isna().all()          # pas de futur complet
    assert out["label"].iloc[: 24 * 60 - 1].isna().all()      # moins d'un jour d'historique pour le p95


def test_gold_context_ignores_the_future():
    s = series()
    rng = np.random.default_rng(3)
    ref = pd.DataFrame({"minute": s["minute"], "btc": s["close"],
                        "xau": 2600 * np.exp(np.cumsum(rng.normal(0, 0.0004, N))),
                        "paxg": 2610 * np.exp(np.cumsum(rng.normal(0, 0.0004, N)))})
    t = ref["minute"][T]
    base = at(gold_context_pdf(ref), t)[GOLD_FEATURES]
    later = ref.copy()
    later.loc[T + 1:, ["btc", "xau", "paxg"]] *= 3
    other = at(gold_context_pdf(later), t)[GOLD_FEATURES]
    pd.testing.assert_series_equal(base.astype(float), other.astype(float), check_names=False)
