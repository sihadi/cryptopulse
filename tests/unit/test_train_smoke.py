"""P5 — chaîne d'entraînement MLlib de bout en bout sur données synthétiques (CAHIER_DES_CHARGES.md 7.2 ; EX-10).

Spark local : `build_features` (applyInPandas) → découpage chronologique avec trou de 15 min → prétraitement
(Imputer, StringIndexer, VectorAssembler, StandardScaler) → LogisticRegression pondérée → métriques test.
Sans MLflow (couvert par le test d'intégration `itest -k ml`).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from ml.features import FEATURE_COLUMNS, build_features
from ml.train import KEYS, chrono_split, preprocessing, scores, split_metrics, usable_features, with_weights

N = 2 * 24 * 60 + 600  # un peu plus de 2 jours : le seuil p95 demande 1 jour d'historique


def synthetic(symbol: str, seed: int, n: int = N) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    regime = 1 + 4 * (np.sin(np.arange(n) / 90) > 0.95)          # épisodes de forte volatilité
    close = 100 * np.exp(np.cumsum(rng.normal(0, 0.0008, n) * regime))
    return pd.DataFrame({
        "symbol": symbol, "exchange": "binance", "asset_class": "gold" if symbol != "BTCUSDT" else "crypto",
        "minute": pd.date_range("2026-11-01", periods=n, freq="min"),
        "open": close, "high": close * 1.0005, "low": close * 0.9995, "close": close,
        "volume": rng.gamma(2.0, 5.0, n) * regime, "trades": rng.integers(10, 100, n) * regime,
        "vwap": close, "taker_buy_ratio": rng.random(n),
    })


def test_training_chain_runs_end_to_end(spark_local):
    pdf = pd.concat([synthetic("BTCUSDT", 1), synthetic("XAUUSDT", 2)], ignore_index=True)
    ohlcv = spark_local.createDataFrame(pdf).withColumn("trades", F.col("trades").cast("bigint"))
    feats = build_features(ohlcv).where(F.col("label").isNotNull()).withColumn("label", F.col("label").cast("double"))
    assert set(FEATURE_COLUMNS) <= set(feats.columns)

    train, val, test, split = chrono_split(feats)
    max_train = train.agg(F.max("minute")).first()[0]
    min_val = val.agg(F.min("minute")).first()[0]
    assert (min_val - max_train).total_seconds() > split["gap_minutes"] * 60

    usable = usable_features(train)
    assert "paxg_premium_vs_xauusdt" not in usable  # pas de PAXGUSDT dans ces données : colonne vide écartée
    prep = preprocessing(usable).fit(train)
    tr, va, te = (with_weights(prep.transform(d), 5.0) for d in (train, val, test))
    from pyspark.ml.classification import LogisticRegression

    model = LogisticRegression(maxIter=20, featuresCol="features", labelCol="label", weightCol="weight").fit(tr)
    context = te.select(*KEYS, "rv_15", "p95_rv_15").toPandas()
    m, y, p = split_metrics(scores(model, va), scores(model, te), context)
    assert len(y) == te.count() and ((p >= 0) & (p <= 1)).all()
    # AUC-ROC indéfinie (NaN) si la tranche test synthétique ne contient qu'une classe ; sinon dans [0, 1].
    auc = m["test_auc_roc"]
    assert (np.isnan(auc) and len(set(y)) < 2) or 0.0 <= auc <= 1.0
    assert m["test_tp"] + m["test_fn"] == int(y.sum())
