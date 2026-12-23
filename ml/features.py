"""Features et label du modèle « choc de volatilité à 15 min » (CAHIER_DES_CHARGES.md 7.2 ; EX-10).

Une ligne par (symbole, plateforme, minute t). Toutes les features n'utilisent que des minutes ≤ t (fenêtres
passées) ; seul le label regarde ]t, t+15]. Le même code sert à l'entraînement (historique) et au scoring en continu
(`spark/jobs/scoring_stream.py`) : une seule implémentation (règle 3).

- Rendements : log-rendements 1, 5, 15, 60 min.
- Volatilité : rv_5 / rv_15 / rv_60 et ATR 14 (`gold_market.indicators_pdf`), ratio rv_15 / rv_60, amplitude de la
  bougie, `vol_ratio_p95` = rv_15 / p95 de rv_15 sur [t − 7 j, t] (aussi le score de la baseline règle).
- Momentum : RSI 14, MACD, signal, %B de Bollinger.
- Microstructure : volume et nombre de trades relatifs à la moyenne 60 min, part acheteuse, écart à la VWAP.
- Crypto × or (`GOLD_FEATURES`, retirées pour l'ablation) : rendement et volatilité 15 min de l'or (XAUUSDT, à défaut
  PAXGUSDT), corrélation 24 h des rendements 1 min BTC / or, prime PAXG vs XAUUSDT.
- Contexte : heure UTC, jour de la semaine.

Label : vol réalisée (écart-type des log-rendements 1 min) sur ]t, t+15] > p95 de rv_15 sur [t − 7 j, t] (au moins
1 jour d'historique, sinon label NULL et ligne non utilisée pour l'entraînement).
"""

from __future__ import annotations

import argparse
import os
import uuid

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cryptopulse.transforms.gold_market import indicators_pdf

HORIZON = 15                 # minutes prédites
P95_WINDOW = 7 * 24 * 60     # 7 jours de minutes
P95_MIN_PERIODS = 24 * 60    # au moins 1 jour d'historique pour le seuil
CORR_WINDOW = 24 * 60

MARKET_FEATURES = [
    "ret_1", "ret_5", "ret_15", "ret_60",
    "rv_5", "rv_15", "rv_60", "atr_pct", "rv_ratio_15_60", "range_pct", "vol_ratio_p95",
    "rsi_14", "macd_pct", "macd_signal_pct", "bb_pctb",
    "vol_rel_60", "trades_rel_60", "taker_buy_ratio", "vwap_dev",
    "hour_utc", "day_of_week",
]
GOLD_FEATURES = ["xau_ret_15", "xau_rv_15", "btc_xau_corr_24h", "paxg_premium_vs_xauusdt"]
FEATURE_COLUMNS = MARKET_FEATURES + GOLD_FEATURES
CATEGORICAL = ["symbol", "asset_class"]

SERIES_SCHEMA = (
    "symbol string, exchange string, asset_class string, minute timestamp, close double, "
    + ", ".join(f"{c} double" for c in MARKET_FEATURES if c not in ("hour_utc", "day_of_week"))
    + ", future_rv_15 double, p95_rv_15 double, label int"
)


def series_features_pdf(pdf: pd.DataFrame) -> pd.DataFrame:
    """Features marché + label d'UNE série (symbole, plateforme), triée par minute."""
    pdf = pdf.sort_values("minute").reset_index(drop=True)
    ind = indicators_pdf(pdf)
    close = pdf["close"].astype(float)
    logret = np.log(close / close.shift())
    out = ind[["symbol", "exchange", "asset_class", "minute", "close", "rv_5", "rv_15", "rv_60", "rsi_14",
               "bb_pctb"]].copy()
    for n in (1, 5, 15, 60):
        out[f"ret_{n}"] = np.log(close / close.shift(n))
    out["atr_pct"] = ind["atr_14"] / close
    out["macd_pct"] = ind["macd"] / close
    out["macd_signal_pct"] = ind["macd_signal"] / close
    out["rv_ratio_15_60"] = ind["rv_15"] / ind["rv_60"].replace(0.0, np.nan)
    out["range_pct"] = (pdf["high"].astype(float) - pdf["low"].astype(float)) / close
    volume, trades = pdf["volume"].astype(float), pdf["trades"].astype(float)
    out["vol_rel_60"] = volume / volume.rolling(60, min_periods=10).mean().replace(0.0, np.nan)
    out["trades_rel_60"] = trades / trades.rolling(60, min_periods=10).mean().replace(0.0, np.nan)
    out["taker_buy_ratio"] = pdf["taker_buy_ratio"].astype(float)
    out["vwap_dev"] = close / pdf["vwap"].astype(float) - 1
    p95 = ind["rv_15"].rolling(P95_WINDOW, min_periods=P95_MIN_PERIODS).quantile(0.95)
    out["p95_rv_15"] = p95
    out["vol_ratio_p95"] = ind["rv_15"] / p95.replace(0.0, np.nan)
    # Futur : écart-type des log-rendements t+1 … t+15 (fenêtre glissante sur la série retournée, décalée d'un pas).
    future = logret[::-1].rolling(HORIZON, min_periods=HORIZON).std(ddof=0)[::-1].shift(-1)
    out["future_rv_15"] = future
    label = (future > p95).astype("float")
    out["label"] = label.where(future.notna() & p95.notna())
    out = out.replace([np.inf, -np.inf], np.nan)
    out["label"] = out["label"].astype("Int32")
    cols = [c.split(" ")[0] for c in SERIES_SCHEMA.split(", ")]
    return out[cols]


def gold_context_pdf(pdf: pd.DataFrame) -> pd.DataFrame:
    """Features crypto × or par minute à partir des clôtures BTC / XAUUSDT / PAXGUSDT (colonnes btc, xau, paxg)."""
    pdf = pdf.sort_values("minute").reset_index(drop=True)
    gold = pdf["xau"].where(pdf["xau"].notna(), pdf["paxg"]).astype(float).ffill()
    btc = pdf["btc"].astype(float).ffill()
    g_ret, b_ret = np.log(gold / gold.shift()), np.log(btc / btc.shift())
    out = pdf[["minute"]].copy()
    out["xau_ret_15"] = np.log(gold / gold.shift(15))
    out["xau_rv_15"] = g_ret.rolling(15).std(ddof=0)
    out["btc_xau_corr_24h"] = b_ret.rolling(CORR_WINDOW, min_periods=60).corr(g_ret)
    out["paxg_premium_vs_xauusdt"] = pdf["paxg"].astype(float) / pdf["xau"].astype(float) - 1
    return out.replace([np.inf, -np.inf], np.nan)


GOLD_SCHEMA = "minute timestamp, " + ", ".join(f"{c} double" for c in GOLD_FEATURES)


def build_features(ohlcv: DataFrame) -> DataFrame:
    """`gold.features_vol_shock` à partir de bougies au schéma `gold.ohlcv_1m` (flux ou historique)."""
    cols = ["symbol", "exchange", "asset_class", "minute", "open", "high", "low", "close", "volume", "trades",
            "vwap", "taker_buy_ratio"]
    series = ohlcv.select(*cols).groupBy("symbol", "exchange").applyInPandas(series_features_pdf, SERIES_SCHEMA)
    binance = ohlcv.where(F.col("exchange") == "binance")
    ref = (binance.groupBy("minute").agg(
        F.max(F.when(F.col("symbol") == "BTCUSDT", F.col("close"))).alias("btc"),
        F.max(F.when(F.col("symbol") == "XAUUSDT", F.col("close"))).alias("xau"),
        F.max(F.when(F.col("symbol") == "PAXGUSDT", F.col("close"))).alias("paxg"))
        .withColumn("_g", F.lit(1)))
    gold = ref.groupBy("_g").applyInPandas(gold_context_pdf, GOLD_SCHEMA)
    return (
        series.join(gold, "minute", "left")
        .withColumn("hour_utc", F.hour("minute").cast("double"))
        .withColumn("day_of_week", F.dayofweek("minute").cast("double"))
        .withColumn("_gold_ts", F.current_timestamp())
    )


# Les archives couvrent 12 mois pour la VaR (Q-52) ; entraîner sur 12 mois demanderait des heures sur cette machine.
HISTORY_DAYS = int(os.environ.get("ML_HISTORY_DAYS", "60"))
TRAIN_SYMBOLS = ["BTCUSDT", "ETHUSDT", "PAXGUSDT", "XAUUSDT"]


def history_ohlcv(spark, run_id: str) -> DataFrame:
    """Historique d'entraînement : klines 1 min des archives (Bronze batch) + bougies Gold des jours non couverts."""
    from cryptopulse.transforms.gold_market import OHLCV_COLUMNS, OHLCV_KEYS, ohlcv_from_klines

    ohlcv_schema = (
        "symbol string, exchange string, asset_class string, minute timestamp, open double, high double, "
        "low double, close double, volume double, quote_volume double, trades bigint, vwap double, "
        "taker_buy_ratio double, layer_source string, _gold_ts timestamp, _pipeline_run_id string"
    )
    if spark.catalog.tableExists("bronze.batch_binance_klines"):
        klines = ohlcv_from_klines(
            spark.table("bronze.batch_binance_klines").where(F.col("symbol").isin(*TRAIN_SYMBOLS)), run_id).where(
            F.col("minute") >= F.date_sub(F.current_date(), HISTORY_DAYS))
    else:
        klines = spark.createDataFrame([], ohlcv_schema)
    if spark.catalog.tableExists("gold.ohlcv_1m"):
        gold = spark.table("gold.ohlcv_1m").where(
            F.col("symbol").isin(*TRAIN_SYMBOLS) & (F.col("exchange") == "binance")).select(*OHLCV_COLUMNS)
        klines = klines.unionByName(gold.join(klines.select(*OHLCV_KEYS), OHLCV_KEYS, "left_anti"))
    return klines


def main(argv: list[str] | None = None) -> int:
    from cryptopulse.config import ML_CONF, get_spark, table_location
    from cryptopulse.delta_io import ensure_table

    ap = argparse.ArgumentParser(description="Construit gold.features_vol_shock depuis l'historique.")
    ap.parse_args(argv)
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"features-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-features", extra_conf=ML_CONF)
    feats = build_features(history_ohlcv(spark, run_id)).withColumn("_pipeline_run_id", F.lit(run_id))
    ensure_table(spark, "gold.features_vol_shock", feats)
    (feats.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .option("path", table_location("gold", "features_vol_shock")).saveAsTable("gold.features_vol_shock"))
    stats = spark.table("gold.features_vol_shock").groupBy("symbol").agg(
        F.count(F.lit(1)).alias("rows"), F.count("label").alias("labelled"), F.avg("label").alias("shock_rate"),
        F.min("minute").alias("first"), F.max("minute").alias("last")).orderBy("symbol").collect()
    for r in stats:
        print(f"[features] {r.symbol}: {r.rows} lignes, {r.labelled} étiquetées, chocs {r.shock_rate or 0:.3%}, "
              f"{r.first} → {r.last}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
