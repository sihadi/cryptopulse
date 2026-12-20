"""Gold marché : bougies 1 min, indicateurs techniques, sessions (CAHIER_DES_CHARGES.md 5.3, 6.6, 6.8 ; EX-07, EX-08).

Une seule implémentation pour les deux chemins de la Lambda : `gold_stream.py` (speed, minutes touchées par le
micro-lot) et `gold_batch.py` / `gold_reconcile.py` (batch, un jour complet) appellent les mêmes fonctions ; seule
la colonne `layer_source` diffère (`test_speed_batch_same_logic.py`).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

OHLCV_KEYS = ["symbol", "exchange", "minute"]
OHLCV_COLUMNS = ["symbol", "exchange", "asset_class", "minute", "open", "high", "low", "close", "volume",
                 "quote_volume", "trades", "vwap", "taker_buy_ratio", "layer_source", "_gold_ts", "_pipeline_run_id"]


def ohlcv_1m(trades: DataFrame, layer_source: str, pipeline_run_id: str) -> DataFrame:
    """Bougies 1 min par (symbole, plateforme) à partir de trades Silver (spot et perpétuels).

    Ouverture / clôture = premier / dernier trade de la minute (ordre `event_ts` puis identifiant de trade),
    `taker_buy_ratio` = part du volume dont l'agresseur achète.
    """
    order = F.struct("event_ts", F.col("trade_id").try_cast("bigint"), "trade_id")
    return (
        trades.where(F.col("price").isNotNull() & F.col("qty").isNotNull() & F.col("event_ts").isNotNull())
        .withColumn("minute", F.date_trunc("minute", "event_ts"))
        .groupBy("symbol", "exchange", "minute")
        .agg(
            F.first("asset_class", ignorenulls=True).alias("asset_class"),
            F.min_by("price", order).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", order).alias("close"),
            F.sum("qty").alias("volume"),
            F.sum("quote_qty").alias("quote_volume"),
            F.count(F.lit(1)).alias("trades"),
            F.sum(F.when(F.col("side") == "BUY", F.col("qty")).otherwise(0.0)).alias("_buy_qty"),
        )
        .withColumn("vwap", F.col("quote_volume") / F.col("volume"))
        .withColumn("taker_buy_ratio", F.col("_buy_qty") / F.col("volume"))
        .withColumn("layer_source", F.lit(layer_source))
        .withColumn("_gold_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
        .select(*OHLCV_COLUMNS)
    )


INDICATOR_COLUMNS = ["rsi_14", "macd", "macd_signal", "bb_upper", "bb_lower", "bb_pctb", "atr_14", "rv_5",
                     "rv_15", "rv_60"]
INDICATORS_SCHEMA = (
    "symbol string, exchange string, asset_class string, minute timestamp, close double, "
    + ", ".join(f"{c} double" for c in INDICATOR_COLUMNS)
)


def _wilder(s: pd.Series, n: int) -> pd.Series:
    return s.ewm(alpha=1 / n, adjust=False, min_periods=n).mean()


def indicators_pdf(pdf: pd.DataFrame) -> pd.DataFrame:
    """Indicateurs d'UNE série (symbole, plateforme), triée par minute ; fenêtres passées uniquement.

    RSI 14 et ATR 14 lissés à la Wilder, MACD 12/26 et signal 9 (moyennes exponentielles), bandes de Bollinger
    20 × 2σ et %B, volatilités réalisées `rv_n` = écart-type des log-rendements 1 min sur n minutes.
    """
    pdf = pdf.sort_values("minute").reset_index(drop=True)
    close, high, low = pdf["close"].astype(float), pdf["high"].astype(float), pdf["low"].astype(float)
    delta = close.diff()
    gain, loss = _wilder(delta.clip(lower=0), 14), _wilder(-delta.clip(upper=0), 14)
    rs = gain / loss.replace(0.0, np.nan)
    rsi = 100 - 100 / (1 + rs)
    rsi = rsi.where(loss != 0, 100.0).where(gain.notna())
    ema12 = close.ewm(span=12, adjust=False, min_periods=12).mean()
    ema26 = close.ewm(span=26, adjust=False, min_periods=26).mean()
    macd = ema12 - ema26
    signal = macd.ewm(span=9, adjust=False, min_periods=9).mean()
    mid, sd = close.rolling(20).mean(), close.rolling(20).std(ddof=0)
    upper, lower = mid + 2 * sd, mid - 2 * sd
    width = (upper - lower).replace(0.0, np.nan)
    prev_close = close.shift()
    tr = pd.concat([high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
    logret = np.log(close / prev_close)
    out = pdf[["symbol", "exchange", "asset_class", "minute", "close"]].copy()
    out["rsi_14"], out["macd"], out["macd_signal"] = rsi, macd, signal
    out["bb_upper"], out["bb_lower"], out["bb_pctb"] = upper, lower, (close - lower) / width
    out["atr_14"] = _wilder(tr, 14)
    for n in (5, 15, 60):
        out[f"rv_{n}"] = logret.rolling(n).std(ddof=0)
    return out


def indicators_1m(ohlcv: DataFrame, layer_source: str, pipeline_run_id: str) -> DataFrame:
    """`gold.indicators_1m` : `indicators_pdf` par (symbole, plateforme). Le flux fournit les minutes touchées et
    au moins 60 min de contexte, puis ne garde que les minutes touchées (`gold_stream.py`)."""
    cols = ["symbol", "exchange", "asset_class", "minute", "close", "high", "low"]
    return (
        ohlcv.select(*cols).groupBy("symbol", "exchange").applyInPandas(indicators_pdf, INDICATORS_SCHEMA)
        .withColumn("layer_source", F.lit(layer_source))
        .withColumn("_gold_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
    )


def market_session(ts: Column) -> Column:
    """Session de marché (7.1) : Asie 00–08 UTC, Europe 08–13, US 13–21, Nuit 21–24, Week-end (samedi, dimanche)."""
    hour = F.hour(ts)
    return (
        F.when(F.dayofweek(ts).isin(1, 7), "Week-end")
        .when(hour < 8, "Asie").when(hour < 13, "Europe").when(hour < 21, "US").otherwise("Nuit")
    )


REPORT_COLUMNS = ["day", "symbol", "exchange", "minutes_compared", "minutes_batch", "close_mae", "volume_diff_pct",
                  "trades_diff_pct", "missing_minutes_speed"]


def reconciliation_report(speed: DataFrame, batch: DataFrame, day, pipeline_run_id: str) -> DataFrame:
    """`gold.reconciliation_report` du jour `day` (6.9) : bougies speed vs batch par (symbole, plateforme).

    `minutes_compared` = minutes présentes des deux côtés ; `close_mae` = erreur absolue moyenne des clôtures sur
    ces minutes ; écarts de volume et de nombre de trades en % du batch (sur toutes les minutes du jour) ;
    `missing_minutes_speed` = minutes du batch absentes du flux (coupures du speed layer).
    """
    s = speed.select(*OHLCV_KEYS, F.col("close").alias("s_close"), F.col("volume").alias("s_volume"),
                     F.col("trades").alias("s_trades"))
    b = batch.select(*OHLCV_KEYS, F.col("close").alias("b_close"), F.col("volume").alias("b_volume"),
                     F.col("trades").alias("b_trades"))
    both = s.join(b, OHLCV_KEYS, "full_outer")
    return (
        both.groupBy("symbol", "exchange").agg(
            F.count(F.when(F.col("s_close").isNotNull() & F.col("b_close").isNotNull(), 1)).alias("minutes_compared"),
            F.count("b_close").alias("minutes_batch"),
            F.avg(F.abs(F.col("s_close") - F.col("b_close"))).alias("close_mae"),
            (100 * (F.sum("s_volume") - F.sum("b_volume")) / F.sum("b_volume")).alias("volume_diff_pct"),
            (100 * (F.sum("s_trades") - F.sum("b_trades")) / F.sum("b_trades")).alias("trades_diff_pct"),
            F.count(F.when(F.col("s_close").isNull() & F.col("b_close").isNotNull(), 1)).alias("missing_minutes_speed"),
        )
        .withColumn("day", F.lit(day).cast("date"))
        .select(*REPORT_COLUMNS)
        .withColumn("_gold_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
    )


def ohlcv_from_klines(bronze_klines: DataFrame, pipeline_run_id: str) -> DataFrame:
    """Bougies 1 min des archives klines Binance (`bronze.batch_binance_klines`, une ligne CSV dans `raw`) au schéma
    de `gold.ohlcv_1m` (`layer_source='batch'`) : historique d'entraînement du modèle (P5), mêmes colonnes que
    `ohlcv_1m`.

    CSV : open_time, open, high, low, close, volume, close_time, quote_volume, count, taker_buy_volume, … ;
    `open_time` en µs pour le spot depuis 2025, en ms pour les perpétuels ; l'en-tête éventuel est ignoré.
    Les perpétuels (XAUUSDT) gardent `exchange='binance'`, comme dans le flux (`gold_cross_asset.SERIES`).
    """
    from cryptopulse.transforms.silver import asset_class_of

    f = F.split(F.col("raw"), ",")
    t_raw = f.getItem(0).try_cast("bigint")

    def num(i: int) -> Column:
        return f.getItem(i).try_cast("double")

    return (
        bronze_klines.where(t_raw.isNotNull())
        .withColumn("minute", F.when(t_raw >= 10**14, F.timestamp_micros(t_raw)).otherwise(F.timestamp_millis(t_raw)))
        .withColumn("exchange", F.lit("binance"))
        .withColumn("asset_class", asset_class_of(F.col("symbol")))
        .withColumn("open", num(1)).withColumn("high", num(2)).withColumn("low", num(3)).withColumn("close", num(4))
        .withColumn("volume", num(5)).withColumn("quote_volume", num(7))
        .withColumn("trades", f.getItem(8).try_cast("bigint"))
        # minute sans échange dans l'archive (volume 0, fréquent sur PAXG) : NULL plutôt qu'une erreur ANSI
        .withColumn("vwap", F.try_divide(F.col("quote_volume"), F.col("volume")))
        .withColumn("taker_buy_ratio", F.try_divide(num(9), F.col("volume")))
        .withColumn("layer_source", F.lit("batch"))
        .withColumn("_gold_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
        .select(*OHLCV_COLUMNS)
        .dropDuplicates(OHLCV_KEYS)
    )
