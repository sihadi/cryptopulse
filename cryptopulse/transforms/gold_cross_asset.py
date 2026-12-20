"""Gold transversal : crypto × or et liquidations par minute (CAHIER_DES_CHARGES.md 5.3 ; EX-07).

Fonctions pures partagées par le flux (`gold_stream.py`) et le batch (`gold_batch.py`).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cryptopulse.transforms.silver import market_closed

# Séries utilisées : (plateforme, symbole) → nom de colonne
SERIES = {
    ("binance", "BTCUSDT"): "btc",
    ("coinbase", "BTCUSD"): "btc_coinbase",
    ("kraken", "BTCUSD"): "btc_kraken",
    ("binance", "PAXGUSDT"): "paxg",
    ("binance", "XAUUSDT"): "xauusdt",
}
CROSS_COLUMNS = ["btc_xau_ratio", "btc_xau_corr_24h", "paxg_premium_vs_spot", "xauusdt_premium_vs_spot",
                 "btc_premium_coinbase", "btc_premium_kraken", "gold_market_closed"]
CROSS_SCHEMA = ("minute timestamp, btc_close double, xau_spot double, btc_xau_ratio double, btc_xau_corr_24h double, "
                "paxg_premium_vs_spot double, xauusdt_premium_vs_spot double, btc_premium_coinbase double, "
                "btc_premium_kraken double, gold_market_closed boolean")


def xau_spot_1m(gold_spot: DataFrame) -> DataFrame:
    """Dernière cotation XAU (gold-api ou Dukascopy) de chaque minute."""
    return (
        gold_spot.where((F.col("symbol") == "XAU") & F.col("price").isNotNull())
        .withColumn("minute", F.date_trunc("minute", "event_ts"))
        .groupBy("minute").agg(F.max_by("price", "event_ts").alias("xau_spot"))
    )


def cross_pdf(pdf: pd.DataFrame) -> pd.DataFrame:
    """Calculs sur la série large triée par minute : l'or spot est reporté sur les minutes sans cotation
    (marché fermé, cache 30 s de gold-api) ; corrélation 24 h des log-rendements 1 min (fenêtre passée)."""
    pdf = pdf.sort_values("minute").reset_index(drop=True)
    for c in ("btc", "btc_coinbase", "btc_kraken", "paxg", "xauusdt", "xau_spot"):
        if c not in pdf:
            pdf[c] = np.nan
        pdf[c] = pdf[c].astype(float)
    xau = pdf["xau_spot"].ffill()
    btc = pdf["btc"]
    out = pd.DataFrame({"minute": pdf["minute"], "btc_close": btc, "xau_spot": xau})
    out["btc_xau_ratio"] = btc / xau
    r_btc, r_xau = np.log(btc / btc.shift()), np.log(xau / xau.shift())
    out["btc_xau_corr_24h"] = r_btc.rolling(1440, min_periods=60).corr(r_xau)
    out["paxg_premium_vs_spot"] = pdf["paxg"] / xau - 1
    out["xauusdt_premium_vs_spot"] = pdf["xauusdt"] / xau - 1
    out["btc_premium_coinbase"] = pdf["btc_coinbase"] / btc - 1
    out["btc_premium_kraken"] = pdf["btc_kraken"] / btc - 1
    out["gold_market_closed"] = pdf["gold_market_closed"].astype(bool)
    return out.replace([np.inf, -np.inf], np.nan)


def cross_asset_1m(ohlcv: DataFrame, gold_spot: DataFrame, layer_source: str, pipeline_run_id: str) -> DataFrame:
    """`gold.cross_asset_1m` : une ligne par minute (série large BTC multi-plateformes, PAXG, XAUUSDT, XAU spot)."""
    key = F.concat_ws(":", "exchange", "symbol")
    wanted = [F.lit(f"{e}:{s}") for e, s in SERIES]
    closes = ohlcv.where(key.isin(*wanted)).withColumn("serie", key)
    wide = closes.groupBy("minute").pivot("serie", [f"{e}:{s}" for e, s in SERIES]).agg(F.first("close"))
    for (e, s), name in SERIES.items():
        wide = wide.withColumnRenamed(f"{e}:{s}", name)
    wide = (wide.join(xau_spot_1m(gold_spot), "minute", "full_outer")
            .withColumn("gold_market_closed", market_closed(F.col("minute")))
            .withColumn("_one", F.lit(1)))
    return (
        wide.groupBy("_one").applyInPandas(lambda pdf: cross_pdf(pdf.drop(columns="_one")), CROSS_SCHEMA)
        .withColumn("layer_source", F.lit(layer_source))
        .withColumn("_gold_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
    )


def liquidations_1m(liquidations: DataFrame, layer_source: str, pipeline_run_id: str) -> DataFrame:
    """`gold.liquidations_1m` : un ordre de liquidation SELL ferme une position longue (long_liq_usd), BUY une
    courte. `liq_zscore` = écart du total à la moyenne des 60 minutes précédentes avec liquidations, en écarts-types ;
    `cascade_flag` si le z-score dépasse 3."""
    per_min = (
        liquidations.where(F.col("quote_qty").isNotNull())
        .withColumn("minute", F.date_trunc("minute", "event_ts"))
        .groupBy("symbol", "minute")
        .agg(F.sum(F.when(F.col("side") == "SELL", F.col("quote_qty")).otherwise(0.0)).alias("long_liq_usd"),
             F.sum(F.when(F.col("side") == "BUY", F.col("quote_qty")).otherwise(0.0)).alias("short_liq_usd"))
        .withColumn("total", F.col("long_liq_usd") + F.col("short_liq_usd"))
    )
    w = Window.partitionBy("symbol").orderBy("minute").rowsBetween(-60, -1)
    z = (F.col("total") - F.avg("total").over(w)) / F.nullif(F.stddev_pop("total").over(w), F.lit(0.0))
    return (
        per_min.withColumn("liq_zscore", z)
        .withColumn("cascade_flag", F.coalesce(F.col("liq_zscore") > 3, F.lit(False)))
        .drop("total")
        .withColumn("layer_source", F.lit(layer_source))
        .withColumn("_gold_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
    )
