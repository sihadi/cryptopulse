"""Gold risque clients : exposition et VaR 95 % à 1 jour par simulation historique (CAHIER_DES_CHARGES.md 6.11 ; EX-07).

Entrées pseudonymisées uniquement (`silver.positions`) : aucune PII ne rejoint Gold.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

HISTORY_DAYS = 250
TOP_N = 20


def daily_returns(ohlcv: DataFrame, history_days: int = HISTORY_DAYS) -> DataFrame:
    """Rendements journaliers simples par symbole (clôture du dernier trade du jour, toutes plateformes Binance
    d'abord) sur les `history_days` derniers jours disponibles."""
    closes = (
        ohlcv.where(F.col("exchange") == "binance")
        .withColumn("day", F.to_date("minute"))
        .groupBy("symbol", "day").agg(F.max_by("close", "minute").alias("close"))
    )
    w = Window.partitionBy("symbol").orderBy("day")
    rets = closes.withColumn("ret", F.col("close") / F.lag("close").over(w) - 1).where(F.col("ret").isNotNull())
    recent = Window.partitionBy("symbol").orderBy(F.col("day").desc())
    return rets.withColumn("_n", F.row_number().over(recent)).where(F.col("_n") <= history_days).drop("_n")


def client_risk(positions: DataFrame, last_prices: DataFrame, returns: DataFrame, day, pipeline_run_id: str
                ) -> DataFrame:
    """`gold.client_risk` du jour `day` : valeur de chaque position au dernier prix, P&L simulé du portefeuille
    pour chaque jour historique (Σ valeur × rendement de l'actif ce jour-là), VaR 95 % = −5e centile de ce P&L.
    `rank` = rang par VaR décroissante ; seuls les `TOP_N` premiers sont gardés (6.11)."""
    pos = (
        positions.where(~F.coalesce(F.col("is_deleted"), F.lit(False)))
        .join(last_prices, "symbol")
        .withColumn("value", F.col("qty").cast("double") * F.col("price"))
    )
    exposure = pos.groupBy("client_pseudo_id").agg(
        F.map_from_entries(F.collect_list(F.struct("symbol", "value"))).alias("exposure_by_asset"),
        F.sum("value").alias("exposure_usd"),
    )
    pnl = (
        pos.join(returns.select("symbol", F.col("day").alias("hist_day"), "ret"), "symbol")
        .groupBy("client_pseudo_id", "hist_day").agg(F.sum(F.col("value") * F.col("ret")).alias("pnl"))
    )
    var = pnl.groupBy("client_pseudo_id").agg(
        (-F.percentile_approx("pnl", 0.05, 10000)).alias("var_95_1d"), F.count("hist_day").alias("history_days"))
    w = Window.orderBy(F.col("var_95_1d").desc(), F.col("client_pseudo_id"))
    return (
        exposure.join(var, "client_pseudo_id")
        .withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= TOP_N)
        .withColumn("day", F.lit(day).cast("date"))
        .withColumn("_gold_ts", F.current_timestamp())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
        .select("client_pseudo_id", "day", "exposure_by_asset", "exposure_usd", "var_95_1d", "history_days", "rank",
                "_gold_ts", "_pipeline_run_id")
    )


def last_prices(ohlcv: DataFrame) -> DataFrame:
    """Dernier prix de clôture connu par symbole (toutes plateformes, la minute la plus récente)."""
    return ohlcv.groupBy("symbol").agg(F.max_by("close", "minute").alias("price"))
