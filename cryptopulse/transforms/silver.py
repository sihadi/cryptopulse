"""Silver : données typées, UTC, une ligne par `event_id` (CAHIER_DES_CHARGES.md 5.3, 6.5 ; EX-04, EX-06, EX-19).

Fonctions pures `DataFrame -> DataFrame` appelées par `silver_stream.py` (et `silver_batch.py`). Elles ne filtrent
rien : toute valeur illisible devient NULL via `try_cast` (Spark 4, ANSI actif) et c'est la suite Great
Expectations de la table qui envoie la ligne en quarantaine (`cryptopulse.quality`). Chaque sortie garde `raw`
(message Bronze) pour la quarantaine ; il est retiré avant l'écriture dans la table Silver.

Entrées : `bronze.market_events` (enveloppe 5.1 dans `raw`) et `bronze.cdc_events` (Debezium, PII chiffrées).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from cryptopulse.envelope import COIN_MARGINED
from cryptopulse.privacy import decrypt_col, pseudonym_col

# Colonnes techniques communes (5.2) ; `_dq_suite_version` est ajoutée par la validation.
TECH_COLUMNS = ("event_id", "_source", "_source_type", "_kafka_topic", "_kafka_partition", "_kafka_offset",
                "_ingest_ts", "_bronze_ts", "_silver_ts", "_pipeline_run_id")
EXCHANGES = {"binance": "binance", "binance_futures": "binance", "coinbase": "coinbase", "kraken": "kraken"}


def _p(path: str) -> Column:
    """Champ du payload source (texte) ; NULL s'il est absent."""
    return F.get_json_object(F.col("raw"), f"$.payload.{path}")


def _num(col: Column) -> Column:
    return col.try_cast("double")


def _tech(df: DataFrame, pipeline_run_id: str) -> DataFrame:
    return df.withColumn("_silver_ts", F.current_timestamp()).withColumn("_pipeline_run_id", F.lit(pipeline_run_id))


def _select(df: DataFrame, business: list[str]) -> DataFrame:
    return df.select(*business, *TECH_COLUMNS, "raw")


def of_type(bronze: DataFrame, *event_types: str) -> DataFrame:
    return bronze.where(F.col("event_type").isin(*event_types))


# --------------------------------------------------------------------------- marché (bronze.market_events)

TRADES_COLUMNS = ["exchange", "market", "symbol", "asset_class", "trade_id", "price", "qty", "quote_qty", "side",
                  "event_ts", "ret_1s_abs", "ts_lag_s"]


def trades(bronze: DataFrame, pipeline_run_id: str) -> DataFrame:
    """Trades Binance spot (WS `p/q/t/m`, REST `price/qty/id/isBuyerMaker`), Binance Futures aggTrade or/argent
    (`a`), Coinbase matches (`price/size`, `side` = côté du maker), Kraken v2 (`price/qty`, `side` = côté du taker).
    `side` = côté de l'agresseur (taker). `ret_1s_abs` : variation absolue vs trade précédent du même marché à
    moins d'1 s (règle « rendement 1 s < 20 % ») ; `ts_lag_s` : âge de l'événement (règle « event_ts ≤ now + 5 s »).
    """
    df = of_type(bronze, "trade")
    price = _num(F.coalesce(_p("p"), _p("price")))
    qty = _num(F.coalesce(_p("q"), _p("qty"), _p("size")))
    maker_is_buyer = F.lower(F.coalesce(_p("m"), _p("isBuyerMaker")))
    side = (
        F.when(F.col("_source").isin("binance", "binance_futures"),
               F.when(maker_is_buyer == "true", "SELL").when(maker_is_buyer == "false", "BUY"))
        .when(F.col("_source") == "coinbase",
              F.when(F.lower(_p("side")) == "buy", "SELL").when(F.lower(_p("side")) == "sell", "BUY"))
        .when(F.col("_source") == "kraken", F.upper(_p("side")))
    )
    exchange = F.coalesce(*[F.when(F.col("_source") == s, F.lit(e)) for s, e in EXCHANGES.items()])
    df = (
        df.withColumn("exchange", exchange)
        .withColumn("market", F.when(F.col("_source") == "binance_futures", "perp").otherwise("spot"))
        .withColumn("trade_id", F.coalesce(_p("t"), _p("a"), _p("id"), _p("trade_id")))
        .withColumn("price", price)
        .withColumn("qty", qty)
        .withColumn("quote_qty", F.coalesce(_num(_p("quoteQty")), price * qty))
        .withColumn("side", side)
    )
    return _trades_tail(df, pipeline_run_id)


def _trades_tail(df: DataFrame, pipeline_run_id: str) -> DataFrame:
    """Colonnes de contrôle communes au flux et aux archives (mêmes règles GX des deux côtés)."""
    w = Window.partitionBy("exchange", "market", "symbol").orderBy("event_ts", "trade_id")
    prev_price, prev_ts = F.lag("price").over(w), F.lag("event_ts").over(w)
    gap_ms = F.unix_millis("event_ts") - F.unix_millis(prev_ts)
    df = (
        df.withColumn("ret_1s_abs", F.when(gap_ms <= 1000, F.abs(F.col("price") / prev_price - 1)))
        .withColumn("ts_lag_s", (F.unix_millis(F.current_timestamp()) - F.unix_millis("event_ts")) / 1000.0)
    )
    return _select(_tech(df, pipeline_run_id), TRADES_COLUMNS)


def asset_class_of(symbol: Column) -> Column:
    """Classe d'actif d'un symbole normalisé (même règle que l'enveloppe du flux, 5.1)."""
    return (F.when(symbol.startswith("PAXG") | symbol.startswith("XAU"), "gold")
            .when(symbol.startswith("XAG"), "silver").otherwise("crypto"))


def trades_from_archive(bronze_batch: DataFrame, pipeline_run_id: str) -> DataFrame:
    """Trades spot Binance des archives (`bronze.batch_binance_trades`, une ligne CSV dans `raw`) au schéma de
    `trades` : même `event_id` que le flux (5.1), mêmes colonnes, mêmes contrôles (chemin batch de la Lambda).

    Colonnes CSV : id, price, qty, quoteQty, time, isBuyerMaker, isBestMatch ; `time` en µs depuis 2025 (ms avant).
    Les colonnes Kafka restent NULL : la ligne d'origine se retrouve par `event_id` dans Bronze (`_source_file`).
    """
    f = F.split(F.col("raw"), ",")
    t_raw = f.getItem(4).try_cast("bigint")
    event_ts = F.when(t_raw >= 10**14, F.timestamp_micros(t_raw)).otherwise(F.timestamp_millis(t_raw))
    maker_is_buyer = F.lower(F.trim(f.getItem(5)))
    df = (
        bronze_batch.withColumn("exchange", F.lit("binance")).withColumn("market", F.lit("spot"))
        .withColumn("asset_class", asset_class_of(F.col("symbol")))
        .withColumn("trade_id", F.trim(f.getItem(0)))
        .withColumn("price", _num(f.getItem(1))).withColumn("qty", _num(f.getItem(2)))
        .withColumn("quote_qty", F.coalesce(_num(f.getItem(3)), F.col("price") * F.col("qty")))
        .withColumn("side", F.when(maker_is_buyer == "true", "SELL").when(maker_is_buyer == "false", "BUY"))
        .withColumn("event_ts", event_ts)
    )
    for c in ("_kafka_topic", "_kafka_partition", "_kafka_offset"):
        df = df.withColumn(c, F.lit(None).cast("int" if c == "_kafka_partition" else
                                               "bigint" if c == "_kafka_offset" else "string"))
    return _trades_tail(df, pipeline_run_id)


BOOK_COLUMNS = ["exchange", "symbol", "asset_class", "bid", "bid_qty", "ask", "ask_qty", "event_ts"]


def book_ticks(bronze: DataFrame, pipeline_run_id: str) -> DataFrame:
    df = (
        of_type(bronze, "book")
        .withColumn("exchange", F.lit("binance"))
        .withColumn("bid", _num(_p("b"))).withColumn("bid_qty", _num(_p("B")))
        .withColumn("ask", _num(_p("a"))).withColumn("ask_qty", _num(_p("A")))
    )
    return _select(_tech(df, pipeline_run_id), BOOK_COLUMNS)


FUNDING_COLUMNS = ["symbol", "asset_class", "mark_price", "index_price", "funding_rate", "next_funding_ts",
                   "event_ts"]


def funding(bronze: DataFrame, pipeline_run_id: str) -> DataFrame:
    """markPriceUpdate Binance Futures (crypto et perpétuels or/argent) : `p` marque, `i` indice, `r` funding."""
    df = (
        of_type(bronze, "mark_price")
        .withColumn("mark_price", _num(_p("p"))).withColumn("index_price", _num(_p("i")))
        .withColumn("funding_rate", _num(_p("r")))
        .withColumn("next_funding_ts", F.timestamp_millis(_p("T").try_cast("bigint")))
    )
    return _select(_tech(df, pipeline_run_id), FUNDING_COLUMNS)


LIQUIDATIONS_COLUMNS = ["symbol", "side", "price", "qty", "quote_qty", "event_ts"]


def liquidations(bronze: DataFrame, pipeline_run_id: str) -> DataFrame:
    """forceOrder : `o.S` sens de l'ordre de liquidation, `o.ap` prix moyen (sinon `o.p`), `o.q` quantité."""
    price = _num(F.coalesce(F.nullif(_p("o.ap"), F.lit("0")), _p("o.p")))
    qty = _num(_p("o.q"))
    df = (
        of_type(bronze, "liquidation")
        .withColumn("side", F.upper(_p("o.S"))).withColumn("price", price).withColumn("qty", qty)
        .withColumn("quote_qty", F.when(~F.col("symbol").rlike(COIN_MARGINED), price * qty)  # sinon : nb de contrats
                    .otherwise(qty * F.when(F.col("symbol").startswith("BTCUSD_"), 100).otherwise(10)))
    )
    return _select(_tech(df, pipeline_run_id), LIQUIDATIONS_COLUMNS)


OI_COLUMNS = ["symbol", "oi", "event_ts"]


def open_interest(bronze: DataFrame, pipeline_run_id: str) -> DataFrame:
    df = of_type(bronze, "open_interest").withColumn("oi", _num(_p("openInterest")))
    return _select(_tech(df, pipeline_run_id), OI_COLUMNS)


GOLD_SPOT_COLUMNS = ["symbol", "price", "source", "bid", "ask", "event_ts", "market_closed", "ret_vs_prev_abs"]


def market_closed(ts: Column) -> Column:
    """Or spot fermé du vendredi 21:00 UTC au dimanche 22:00 UTC (CAHIER_DES_CHARGES.md 4.2 : trous normaux)."""
    dow, hour = F.dayofweek(ts), F.hour(ts)  # 1 = dimanche … 7 = samedi
    return (dow == 7) | ((dow == 6) & (hour >= 21)) | ((dow == 1) & (hour < 22))


def gold_spot(bronze: DataFrame, pipeline_run_id: str) -> DataFrame:
    """gold-api (`price`) ; `ret_vs_prev_abs` = écart avec la cotation précédente du même métal (règle < 5 %)."""
    df = (
        of_type(bronze, "spot")
        .withColumn("price", _num(_p("price")))
        .withColumn("source", F.col("_source"))
        .withColumn("bid", F.lit(None).cast("double")).withColumn("ask", F.lit(None).cast("double"))
        .withColumn("market_closed", market_closed(F.col("event_ts")))
    )
    w = Window.partitionBy("symbol", "source").orderBy("event_ts")
    df = df.withColumn("ret_vs_prev_abs", F.abs(F.col("price") / F.lag("price").over(w) - 1))
    return _select(_tech(df, pipeline_run_id), GOLD_SPOT_COLUMNS)


SENTIMENT_COLUMNS = ["fng_value", "fng_class", "day", "event_ts"]


def sentiment(bronze: DataFrame, pipeline_run_id: str) -> DataFrame:
    df = (
        of_type(bronze, "fng")
        .withColumn("fng_value", _p("data[0].value").try_cast("int"))
        .withColumn("fng_class", _p("data[0].value_classification"))
        .withColumn("day", F.to_date("event_ts"))
    )
    return _select(_tech(df, pipeline_run_id), SENTIMENT_COLUMNS)


ONCHAIN_COLUMNS = ["kind", "height", "tx_count", "size_bytes", "weight", "mempool_tx_count", "event_ts"]


def onchain_btc(bronze: DataFrame, pipeline_run_id: str) -> DataFrame:
    """mempool.space : blocs (`height`, `tx_count`, `size`, `weight`) et statistiques du mempool (`count`)."""
    df = (
        of_type(bronze, "block", "stats")
        .withColumn("kind", F.col("event_type"))
        .withColumn("height", _p("height").try_cast("bigint"))
        .withColumn("tx_count", _p("tx_count").try_cast("bigint"))
        .withColumn("size_bytes", _p("size").try_cast("bigint"))
        .withColumn("weight", _p("weight").try_cast("bigint"))
        .withColumn("mempool_tx_count", F.coalesce(_p("mempoolInfo.size"), _p("count")).try_cast("bigint"))
    )
    return _select(_tech(df, pipeline_run_id), ONCHAIN_COLUMNS)


# Table Silver → (fonction, types d'événements Bronze lus)
MARKET_TABLES = {
    "trades": trades,
    "book_ticks": book_ticks,
    "funding": funding,
    "liquidations": liquidations,
    "open_interest": open_interest,
    "gold_spot": gold_spot,
    "sentiment": sentiment,
    "onchain_btc": onchain_btc,
}


# --------------------------------------------------------------------------- clients (bronze.cdc_events)
# Le pseudonyme remplace client_id ; les PII ne sont jamais écrites : seule la date de naissance est déchiffrée,
# le temps de calculer la tranche d'âge. `raw` (chiffrés) n'est pas propagé : la quarantaine garde l'event_id.

def _after(field: str) -> Column:
    return F.coalesce(F.get_json_object(F.col("raw"), f"$.after.{field}"),
                      F.get_json_object(F.col("raw"), f"$.before.{field}"))


def _cdc_tech(df: DataFrame, pipeline_run_id: str) -> DataFrame:
    return (
        _tech(df, pipeline_run_id)
        .withColumn("raw", F.lit(None).cast("string"))
        .withColumn("is_deleted", F.col("op") == "d")
    )


CLIENTS_COLUMNS = ["client_pseudo_id", "country", "age_band", "risk_profile", "created_at", "updated_at",
                   "is_deleted", "event_ts"]


def age_band(birth_date: Column, at: Column) -> Column:
    """Tranche de 10 ans (« 30-39 ») de l'âge à la date `at`."""
    years = F.floor(F.months_between(at, birth_date) / 12)
    low = (F.floor(years / 10) * 10).cast("int")
    return F.when(birth_date.isNotNull(), F.concat(low.cast("string"), F.lit("-"), (low + 9).cast("string")))


def clients(cdc: DataFrame, keys: DataFrame, pseudo_secret: str, pipeline_run_id: str) -> DataFrame:
    """Événements `clients` + clés (`client_id`, `key`) → silver.clients (aucune PII ; tombstones ignorées)."""
    df = cdc.where((F.col("table_name") == "clients") & F.col("raw").isNotNull())
    df = df.drop("key").join(F.broadcast(keys), "client_id", "left")
    days = decrypt_col(_after("birth_date"), F.col("key"), F.col("client_id")).try_cast("int")
    birth = F.date_add(F.lit("1970-01-01").cast("date"), days)
    df = (
        df.withColumn("client_pseudo_id", pseudonym_col(F.col("client_id"), pseudo_secret))
        .withColumn("country", _after("country"))
        .withColumn("risk_profile", _after("risk_profile"))
        .withColumn("created_at", F.try_to_timestamp(_after("created_at")))
        .withColumn("updated_at", F.try_to_timestamp(_after("updated_at")))
        .withColumn("age_band", age_band(birth, F.coalesce(F.col("event_ts"), F.current_timestamp())))
    )
    return _select(_cdc_tech(df, pipeline_run_id), CLIENTS_COLUMNS)


ORDERS_COLUMNS = ["order_id", "client_pseudo_id", "symbol", "side", "qty", "price", "status", "created_at",
                  "is_deleted", "event_ts"]


def orders(cdc: DataFrame, pseudo_secret: str, pipeline_run_id: str) -> DataFrame:
    df = (
        cdc.where((F.col("table_name") == "orders") & F.col("raw").isNotNull())
        .withColumn("order_id", _after("order_id").try_cast("bigint"))
        .withColumn("client_pseudo_id", pseudonym_col(F.col("client_id"), pseudo_secret))
        .withColumn("symbol", _after("symbol")).withColumn("side", F.upper(_after("side")))
        .withColumn("qty", _after("qty").try_cast("decimal(28,10)"))
        .withColumn("price", _after("price").try_cast("decimal(28,10)"))
        .withColumn("status", _after("status"))
        .withColumn("created_at", F.try_to_timestamp(_after("created_at")))
    )
    return _select(_cdc_tech(df, pipeline_run_id), ORDERS_COLUMNS)


POSITIONS_COLUMNS = ["client_pseudo_id", "symbol", "qty", "avg_price", "updated_at", "is_deleted", "event_ts"]


def positions(cdc: DataFrame, pseudo_secret: str, pipeline_run_id: str) -> DataFrame:
    df = (
        cdc.where((F.col("table_name") == "positions") & F.col("raw").isNotNull())
        .withColumn("client_pseudo_id", pseudonym_col(F.col("client_id"), pseudo_secret))
        .withColumn("symbol", _after("symbol"))
        .withColumn("qty", _after("qty").try_cast("decimal(28,10)"))
        .withColumn("avg_price", _after("avg_price").try_cast("decimal(28,10)"))
        .withColumn("updated_at", F.try_to_timestamp(_after("updated_at")))
    )
    return _select(_cdc_tech(df, pipeline_run_id), POSITIONS_COLUMNS)


# Clé de MERGE de chaque table Silver : event_id pour le marché (5.3), clé métier pour les entités CDC (état courant).
MERGE_KEYS = {**{t: ("event_id",) for t in MARKET_TABLES},
              "clients": ("client_pseudo_id",), "orders": ("order_id",), "positions": ("client_pseudo_id", "symbol")}


def latest_per_key(df: DataFrame, keys: tuple[str, ...]) -> DataFrame:
    """Une ligne par clé dans le lot : la plus récente (offset Kafka le plus grand), pour un MERGE déterministe."""
    w = Window.partitionBy(*keys).orderBy(F.col("event_ts").desc_nulls_last(), F.col("_kafka_partition").desc(),
                                          F.col("_kafka_offset").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
