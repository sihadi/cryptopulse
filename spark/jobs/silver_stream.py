"""Speed layer — Bronze → Silver avec Great Expectations et quarantaine (CAHIER_DES_CHARGES.md 6.5 ; EX-04, EX-06, EX-17, EX-19).

Deux requêtes `foreachBatch` (trigger 5 s) :
- `bronze.market_events` → silver.trades, book_ticks, funding, liquidations, open_interest, gold_spot, sentiment,
  onchain_btc : `MERGE` sur `event_id` (une ligne par événement, WS et REST confondus) ;
- `bronze.cdc_events` → silver.clients, orders, positions : état courant par clé métier, suppressions comprises ;
  pseudonyme HMAC, tranche d'âge (date de naissance déchiffrée en mémoire avec la clé de `vault.client_keys`),
  aucune PII écrite.
Pour chaque table du lot : transformation (`cryptopulse.transforms.silver`) → dédoublonnage → suite GX
(`cryptopulse.quality`) → mauvais de toutes les tables : `silver.quarantine` (un commit, avant les MERGE) ;
bons : MERGE ; résultats par règle : `ops.dq_results`.
Les ajouts (quarantaine, résultats) sont idempotents (`txnAppId`/`txnVersion`) ; le MERGE l'est par construction.

Démarrage (Q-32) : la requête marché part des NOUVEAUX événements Bronze (`SILVER_MARKET_START=latest`, l'historique
Bronze passe par le chemin batch) ; la requête CDC part du début (snapshot des 50 000 clients).
"""

from __future__ import annotations

import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cryptopulse import vault
from cryptopulse.config import checkpoint_location, get_spark, layer_location, table_location
from cryptopulse.quality import DQ_RESULTS_SCHEMA, QUARANTINE_SCHEMA, validate
from cryptopulse.transforms import silver as S
from cryptopulse.transforms.bronze import KEYS_SCHEMA

TRIGGER = os.environ.get("SILVER_TRIGGER", "5 seconds")
MARKET_QUERY, CDC_QUERY, FAST_QUERY = "silver_market", "silver_cdc", "silver_market_quarantine"
# Voie rapide (Q-37) : une requête dédiée valide les nouveaux événements marché et n'écrit que la quarantaine et
# ops.dq_results, dans un pool FAIR prioritaire ; la requête principale ne fait plus que les MERGE des lignes bonnes.
FAST_QUARANTINE = os.environ.get("SILVER_FAST_QUARANTINE", "true").lower() == "true"
FAST_TRIGGER = os.environ.get("SILVER_FAST_TRIGGER", "2 seconds")
EVENT_TABLES = {"trade": "trades", "book": "book_ticks", "mark_price": "funding", "liquidation": "liquidations",
                "open_interest": "open_interest", "spot": "gold_spot", "fng": "sentiment", "block": "onchain_btc",
                "stats": "onchain_btc"}
QUARANTINE, DQ_RESULTS = "silver.quarantine", "ops.dq_results"
# Retard toléré (6.5) : un événement plus vieux que le plus ancien du lot moins ce délai n'est plus dédoublonné
# contre Silver ; en échange, le MERGE ne relit que les fichiers récents (statistiques event_ts de Delta).
WATERMARK_MINUTES = int(os.environ.get("SILVER_WATERMARK_MINUTES", "10"))
MERGE_THREADS = int(os.environ.get("SILVER_MERGE_THREADS", "4"))


def ensure_databases(spark) -> None:
    for layer in ("silver", "ops"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer} LOCATION '{layer_location(layer)}'")
    for name, schema in ((QUARANTINE, QUARANTINE_SCHEMA), (DQ_RESULTS, DQ_RESULTS_SCHEMA)):
        layer, table = name.split(".")
        (DeltaTable.createIfNotExists(spark).tableName(name).addColumns(schema)
         .location(table_location(layer, table)).execute())


def _ensure_silver_table(spark, table: str, df: DataFrame) -> None:
    (DeltaTable.createIfNotExists(spark).tableName(f"silver.{table}").addColumns(df.schema)
     .location(table_location("silver", table)).execute())


def _append(df: DataFrame, table: str, query: str, batch_id: int) -> None:
    (df.write.format("delta").mode("append").option("txnAppId", f"{query}:{table}")
     .option("txnVersion", batch_id).saveAsTable(table))


def write_market(spark, table: str, good: DataFrame) -> None:
    """MERGE insert-only sur event_id, restreint aux jours du lot (partitions `event_date`) et à la fenêtre
    [plus ancien event_ts du lot − watermark, …] (saut de fichiers Delta sur les statistiques de event_ts)."""
    good = good.drop("raw").withColumn("event_date", F.to_date("event_ts"))
    _ensure_silver_table(spark, table, good)
    stats = good.agg(F.collect_set("event_date").alias("days"), F.min("event_ts").alias("oldest")).first()
    cond = "t.event_id = s.event_id"
    if stats.days:
        cond += " AND t.event_date IN (" + ", ".join(f"DATE'{d}'" for d in sorted(stats.days)) + ")"
    if stats.oldest is not None:
        cond += (f" AND t.event_ts >= TIMESTAMP'{stats.oldest:%Y-%m-%d %H:%M:%S}' - INTERVAL {WATERMARK_MINUTES}"
                 " MINUTES")
    (DeltaTable.forName(spark, f"silver.{table}").alias("t").merge(good.alias("s"), cond)
     .whenNotMatchedInsertAll().execute())


def write_entity(spark, table: str, good: DataFrame) -> None:
    """État courant par clé métier : mise à jour, insertion, ou suppression si l'événement est un DELETE."""
    keys = S.MERGE_KEYS[table]
    good = S.latest_per_key(good.drop("raw"), keys)
    _ensure_silver_table(spark, table, good)
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, f"silver.{table}").alias("t").merge(good.alias("s"), cond)
     .whenMatchedDelete("s.is_deleted").whenMatchedUpdateAll()
     .whenNotMatchedInsertAll("NOT s.is_deleted").execute())


def process_tables(spark, frames: list[tuple[str, DataFrame]], run_id: str, query: str, batch_id: int,
                   writer, quarantine: bool = True) -> tuple[list, int]:
    """Valide toutes les tables du lot, écrit la quarantaine en UN commit Delta (si `quarantine`), puis les MERGE
    Silver (si `writer`). La quarantaine passe avant les MERGE, plusieurs secondes chacun sur ce disque (Q-37).
    """
    cached = [(table, df.dropDuplicates(["event_id"]).persist()) for table, df in frames]
    try:
        results = [(table, validate(df, table, run_id)) for table, df in cached]
        bad = [v.bad for _, v in results if v.bad_count]
        if quarantine and bad:
            _append(reduce(DataFrame.unionByName, bad), QUARANTINE, query, batch_id)
        # Les MERGE attendent surtout les commits S3 : on les recouvre (tables distinctes, pas de conflit Delta)
        if writer is not None:
            with ThreadPoolExecutor(max_workers=MERGE_THREADS) as pool:
                for future in [pool.submit(writer, spark, table, v.good) for table, v in results]:
                    future.result()
        return [row for _, v in results for row in v.dq_rows], sum(v.bad_count for _, v in results)
    finally:
        for _, df in cached:
            df.unpersist()


def _write_dq(spark, rows: list, query: str, batch_id: int) -> None:
    if rows:
        _append(spark.createDataFrame(rows, DQ_RESULTS_SCHEMA), DQ_RESULTS, query, batch_id)


def market_writer(run_id: str, mode: str = "all"):
    """`all` : quarantaine + MERGE ; `merge` : MERGE seuls (voie rapide active) ; `quarantine` : voie rapide."""
    query = FAST_QUERY if mode == "quarantine" else MARKET_QUERY

    def write(batch: DataFrame, batch_id: int) -> None:
        spark = batch.sparkSession
        if mode == "quarantine":
            spark.sparkContext.setLocalProperty("spark.scheduler.pool", "quarantine")
        batch = batch.persist()
        try:
            types = {r.event_type for r in batch.select("event_type").distinct().collect()}
            frames = [(table, S.MARKET_TABLES[table](batch, run_id))
                      for table in sorted({EVENT_TABLES[t] for t in types if t in EVENT_TABLES})]
            dq, bad = process_tables(spark, frames, run_id, query, batch_id,
                                     None if mode == "quarantine" else write_market,
                                     quarantine=mode != "merge")
            if mode != "merge":
                _write_dq(spark, dq, query, batch_id)
            print(f"[silver_stream] {'quarantine' if mode == 'quarantine' else 'market'} batch={batch_id} "
                  f"types={sorted(types)} quarantaine={bad}", flush=True)
        finally:
            batch.unpersist()

    return write


def cdc_writer(run_id: str):
    conn = vault.connect()
    vault.ensure_schema(conn)
    secret = os.environ["PSEUDO_SECRET"]

    def write(batch: DataFrame, batch_id: int) -> None:
        spark = batch.sparkSession
        batch = batch.persist()
        try:
            tables = {r.table_name for r in batch.select("table_name").distinct().collect()}
            frames = []
            if "clients" in tables:
                ids = [r.client_id for r in batch.where("table_name = 'clients' AND client_id IS NOT NULL")
                       .select("client_id").distinct().collect()]
                keys = spark.createDataFrame(list(vault.ensure_keys(conn, ids).items()), KEYS_SCHEMA)
                frames.append(("clients", S.clients(batch, keys, secret, run_id)))
            frames += [(table, fn(batch, secret, run_id))
                       for table, fn in (("orders", S.orders), ("positions", S.positions)) if table in tables]
            dq, bad = process_tables(spark, frames, run_id, CDC_QUERY, batch_id, write_entity)
            _write_dq(spark, dq, CDC_QUERY, batch_id)
            print(f"[silver_stream] cdc batch={batch_id} tables={sorted(tables)} quarantaine={bad}", flush=True)
        finally:
            batch.unpersist()

    return write


def _bronze_stream(spark, table: str, start_latest: bool):
    reader = spark.readStream.format("delta").option("maxFilesPerTrigger", os.environ.get("SILVER_MAX_FILES", "1000"))
    if start_latest:
        reader = reader.option("startingVersion", "latest")
    return reader.table(table)


def main() -> None:
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"silver_stream-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-silver-stream", extra_conf={
        "spark.cores.max": os.environ.get("STREAM_CORES_MAX", "1"),
        "spark.executor.memory": os.environ.get("STREAM_EXECUTOR_MEMORY", "1g"),
        "spark.scheduler.mode": "FAIR",  # la voie rapide de quarantaine passe entre les tâches des MERGE
    })
    ensure_databases(spark)
    latest = os.environ.get("SILVER_MARKET_START", "latest") == "latest"
    if FAST_QUARANTINE:
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", "quarantine")
        (_bronze_stream(spark, "bronze.market_events", True).writeStream.queryName(FAST_QUERY)
         .foreachBatch(market_writer(run_id, "quarantine"))
         .option("checkpointLocation", checkpoint_location(FAST_QUERY))
         .trigger(processingTime=FAST_TRIGGER).start())
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)
        print("[silver_stream] démarré voie rapide bronze.market_events -> silver.quarantine", flush=True)
    (_bronze_stream(spark, "bronze.market_events", latest).writeStream.queryName(MARKET_QUERY)
     .foreachBatch(market_writer(run_id, "merge" if FAST_QUARANTINE else "all"))
     .option("checkpointLocation", checkpoint_location(MARKET_QUERY))
     .trigger(processingTime=TRIGGER).start())
    print(f"[silver_stream] démarré run_id={run_id} bronze.market_events -> silver.* (départ "
          f"{'latest' if latest else 'earliest'})", flush=True)
    if os.environ.get("SILVER_CDC", "true").lower() == "true":
        (_bronze_stream(spark, "bronze.cdc_events", False).writeStream.queryName(CDC_QUERY)
         .foreachBatch(cdc_writer(run_id)).option("checkpointLocation", checkpoint_location(CDC_QUERY))
         .trigger(processingTime=TRIGGER).start())
        print("[silver_stream] démarré bronze.cdc_events -> silver.clients/orders/positions", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
