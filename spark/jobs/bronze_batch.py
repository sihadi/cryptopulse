"""Batch layer — archives `data/landing` → `bronze.batch_*` (Delta sur SeaweedFS), CAHIER_DES_CHARGES.md 6.8 ; EX-03,
EX-05, EX-19.

1. lit le manifeste de `scripts/download_history.py` (`data/landing/_manifest.jsonl`) ;
2. recalcule le SHA-256 de chaque fichier dans Spark et le compare au manifeste (lui-même vérifié contre les
   `.CHECKSUM` Binance) : un fichier modifié depuis le téléchargement n'est pas chargé (`checksum_mismatch`) ;
3. idempotent : un fichier déjà présent en Bronze avec le même checksum n'est pas rechargé ;
4. append Delta (mêmes fonctions `cryptopulse.transforms.bronze` que le reste du médaillon) ;
5. `MERGE` du résultat de chaque fichier dans `ops.batch_manifest` (statut, lignes chargées, run).

Lancement : `make bronze-batch` (= spark-submit de ce fichier dans un conteneur Spark), après `make backfill`.
"""

from __future__ import annotations

import argparse
import json
import os
import uuid
from datetime import UTC, datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from cryptopulse.archives import DATASETS
from cryptopulse.audit import pipeline_run
from cryptopulse.config import BATCH_CONF, get_spark, layer_location, table_location
from cryptopulse.transforms.bronze import BATCH_LINES_SCHEMA, BATCH_TICKS_SCHEMA, PARTITION_COLUMNS, files_to_bronze

ROOT = Path(os.environ.get("CRYPTOPULSE_HOME", "/opt/cryptopulse"))
LANDING_DIR = ROOT / "data" / "landing"
MANIFEST_FILE = LANDING_DIR / "_manifest.jsonl"
MANIFEST_TABLE = "ops.batch_manifest"

MANIFEST_SCHEMA = StructType([
    StructField("path", StringType()),
    StructField("dataset", StringType()),
    StructField("symbol", StringType()),
    StructField("url", StringType()),
    StructField("download_status", StringType()),
    StructField("sha256", StringType()),
    StructField("checksum_source", StringType()),
    StructField("size_bytes", LongType()),
    StructField("downloaded_at", TimestampType()),
    StructField("bronze_table", StringType()),
    StructField("load_status", StringType()),
    StructField("loaded_rows", LongType()),
    StructField("computed_sha256", StringType()),
    StructField("_pipeline_run_id", StringType()),
    StructField("_loaded_ts", TimestampType()),
])


def read_manifest(datasets: set[str]) -> list[dict]:
    rows = []
    for line in MANIFEST_FILE.read_text(encoding="utf-8").splitlines():
        r = json.loads(line)
        if r["dataset"] in datasets:
            rows.append(r)
    return rows


def ensure_table(spark, name: str, schema: StructType, comment: str, partitions=PARTITION_COLUMNS) -> None:
    layer, table = name.split(".")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {layer} LOCATION '{layer_location(layer)}'")
    builder = (
        DeltaTable.createIfNotExists(spark).tableName(name).addColumns(schema)
        .location(table_location(layer, table)).comment(comment)
    )
    if partitions:
        builder = builder.partitionedBy(*partitions)
    builder.execute()


def load_table(spark, bronze_table: str, entries: list[dict], run_id: str) -> dict[str, dict]:
    """Charge les fichiers d'une table Bronze ; renvoie {path: {load_status, loaded_rows, computed_sha256}}."""
    ticks = bronze_table == "bronze.batch_dukascopy_ticks"
    ensure_table(spark, bronze_table, BATCH_TICKS_SCHEMA if ticks else BATCH_LINES_SCHEMA,
                 "Archives historiques brutes (une ligne par ligne de fichier), append-only")
    by_path = {e["path"]: e for e in entries if e["status"] in ("downloaded", "skipped")}
    out = {e["path"]: {"load_status": "not_downloaded", "loaded_rows": None, "computed_sha256": None}
           for e in entries if e["path"] not in by_path}
    if not by_path:
        return out

    dirs = sorted({str(LANDING_DIR / e["dataset"]) for e in by_path.values()})
    binary = (
        spark.read.format("binaryFile").option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.{zip,bi5,csv}").load([f"file://{d}" for d in dirs])
        .withColumn("rel", F.regexp_extract("path", r"(data/landing/.+)$", 1))
        .where(F.col("rel").isin(list(by_path)))
        .withColumn("computed_sha256", F.sha2("content", 256))
    )
    computed = {r["rel"]: r["computed_sha256"] for r in binary.select("rel", "computed_sha256").collect()}
    already = {
        (r["_source_file"], r["_file_checksum"])
        for r in spark.table(bronze_table).select("_source_file", "_file_checksum").distinct().collect()
    }
    to_load = []
    for path, e in by_path.items():
        digest = computed.get(path)
        if digest is None:
            out[path] = {"load_status": "missing_file", "loaded_rows": None, "computed_sha256": None}
        elif digest != e["sha256"]:
            out[path] = {"load_status": "checksum_mismatch", "loaded_rows": None, "computed_sha256": digest}
        elif (path, digest) in already:
            out[path] = {"load_status": "already_loaded", "loaded_rows": None, "computed_sha256": digest}
        else:
            to_load.append(path)
    if not to_load:
        return out

    meta = spark.createDataFrame(
        [(p, by_path[p]["symbol"], by_path[p]["dataset"], DATASETS[by_path[p]["dataset"]][1], by_path[p]["sha256"],
          datetime.fromisoformat(by_path[p]["downloaded_at"])) for p in to_load],
        "rel string, symbol string, _dataset string, _source string, _file_checksum string, _ingest_ts timestamp",
    )
    files = binary.join(meta, "rel").withColumnRenamed("rel", "_source_file")
    files_to_bronze(files, run_id, ticks=ticks).write.format("delta").mode("append").saveAsTable(bronze_table)

    counts = {
        r["_source_file"]: r["count"]
        for r in spark.table(bronze_table).where(F.col("_pipeline_run_id") == run_id)
        .groupBy("_source_file").count().collect()
    }
    for p in to_load:  # 0 ligne = heure Dukascopy de marché fermé (fichier vide), chargée quand même
        out[p] = {"load_status": "loaded", "loaded_rows": counts.get(p, 0), "computed_sha256": computed[p]}
    return out


def merge_manifest(spark, entries: list[dict], results: dict[str, dict], run_id: str) -> None:
    ensure_table(spark, MANIFEST_TABLE, MANIFEST_SCHEMA, "Fichiers d'archives : téléchargement et chargement Bronze",
                 partitions=None)
    now = datetime.now(UTC)
    rows = []
    for e in entries:
        res = results[e["path"]]
        rows.append((
            e["path"], e["dataset"], e["symbol"], e["url"], e["status"], e.get("sha256"), e.get("checksum_source"),
            e.get("size_bytes"), datetime.fromisoformat(e["downloaded_at"]) if e.get("downloaded_at") else None,
            "bronze." + DATASETS[e["dataset"]][0], res["load_status"], res["loaded_rows"], res["computed_sha256"],
            run_id, now,
        ))
    updates = spark.createDataFrame(rows, MANIFEST_SCHEMA)
    target = DeltaTable.forName(spark, MANIFEST_TABLE)
    # Un fichier « déjà chargé » garde son nombre de lignes et son run d'origine.
    keep = "u.load_status = 'already_loaded'"
    set_cols = {c: f"u.{c}" for c in updates.columns}
    for c in ("loaded_rows", "_pipeline_run_id", "_loaded_ts", "load_status"):
        set_cols[c] = f"CASE WHEN {keep} AND t.load_status = 'loaded' THEN t.{c} ELSE u.{c} END"
    (
        target.alias("t").merge(updates.alias("u"), "t.path = u.path")
        .whenMatchedUpdate(set=set_cols).whenNotMatchedInsertAll().execute()
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--datasets", nargs="+", choices=sorted(DATASETS), default=sorted(DATASETS))
    args = ap.parse_args(argv)
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"bronze_batch-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-bronze-batch", extra_conf=BATCH_CONF)
    with pipeline_run(spark, "bronze_batch", run_id) as details:
        details.update(run(spark, args.datasets, run_id))
        bad = details.get("checksum_mismatch", 0) + details.get("missing_file", 0)
        if bad:
            raise RuntimeError(f"{bad} fichiers absents ou modifiés depuis leur téléchargement")
    spark.stop()
    return 0


def run(spark, datasets: list[str], run_id: str) -> dict[str, int]:
    """Charge dans Bronze les fichiers du manifeste des `datasets` ; renvoie le décompte par statut de chargement."""
    entries = read_manifest(set(datasets))
    results: dict[str, dict] = {}
    for table in sorted({DATASETS[d][0] for d in datasets}):
        group = [e for e in entries if DATASETS[e["dataset"]][0] == table]
        results.update(load_table(spark, f"bronze.{table}", group, run_id))
        print(f"[bronze_batch] bronze.{table} : {len(group)} fichiers", flush=True)
    merge_manifest(spark, entries, results, run_id)

    summary: dict[str, int] = {}
    for r in results.values():
        summary[r["load_status"]] = summary.get(r["load_status"], 0) + 1
    rows = sum(r["loaded_rows"] or 0 for r in results.values())
    print(f"[bronze_batch] run_id={run_id} fichiers={summary} lignes_chargées={rows}", flush=True)
    return summary


if __name__ == "__main__":
    raise SystemExit(main())
