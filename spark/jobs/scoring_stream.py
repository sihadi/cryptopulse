"""Scoring en continu du choc de volatilité (CAHIER_DES_CHARGES.md 6.7 ; EX-10, EX-20).

Charge `models:/vol_shock_classifier@champion` au démarrage. Toutes les 60 s (source `rate`, `foreachBatch`) :
relit 8 jours de `gold.ohlcv_1m` pour les symboles du modèle, construit les features avec le même code que
l'entraînement (`ml.features.build_features`), garde les minutes closes pas encore prédites de chaque série
(au plus SCORING_MAX_LAG_MINUTES minutes de retard, 10 par défaut), prédit, et écrit `gold.predictions_vol_shock`
(une ligne par symbole × minute, avec la version du modèle et le run MLflow). Sur une machine lente où Gold a du
retard, chaque minute Gold reçoit donc quand même sa prédiction, avec une latence (Q-42).
`alert_level` : vert < 0,4 ≤ orange < 0,7 ≤ rouge. Par défaut la même session lance aussi `gold_stream` (Silver →
Gold) : une seule application Spark au lieu de deux sur cette machine (Q-39). Les prédictions sont
copiées dans `serving.live_predictions` (PostgreSQL) pour Grafana.
"""

from __future__ import annotations

import os
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cryptopulse import serving, vault
from cryptopulse.config import checkpoint_location, get_spark
from cryptopulse.delta_io import ensure_table, upsert
from cryptopulse.supervision import start_watchdog
from ml.features import FEATURE_COLUMNS, TRAIN_SYMBOLS, build_features
from ml.train import MODEL_NAME

sys.path.insert(0, str(Path(__file__).resolve().parent))

QUERY = "scoring_stream"
LOOKBACK_DAYS = int(os.environ.get("SCORING_LOOKBACK_DAYS", "8"))
MAX_LAG_MINUTES = int(os.environ.get("SCORING_MAX_LAG_MINUTES", "10"))
PRED_TABLE = "gold.predictions_vol_shock"
KEYS = ["symbol", "exchange", "minute"]
PRED_COLUMNS = ["symbol", "exchange", "minute", "proba", "alert_level", "model_version", "mlflow_run_id",
                "_gold_ts", "_pipeline_run_id"]


def alert_level(proba):
    return F.when(proba >= 0.7, "rouge").when(proba >= 0.4, "orange").otherwise("vert")


def last_closed(features: DataFrame, now: datetime) -> DataFrame:
    """Dernière minute close (< minute courante) de chaque série."""
    current = now.replace(second=0, microsecond=0)
    w = Window.partitionBy("symbol", "exchange").orderBy(F.col("minute").desc())
    return (features.where(F.col("minute") < F.lit(current)).withColumn("_r", F.row_number().over(w))
            .where("_r = 1").drop("_r"))


def unscored_closed(features: DataFrame, scored: DataFrame | None, now: datetime, max_lag_minutes: int) -> DataFrame:
    """Minutes closes de moins de `max_lag_minutes` minutes, postérieures à la dernière minute déjà prédite."""
    current = now.replace(second=0, microsecond=0)
    rows = features.where((F.col("minute") < F.lit(current))
                          & (F.col("minute") >= F.lit(current - timedelta(minutes=max_lag_minutes))))
    if scored is None:
        return rows
    last = scored.groupBy("symbol", "exchange").agg(F.max("minute").alias("_last"))
    return (rows.join(last, ["symbol", "exchange"], "left")
            .where(F.col("_last").isNull() | (F.col("minute") > F.col("_last"))).drop("_last"))


def predict(model, rows: DataFrame, version: str, mlflow_run_id: str, run_id: str) -> DataFrame:
    proba = vector_to_array("probability").getItem(1)
    return (model.transform(rows).withColumn("proba", proba)
            .withColumn("alert_level", alert_level(F.col("proba")))
            .withColumn("model_version", F.lit(version)).withColumn("mlflow_run_id", F.lit(mlflow_run_id))
            .withColumn("_gold_ts", F.current_timestamp()).withColumn("_pipeline_run_id", F.lit(run_id))
            .select(*PRED_COLUMNS))


def serve(preds: DataFrame) -> None:
    """Copie pour Grafana ; PostgreSQL indisponible = message, sans arrêter les prédictions Gold."""
    rows = [(r.minute.replace(tzinfo=UTC), r.symbol, r.exchange, r.proba, r.alert_level, r.model_version,
             r.mlflow_run_id, r._gold_ts.replace(tzinfo=UTC)) for r in preds.collect()]
    try:
        with vault.connect() as conn:
            serving.ensure_schema(conn)
            serving.write_predictions(conn, rows)
    except Exception as exc:
        print(f"[scoring_stream] serving.live_predictions : {type(exc).__name__}: {exc}", flush=True)


def scorer(model, version: str, mlflow_run_id: str, run_id: str):
    def score(_batch: DataFrame, batch_id: int) -> None:
        spark = _batch.sparkSession
        now = datetime.now(UTC).replace(tzinfo=None)
        ohlcv = spark.table("gold.ohlcv_1m").where(
            F.col("symbol").isin(*TRAIN_SYMBOLS) & (F.col("exchange") == "binance")
            & (F.col("minute") >= F.lit(now - timedelta(days=LOOKBACK_DAYS))))
        scored = spark.table(PRED_TABLE) if spark.catalog.tableExists(PRED_TABLE) else None
        rows = unscored_closed(build_features(ohlcv), scored, now, MAX_LAG_MINUTES)
        preds = predict(model, rows, version, mlflow_run_id, run_id).cache()
        n = preds.count()
        if n:
            ensure_table(spark, PRED_TABLE, preds)
            upsert(spark, PRED_TABLE, preds, KEYS)
        if n:
            serve(preds)
        latest = last_closed(preds, now).collect() if n else []
        summary = ", ".join(f"{r.symbol}@{r.minute:%H:%M}={r.proba:.2f}/{r.alert_level}" for r in latest)
        preds.unpersist()
        print(f"[scoring_stream] batch={batch_id} {n} prédictions {summary}", flush=True)

    return score


def load_champion(spark):
    """Charge le champion depuis MLflow et le place sur S3, visible de tous les exécuteurs.

    `mlflow.spark.load_model` rendrait un chemin local au driver (système de fichiers par défaut = file:),
    illisible depuis les workers du cluster : on télécharge le modèle puis on le copie sous MLFLOW_DFS_TMP.
    """
    import mlflow.artifacts
    from mlflow import MlflowClient
    from pyspark.ml import PipelineModel

    mv = MlflowClient().get_model_version_by_alias(MODEL_NAME, "champion")
    local = Path(mlflow.artifacts.download_artifacts(f"models:/{MODEL_NAME}@champion")) / "sparkml"
    dst = f"{os.environ.get('MLFLOW_DFS_TMP', 's3a://checkpoints/mlflow_tmp')}/scoring-{uuid.uuid4().hex[:12]}"
    jvm = spark._jvm
    dst_path = jvm.org.apache.hadoop.fs.Path(dst)
    fs = dst_path.getFileSystem(spark._jsc.hadoopConfiguration())
    fs.copyFromLocalFile(False, True, jvm.org.apache.hadoop.fs.Path(local.resolve().as_uri()), dst_path)
    return PipelineModel.load(dst), str(mv.version), mv.run_id


def main() -> None:
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"scoring_stream-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-scoring-stream")
    model, version, mlflow_run_id = load_champion(spark)
    print(f"[scoring_stream] modèle {MODEL_NAME} v{version} (run {mlflow_run_id}), "
          f"{len(FEATURE_COLUMNS)} features", flush=True)
    if os.environ.get("SCORING_WITH_GOLD_STREAM", "1") == "1":
        from gold_stream import start as start_gold
        start_gold(spark, run_id)
    (spark.readStream.format("rate").option("rowsPerSecond", 1).load()
     .writeStream.queryName(QUERY).foreachBatch(scorer(model, version, mlflow_run_id, run_id))
     .option("checkpointLocation", checkpoint_location(QUERY))
     .trigger(processingTime=os.environ.get("SCORING_TRIGGER", "60 seconds")).start())
    print(f"[scoring_stream] démarré run_id={run_id} -> gold.predictions_vol_shock", flush=True)
    start_watchdog(spark, "scoring-stream")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
