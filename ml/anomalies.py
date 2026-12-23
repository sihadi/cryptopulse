"""Modèle secondaire : anomalies de marché par KMeans (CAHIER_DES_CHARGES.md 7.3 ; EX-10).

Variables (par symbole × minute, depuis `gold.features_vol_shock`) : rendement 5 min, volume relatif, trades relatifs,
prime inter-plateformes (PAXG vs XAUUSDT, seule prime présente sur tout l'historique). k ∈ [4, 10] choisi par le
coefficient de silhouette ; anomalie si la distance au centre du cluster dépasse le p99 des distances.
Résultat : `gold.anomalies(symbol, minute, cluster, distance, is_anomaly)` ; le modèle est suivi dans MLflow.
"""

from __future__ import annotations

import os
import uuid

import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

VARIABLES = ["ret_5", "vol_rel_60", "trades_rel_60", "paxg_premium_vs_xauusdt"]
K_RANGE = range(4, 11)


def prepare(df: DataFrame) -> Pipeline:
    imp = [f"{c}_imp" for c in VARIABLES]
    return Pipeline(stages=[
        Imputer(inputCols=VARIABLES, outputCols=imp, strategy="median"),
        VectorAssembler(inputCols=imp, outputCol="raw_features", handleInvalid="keep"),
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True),
    ])


def fit_anomalies(df: DataFrame, k_range=K_RANGE, seed: int = 42) -> tuple[DataFrame, dict]:
    prep = prepare(df).fit(df)
    x = prep.transform(df).cache()
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster", metricName="silhouette")
    sil = {}
    models = {}
    for k in k_range:
        m = KMeans(k=k, seed=seed, featuresCol="features", predictionCol="cluster").fit(x)
        sil[k] = evaluator.evaluate(m.transform(x))
        models[k] = m
    best_k = max(sil, key=sil.get)
    model = models[best_k]
    centers = np.array([c.tolist() for c in model.clusterCenters()])
    centers_col = F.array(*[F.array(*[F.lit(float(v)) for v in c]) for c in centers])
    scored = model.transform(x).withColumn("_v", vector_to_array("features"))
    scored = scored.withColumn(
        "distance",
        F.sqrt(F.aggregate(F.zip_with(F.col("_v"), F.element_at(centers_col, F.col("cluster") + 1),
                                      lambda a, b: (a - b) * (a - b)), F.lit(0.0), lambda acc, v: acc + v)))
    p99 = scored.select(F.percentile_approx("distance", 0.99, 10000)).first()[0]
    out = scored.select("symbol", "minute", "cluster", "distance",
                        (F.col("distance") > F.lit(p99)).alias("is_anomaly"))
    x.unpersist()
    return out, {"k": best_k, "silhouette": sil, "p99_distance": p99}


def main() -> int:
    import mlflow

    from cryptopulse.config import ML_CONF, get_spark, table_location
    from ml.train import EXPERIMENT, git_commit

    run_id = os.environ.get("PIPELINE_RUN_ID") or f"anomalies-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-anomalies", extra_conf=ML_CONF)
    df = spark.table("gold.features_vol_shock").select("symbol", "minute", *VARIABLES)
    out, info = fit_anomalies(df)
    out = out.withColumn("_gold_ts", F.current_timestamp()).withColumn("_pipeline_run_id", F.lit(run_id))
    (out.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .option("path", table_location("gold", "anomalies")).saveAsTable("gold.anomalies"))
    rate = spark.table("gold.anomalies").agg(F.avg(F.col("is_anomaly").cast("double"))).first()[0]
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name="kmeans_anomalies"):
        mlflow.set_tag("git_commit", git_commit())
        mlflow.log_params({"model": "kmeans", "k": info["k"], "variables": ",".join(VARIABLES)})
        mlflow.log_metrics({"p99_distance": info["p99_distance"], "anomaly_rate": rate,
                            **{f"silhouette_k{k}": v for k, v in info["silhouette"].items()}})
    print(f"[anomalies] k={info['k']} silhouette={info['silhouette'][info['k']]:.3f} "
          f"anomalies={rate:.2%}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
