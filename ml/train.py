"""Entraînement du classifieur de choc de volatilité à 15 min (CAHIER_DES_CHARGES.md 7.2 ; EX-10, EX-12, EX-20).

1. Lit `gold.features_vol_shock` (lignes étiquetées) et note sa version Delta.
2. Découpage chronologique 70 / 15 / 15 avec un trou de 15 min entre les blocs (le label regarde 15 min devant).
3. Prétraitement MLlib commun : `Imputer` → `StringIndexer(symbol, asset_class)` → `VectorAssembler` →
   `StandardScaler`, ajusté sur l'entraînement seul ; poids de classe (`weightCol`) pour le déséquilibre.
4. Modèles : baseline règle (`vol_ratio_p95`), `LogisticRegression`, `RandomForestClassifier`,
   `GBTClassifier` ; la grille GBT (`maxDepth` {4,6} × `maxIter` {50,100} × `stepSize` {0.05,0.1}) est évaluée
   sur le bloc de validation chronologique (Q-39 : la division aléatoire de `TrainValidationSplit`
   mélangerait des minutes voisines dont les fenêtres de label se recouvrent).
5. Ablation : même GBT sans les features or → delta d'AUC-PR.
6. MLflow : un run parent par entraînement, un run enfant par modèle (params, métriques test, courbes PR / ROC,
   importance des features, version Delta des features, commit Git) ; le meilleur modèle est enregistré dans
   `vol_shock_classifier` puis `ml.promote` décide de l'alias `champion`.
"""

from __future__ import annotations

import argparse
import itertools
import os
import uuid
from pathlib import Path

import numpy as np
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import Imputer, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml import evaluate as E
from ml.features import CATEGORICAL, FEATURE_COLUMNS, GOLD_FEATURES, HORIZON

MODEL_NAME = "vol_shock_classifier"
EXPERIMENT = "cryptopulse-vol-shock"
FEATURES_TABLE = "gold.features_vol_shock"
GBT_GRID = {"maxDepth": [4, 6], "maxIter": [50, 100], "stepSize": [0.05, 0.1]}


ROOT = Path(__file__).resolve().parents[1]

# MLflow 3.18 copie le modèle Spark vers le local via le système de fichiers par défaut de Hadoop : avec
# `MLFLOW_DFS_TMP=s3a://...` (chemin partagé du cluster) et `fs.defaultFS=file:///`, `copyToLocalFile` échoue
# (« Wrong FS: s3a://..., expected: file:/// »). Le dossier temporaire local du driver suffit : le serveur
# MLflow (artefacts servis par proxy) se charge ensuite de l'upload vers SeaweedFS. La variable
# `MLFLOW_DFS_TMP` reste utilisée par `scoring_stream.py` pour recopier le modèle téléchargé sur S3.
LOG_MODEL_TMPDIR = os.environ.get("MLFLOW_LOG_MODEL_TMP", "/tmp/mlflow_spark")


def git_commit(root: Path = ROOT) -> str:
    """Commit courant lu dans .git (le conteneur n'a pas forcément le binaire git)."""
    git = root / ".git"
    try:
        head = (git / "HEAD").read_text().strip()
        if not head.startswith("ref:"):
            return head
        ref = head.split(" ", 1)[1]
        path = git / ref
        if path.exists():
            return path.read_text().strip()
        for line in (git / "packed-refs").read_text().splitlines():
            if line.endswith(ref):
                return line.split(" ", 1)[0]
    except OSError:
        pass
    return os.environ.get("GIT_COMMIT", "unknown")


def chrono_split(df: DataFrame, gap_min: int = HORIZON) -> tuple[DataFrame, DataFrame, DataFrame, dict]:
    """70 / 15 / 15 sur les minutes, trou de `gap_min` minutes avant la validation et avant le test."""
    t70, t85 = df.select(F.percentile_approx(F.unix_seconds("minute"), [0.70, 0.85], 10000)).first()[0]
    gap = gap_min * 60
    s = F.unix_seconds("minute")
    train = df.where(s <= t70)
    val = df.where((s > t70 + gap) & (s <= t85))
    test = df.where(s > t85 + gap)
    return train, val, test, {"train_end": t70, "val_end": t85, "gap_minutes": gap_min}


def usable_features(train_df: DataFrame, candidates: list[str] = FEATURE_COLUMNS) -> list[str]:
    """Features non entièrement vides sur le train. Une colonne toute nulle (ex. prime PAXG/XAU sans historique
    PAXGUSDT) ferait échouer l'Imputer (« surrogate cannot be computed ») : elle est écartée (loggué dans MLflow)."""
    filled = train_df.select([F.count(c).alias(c) for c in candidates]).first().asDict()
    return [c for c in candidates if filled[c] > 0]


def preprocessing(features: list[str]) -> Pipeline:
    imputed = [f"{c}_imp" for c in features]
    return Pipeline(stages=[
        Imputer(inputCols=features, outputCols=imputed, strategy="median"),
        StringIndexer(inputCols=CATEGORICAL, outputCols=[f"{c}_idx" for c in CATEGORICAL], handleInvalid="keep"),
        VectorAssembler(inputCols=imputed + [f"{c}_idx" for c in CATEGORICAL], outputCol="raw_features",
                        handleInvalid="keep"),
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True),
    ])


def with_weights(df: DataFrame, pos_weight: float) -> DataFrame:
    return df.withColumn("weight", F.when(F.col("label") == 1, F.lit(pos_weight)).otherwise(F.lit(1.0)))


KEYS = ["symbol", "exchange", "minute"]


def scores(model, df: DataFrame):
    """Probabilité de choc par (symbole, plateforme, minute) ; alignée ensuite par clé, jamais par position."""
    return (model.transform(df).select(*KEYS, "label", vector_to_array("probability").getItem(1).alias("p"))
            .toPandas())


def classifiers(seed: int = 42) -> dict:
    common = {"featuresCol": "features", "labelCol": "label", "weightCol": "weight"}
    models = {
        "logistic_regression": LogisticRegression(maxIter=100, regParam=0.01, elasticNetParam=0.0, **common),
        "random_forest": RandomForestClassifier(numTrees=100, maxDepth=8, seed=seed, **common),
    }
    for depth, iters, step in itertools.product(GBT_GRID["maxDepth"], GBT_GRID["maxIter"], GBT_GRID["stepSize"]):
        models[f"gbt_d{depth}_i{iters}_s{step}"] = GBTClassifier(
            maxDepth=depth, maxIter=iters, stepSize=step, seed=seed, **common)
    return models


def importances(model, features: list[str]) -> dict[str, float]:
    if not hasattr(model, "featureImportances"):
        return {}
    names = features + [f"{c}_idx" for c in CATEGORICAL]
    vals = model.featureImportances.toArray()
    return dict(sorted(((n, round(float(v), 6)) for n, v in zip(names, vals, strict=False)),
                       key=lambda kv: -kv[1]))


def split_metrics(val, test, context) -> tuple[dict, np.ndarray, np.ndarray]:
    """Métriques test (DataFrames pandas KEYS + label + p) ; le seuil (meilleur F1) est choisi sur la validation.

    `context` apporte rv_15 et p95_rv_15 du test pour le taux d'alerte précoce. Renvoie aussi (y, p) du test.
    """
    y_val, p_val = val["label"].to_numpy(dtype=float), val["p"].to_numpy(dtype=float)
    thr = E.best_f1_threshold(y_val, p_val)
    t = test.merge(context, on=KEYS, how="inner")
    y, p = t["label"].to_numpy(dtype=float), t["p"].to_numpy(dtype=float)
    pred = (p >= thr).astype(int)
    m = {"test_auc_pr": E.auc_pr(y, p), "test_auc_roc": E.auc_roc(y, p), "threshold": thr,
         "val_auc_pr": E.auc_pr(y_val, p_val)}
    m.update({f"test_{k}": v for k, v in E.classification(y, pred).items()})
    m["test_early_warning_5min"] = E.early_warning_rate(t.assign(pred=pred))
    return m, y, p


def train(spark, features_table: str = FEATURES_TABLE, max_rows: int | None = None,
          grid: dict | None = None, register: bool = True, promote_model: bool = True) -> dict:
    import mlflow
    import mlflow.spark

    from ml.promote import promote

    # Échoue vite si MLflow est injoignable, avant la lecture coûteuse des features.
    mlflow.set_experiment(EXPERIMENT)
    data = spark.table(features_table).where(F.col("label").isNotNull()).withColumn("label",
                                                                                    F.col("label").cast("double"))
    if max_rows:
        data = data.orderBy("minute").limit(max_rows)
    delta_version = spark.sql(f"DESCRIBE HISTORY {features_table} LIMIT 1").first()["version"]
    train_df, val_df, test_df, split = chrono_split(data)
    counts = train_df.groupBy("label").count().collect()
    n = {int(r["label"]): r["count"] for r in counts}
    pos_weight = n.get(0, 1) / max(n.get(1, 1), 1)
    usable = usable_features(train_df)
    dropped = [c for c in FEATURE_COLUMNS if c not in usable]

    results: dict[str, dict] = {}
    with mlflow.start_run(run_name=f"train-{uuid.uuid4().hex[:8]}") as parent:
        mlflow.set_tags({"git_commit": git_commit(), "features_table": features_table})
        mlflow.log_params({"features_delta_version": delta_version, "n_features": len(usable),
                           "pos_weight": round(pos_weight, 3), **{f"split_{k}": v for k, v in split.items()},
                           "train_pos": n.get(1, 0), "train_neg": n.get(0, 0)})
        mlflow.log_dict({"features": usable, "dropped_empty": dropped, "gold_features": GOLD_FEATURES,
                         "categorical": CATEGORICAL}, "features.json")

        def fit_set(features: list[str]):
            prep = preprocessing(features).fit(train_df)
            sets = [with_weights(prep.transform(d), pos_weight).cache() for d in (train_df, val_df, test_df)]
            return prep, sets

        prep, (tr, va, te) = fit_set(usable)
        context = te.select(*KEYS, "rv_15", "p95_rv_15").toPandas()

        # Baseline règle : score = rv_15 / p95 de rv_15 sur 7 jours (persistance de la volatilité).
        def rule(d):
            return d.select(*KEYS, "label", F.coalesce("vol_ratio_p95", F.lit(0.0)).alias("p")).toPandas()

        base, y_t, p_t = split_metrics(rule(va), rule(te), context)
        with mlflow.start_run(run_name="baseline_rule", nested=True):
            mlflow.log_params({"model": "baseline_rule", "score": "vol_ratio_p95"})
            mlflow.log_metrics({k: float(v) for k, v in base.items() if v == v})
            mlflow.log_dict(E.curves(y_t, p_t), "curves.json")
        results["baseline_rule"] = base
        print(f"[train] baseline_rule AUC-PR test={base['test_auc_pr']:.4f}", flush=True)

        models = classifiers()
        if grid is not None:
            models = {k: v for k, v in models.items() if not k.startswith("gbt_")}
            for depth, iters, step in itertools.product(grid["maxDepth"], grid["maxIter"], grid["stepSize"]):
                models[f"gbt_d{depth}_i{iters}_s{step}"] = GBTClassifier(
                    maxDepth=depth, maxIter=iters, stepSize=step, seed=42, featuresCol="features",
                    labelCol="label", weightCol="weight")
        fitted = {}
        for name, est in models.items():
            model = est.fit(tr)
            m, y_t, p_t = split_metrics(scores(model, va), scores(model, te), context)
            with mlflow.start_run(run_name=name, nested=True):
                mlflow.log_params({"model": name, **{p.name: v for p, v in est.extractParamMap().items()
                                                      if p.name in ("maxDepth", "maxIter", "stepSize", "numTrees",
                                                                    "regParam")}})
                mlflow.log_metrics({k: float(v) for k, v in m.items() if v == v})
                mlflow.log_dict(E.curves(y_t, p_t), "curves.json")
                imp = importances(model, usable)
                if imp:
                    mlflow.log_dict(imp, "feature_importance.json")
            results[name], fitted[name] = m, model
            print(f"[train] {name} AUC-PR val={m['val_auc_pr']:.4f} test={m['test_auc_pr']:.4f}", flush=True)

        # Sélection sur la validation uniquement. Le modèle déployé est le meilleur GBT (modèle principal du
        # cahier des charges, 7.2) ; régression logistique et forêt aléatoire restent des références dans MLflow.
        best_val_model = max(fitted, key=lambda k: results[k]["val_auc_pr"])
        gbts = [k for k in fitted if k.startswith("gbt_")]
        best_gbt = max(gbts, key=lambda k: results[k]["val_auc_pr"])
        best = best_gbt
        mlflow.log_param("best_val_model", best_val_model)

        # Ablation : même GBT sans les features or.
        no_gold = [c for c in usable if c not in GOLD_FEATURES]
        _, (tr2, va2, te2) = fit_set(no_gold)
        est = models[best_gbt].copy()
        m_ng = est.fit(tr2)
        abl, _, _ = split_metrics(scores(m_ng, va2), scores(m_ng, te2), context)
        delta = results[best_gbt]["test_auc_pr"] - abl["test_auc_pr"]
        with mlflow.start_run(run_name=f"{best_gbt}_sans_or", nested=True):
            mlflow.log_params({"model": f"{best_gbt}_sans_or", "ablation": "sans GOLD_FEATURES"})
            mlflow.log_metrics({k: float(v) for k, v in abl.items() if v == v})
        print(f"[train] ablation sans or : AUC-PR test={abl['test_auc_pr']:.4f} (delta or = {delta:+.4f})",
              flush=True)

        chosen = results[best]
        mlflow.log_params({"best_model": best, "best_gbt": best_gbt})
        mlflow.log_metrics({f"best_{k}": float(v) for k, v in chosen.items() if v == v})
        mlflow.log_metrics({"baseline_test_auc_pr": base["test_auc_pr"], "ablation_gold_delta_auc_pr": delta,
                            "best_gbt_test_auc_pr": results[best_gbt]["test_auc_pr"]})
        mlflow.log_dict({k: {m: (round(v, 6) if isinstance(v, float) else v) for m, v in r.items()}
                         for k, r in results.items()}, "comparison.json")

        info = None
        if register:
            pipeline = PipelineModel(stages=[*prep.stages, fitted[best]])
            info = mlflow.spark.log_model(pipeline, artifact_path="model", registered_model_name=MODEL_NAME,
                                          dfs_tmpdir=LOG_MODEL_TMPDIR)
        for d in (tr, va, te, tr2, va2, te2):
            d.unpersist()

    summary = {"run_id": parent.info.run_id, "best": best, "best_gbt": best_gbt, "baseline": base,
               "results": results, "ablation_delta_auc_pr": delta, "delta_version": delta_version}
    if promote_model and info is not None:
        summary["promotion"] = promote(MODEL_NAME, info.registered_model_version, chosen["test_auc_pr"],
                                       base["test_auc_pr"])
    return summary


def main(argv: list[str] | None = None) -> int:
    from cryptopulse.config import ML_CONF, get_spark

    ap = argparse.ArgumentParser(description="Entraîne et compare les modèles de choc de volatilité.")
    ap.add_argument("--max-rows", type=int, default=None, help="limite (tests rapides)")
    ap.add_argument("--no-promote", action="store_true",
                    help="enregistre la version sans toucher aux alias (décision prise par le DAG, ml/promote.py)")
    args = ap.parse_args(argv)
    spark = get_spark("cryptopulse-train", extra_conf=ML_CONF)
    s = train(spark, max_rows=args.max_rows, promote_model=not args.no_promote)
    print(f"[train] run={s['run_id']} meilleur={s['best']} AUC-PR test={s['results'][s['best']]['test_auc_pr']:.4f} "
          f"baseline={s['baseline']['test_auc_pr']:.4f} delta or={s['ablation_delta_auc_pr']:+.4f} "
          f"promotion={s.get('promotion')}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
