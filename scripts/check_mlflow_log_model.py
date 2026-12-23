"""Vérifie en quelques minutes que MLflow accepte un modèle Spark (avant un entraînement de 2 h)."""
import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler

from cryptopulse.config import ML_CONF, get_spark
from ml.train import LOG_MODEL_TMPDIR

spark = get_spark("cryptopulse-check-mlflow", extra_conf=ML_CONF)
df = spark.createDataFrame([(0.0, 1.0), (1.0, 3.0), (0.0, 0.5), (1.0, 2.5)], ["label", "x"])
model = Pipeline(stages=[VectorAssembler(inputCols=["x"], outputCol="features"),
                         LogisticRegression(maxIter=5)]).fit(df)
mlflow.set_experiment("cryptopulse-check")
with mlflow.start_run(run_name="check-log-model"):
    info = mlflow.spark.log_model(model, artifact_path="model", dfs_tmpdir=LOG_MODEL_TMPDIR)
print("[check] log_model OK", info.model_uri, flush=True)
spark.stop()
