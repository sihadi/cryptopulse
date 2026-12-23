"""Configuration centrale de CryptoPulse : buckets, chemins Delta, création de la SparkSession.

Les réglages Spark communs (Delta, S3A, Hive Metastore, OpenLineage, ANSI) vivent dans
`conf/spark-defaults.conf`. Ce module n'ajoute que ce qui dépend du contexte d'exécution.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

BUCKETS: tuple[str, ...] = ("bronze", "silver", "gold", "ops", "mlflow", "checkpoints")
LAYERS: tuple[str, ...] = ("bronze", "silver", "gold", "ops")


@dataclass(frozen=True)
class Settings:
    """Paramètres lus dans l'environnement (injectés depuis .env par docker-compose)."""

    spark_master: str = os.environ.get("SPARK_MASTER_URL", "local[2]")
    s3_endpoint: str = os.environ.get("S3_ENDPOINT", "http://seaweedfs:8333")
    trino_host: str = os.environ.get("TRINO_HOST", "trino")
    trino_port: int = int(os.environ.get("TRINO_PORT", "8080"))
    kafka_bootstrap: str = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")


def layer_location(layer: str) -> str:
    """Emplacement S3 d'un schéma du médaillon (une base Hive = un bucket)."""
    if layer not in LAYERS:
        raise ValueError(f"Couche inconnue : {layer!r} (attendu : {LAYERS})")
    return f"s3a://{layer}/"


def table_location(layer: str, table: str) -> str:
    """Emplacement S3 d'une table Delta : s3a://<couche>/<table>."""
    if not table.isidentifier():
        raise ValueError(f"Nom de table invalide : {table!r}")
    return f"{layer_location(layer)}{table}"


def checkpoint_location(query_name: str) -> str:
    """Checkpoint d'une requête Structured Streaming (bucket `checkpoints`)."""
    return f"s3a://checkpoints/{query_name}"


def get_spark(app_name: str, master: str | None = None, extra_conf: dict[str, str] | None = None):
    """Crée (ou récupère) la SparkSession CryptoPulse.

    `spark-defaults.conf` fournit déjà Delta, S3A, le métastore et OpenLineage ; on ne fixe ici
    que le nom de l'application, le master et d'éventuels réglages propres au job.
    """
    from pyspark.sql import SparkSession

    master = master or Settings().spark_master
    builder = SparkSession.builder.appName(app_name).master(master)
    if master.startswith("spark://"):
        # Les exécuteurs doivent joindre le driver : on annonce l'IP du conteneur, pas son nom aléatoire.
        import socket

        builder = builder.config("spark.driver.host", socket.gethostbyname(socket.gethostname()))
        builder = builder.config("spark.driver.bindAddress", "0.0.0.0")
    if os.environ.get("OPENLINEAGE_FILE"):  # événements de lignage conservés hors du conteneur (Airflow, P6)
        builder = builder.config("spark.openlineage.transport.location", os.environ["OPENLINEAGE_FILE"])
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    return builder.enableHiveSupport().getOrCreate()


# Jobs batch d'un jour d'archives : plusieurs millions de trades. 1 Go de driver et 8 partitions de shuffle faisaient
# échouer le MERGE silver.trades (OutOfMemoryError, Q-38).
BATCH_CONF = {
    "spark.driver.memory": os.environ.get("BATCH_DRIVER_MEMORY", "3500m"),
    "spark.sql.shuffle.partitions": os.environ.get("BATCH_SHUFFLE_PARTITIONS", "48"),
}

# Jobs ML lancés en local[2] dans le conteneur dev (Q-39) : un driver de 1 Go ne tient pas l'historique d'un mois.
ML_CONF = {
    "spark.driver.memory": os.environ.get("ML_DRIVER_MEMORY", "3500m"),
    "spark.sql.shuffle.partitions": os.environ.get("ML_SHUFFLE_PARTITIONS", "16"),
}
