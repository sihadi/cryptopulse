"""Fixtures communes : SparkSession locale (tests unitaires) isolée du cluster et du métastore."""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def spark_local():
    """Spark local[2] + Delta, catalogue en mémoire, sans S3 ni métastore ni listener OpenLineage."""
    from pyspark.sql import SparkSession

    warehouse = tempfile.mkdtemp(prefix="cp-warehouse-")
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("cryptopulse-unit-tests")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.extraListeners", "")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")  # comme conf/spark-defaults.conf : tout en UTC
        .getOrCreate()
    )
    yield spark
    spark.stop()
    shutil.rmtree(warehouse, ignore_errors=True)
