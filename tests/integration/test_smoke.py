"""P0 — Test de fumée de la stack : Spark 4.2.1 (cluster) écrit une table Delta 4.4.1 sur SeaweedFS,
enregistrée dans le Hive Metastore, et Trino 484 la relit (CAHIER_DES_CHARGES.md 2.1.4 et section 9, P0).

Lancé par `make itest -k smoke` depuis le conteneur `dev`, sur le réseau du compose démarré.
"""

from __future__ import annotations

import uuid

import pytest

from cryptopulse.config import Settings, get_spark, layer_location

pytestmark = pytest.mark.smoke

TABLE = "smoke_p0"


@pytest.fixture(scope="module")
def spark():
    session = get_spark("cryptopulse-itest-smoke")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def trino_cursor():
    import trino

    s = Settings()
    conn = trino.dbapi.connect(host=s.trino_host, port=s.trino_port, user="cryptopulse", catalog="delta")
    yield conn.cursor()
    conn.close()


@pytest.fixture(scope="module")
def smoke_table(spark):
    run_id = uuid.uuid4().hex[:8]
    spark.sql(f"CREATE DATABASE IF NOT EXISTS ops LOCATION '{layer_location('ops')}'")
    spark.sql(f"DROP TABLE IF EXISTS ops.{TABLE}")
    df = spark.range(100).selectExpr("id", f"'{run_id}' AS run_id", "current_timestamp() AS _ingest_ts")
    df.write.format("delta").mode("overwrite").option("path", f"s3a://ops/{TABLE}").saveAsTable(f"ops.{TABLE}")
    return run_id


def test_spark_cluster_version(spark):
    assert spark.version == "4.2.1"
    assert spark.sparkContext.master.startswith("spark://")


def test_delta_written_on_seaweedfs(spark, smoke_table):
    detail = spark.sql(f"DESCRIBE DETAIL ops.{TABLE}").first()
    assert detail.format == "delta"
    assert detail.location.startswith("s3a://ops/")
    history = spark.sql(f"DESCRIBE HISTORY ops.{TABLE}").first()
    assert "Delta-Lake/4.4.1" in history.engineInfo
    assert spark.table(f"ops.{TABLE}").count() == 100


def test_trino_reads_delta_table(trino_cursor, smoke_table):
    trino_cursor.execute("SELECT version()")
    assert trino_cursor.fetchone()[0] == "484"
    trino_cursor.execute(f"SELECT count(*), max(run_id) FROM delta.ops.{TABLE}")
    count, run_id = trino_cursor.fetchone()
    assert count == 100
    assert run_id == smoke_table
