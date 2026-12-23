"""P0 — Spark 4.2.1 + Delta 4.4.1 fonctionnent en local et le mode ANSI reste actif (CAHIER_DES_CHARGES.md 2.1)."""

import pytest


def test_spark_version(spark_local):
    assert spark_local.version == "4.2.1"


def test_ansi_enabled_by_default(spark_local):
    assert spark_local.conf.get("spark.sql.ansi.enabled") == "true"


def test_invalid_cast_raises_under_ansi(spark_local):
    with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
        spark_local.sql("SELECT CAST('abc' AS INT)").collect()


def test_try_cast_returns_null(spark_local):
    assert spark_local.sql("SELECT try_cast('abc' AS INT) AS v").first().v is None


def test_delta_roundtrip_local(spark_local, tmp_path):
    path = str(tmp_path / "delta_smoke")
    spark_local.range(5).write.format("delta").save(path)
    assert spark_local.read.format("delta").load(path).count() == 5
    history = spark_local.sql(f"DESCRIBE HISTORY delta.`{path}`").first()
    assert "Delta-Lake/4.4.1" in history.engineInfo
