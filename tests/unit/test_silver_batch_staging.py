"""P6 — le lot Silver batch est lu et dédoublonné comme avant, sans rester en mémoire (EX-04, EX-08, Q-50)."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "spark" / "jobs"))

import silver_batch  # noqa: E402


def test_staged_keeps_one_row_per_event_id_and_cleans_up(spark_local):
    with_dup = spark_local.createDataFrame([("a", 1), ("a", 1), ("b", 2), (None, 3)], "event_id string, n int")
    with silver_batch.staged(spark_local, with_dup) as lot:
        folder = Path(lot.inputFiles()[0].removeprefix("file://")).parents[1]
        assert folder.is_dir()
        assert sorted((r.event_id or "", r.n) for r in lot.collect()) == [("", 3), ("a", 1), ("b", 2)]
    assert not folder.exists()

    unique = spark_local.createDataFrame([("a", 1), ("b", 2)], "event_id string, n int")
    with silver_batch.staged(spark_local, unique) as lot:
        assert "Aggregate" not in lot._jdf.queryExecution().toString()  # aucun tri du lot sans doublon
        assert lot.count() == 2


def test_day_archives_keeps_only_that_day(spark_local):
    rows = [("s3a://x/BTCUSDT-trades-2026-12-20.zip", "1"), ("s3a://x/ETHUSDT-trades-2026-12-20.zip", "2"),
            ("s3a://x/BTCUSDT-trades-2026-12-19.zip", "3")]
    bronze = spark_local.createDataFrame(rows, "_source_file string, raw string")
    fake = SimpleNamespace(table=lambda name: bronze)
    assert sorted(r.raw for r in silver_batch.day_archives(fake, date(2026, 12, 20)).collect()) == ["1", "2"]
    assert silver_batch.day_archives(fake, date(2026, 12, 21)).count() == 0
