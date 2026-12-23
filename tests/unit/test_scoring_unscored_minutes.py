"""P5 — minutes à prédire par `scoring_stream` : closes, pas encore prédites, dans le retard maximal (EX-10, Q-42)."""

from __future__ import annotations

from datetime import datetime, timedelta

from spark.jobs.scoring_stream import unscored_closed

NOW = datetime(2026, 12, 21, 4, 30, 25)
CURRENT = NOW.replace(second=0)
SCHEMA = "symbol string, exchange string, minute timestamp"


def _rows(spark, ages: dict[str, list[int]]):
    """Une ligne par symbole et par âge en minutes (0 = minute en cours)."""
    return spark.createDataFrame([(s, "binance", CURRENT - timedelta(minutes=a)) for s, l_ages in ages.items()
                                  for a in l_ages], SCHEMA)


def _ages(df) -> dict[str, list[int]]:
    out: dict[str, list[int]] = {}
    for r in df.collect():
        out.setdefault(r["symbol"], []).append(int((CURRENT - r["minute"]).total_seconds() // 60))
    return {s: sorted(a) for s, a in out.items()}


def test_first_run_scores_closed_minutes_within_max_lag(spark_local):
    features = _rows(spark_local, {"BTCUSDT": [0, 1, 2, 10, 11]})
    assert _ages(unscored_closed(features, None, NOW, 10)) == {"BTCUSDT": [1, 2, 10]}


def test_only_minutes_after_last_prediction_of_each_series(spark_local):
    features = _rows(spark_local, {"BTCUSDT": [1, 2, 3, 4], "PAXGUSDT": [1, 5]})
    scored = _rows(spark_local, {"BTCUSDT": [3, 6]})
    assert _ages(unscored_closed(features, scored, NOW, 10)) == {"BTCUSDT": [1, 2], "PAXGUSDT": [1, 5]}


def test_nothing_left_when_all_minutes_are_scored(spark_local):
    features = _rows(spark_local, {"BTCUSDT": [1, 2]})
    assert _ages(unscored_closed(features, features, NOW, 10)) == {}
