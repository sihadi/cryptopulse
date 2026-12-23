"""Cube marché quotidien Spark SQL (CAHIER_DES_CHARGES.md 6.10, 7.1 ; EX-09) : `spark/sql/cube_market_daily.sql` →
`gold.cube_market_daily` (recalcul complet, tables Gold de quelques Mo).

    python spark/jobs/cube.py
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

from cryptopulse.audit import pipeline_run
from cryptopulse.config import BATCH_CONF, get_spark, table_location
from cryptopulse.delta_io import ensure_table

SQL = Path(__file__).resolve().parents[1] / "sql" / "cube_market_daily.sql"
CUBE = "gold.cube_market_daily"
# Colonnes lues par le cube ; tables créées vides si le modèle ou le flux n'a pas encore tourné (première installation).
ML_TABLES = {
    "gold.predictions_vol_shock": "symbol string, exchange string, minute timestamp, proba double, "
                                  "alert_level string, model_version string, mlflow_run_id string, "
                                  "_gold_ts timestamp, _pipeline_run_id string",
    "gold.anomalies": "symbol string, minute timestamp, cluster int, distance double, is_anomaly boolean, "
                      "_gold_ts timestamp, _pipeline_run_id string",
    "gold.liquidations_1m": "symbol string, minute timestamp, long_liq_usd double, short_liq_usd double, "
                            "liq_zscore double, cascade_flag boolean, layer_source string, _gold_ts timestamp, "
                            "_pipeline_run_id string",
}


def run(spark) -> int:
    for name, schema in ML_TABLES.items():
        if not spark.catalog.tableExists(name):
            ensure_table(spark, name, spark.createDataFrame([], schema))
    cube = spark.sql(SQL.read_text(encoding="utf-8"))
    (cube.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .option("path", table_location("gold", "cube_market_daily")).saveAsTable(CUBE))
    n = spark.table(CUBE).count()
    print(f"[cube] {CUBE} : {n} lignes", flush=True)
    return n


def main() -> int:
    run_id = os.environ.get("PIPELINE_RUN_ID") or f"cube-{uuid.uuid4().hex[:12]}"
    spark = get_spark("cryptopulse-cube", extra_conf=BATCH_CONF)
    with pipeline_run(spark, "cube", run_id) as details:
        details["rows"] = run(spark)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
