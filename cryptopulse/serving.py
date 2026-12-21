"""Tables `serving.*` (PostgreSQL, 24 h glissantes) lues par Grafana (CAHIER_DES_CHARGES.md 5.3, 7.5 ; EX-14).

`live_prices`, `live_premiums` et `live_liquidations` sont écrites par `ingestion/serving_sink` (Kafka → PostgreSQL,
quelques secondes de retard) ; `live_predictions` par `spark/jobs/scoring_stream.py` (Q-51). Tables UNLOGGED : ce sont
des copies jetables, sans journal WAL à retenir pour le slot de réplication Debezium.
"""

from __future__ import annotations

from collections.abc import Iterable

DDL = """
CREATE SCHEMA IF NOT EXISTS serving;
CREATE UNLOGGED TABLE IF NOT EXISTS serving.live_prices (
    ts TIMESTAMPTZ NOT NULL, exchange TEXT NOT NULL, market TEXT NOT NULL, symbol TEXT NOT NULL,
    asset_class TEXT NOT NULL, price DOUBLE PRECISION NOT NULL, event_ts TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (exchange, market, symbol, ts));
CREATE INDEX IF NOT EXISTS live_prices_ts ON serving.live_prices (ts);
CREATE UNLOGGED TABLE IF NOT EXISTS serving.live_premiums (
    ts TIMESTAMPTZ NOT NULL, name TEXT NOT NULL, value DOUBLE PRECISION NOT NULL, PRIMARY KEY (name, ts));
CREATE INDEX IF NOT EXISTS live_premiums_ts ON serving.live_premiums (ts);
CREATE UNLOGGED TABLE IF NOT EXISTS serving.live_liquidations (
    event_id TEXT PRIMARY KEY, event_ts TIMESTAMPTZ NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL,
    price DOUBLE PRECISION NOT NULL, qty DOUBLE PRECISION NOT NULL, quote_usd DOUBLE PRECISION NOT NULL);
CREATE INDEX IF NOT EXISTS live_liquidations_ts ON serving.live_liquidations (event_ts);
CREATE UNLOGGED TABLE IF NOT EXISTS serving.live_predictions (
    minute TIMESTAMPTZ NOT NULL, symbol TEXT NOT NULL, exchange TEXT NOT NULL, proba DOUBLE PRECISION NOT NULL,
    alert_level TEXT NOT NULL, model_version TEXT NOT NULL, mlflow_run_id TEXT NOT NULL, scored_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (symbol, exchange, minute));
"""
TIME_COLUMNS = {"live_prices": "ts", "live_premiums": "ts", "live_liquidations": "event_ts",
                "live_predictions": "minute"}


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(7001)")  # le sink et le scoring peuvent démarrer ensemble
        cur.execute(DDL)
    conn.commit()


def ensure_reader(conn, password: str, role: str = "grafana_reader") -> None:
    """Compte de Grafana : lecture du seul schéma `serving` (ni `vault`, ni clients)."""
    from psycopg import sql

    name = sql.Identifier(role)
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
        verb = "ALTER" if cur.fetchone() else "CREATE"
        cur.execute(sql.SQL(verb + " ROLE {} LOGIN PASSWORD {}").format(name, sql.Literal(password)))
        cur.execute(sql.SQL("GRANT USAGE ON SCHEMA serving TO {}").format(name))
        cur.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA serving TO {}").format(name))
    conn.commit()


def purge(conn, hours: int = 24) -> None:
    with conn.cursor() as cur:
        for table, col in TIME_COLUMNS.items():
            cur.execute(f"DELETE FROM serving.{table} WHERE {col} < now() - make_interval(hours => %s)", (hours,))
    conn.commit()


def write_predictions(conn, rows: Iterable[tuple]) -> None:
    """(minute, symbol, exchange, proba, alert_level, model_version, mlflow_run_id, scored_at), dates en UTC."""
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO serving.live_predictions VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (symbol, exchange, minute) DO UPDATE SET proba = EXCLUDED.proba, "
            "alert_level = EXCLUDED.alert_level, model_version = EXCLUDED.model_version, "
            "mlflow_run_id = EXCLUDED.mlflow_run_id, scored_at = EXCLUDED.scored_at", list(rows))
    conn.commit()
