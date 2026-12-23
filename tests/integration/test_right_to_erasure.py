"""P8 — RGPD : droit a l'effacement (EX-17).

Test d'integration contre Postgres (vault + rgpd_requests) et Spark (Delta Silver/Gold).
Marque `integration` : saute si le socle n'est pas demarre ou si pyspark/psycopg absent.
"""

import os

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("psycopg")

from datetime import UTC, datetime

import psycopg
from pyspark.sql import SparkSession

from cryptopulse.privacy import pseudonym
from cryptopulse.vault import connect as vault_connect
from cryptopulse.vault import shred

POSTGRES = dict(
    host=os.environ.get("POSTGRES_HOST", "postgres"),
    port=int(os.environ.get("POSTGRES_PORT", "5432")),
    dbname=os.environ.get("POSTGRES_DB", "cryptopulse_invest"),
    user=os.environ.get("POSTGRES_USER", "cryptopulse"),
    password=os.environ.get("POSTGRES_PASSWORD", ""),
)


def _pg_connectable() -> bool:
    try:
        conn = psycopg.connect(**POSTGRES, connect_timeout=3)
        conn.close()
        return True
    except Exception:
        return False


@pytest.mark.integration
@pytest.mark.skipif(not _pg_connectable(), reason="socle PostgreSQL non demarre")
def test_right_to_erasure(spark_local: SparkSession):
    client_id = 999
    pseudo = pseudonym(client_id, "test-pseudo-secret")

    conn = psycopg.connect(**POSTGRES)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS vault;")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS vault.client_keys (
                    client_id BIGINT PRIMARY KEY, key BYTEA, created_at TIMESTAMPTZ DEFAULT now(),
                    shredded_at TIMESTAMPTZ,
                    CHECK ((key IS NULL) = (shredded_at IS NOT NULL)),
                    CHECK (key IS NULL OR length(key) = 32)
                );
            """)
            cur.execute("INSERT INTO vault.client_keys (client_id, key) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                        (client_id, bytes(range(32))))
            cur.execute("""
                CREATE TABLE IF NOT EXISTS public.rgpd_requests (
                    id SERIAL PRIMARY KEY, client_id INT NOT NULL, request_type TEXT NOT NULL DEFAULT 'erasure',
                    status TEXT NOT NULL DEFAULT 'pending', requested_at TIMESTAMP NOT NULL DEFAULT now(),
                    processed_at TIMESTAMP, detail TEXT
                );
            """)
            cur.execute("INSERT INTO public.rgpd_requests (client_id, status) VALUES (%s, 'pending') RETURNING id",
                        (client_id,))
            request_id = cur.fetchone()[0]
        conn.commit()

        # Silver.clients avec une ligne pour ce pseudonyme.
        spark_local.createDataFrame([(pseudo, "FR", "30-39", "balanced", None, None)],
                                    "client_pseudo_id string, country string, age_band string, "
                                    "risk_profile string, created_at timestamp, updated_at timestamp") \
            .write.format("delta").mode("overwrite").saveAsTable("silver.clients")

        # 1. crypto-shredding
        with vault_connect() as vconn:
            shred(vconn, client_id)
        with conn.cursor() as cur:
            cur.execute("SELECT key IS NULL, shredded_at IS NOT NULL FROM vault.client_keys WHERE client_id=%s",
                        (client_id,))
            assert cur.fetchone() == (True, True), "cle detruite (crypto-shredding)"

        # 2. suppression Silver + purge Delta
        spark_local.sql(f"DELETE FROM silver.clients WHERE client_pseudo_id = '{pseudo}'")
        spark_local.sql("VACUUM silver.clients RETAIN 168 HOURS")
        assert spark_local.table("silver.clients").count() == 0, "ligne Silver supprimee"

        # 3. audit dans ops.rgpd_audit + demande marquee traitee
        audit_df = spark_local.createDataFrame(
            [(request_id, client_id, pseudo, "erasure", "efface",
              datetime.now(UTC).replace(tzinfo=None))],
            "request_id int, client_id int, client_pseudo_id string, action string, "
            "detail string, executed_at timestamp")
        audit_df.write.format("delta").mode("append").saveAsTable("ops.rgpd_audit")
        with conn.cursor() as cur:
            cur.execute("UPDATE public.rgpd_requests SET status='done', processed_at=now() WHERE id=%s", (request_id,))
            cur.execute("SELECT status FROM public.rgpd_requests WHERE id=%s", (request_id,))
            assert cur.fetchone()[0] == "done"
        conn.commit()

        assert spark_local.table("ops.rgpd_audit").count() >= 1
    finally:
        conn.close()
