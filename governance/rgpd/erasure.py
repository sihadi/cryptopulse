"""Droit a l'effacement (RGPD) — P8, EX-17.

Lit les demandes en attente dans `public.rgpd_requests` et, pour chaque client :
1. crypto-shredding : detruit la cle de chiffrement (vault.shred) -> les chiffres des PII
   deja ecrites en Bronze deviennent illisibles ; les nouveaux evenements s'ecrivent sans PII.
2. supprime les lignes liees au client dans silver.clients/orders/positions et gold.client_risk.
3. VACUUM RETAIN 168 HOURS sur les tables Delta touchees (purge des anciennes versions time-travel).
4. journalise dans ops.rgpd_audit et marque la demande traitee (ou en echec).

Usage :
  python erasure.py              # traite toutes les demandes en attente
  python erasure.py --client-id 42
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, datetime

import psycopg
from pyspark.sql import SparkSession

from cryptopulse.privacy import pseudonym
from cryptopulse.vault import connect as vault_connect
from cryptopulse.vault import shred

RGPD_REQUESTS = "public.rgpd_requests"
RGPD_AUDIT = "ops.rgpd_audit"

TABLES_BY_CLIENT = [
    ("silver.clients", "client_pseudo_id"),
    ("silver.orders", "client_pseudo_id"),
    ("silver.positions", "client_pseudo_id"),
    ("gold.client_risk", "client_pseudo_id"),
]

AUDIT_DDL = """
CREATE TABLE IF NOT EXISTS ops.rgpd_audit (
    request_id   INT,
    client_id    INT,
    client_pseudo_id STRING,
    action       STRING,
    detail       STRING,
    executed_at  TIMESTAMP
)
"""

REQUESTS_DDL = """
CREATE TABLE IF NOT EXISTS public.rgpd_requests (
    id            SERIAL PRIMARY KEY,
    client_id     INT NOT NULL,
    request_type  STRING NOT NULL DEFAULT 'erasure',
    status        STRING NOT NULL DEFAULT 'pending',
    requested_at  TIMESTAMP NOT NULL DEFAULT now(),
    processed_at  TIMESTAMP,
    detail        STRING
)
"""


def pg_conn():
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "cryptopulse_invest"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=False,
    )


def ensure_schemas(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops;")
        cur.execute(REQUESTS_DDL)
        cur.execute(AUDIT_DDL)
    conn.commit()


def pending_requests(conn, client_id: int | None):
    with conn.cursor() as cur:
        if client_id is not None:
            cur.execute(
                f"SELECT id, client_id FROM {RGPD_REQUESTS} "
                "WHERE status='pending' AND client_id=%s ORDER BY requested_at",
                (client_id,),
            )
        else:
            cur.execute(f"SELECT id, client_id FROM {RGPD_REQUESTS} WHERE status='pending' ORDER BY requested_at")
        return cur.fetchall()


def mark_done(conn, request_id: int, status: str, detail: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"UPDATE {RGPD_REQUESTS} SET status=%s, processed_at=now(), detail=%s WHERE id=%s",
            (status, detail[:1000], request_id),
        )
    conn.commit()


def audit(spark, conn, request_id: int, client_id: int, pseudo: str, action: str, detail: str) -> None:
    row = (request_id, client_id, pseudo, action, detail[:1000], datetime.now(UTC).replace(tzinfo=None))
    schema = ("request_id int, client_id int, client_pseudo_id string, action string, "
              "detail string, executed_at timestamp")
    df = spark.createDataFrame([row], schema)
    from cryptopulse.delta_io import ensure_table
    ensure_table(spark, RGPD_AUDIT, df)
    df.write.format("delta").mode("append").saveAsTable(RGPD_AUDIT)


def erase_client(spark, conn, request_id: int, client_id: int) -> str:
    pseudo = pseudonym(client_id, os.environ["PSEUDO_SECRET"])
    steps = []

    # 1. crypto-shredding
    with vault_connect() as vconn:
        shred(vconn, int(client_id))
    steps.append(f"vault.shred(client_id={client_id})")

    # 2. suppression des lignes liees au pseudonyme dans Silver/Gold
    for table, col in TABLES_BY_CLIENT:
        spark.sql(f"DELETE FROM {table} WHERE {col} = '{pseudo}'")
        steps.append(f"DELETE FROM {table} WHERE {col}='{pseudo}'")

    # 3. purge des anciennes versions Delta (time-travel)
    for table, _ in TABLES_BY_CLIENT:
        spark.sql(f"VACUUM {table} RETAIN 168 HOURS")
    steps.append("VACUUM RETAIN 168 HOURS sur les tables touchees")

    return "; ".join(steps)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Droit a l'effacement RGPD (crypto-shredding + suppression Silver/Gold)."
    )
    parser.add_argument("--client-id", type=int, default=None, help="Traite uniquement ce client (id).")
    args = parser.parse_args(argv)

    secret = os.environ.get("PSEUDO_SECRET")
    if not secret or secret.startswith("change-me"):
        print("[erasure] ERREUR : PSEUDO_SECRET non configure (valeur change-me interdite).", file=sys.stderr)
        return 2

    spark = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER_URL", "local[*]"))
        .appName("cryptopulse-rgpd-erasure")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    conn = pg_conn()
    ensure_schemas(conn)
    try:
        rows = pending_requests(conn, args.client_id)
        if not rows:
            print("[erasure] aucune demande en attente.")
            return 0
        for request_id, client_id in rows:
            try:
                detail = erase_client(spark, conn, request_id, client_id)
                audit(spark, conn, request_id, client_id, pseudonym(client_id, secret), "erasure", detail)
                mark_done(conn, request_id, "done", detail)
                print(f"[erasure] demande {request_id} (client {client_id}) effacee : {detail}")
            except Exception as exc:  # une demande echouee ne bloque pas les suivantes
                mark_done(conn, request_id, "failed", f"{type(exc).__name__}: {exc}"[:1000])
                print(f"[erasure] demande {request_id} (client {client_id}) ECHEC : {exc}", file=sys.stderr)
        return 0
    finally:
        conn.close()
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
