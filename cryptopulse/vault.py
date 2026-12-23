"""Coffre des clés clients `vault.client_keys` (PostgreSQL `cryptopulse_invest`), CAHIER_DES_CHARGES.md 6.4 et 8.2 ;
EX-17.

Une clé AES-256 aléatoire par client, créée au premier événement CDC du client. Le schéma `vault` n'est pas dans
la publication Debezium (filtrée sur clients, orders, positions) : les clés ne passent jamais par Kafka.
Effacement RGPD (P8) : `shred` met la clé à NULL et date `shredded_at` ; elle n'est jamais recréée, donc les
chiffrés déjà écrits en Bronze deviennent illisibles (crypto-shredding) et les nouveaux événements sont écrits
sans PII.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterable

DDL = """
CREATE SCHEMA IF NOT EXISTS vault;
CREATE TABLE IF NOT EXISTS vault.client_keys (
    client_id    BIGINT PRIMARY KEY,
    key          BYTEA,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    shredded_at  TIMESTAMPTZ,
    CHECK ((key IS NULL) = (shredded_at IS NOT NULL)),
    CHECK (key IS NULL OR length(key) = 32)
);
"""


def connect():
    import psycopg

    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "cryptopulse_invest"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=False,
    )


def ensure_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()


def ensure_keys(conn, client_ids: Iterable[int]) -> dict[int, bytes | None]:
    """Clés des clients demandés, créées si besoin ; `None` = client effacé (clé détruite)."""
    ids = sorted({int(i) for i in client_ids})
    if not ids:
        return {}
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO vault.client_keys (client_id, key) VALUES (%s, %s) ON CONFLICT (client_id) DO NOTHING",
            [(i, secrets.token_bytes(32)) for i in ids],
        )
        cur.execute("SELECT client_id, key FROM vault.client_keys WHERE client_id = ANY(%s)", (ids,))
        keys = {cid: (bytes(k) if k is not None else None) for cid, k in cur.fetchall()}
    conn.commit()
    return keys


def shred(conn, client_id: int) -> None:
    """Crypto-shredding d'un client (appelé par le traitement RGPD en P8)."""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO vault.client_keys (client_id, key, shredded_at) VALUES (%s, NULL, now()) "
            "ON CONFLICT (client_id) DO UPDATE SET key = NULL, shredded_at = now()",
            (client_id,),
        )
    conn.commit()
