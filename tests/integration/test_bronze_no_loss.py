"""P2 — Bronze sans perte : lignes Bronze = offsets Kafka consommés (CAHIER_DES_CHARGES.md section 9 ; EX-05, EX-17).

`make itest -k bronze`, socle + ws-gateway + order-simulator + bronze-stream démarrés depuis au moins une minute.
Pour `bronze.market_events` (raw.*) et `bronze.cdc_events` (cdc.*), par (topic, partition) : pas de doublon
d'offset, pas de trou, et lecture depuis le début (premier offset lu ≤ plus ancien offset encore dans Kafka, qui
avance avec la rétention de 7 jours). Pour `cdc_events` : aucune PII en clair, et l'e-mail déchiffré avec la clé
de `vault.client_keys` est celui de PostgreSQL.
"""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from cryptopulse.config import Settings, get_spark

pytestmark = pytest.mark.bronze

TABLE = "bronze.market_events"
CDC_TABLE = "bronze.cdc_events"


@pytest.fixture(scope="module")
def spark():
    session = get_spark("cryptopulse-itest-bronze", extra_conf={"spark.cores.max": "1"})
    yield session
    session.stop()


def _low_watermark(topic: str, partition: int) -> int:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": Settings().kafka_bootstrap, "group.id": "itest-bronze"})
    try:
        return c.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)[0]
    finally:
        c.close()


def test_bronze_table_has_technical_columns(spark):
    cols = set(spark.table(TABLE).columns)
    assert {"event_id", "raw", "_source", "_source_type", "_kafka_topic", "_kafka_partition", "_kafka_offset",
            "_ingest_ts", "_bronze_ts", "_pipeline_run_id", "ingest_date"} <= cols


@pytest.mark.parametrize("table", [TABLE, CDC_TABLE])
def test_bronze_rows_equal_consumed_offsets(spark, table):
    stats = (
        spark.table(table)
        .groupBy("_kafka_topic", "_kafka_partition")
        .agg(F.count("*").alias("rows"), F.countDistinct("_kafka_offset").alias("distinct_offsets"),
             F.min("_kafka_offset").alias("first"), F.max("_kafka_offset").alias("last"))
        .collect()
    )
    assert stats, f"{table} est vide : bronze-stream tourne-t-il ?"
    for s in stats:
        where = f"{s['_kafka_topic']}[{s['_kafka_partition']}]"
        assert s["rows"] == s["distinct_offsets"], f"{where} : offsets en double"
        assert s["rows"] == s["last"] - s["first"] + 1, f"{where} : offsets manquants"
        assert s["first"] <= _low_watermark(s["_kafka_topic"], s["_kafka_partition"]), f"{where} : début non lu"


def test_cdc_events_have_no_plaintext_pii(spark):
    clients = spark.table(CDC_TABLE).where("table_name = 'clients' AND raw IS NOT NULL")
    assert clients.count() > 0, "aucun événement clients en Bronze : la requête CDC tourne-t-elle ?"
    leaks = clients.where(
        F.get_json_object("raw", "$.after.email").contains("@")
        | F.get_json_object("raw", "$.before.email").contains("@")
    ).count()
    assert leaks == 0, f"{leaks} e-mails en clair dans {CDC_TABLE}"
    unencrypted = clients.where("op IN ('r', 'c', 'u') AND NOT _pii_encrypted").count()
    assert unencrypted == 0, f"{unencrypted} événements clients sans chiffrement (clé manquante ?)"


def test_cdc_pii_decrypts_with_vault_key(spark):
    from cryptopulse import vault
    from cryptopulse.privacy import decrypt_col

    row = (
        spark.table(CDC_TABLE).where("table_name = 'clients' AND op = 'r' AND _pii_encrypted")
        .select("client_id", F.get_json_object("raw", "$.after.email").alias("email")).first()
    )
    assert row is not None
    with vault.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT key FROM vault.client_keys WHERE client_id = %s", (row.client_id,))
        key = bytes(cur.fetchone()[0])
        cur.execute("SELECT email FROM public.clients WHERE client_id = %s", (row.client_id,))
        found = cur.fetchone()
    df = spark.createDataFrame([(row.client_id, row.email, key)], "client_id bigint, email string, key binary")
    plain = df.select(decrypt_col(F.col("email"), F.col("key"), F.col("client_id")).alias("p")).first().p
    if found is not None:  # le client peut avoir été effacé depuis le snapshot
        assert plain == found[0]
    assert plain is not None and "@" in plain
