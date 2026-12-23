"""P2 — CDC → bronze.cdc_events : PII chiffrées AES-GCM avant écriture, crypto-shredding, pseudonyme HMAC
(CAHIER_DES_CHARGES.md 6.4, 8.2 ; EX-05, EX-17, EX-19). Spark local, ANSI actif."""

import json
import secrets
from datetime import UTC, datetime

from pyspark.sql import functions as F

from cryptopulse.privacy import PII_COLUMNS, decrypt_col, pseudonym, pseudonym_col
from cryptopulse.transforms.bronze import CDC_EVENTS_SCHEMA, KEYS_SCHEMA, cdc_columns, encrypt_cdc_pii

KAFKA_TS = datetime(2026, 12, 19, 10, 0, 0, tzinfo=UTC)
CLIENT = {"client_id": 42, "full_name": "Jeanne Martin", "email": "jeanne@example.org", "phone": "+33 6 12 34 56 78",
          "birth_date": 3652, "country": "FR", "risk_profile": "balanced", "created_at": "2026-12-19T10:00:00Z",
          "updated_at": "2026-12-19T10:00:00Z"}
KEY_42 = secrets.token_bytes(32)


def _debezium(table: str, after: dict | None, before: dict | None = None, op: str = "c") -> bytes:
    return json.dumps({"before": before, "after": after, "op": op, "ts_ms": 1797674400000, "ts_us": None,
                       "ts_ns": None, "transaction": None,
                       "source": {"table": table, "lsn": "123", "snapshot": "false"}}).encode()


def _rows():
    return [
        (b"42", _debezium("clients", CLIENT), "cdc.public.clients", 0, 0, KAFKA_TS),
        (b"7", _debezium("clients", {**CLIENT, "client_id": 7}), "cdc.public.clients", 1, 0, KAFKA_TS),  # effacé
        (b"42", None, "cdc.public.clients", 0, 1, KAFKA_TS),  # tombstone après DELETE
        (b"1", _debezium("orders", {"order_id": 1, "client_id": 42, "symbol": "BTCUSDT", "side": "BUY",
                                     "qty": "0.1", "price": "77000"}), "cdc.public.orders", 2, 5, KAFKA_TS),
    ]


def _bronze(spark):
    kafka = spark.createDataFrame(_rows(), "key binary, value binary, topic string, partition int, offset long, "
                                           "timestamp timestamp")
    keys = spark.createDataFrame([(42, KEY_42), (7, None)], KEYS_SCHEMA)
    return encrypt_cdc_pii(cdc_columns(kafka), keys, "run-test")


def test_schema_and_no_lost_message(spark_local):
    df = _bronze(spark_local)
    assert [(f.name, f.dataType) for f in df.schema.fields] == [(f.name, f.dataType) for f in CDC_EVENTS_SCHEMA]
    rows = df.collect()
    assert len(rows) == 4  # tombstone comprise
    assert {(r._kafka_partition, r._kafka_offset) for r in rows} == {(0, 0), (1, 0), (0, 1), (2, 5)}
    assert len({r.event_id for r in rows}) == 4
    assert all(r._source == "postgres" and r._source_type == "cdc" for r in rows)


def test_no_plaintext_pii_and_decryptable_with_client_key(spark_local):
    df = _bronze(spark_local).where("table_name = 'clients' AND client_id = 42 AND raw IS NOT NULL")
    row = df.collect()[0]
    assert row._pii_encrypted is True and row.op == "c"
    for value in ("Jeanne Martin", "jeanne@example.org", "+33 6 12 34 56 78"):
        assert value not in row.raw
    after = json.loads(row.raw)["after"]
    assert after["country"] == "FR" and after["risk_profile"] == "balanced"  # non-PII intactes
    keys = spark_local.createDataFrame([(42, KEY_42)], KEYS_SCHEMA)
    plain = (
        df.join(keys, "client_id")
        .select(*[decrypt_col(F.get_json_object("raw", f"$.after.{c}"), F.col("key"), F.col("client_id")).alias(c)
                  for c in PII_COLUMNS])
        .collect()[0]
    )
    assert plain.full_name == "Jeanne Martin" and plain.email == "jeanne@example.org"
    assert plain.birth_date == "3652"


def test_ciphertext_is_bound_to_its_client(spark_local):
    """AAD = client_id : le chiffré du client 42 ne se déchiffre pas comme s'il était au client 43."""
    df = _bronze(spark_local).where("client_id = 42 AND table_name = 'clients' AND raw IS NOT NULL")
    keys = spark_local.createDataFrame([(42, KEY_42)], KEYS_SCHEMA)
    out = (
        df.join(keys, "client_id")
        .select(F.try_aes_decrypt(F.unbase64(F.get_json_object("raw", "$.after.email")), F.col("key"),
                                  F.lit("GCM"), F.lit("DEFAULT"), F.lit("43")).alias("p"))
        .collect()[0]
    )
    assert out.p is None


def test_shredded_client_gets_null_pii(spark_local):
    row = _bronze(spark_local).where("client_id = 7").collect()[0]
    assert row._pii_encrypted is False
    after = json.loads(row.raw)["after"]
    assert all(after.get(c) is None for c in PII_COLUMNS)
    assert "Jeanne" not in row.raw


def test_other_tables_and_tombstones_untouched(spark_local):
    rows = {r.table_name + str(r._kafka_offset): r for r in _bronze(spark_local).collect()}
    assert rows["clients1"].raw is None and rows["clients1"]._pii_encrypted is False
    order = rows["orders5"]
    assert json.loads(order.raw)["after"]["price"] == "77000" and order.client_id == 42


def test_pseudonym_col_equals_python_hmac(spark_local):
    secret = "s3cr3t-de-test"
    df = spark_local.createDataFrame([(1,), (42,), (123456789,)], "client_id bigint")
    got = {r.client_id: r.p for r in df.select("client_id", pseudonym_col(F.col("client_id"), secret).alias("p"))
           .collect()}
    assert got == {i: pseudonym(i, secret) for i in (1, 42, 123456789)}
    assert all(len(p) == 64 for p in got.values())
    long_secret = "x" * 100  # clé plus longue qu'un bloc : hachée d'abord (RFC 2104)
    assert df.select(pseudonym_col(F.col("client_id"), long_secret).alias("p")).first().p == pseudonym(1, long_secret)
