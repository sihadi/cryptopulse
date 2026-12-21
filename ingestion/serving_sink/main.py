"""Kafka → PostgreSQL `serving.*` : dernier prix de chaque marché toutes les 5 s, primes, liquidations (EX-14, Q-51).

Part toujours des messages les plus récents : après un arrêt, rattraper des heures de prix n'aurait aucun intérêt pour
un affichage en direct. Les offsets sont validés après l'écriture, ce qui rend le retard du groupe visible dans Grafana.
"""

from __future__ import annotations

import json
import os
import signal
import time
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from confluent_kafka import OFFSET_END, Consumer
from prometheus_client import Counter, Gauge, start_http_server

from cryptopulse.serving import ensure_reader, ensure_schema, purge
from ingestion.serving_sink.state import parse_liquidation, parse_price, premiums

TOPICS = ["raw.crypto.trades", "raw.gold.token", "raw.gold.perp", "raw.gold.spot", "raw.crypto.liquidations"]
FLUSH_S, PURGE_S = 5, 600
MESSAGES = Counter("serving_messages_total", "Messages lus par le sink", ["topic"])
REJECTED = Counter("serving_rejected_total", "Messages illisibles ignorés par le sink", ["topic"])
LAST = Gauge("serving_last_event_timestamp_seconds", "Réception du dernier message", ["topic"])
WRITES = Counter("serving_rows_total", "Lignes écrites dans PostgreSQL", ["table"])


def utc(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, UTC)


def flush(conn, last: dict, changed: set, liquidations: list, now: float) -> None:
    bucket = utc(now // FLUSH_S * FLUSH_S)
    prices = [(bucket, *key, *last[key][:2], utc(last[key][2])) for key in changed]
    prem = [(bucket, name, value) for name, value in premiums(last, now).items()]
    with conn.cursor() as cur:
        if prices:
            cur.executemany("INSERT INTO serving.live_prices VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT "
                            "(exchange, market, symbol, ts) DO UPDATE SET price = EXCLUDED.price, "
                            "event_ts = EXCLUDED.event_ts", prices)
        if prem:
            cur.executemany("INSERT INTO serving.live_premiums VALUES (%s, %s, %s) ON CONFLICT (name, ts) "
                            "DO UPDATE SET value = EXCLUDED.value", prem)
        if liquidations:
            cur.executemany("INSERT INTO serving.live_liquidations VALUES (%s, %s, %s, %s, %s, %s, %s) "
                            "ON CONFLICT (event_id) DO NOTHING",
                            [(eid, utc(ts), *rest) for eid, ts, *rest in liquidations])
    conn.commit()
    for table, rows in (("live_prices", prices), ("live_premiums", prem), ("live_liquidations", liquidations)):
        WRITES.labels(table).inc(len(rows))


def main() -> None:
    stop = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.append(1))
    start_http_server(8000)
    conn = psycopg.connect(host=os.environ.get("PGHOST", "postgres"), dbname=os.environ["POSTGRES_DB"],
                           user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
    ensure_schema(conn)
    if os.environ.get("GRAFANA_DB_PASSWORD"):
        ensure_reader(conn, os.environ["GRAFANA_DB_PASSWORD"])
    consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "group.id": "serving-sink",
                         "enable.auto.commit": False, "auto.offset.reset": "latest"})

    def from_end(c, partitions) -> None:
        for p in partitions:
            p.offset = OFFSET_END
        c.assign(partitions)

    consumer.subscribe(TOPICS, on_assign=from_end)
    last, changed, liquidations = {}, set(), []
    next_flush, next_purge, dirty = time.time() + FLUSH_S, 0.0, False
    print(f"[serving_sink] démarré {TOPICS} -> serving.*", flush=True)
    while not stop:
        for msg in consumer.consume(500, timeout=1.0):
            if msg.error():
                print(f"[serving_sink] kafka : {msg.error()}", flush=True)
                continue
            topic, dirty = msg.topic(), True
            MESSAGES.labels(topic).inc()
            LAST.labels(topic).set(time.time())
            try:
                env = json.loads(msg.value())
                if env.get("event_type") not in ("trade", "spot", "liquidation"):
                    continue
                if (price := parse_price(env)) is not None:
                    key, asset_class, value, ts = price
                    if key not in last or ts >= last[key][2]:
                        last[key] = (asset_class, value, ts)
                        changed.add(key)
                elif (liq := parse_liquidation(env)) is not None:
                    liquidations.append(liq)
                else:
                    REJECTED.labels(topic).inc()
            except (ValueError, KeyError, TypeError, AttributeError):
                REJECTED.labels(topic).inc()
        now = time.time()
        if now >= next_flush:
            flush(conn, last, changed, liquidations, now)  # une panne PostgreSQL arrête le service, Docker le relance
            if dirty:
                consumer.commit(asynchronous=True)
            changed, liquidations, dirty, next_flush = set(), [], False, now + FLUSH_S
            Path("/tmp/heartbeat").touch()
        if now >= next_purge:
            purge(conn)
            next_purge = now + PURGE_S
    consumer.close()
    conn.close()


if __name__ == "__main__":
    main()
