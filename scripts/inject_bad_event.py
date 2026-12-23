"""Injecte un trade invalide dans Kafka et mesure son arrivée dans `silver.quarantine` (critère P3 ; EX-06).

Le message est une enveloppe 5.1 bien formée (il passe Bronze sans perte) mais son prix est négatif : la règle
`price_positive` de la suite `trades` doit l'envoyer en quarantaine, en moins de 30 s (CAHIER_DES_CHARGES.md section 9).

Usage (socle + bronze-stream + silver-stream démarrés) : `make inject-bad-event`, ou dans le conteneur dev :
`python scripts/inject_bad_event.py [--timeout 120] [--max-seconds 30]`. Code retour 0 si le délai est tenu.
`--no-wait` publie seulement (démonstration sans Trino) : la ligne se voit dans Grafana, panneau « Lignes mises en
quarantaine » du tableau Supervision technique.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from cryptopulse.config import Settings  # noqa: E402
from cryptopulse.envelope import make_envelope, now_ms  # noqa: E402

TOPIC = "raw.crypto.trades"


def bad_trade() -> dict:
    """Trade Binance BTCUSDT au prix négatif, identifiant natif unique (`inject-<uuid>`)."""
    ts = now_ms()
    native = f"inject-{uuid.uuid4().hex}"
    payload = {"e": "trade", "E": ts, "s": "BTCUSDT", "t": native, "p": "-1.00", "q": "0.5", "T": ts, "m": False}
    return make_envelope(source="binance", source_type="ws", asset_class="crypto", symbol="BTCUSDT",
                         event_type="trade", event_ts=ts, native_id=native, payload=payload)


def publish(envelope: dict) -> float:
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": Settings().kafka_bootstrap, "acks": "all", "enable.idempotence": True})
    producer.produce(TOPIC, key=envelope["symbol"], value=json.dumps(envelope).encode())
    if producer.flush(30):
        raise RuntimeError("message non acquitté par Kafka en 30 s")
    return time.monotonic()


def wait_quarantine(event_id: str, timeout: float) -> tuple[float, list[str]] | None:
    """Interroge `silver.quarantine` par Trino chaque seconde ; (instant d'arrivée, règles) ou None."""
    import trino

    s = Settings()
    conn = trino.dbapi.connect(host=s.trino_host, port=s.trino_port, user="cryptopulse", catalog="delta",
                               schema="silver")
    cur = conn.cursor()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            cur.execute("SELECT failed_rules FROM quarantine WHERE event_id = ?", (event_id,))
            rows = cur.fetchall()
        except trino.exceptions.TrinoUserError:  # table pas encore créée par silver-stream
            rows = []
        if rows:
            return time.monotonic(), list(rows[0][0])
        time.sleep(1)
    return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--timeout", type=float, default=120.0, help="attente maximale (s)")
    ap.add_argument("--max-seconds", type=float, default=30.0, help="délai à respecter (s)")
    ap.add_argument("--no-wait", action="store_true", help="publier sans interroger Trino (démonstration)")
    args = ap.parse_args(argv)

    env = bad_trade()
    sent = publish(env)
    print(f"publié event_id={env['event_id']} (prix -1) dans {TOPIC}", flush=True)
    if args.no_wait:
        print("voir Grafana, Supervision technique, panneau « Lignes mises en quarantaine »")
        return 0
    found = wait_quarantine(env["event_id"], args.timeout)
    if found is None:
        print(f"ÉCHEC : absent de silver.quarantine après {args.timeout:.0f} s")
        return 1
    seen, rules = found
    delay = seen - sent
    ok = delay < args.max_seconds
    print(f"{'OK' if ok else 'TROP LENT'} : en quarantaine après {delay:.1f} s (seuil {args.max_seconds:.0f} s), "
          f"règles en échec : {rules}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
