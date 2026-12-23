"""Simulateur de la plateforme d'investissement (CAHIER_DES_CHARGES.md 6.3) : `python -m
ingestion.order_simulator.main`.

1. applique `schema.sql` (idempotent) ;
2. au premier démarrage, crée `N_CLIENTS` clients Faker (50 000 par défaut, COPY) ;
3. puis, en continu : ~`ORDERS_PER_SECOND` ordres/s (20 par défaut) au dernier prix réel Binance, avec mise à jour
   des positions ; un nouveau client par minute ; un changement de profil de risque toutes les 10 s.
Chaque écriture est captée par Debezium (CDC) vers `cdc.public.clients|orders|positions`.
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
from decimal import Decimal
from pathlib import Path

import psycopg
import requests
from faker import Faker

from ingestion.order_simulator.simulator import LOCALES, RISK_PROFILES, make_client, next_position, plan_order

log = logging.getLogger("order_simulator")

N_CLIENTS = int(os.environ.get("N_CLIENTS", "50000"))
ORDERS_PER_SECOND = float(os.environ.get("ORDERS_PER_SECOND", "20"))
SYMBOLS = tuple(s.strip().upper() for s in os.environ.get("SIM_SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT,PAXGUSDT")
                .split(",") if s.strip())
SYMBOL_WEIGHTS = {"BTCUSDT": 0.45, "ETHUSDT": 0.3, "SOLUSDT": 0.15, "PAXGUSDT": 0.10}
PRICE_URL = os.environ.get("BINANCE_REST_URL", "https://data-api.binance.vision") + "/api/v3/ticker/price"
SEED = int(os.environ.get("SIM_SEED", "42"))
TICK = 0.25  # secondes entre deux lots d'ordres
HEARTBEAT = Path(os.environ.get("HEARTBEAT_FILE", "/tmp/heartbeat"))


class Prices:
    """Derniers prix réels Binance, rafraîchis toutes les 5 s dans un thread."""

    def __init__(self) -> None:
        self.values: dict[str, Decimal] = {}
        threading.Thread(target=self._loop, daemon=True).start()

    def _loop(self) -> None:
        session = requests.Session()
        while True:
            try:
                r = session.get(PRICE_URL, params={"symbols": '["' + '","'.join(SYMBOLS) + '"]'}, timeout=10)
                r.raise_for_status()
                self.values = {p["symbol"]: Decimal(p["price"]) for p in r.json()}
            except Exception as exc:  # réseau : on garde les derniers prix connus
                log.warning("prix Binance indisponibles : %s", exc)
            time.sleep(5)


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("PGHOST", "postgres"), port=int(os.environ.get("PGPORT", "5432")),
        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ.get("POSTGRES_DB", "cryptopulse_invest"), autocommit=False,
        # données simulées : on n'attend pas le fsync du WAL à chaque commit (disque lent, Q-26) ; un crash peut
        # perdre les derniers ordres, jamais rendre la base incohérente. Debezium lit le WAL normalement.
        options="-c synchronous_commit=off",
    )


def seed_clients(conn: psycopg.Connection, fake: Faker, rng: random.Random) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT coalesce(max(client_id), 0) FROM public.clients")
        max_id = cur.fetchone()[0]
        if max_id >= N_CLIENTS:
            return max_id
        log.info("création des clients %d à %d", max_id + 1, N_CLIENTS)
        with cur.copy("COPY public.clients (client_id, full_name, email, phone, birth_date, country, risk_profile, "
                      "created_at) FROM STDIN") as copy:
            for client_id in range(max_id + 1, N_CLIENTS + 1):
                copy.write_row(make_client(fake, rng, client_id).row())
    conn.commit()
    return N_CLIENTS


def place_order(cur, rng: random.Random, prices: dict[str, Decimal], max_client: int) -> bool:
    symbol = rng.choices(SYMBOLS, weights=[SYMBOL_WEIGHTS.get(s, 0.1) for s in SYMBOLS])[0]
    price = prices.get(symbol)
    if price is None:
        return False
    client_id = rng.randint(1, max_client)
    cur.execute("SELECT risk_profile FROM public.clients WHERE client_id = %s", (client_id,))
    row = cur.fetchone()
    if row is None:  # client effacé (RGPD)
        return False
    cur.execute("SELECT qty, avg_price FROM public.positions WHERE client_id = %s AND symbol = %s FOR UPDATE",
                (client_id, symbol))
    pos = cur.fetchone()
    held, avg = (pos[0], pos[1]) if pos else (Decimal(0), None)
    side, qty = plan_order(rng, price=price, held_qty=held, risk_profile=row[0])
    cur.execute("INSERT INTO public.orders (client_id, symbol, side, qty, price) VALUES (%s, %s, %s, %s, %s)",
                (client_id, symbol, side, qty, price))
    new = next_position(held, avg, side, qty, price)
    if new is None:
        cur.execute("DELETE FROM public.positions WHERE client_id = %s AND symbol = %s", (client_id, symbol))
    else:
        cur.execute(
            "INSERT INTO public.positions (client_id, symbol, qty, avg_price) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (client_id, symbol) DO UPDATE SET qty = EXCLUDED.qty, avg_price = EXCLUDED.avg_price, "
            "updated_at = now()", (client_id, symbol, *new))
    return True


def run() -> None:
    Faker.seed(SEED)
    fake, rng = Faker(list(LOCALES)), random.Random(SEED)
    conn = connect()
    with conn.cursor() as cur:
        cur.execute((Path(__file__).parent / "schema.sql").read_text(encoding="utf-8"))
    conn.commit()
    max_client = seed_clients(conn, fake, rng)
    prices = Prices()
    per_tick, carry, placed = ORDERS_PER_SECOND * TICK, 0.0, 0
    last_client, last_update, last_log = time.monotonic(), time.monotonic(), time.monotonic()
    log.info("%d clients ; %.0f ordres/s sur %s", max_client, ORDERS_PER_SECOND, ",".join(SYMBOLS))
    while True:
        started = time.monotonic()
        carry += per_tick
        n, carry = int(carry), carry - int(carry)
        with conn.cursor() as cur:
            placed += sum(place_order(cur, rng, prices.values, max_client) for _ in range(n))
            if started - last_client >= 60:  # nouveau client
                max_client += 1
                cur.execute("INSERT INTO public.clients (client_id, full_name, email, phone, birth_date, country, "
                            "risk_profile, created_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                            make_client(fake, rng, max_client).row())
                last_client = started
            if started - last_update >= 10:  # changement de profil de risque
                cur.execute("UPDATE public.clients SET risk_profile = %s, updated_at = now() WHERE client_id = %s",
                            (rng.choice(RISK_PROFILES), rng.randint(1, max_client)))
                last_update = started
        conn.commit()
        if started - last_log >= 60:
            log.info("%d ordres passés (prix connus : %s)", placed, ",".join(sorted(prices.values)) or "aucun")
            last_log = started
        HEARTBEAT.touch()  # lu par le healthcheck du conteneur
        time.sleep(max(0.0, TICK - (time.monotonic() - started)))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    while True:
        try:
            run()
        except psycopg.OperationalError as exc:  # PostgreSQL redémarré : on se reconnecte
            log.warning("PostgreSQL indisponible (%s) ; nouvel essai dans 10 s", exc)
            time.sleep(10)


if __name__ == "__main__":
    main()
