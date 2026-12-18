"""Repli REST Binance : interroge `/api/v3/trades` toutes les 1 à 2 s et publie les trades nouveaux.

Repris du producteur du binôme (polling Binance), adapté au brief :
- on lit les **trades** (pas seulement le dernier prix) pour alimenter `silver.trades` comme le WebSocket ;
- on ne republie que les trades dont l'id dépasse le dernier vu (et l'event_id déterministe protège de toute façon) ;
- **pas de simulation** en cas d'échec réseau (CAHIER_DES_CHARGES.md règle 6) : on attend et on réessaie.
"""

from __future__ import annotations

import asyncio
import logging
import os

from ingestion.ws_gateway import binance, metrics

log = logging.getLogger(__name__)

POLL_SECONDS = float(os.environ.get("REST_POLL_SECONDS", "1.5"))
LIMIT = int(os.environ.get("REST_TRADES_LIMIT", "100"))


def new_trades(trades: list[dict], last_id: int | None) -> list[dict]:
    """Trades plus récents que `last_id`, triés par id croissant."""
    fresh = [t for t in trades if last_id is None or t["id"] > last_id]
    return sorted(fresh, key=lambda t: t["id"])


def poll_once(session, sink, symbol: str, last_id: int | None) -> int | None:
    """Un appel REST pour un symbole ; retourne le nouvel id maximal vu."""
    resp = session.get(binance.REST_TRADES_URL, params={"symbol": symbol, "limit": LIMIT}, timeout=10)
    resp.raise_for_status()
    for trade in new_trades(resp.json(), last_id):
        sink.send(binance.parse_rest_trade(symbol, trade))
        last_id = trade["id"]
    return last_id


async def run(sink, stop: asyncio.Event | None = None) -> None:
    """Boucle de polling de tous les symboles Binance (jusqu'à `stop`)."""
    import requests

    stop = stop or asyncio.Event()
    session = requests.Session()
    last_ids: dict[str, int | None] = dict.fromkeys(binance.SYMBOLS)
    metrics.FALLBACK_ACTIVE.labels(binance.SOURCE).set(1)
    log.info("repli REST Binance actif (%s, toutes les %.1f s)", ",".join(binance.SYMBOLS), POLL_SECONDS)
    try:
        while not stop.is_set():
            for symbol in binance.SYMBOLS:
                try:
                    last_ids[symbol] = await asyncio.to_thread(poll_once, session, sink, symbol, last_ids[symbol])
                except Exception as exc:  # réseau, 429, 5xx : on réessaie au tour suivant
                    log.warning("REST %s : %s", symbol, exc)
            metrics.refresh_ages()
            try:
                await asyncio.wait_for(stop.wait(), timeout=POLL_SECONDS)
            except TimeoutError:
                pass
    finally:
        metrics.FALLBACK_ACTIVE.labels(binance.SOURCE).set(0)
