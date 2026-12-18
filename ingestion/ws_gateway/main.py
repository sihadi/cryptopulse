"""Passerelle WebSocket -> Kafka (CAHIER_DES_CHARGES.md 6.1) : `python -m ingestion.ws_gateway.main`.

- une coroutine par plateforme (Binance spot pour l'instant ; Coinbase, Kraken, mempool à ajouter sur le même modèle) ;
- reconnexion avec backoff exponentiel 1 s → 30 s, ping/pong toutes les 20 s ;
- `USE_REST_FALLBACK=true` (ou `USE_REST_FALLBACK_BINANCE=true`) : la source est servie par le repli REST ;
- bascule automatique sur le REST après `WS_MAX_FAILURES` échecs consécutifs, pendant `REST_FALLBACK_MINUTES`,
  puis nouvel essai du WebSocket (CAHIER_DES_CHARGES.md règle 7).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os

from ingestion.kafka_sink import KafkaSink
from ingestion.rest_fallback import binance_rest
from ingestion.ws_gateway import binance, metrics

log = logging.getLogger("ws_gateway")

BACKOFF_MIN, BACKOFF_MAX = 1.0, 30.0
WS_MAX_FAILURES = int(os.environ.get("WS_MAX_FAILURES", "6"))
REST_FALLBACK_MINUTES = float(os.environ.get("REST_FALLBACK_MINUTES", "10"))


def next_backoff(current: float) -> float:
    return min(BACKOFF_MAX, max(BACKOFF_MIN, current * 2))


def rest_forced(source: str) -> bool:
    flag = os.environ.get(f"USE_REST_FALLBACK_{source.upper()}", os.environ.get("USE_REST_FALLBACK", "false"))
    return flag.strip().lower() in {"1", "true", "yes"}


async def consume_ws(url: str, sink: KafkaSink, parse) -> None:
    """Lit un WebSocket jusqu'à la coupure ; chaque message reconnu est publié dans Kafka."""
    from websockets.asyncio.client import connect

    async with connect(url, ping_interval=20, ping_timeout=20, open_timeout=10, max_queue=4096) as ws:
        log.info("connecté : %s", url.split("?")[0])
        async for raw in ws:
            envelope = parse(json.loads(raw))
            if envelope is not None:
                sink.send(envelope)


async def run_rest_for(minutes: float, sink: KafkaSink) -> None:
    stop = asyncio.Event()
    task = asyncio.create_task(binance_rest.run(sink, stop))
    try:
        await asyncio.sleep(minutes * 60)
    finally:
        stop.set()
        await task


async def binance_loop(sink: KafkaSink) -> None:
    if rest_forced(binance.SOURCE):
        await binance_rest.run(sink)
        return
    backoff, failures, url_idx = BACKOFF_MIN, 0, 0
    while True:
        url = binance.WS_URLS[url_idx % len(binance.WS_URLS)]
        try:
            await consume_ws(url, sink, binance.parse_ws_message)
            backoff, failures = BACKOFF_MIN, 0  # coupure après une session saine : on repart du bas
        except Exception as exc:
            failures += 1
            url_idx += 1  # essaie la variante suivante (port 443, data-stream.binance.vision)
            log.warning("WebSocket Binance KO (%d/%d) : %s", failures, WS_MAX_FAILURES, exc)
        metrics.RECONNECTS.labels(binance.SOURCE).inc()
        if failures >= WS_MAX_FAILURES:
            log.warning("bascule sur le repli REST pendant %.0f min", REST_FALLBACK_MINUTES)
            await run_rest_for(REST_FALLBACK_MINUTES, sink)
            backoff, failures = BACKOFF_MIN, 0
            continue
        await asyncio.sleep(backoff)
        backoff = next_backoff(backoff)


async def refresh_metrics_forever() -> None:
    while True:
        metrics.refresh_ages()
        await asyncio.sleep(5)


async def amain() -> None:
    sink = KafkaSink()
    try:
        await asyncio.gather(binance_loop(sink), refresh_metrics_forever())
    finally:
        sink.flush()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    metrics.serve(int(os.environ.get("METRICS_PORT", "8000")))
    asyncio.run(amain())


if __name__ == "__main__":
    main()
