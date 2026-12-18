"""Passerelle WebSocket -> Kafka (CAHIER_DES_CHARGES.md 6.1) : `python -m ingestion.ws_gateway.main`.

- une coroutine par plateforme : Binance spot, Binance Futures, Coinbase, Kraken, mempool.space ;
- reconnexion avec backoff exponentiel 1 s → 30 s, ping/pong toutes les 20 s, rotation entre les variantes d'URL ;
- `USE_REST_FALLBACK=true` (ou `USE_REST_FALLBACK_<SOURCE>=true`) : la source est servie par son repli REST ;
- bascule automatique sur le REST après `WS_MAX_FAILURES` échecs consécutifs, pendant `REST_FALLBACK_MINUTES`,
  puis nouvel essai du WebSocket (CAHIER_DES_CHARGES.md règle 7). Seul Binance spot a un repli REST pour l'instant
  (OPEN_QUESTIONS Q-21) ; les autres sources réessaient le WebSocket indéfiniment.
- `WS_SOURCES=binance,coinbase` restreint les plateformes lancées (toutes par défaut).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from ingestion.kafka_sink import KafkaSink
from ingestion.rest_fallback import binance_rest
from ingestion.ws_gateway import binance, binance_futures, coinbase, kraken, mempool, metrics

log = logging.getLogger("ws_gateway")

BACKOFF_MIN, BACKOFF_MAX = 1.0, 30.0
WS_MAX_FAILURES = int(os.environ.get("WS_MAX_FAILURES", "6"))
REST_FALLBACK_MINUTES = float(os.environ.get("REST_FALLBACK_MINUTES", "10"))


@dataclass(frozen=True)
class WsSource:
    """Une plateforme : ses URLs (essayées à tour de rôle), son message d'abonnement, son parseur, son repli REST."""

    name: str
    urls: tuple[str, ...]
    parse: Callable[[dict], dict | list[dict] | None]
    subscribe: dict | None = None
    rest: Callable[[KafkaSink, asyncio.Event | None], Awaitable[None]] | None = None


SOURCES = (
    WsSource(binance.SOURCE, binance.WS_URLS, binance.parse_ws_message, rest=binance_rest.run),
    WsSource(binance_futures.SOURCE, binance_futures.WS_URLS, binance_futures.parse_ws_message),
    WsSource(coinbase.SOURCE, coinbase.WS_URLS, coinbase.parse_ws_message, coinbase.SUBSCRIBE),
    WsSource(kraken.SOURCE, kraken.WS_URLS, kraken.parse_ws_message, kraken.SUBSCRIBE),
    WsSource(mempool.SOURCE, mempool.WS_URLS, mempool.parse_ws_message, mempool.SUBSCRIBE),
)


def next_backoff(current: float) -> float:
    return min(BACKOFF_MAX, max(BACKOFF_MIN, current * 2))


def rest_forced(source: str) -> bool:
    flag = os.environ.get(f"USE_REST_FALLBACK_{source.upper()}", os.environ.get("USE_REST_FALLBACK", "false"))
    return flag.strip().lower() in {"1", "true", "yes"}


def as_list(parsed: dict | list[dict] | None) -> list[dict]:
    if parsed is None:
        return []
    return parsed if isinstance(parsed, list) else [parsed]


def selected_sources(env: str | None = None) -> tuple[WsSource, ...]:
    wanted = env if env is not None else os.environ.get("WS_SOURCES", "")
    names = {n.strip() for n in wanted.split(",") if n.strip()}
    return tuple(s for s in SOURCES if not names or s.name in names)


async def consume_ws(source: WsSource, url: str, sink: KafkaSink) -> None:
    """Lit un WebSocket jusqu'à la coupure ; chaque message reconnu est publié dans Kafka."""
    from websockets.asyncio.client import connect

    async with connect(url, ping_interval=20, ping_timeout=20, open_timeout=10, max_queue=4096,
                       max_size=2**22) as ws:
        if source.subscribe is not None:
            await ws.send(json.dumps(source.subscribe))
        log.info("connecté : %s (%s)", source.name, url.split("?")[0])
        async for raw in ws:
            for envelope in as_list(source.parse(json.loads(raw))):
                sink.send(envelope)


async def run_rest_for(source: WsSource, minutes: float, sink: KafkaSink) -> None:
    stop = asyncio.Event()
    metrics.FALLBACK_ACTIVE.labels(source.name).set(1)
    task = asyncio.create_task(source.rest(sink, stop))
    try:
        await asyncio.sleep(minutes * 60)
    finally:
        stop.set()
        await task
        metrics.FALLBACK_ACTIVE.labels(source.name).set(0)


async def source_loop(source: WsSource, sink: KafkaSink) -> None:
    if source.rest is not None and rest_forced(source.name):
        metrics.FALLBACK_ACTIVE.labels(source.name).set(1)
        await source.rest(sink, None)
        return
    backoff, failures, url_idx = BACKOFF_MIN, 0, 0
    while True:
        url = source.urls[url_idx % len(source.urls)]
        try:
            await consume_ws(source, url, sink)
            backoff, failures = BACKOFF_MIN, 0  # coupure après une session saine : on repart du bas
        except Exception as exc:
            failures += 1
            url_idx += 1  # essaie la variante suivante
            log.warning("WebSocket %s KO (%d/%d) : %s", source.name, failures, WS_MAX_FAILURES, exc)
        metrics.RECONNECTS.labels(source.name).inc()
        if source.rest is not None and failures >= WS_MAX_FAILURES:
            log.warning("%s : bascule sur le repli REST pendant %.0f min", source.name, REST_FALLBACK_MINUTES)
            await run_rest_for(source, REST_FALLBACK_MINUTES, sink)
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
        await asyncio.gather(*(source_loop(s, sink) for s in selected_sources()), refresh_metrics_forever())
    finally:
        sink.flush()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    metrics.serve(int(os.environ.get("METRICS_PORT", "8000")))
    asyncio.run(amain())


if __name__ == "__main__":
    main()
