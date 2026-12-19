"""Binance spot : trades et meilleur bid/ask (bookTicker) de BTC/ETH/SOL (raw.crypto.trades, raw.crypto.book)
et de PAXG, l'or tokenisé (raw.gold.token).

Le même trade peut arriver par le WebSocket (`@trade`) ou par le repli REST (`/api/v3/trades`) : les deux
passent par `trade_envelope`, donc même `event_id = sha1(binance|SYMBOL|trade_id)` → dédoublonné en Silver.
"""

from __future__ import annotations

import os

from cryptopulse.envelope import GOLD_TOKENS, make_envelope, now_ms

SOURCE = "binance"
SYMBOLS = tuple(s.strip().upper() for s in os.environ.get("BINANCE_SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT,PAXGUSDT")
                .split(",") if s.strip())

# Variantes testées dans l'ordre (CAHIER_DES_CHARGES.md 4.1) ; la première qui répond est gardée.
_STREAMS = "/".join(f"{s.lower()}@{kind}" for s in SYMBOLS for kind in ("trade", "bookTicker"))
WS_URLS = (
    f"wss://stream.binance.com:9443/stream?streams={_STREAMS}",
    f"wss://stream.binance.com:443/stream?streams={_STREAMS}",
    f"wss://data-stream.binance.vision/stream?streams={_STREAMS}",
)
REST_TRADES_URL = os.environ.get("BINANCE_REST_URL", "https://data-api.binance.vision") + "/api/v3/trades"

# Carnet (bookTicker) : ~700 messages/s à pleine vitesse, la majorité du volume Bronze (Q-22). On garde au plus
# un meilleur bid/ask par symbole et par BOOK_MIN_INTERVAL_MS, et seulement pour BOOK_SYMBOLS : assez pour les
# primes inter-plateformes et le spread à la minute (Gold), sans saturer le disque.
BOOK_SYMBOLS = frozenset(s.strip().upper() for s in os.environ.get("BINANCE_BOOK_SYMBOLS", "BTCUSDT,ETHUSDT,PAXGUSDT")
                         .split(",") if s.strip())
BOOK_MIN_INTERVAL_MS = int(os.environ.get("BOOK_MIN_INTERVAL_MS", "1000"))
_last_book_ms: dict[str, int] = {}


def asset_class_of(symbol: str) -> str:
    return "gold" if symbol.upper() in GOLD_TOKENS else "crypto"


def trade_envelope(*, symbol: str, trade_id: int, trade_ts: int, payload: dict, source_type: str) -> dict:
    """Enveloppe d'un trade Binance. Le payload est conservé intact (CAHIER_DES_CHARGES.md 5.1)."""
    return make_envelope(
        source=SOURCE,
        source_type=source_type,
        asset_class=asset_class_of(symbol),
        symbol=symbol,
        event_type="trade",
        event_ts=trade_ts,
        native_id=trade_id,
        payload=payload,
    )


def book_envelope(data: dict) -> dict:
    """Meilleur bid/ask. Le bookTicker spot ne porte pas d'horodatage : event_ts = heure de réception ;
    native_id = identifiant de mise à jour du carnet (`u`)."""
    received = now_ms()
    return make_envelope(source=SOURCE, source_type="ws", asset_class=asset_class_of(data["s"]), symbol=data["s"],
                         event_type="book", event_ts=received, native_id=data["u"], payload=data, ingest_ts=received)


def parse_ws_message(message: dict) -> dict | None:
    """Message du flux combiné `{"stream": "btcusdt@trade", "data": {...}}` → enveloppe, ou None si ce
    n'est ni un trade ni un bookTicker (réponse d'abonnement, ping applicatif…)."""
    data = message.get("data", message)
    if data.get("e") == "trade":
        return trade_envelope(symbol=data["s"], trade_id=data["t"], trade_ts=data["T"], payload=data,
                              source_type="ws")
    if message.get("stream", "").endswith("@bookTicker") or {"u", "s", "b", "a"} <= data.keys():
        return book_envelope(data) if _keep_book(data["s"]) else None
    return None


def _keep_book(symbol: str, now: int | None = None) -> bool:
    """Échantillonnage du carnet : symbole suivi et dernier message gardé il y a au moins BOOK_MIN_INTERVAL_MS."""
    if symbol.upper() not in BOOK_SYMBOLS:
        return False
    now = now_ms() if now is None else now
    if now - _last_book_ms.get(symbol, -BOOK_MIN_INTERVAL_MS) < BOOK_MIN_INTERVAL_MS:
        return False
    _last_book_ms[symbol] = now
    return True


def parse_rest_trade(symbol: str, trade: dict) -> dict:
    """Élément de `GET /api/v3/trades?symbol=...` → enveloppe (même event_id que le WebSocket)."""
    return trade_envelope(symbol=symbol, trade_id=trade["id"], trade_ts=trade["time"], payload=trade,
                          source_type="rest")
