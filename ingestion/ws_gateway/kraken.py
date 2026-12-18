"""Kraken WebSocket v2 : trades BTC/USD → raw.crypto.trades ; PAXG/USD → raw.gold.token.

Un message `{"channel": "trade", "type": "snapshot"|"update", "data": [...]}` contient plusieurs trades ; le
snapshot initial (derniers trades) est publié lui aussi, les doublons éventuels partent au MERGE Silver.
Symboles normalisés : `BTC/USD` → `BTCUSD` (`XBT` → `BTC`).
"""

from __future__ import annotations

import os

from cryptopulse.envelope import GOLD_TOKENS, make_envelope, normalize_symbol
from ingestion.ws_gateway.coinbase import iso_to_ms

SOURCE = "kraken"
PAIRS = tuple(p.strip().upper() for p in os.environ.get("KRAKEN_PAIRS", "BTC/USD,PAXG/USD").split(",") if p.strip())
WS_URLS = ("wss://ws.kraken.com/v2",)
SUBSCRIBE = {"method": "subscribe", "params": {"channel": "trade", "symbol": list(PAIRS)}}


def parse_ws_message(message: dict) -> list[dict]:
    if message.get("channel") != "trade" or message.get("type") not in {"snapshot", "update"}:
        return []  # heartbeat, status, accusé d'abonnement
    envelopes = []
    for trade in message.get("data", []):
        symbol = normalize_symbol(trade["symbol"])
        envelopes.append(make_envelope(
            source=SOURCE, source_type="ws", asset_class="gold" if symbol in GOLD_TOKENS else "crypto",
            symbol=symbol, event_type="trade", event_ts=iso_to_ms(trade["timestamp"]), native_id=trade["trade_id"],
            payload=trade,
        ))
    return envelopes
