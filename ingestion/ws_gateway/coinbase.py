"""Coinbase Exchange : trades (canal `matches`) BTC-USD, ETH-USD → raw.crypto.trades ; PAXG-USD → raw.gold.token.

Symboles normalisés (`BTC-USD` → `BTCUSD`, CAHIER_DES_CHARGES.md 5.1). `last_match` (dernier trade avant l'abonnement) est
publié comme les autres : un trade déjà vu garde le même event_id et sera dédoublonné en Silver.
"""

from __future__ import annotations

import os
from datetime import datetime

from cryptopulse.envelope import GOLD_TOKENS, make_envelope, normalize_symbol

SOURCE = "coinbase"
PRODUCTS = tuple(p.strip().upper() for p in os.environ.get("COINBASE_PRODUCTS", "BTC-USD,ETH-USD,PAXG-USD")
                 .split(",") if p.strip())
WS_URLS = ("wss://ws-feed.exchange.coinbase.com",)
SUBSCRIBE = {"type": "subscribe", "product_ids": list(PRODUCTS), "channels": ["matches"]}


def iso_to_ms(value: str) -> int:
    """`2026-12-19T10:00:00.123456Z` → millisecondes epoch UTC."""
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def parse_ws_message(message: dict) -> dict | None:
    if message.get("type") not in {"match", "last_match"}:
        return None
    symbol = normalize_symbol(message["product_id"])
    return make_envelope(
        source=SOURCE, source_type="ws", asset_class="gold" if symbol in GOLD_TOKENS else "crypto",
        symbol=symbol, event_type="trade", event_ts=iso_to_ms(message["time"]), native_id=message["trade_id"],
        payload=message,
    )
