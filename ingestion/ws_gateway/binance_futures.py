"""Binance Futures (USDⓈ-M) : mark price + funding, liquidations, et perpétuels sur métaux précieux.

Une seule connexion combinée :
- `<sym>@markPrice@1s` : prix de marque, prix indice, taux de funding → raw.crypto.funding (XAU/XAG → raw.gold.perp) ;
- `xauusdt@aggTrade`, `xagusdt@aggTrade` : trades agrégés des perpétuels or / argent → raw.gold.perp ;
- `!forceOrder@arr` : liquidations de tous les symboles → raw.crypto.liquidations (flux en rafales).
"""

from __future__ import annotations

import os

from cryptopulse.envelope import METAL_PERPS, make_envelope

SOURCE = "binance_futures"
SYMBOLS = tuple(s.strip().upper() for s in os.environ.get("BINANCE_FUTURES_SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT")
                .split(",") if s.strip())

_STREAMS = "/".join(
    [f"{s.lower()}@markPrice@1s" for s in (*SYMBOLS, *METAL_PERPS)]
    + [f"{s.lower()}@aggTrade" for s in METAL_PERPS]
    + ["!forceOrder@arr"]
)
WS_URLS = (
    f"wss://fstream.binance.com/market/stream?streams={_STREAMS}",
    f"wss://fstream.binance.com/stream?streams={_STREAMS}",
)


def asset_class_of(symbol: str) -> str:
    return METAL_PERPS.get(symbol.upper(), "crypto")


def _envelope(*, symbol: str, event_type: str, event_ts: int, native_id, payload: dict) -> dict:
    return make_envelope(source=SOURCE, source_type="ws", asset_class=asset_class_of(symbol), symbol=symbol,
                         event_type=event_type, event_ts=event_ts, native_id=native_id, payload=payload)


def parse_ws_message(message: dict) -> dict | None:
    data = message.get("data", message)
    kind = data.get("e")
    if kind == "markPriceUpdate":
        # un prix de marque par seconde et par symbole : l'heure d'événement l'identifie
        return _envelope(symbol=data["s"], event_type="mark_price", event_ts=data["E"],
                         native_id=f"mark|{data['E']}", payload=data)
    if kind == "aggTrade":
        return _envelope(symbol=data["s"], event_type="trade", event_ts=data["T"], native_id=data["a"], payload=data)
    if kind == "forceOrder":
        order = data["o"]
        # pas d'identifiant d'ordre dans ce flux : (heure, sens, quantité, prix moyen) identifie une liquidation
        native_id = f"liq|{order['T']}|{order['S']}|{order['q']}|{order['ap']}"
        return _envelope(symbol=order["s"], event_type="liquidation", event_ts=order["T"], native_id=native_id,
                         payload=data)
    return None
