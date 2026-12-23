"""mempool.space : activité on-chain Bitcoin → raw.onchain.btc (asset_class `onchain`, symbol `BTC`).

Abonnement `want: blocks, stats, mempool-blocks`. Un message peut porter plusieurs clés :
- `block` (nouveau bloc) ou `blocks` (derniers blocs, à la connexion) → un événement `block` par bloc,
  identifié par son hash, horodaté par l'heure du bloc ;
- `mempoolInfo`, `vBytesPerSecond`, `fees`, `mempool-blocks`, `da` → un événement `stats` (heure de réception).
"""

from __future__ import annotations

from cryptopulse.envelope import make_envelope, now_ms

SOURCE = "mempool"
SYMBOL = "BTC"
WS_URLS = ("wss://mempool.space/api/v1/ws",)
SUBSCRIBE = {"action": "want", "data": ["blocks", "stats", "mempool-blocks"]}
STATS_KEYS = ("mempoolInfo", "vBytesPerSecond", "fees", "mempool-blocks", "da")


def parse_ws_message(message: dict) -> list[dict]:
    received = now_ms()
    envelopes = []
    blocks = list(message.get("blocks") or []) + ([message["block"]] if message.get("block") else [])
    for block in blocks:
        envelopes.append(make_envelope(
            source=SOURCE, source_type="ws", asset_class="onchain", symbol=SYMBOL, event_type="block",
            event_ts=int(block["timestamp"]) * 1000, native_id=block["id"], payload=block, ingest_ts=received,
        ))
    stats = {k: message[k] for k in STATS_KEYS if k in message}
    if stats:
        envelopes.append(make_envelope(
            source=SOURCE, source_type="ws", asset_class="onchain", symbol=SYMBOL, event_type="stats",
            event_ts=received, native_id=f"stats|{received}", payload=stats, ingest_ts=received,
        ))
    return envelopes
