"""Enveloppe Kafka commune à toutes les sources (CAHIER_DES_CHARGES.md 5.1) et liste des topics.

Chaque message publié dans Kafka a la même forme, quelle que soit la source (WebSocket, REST, CDC, fichier) :
`event_id, source, source_type, asset_class, symbol, event_type, event_ts, ingest_ts, payload`.
`event_id = sha1(source|symbol|native_id)` : un même trade reçu par WebSocket puis par le repli REST garde le
même identifiant, ce qui permet de le dédoublonner en Silver (MERGE sur `event_id`).
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from typing import Any

SOURCES = ("binance", "binance_futures", "coinbase", "kraken", "mempool", "gold_api", "alternative_me", "postgres")
SOURCE_TYPES = ("ws", "rest", "cdc", "file")
ASSET_CLASSES = ("crypto", "gold", "silver", "sentiment", "onchain", "client")
EVENT_TYPES = ("trade", "book", "mark_price", "liquidation", "open_interest", "spot", "fng", "block", "stats", "cdc")

# Topics des flux de marché (CAHIER_DES_CHARGES.md 4.1) : 3 partitions, rétention 7 jours, clé = symbol.
RAW_TOPICS = (
    "raw.crypto.trades",
    "raw.crypto.book",
    "raw.crypto.funding",
    "raw.crypto.liquidations",
    "raw.crypto.oi",
    "raw.onchain.btc",
    "raw.gold.perp",
    "raw.gold.token",
    "raw.gold.spot",
    "raw.sentiment",
)
# Topics CDC écrits par Debezium (topic.prefix=cdc, schéma public) : format Debezium natif (before/after/op/source),
# sans l'enveloppe 5.1 ; le contexte (source=postgres, source_type=cdc) est ajouté en Bronze.
CDC_TABLES = ("clients", "orders", "positions")
CDC_TOPICS = tuple(f"cdc.public.{t}" for t in CDC_TABLES)
TOPIC_PARTITIONS = 3
TOPIC_RETENTION_MS = 7 * 24 * 3600 * 1000

ENVELOPE_FIELDS = (
    "event_id", "source", "source_type", "asset_class", "symbol", "event_type", "event_ts", "ingest_ts", "payload",
)

# Jetons adossés à l'or : leurs trades vont dans raw.gold.token (asset_class=gold).
GOLD_TOKENS = frozenset({"PAXGUSDT", "PAXGUSD"})

# Contrats perpétuels sur métaux précieux (Binance Futures) et leur classe d'actif.
METAL_PERPS = {"XAUUSDT": "gold", "XAGUSDT": "silver"}
# Contrats Binance réglés en crypto (BTCUSD_PERP, ETHUSD_270326) : la quantité est un nombre de contrats de valeur
# fixe, 100 USD pour le bitcoin et 10 USD pour les autres (`contractSize` de dapi.binance.com/dapi/v1/exchangeInfo).
COIN_MARGINED = r"USD_(PERP|\d{6})$"


def notional_usd(symbol: str, price: float, qty: float) -> float:
    if re.search(COIN_MARGINED, symbol):
        return qty * (100 if symbol.startswith("BTCUSD_") else 10)
    return price * qty


def normalize_symbol(raw: str) -> str:
    """`BTC-USD` → `BTCUSD`, `BTC/USD` → `BTCUSD`, `XBT/USD` → `BTCUSD` (Kraken), `btcusdt` → `BTCUSDT`."""
    symbol = raw.upper().replace("-", "").replace("/", "")
    return "BTC" + symbol[3:] if symbol.startswith("XBT") else symbol


def make_event_id(source: str, symbol: str, native_id: Any) -> str:
    """Identifiant déterministe : sha1(source|symbol|native_id)."""
    return hashlib.sha1(f"{source}|{symbol}|{native_id}".encode()).hexdigest()


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def make_envelope(
    *,
    source: str,
    source_type: str,
    asset_class: str,
    symbol: str,
    event_type: str,
    event_ts: int,
    native_id: Any,
    payload: dict,
    ingest_ts: int | None = None,
) -> dict:
    """Construit l'enveloppe et vérifie ses valeurs (une enveloppe invalide est un bug du producteur)."""
    if source not in SOURCES:
        raise ValueError(f"source inconnue : {source!r}")
    if source_type not in SOURCE_TYPES:
        raise ValueError(f"source_type inconnu : {source_type!r}")
    if asset_class not in ASSET_CLASSES:
        raise ValueError(f"asset_class inconnue : {asset_class!r}")
    if event_type not in EVENT_TYPES:
        raise ValueError(f"event_type inconnu : {event_type!r}")
    symbol = normalize_symbol(symbol)
    return {
        "event_id": make_event_id(source, symbol, native_id),
        "source": source,
        "source_type": source_type,
        "asset_class": asset_class,
        "symbol": symbol,
        "event_type": event_type,
        "event_ts": int(event_ts),
        "ingest_ts": int(ingest_ts if ingest_ts is not None else now_ms()),
        "payload": payload,
    }


def to_kafka(envelope: dict) -> tuple[bytes, bytes]:
    """(clé, valeur) prêtes pour Kafka : clé = symbol, valeur = JSON compact UTF-8."""
    return envelope["symbol"].encode(), json.dumps(envelope, separators=(",", ":")).encode()


# Contrats Binance Futures sur métaux (XAUUSDT, XAGUSDT) : tous leurs flux vont dans raw.gold.perp
# (CAHIER_DES_CHARGES.md 4.1).
PERP_SOURCES = frozenset({"binance_futures"})
METALS = frozenset({"gold", "silver"})


def topic_for(asset_class: str, event_type: str, source: str | None = None) -> str:
    """Topic Kafka d'un événement de marché.

    Les liquidations vont toutes dans raw.crypto.liquidations (flux « tous symboles »), métaux compris ; les autres
    flux des perpétuels sur métaux (mark price, trades agrégés) vont dans raw.gold.perp.
    """
    if event_type == "liquidation" and asset_class in {"crypto", *METALS}:
        return "raw.crypto.liquidations"
    if source in PERP_SOURCES and asset_class in METALS:
        return "raw.gold.perp"
    routes = {
        ("crypto", "trade"): "raw.crypto.trades",
        ("crypto", "book"): "raw.crypto.book",
        ("crypto", "mark_price"): "raw.crypto.funding",
        ("crypto", "open_interest"): "raw.crypto.oi",
        ("gold", "trade"): "raw.gold.token",
        ("gold", "book"): "raw.gold.token",
        ("gold", "mark_price"): "raw.gold.perp",
        ("gold", "spot"): "raw.gold.spot",
        ("silver", "spot"): "raw.gold.spot",
        ("sentiment", "fng"): "raw.sentiment",
        ("onchain", "block"): "raw.onchain.btc",
        ("onchain", "stats"): "raw.onchain.btc",
    }
    try:
        return routes[(asset_class, event_type)]
    except KeyError:
        raise ValueError(f"aucun topic pour ({asset_class}, {event_type})") from None
