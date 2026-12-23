"""Décodeur des ticks Dukascopy `.bi5` (CAHIER_DES_CHARGES.md 4.2).

Un fichier = une heure de ticks d'un instrument : `.../XAUUSD/{YYYY}/{MM0}/{DD}/{HH}h_ticks.bi5`, où **MM0 = mois − 1**
(00 à 11). Contenu : flux LZMA de lignes de 20 octets big-endian `>3i2f` =
(ms depuis le début de l'heure, ask × 1000, bid × 1000, volume ask, volume bid).
Les prix XAU/XAG sont stockés × 1000 (3 décimales) : on divise par `POINT = 1000`.
Un fichier vide (0 octet) est normal : marché fermé (week-end, CAHIER_DES_CHARGES.md 4.2).
"""

from __future__ import annotations

import lzma
import re
import struct
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

RECORD = struct.Struct(">3i2f")
POINT = 1000.0
BASE_URL = "https://datafeed.dukascopy.com/datafeed"
_PATH = re.compile(r"(?P<sym>[A-Z]+)/(?P<y>\d{4})/(?P<m0>\d{2})/(?P<d>\d{2})/(?P<h>\d{2})h_ticks\.bi5$")


@dataclass(frozen=True)
class Tick:
    ts: datetime
    ask: float
    bid: float
    ask_volume: float
    bid_volume: float

    @property
    def mid(self) -> float:
        return (self.ask + self.bid) / 2


def hour_url(symbol: str, hour: datetime) -> str:
    """URL du fichier d'une heure UTC (mois numéroté à partir de 0)."""
    return f"{BASE_URL}/{symbol}/{hour.year:04d}/{hour.month - 1:02d}/{hour.day:02d}/{hour.hour:02d}h_ticks.bi5"


def hour_from_path(path: str) -> tuple[str, datetime]:
    """(symbole, heure UTC) d'un chemin ou d'une URL `.../XAUUSD/2026/10/29/14h_ticks.bi5` (29 novembre)."""
    m = _PATH.search(path.replace("\\", "/"))
    if m is None:
        raise ValueError(f"chemin Dukascopy invalide : {path}")
    hour = datetime(int(m["y"]), int(m["m0"]) + 1, int(m["d"]), int(m["h"]), tzinfo=UTC)
    return m["sym"], hour


def decode(data: bytes, hour: datetime, point: float = POINT) -> Iterator[Tick]:
    """Ticks d'un fichier `.bi5` (vide → aucun tick)."""
    if not data:
        return
    raw = lzma.decompress(data)
    if len(raw) % RECORD.size:
        raise ValueError(f"taille décompressée {len(raw)} non multiple de {RECORD.size}")
    for ms, ask, bid, ask_vol, bid_vol in RECORD.iter_unpack(raw):
        yield Tick(hour + timedelta(milliseconds=ms), ask / point, bid / point, ask_vol, bid_vol)


def encode(ticks: list[tuple[int, int, int, float, float]]) -> bytes:
    """Inverse de `decode` (tests) : [(ms, ask×1000, bid×1000, vol_ask, vol_bid)] → `.bi5`."""
    return lzma.compress(b"".join(RECORD.pack(*t) for t in ticks), format=lzma.FORMAT_ALONE)
