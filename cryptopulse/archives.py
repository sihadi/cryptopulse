"""Lecture des archives historiques téléchargées (batch layer, CAHIER_DES_CHARGES.md 4.2 ; EX-03, EX-19).

Fonctions pures, sans Spark : appelées par `cryptopulse.transforms.bronze` dans un `mapInPandas`, et testées seules.
Bronze reste brut : une ligne de fichier = une ligne de table (`raw` intact, en-têtes compris) ; le typage, le
filtrage des en-têtes et la conversion des horodatages (µs pour le spot Binance depuis 2025, ms pour les futures)
se font en Silver.
"""

from __future__ import annotations

import io
import zipfile
from collections.abc import Iterator
from datetime import datetime

from cryptopulse.dukascopy import Tick, decode, hour_from_path
from cryptopulse.envelope import make_event_id

# dataset (dossier de data/landing) → (table Bronze, source de l'enveloppe 5.1)
DATASETS: dict[str, tuple[str, str]] = {
    "binance_spot_trades": ("batch_binance_trades", "binance"),
    "binance_spot_klines": ("batch_binance_klines", "binance"),
    "binance_xau_klines": ("batch_binance_klines", "binance_futures"),
    "binance_funding": ("batch_binance_metrics", "binance_futures"),
    "binance_metrics": ("batch_binance_metrics", "binance_futures"),
    "dukascopy_ticks": ("batch_dukascopy_ticks", "dukascopy"),
    "fng": ("batch_fng", "alternative_me"),
}


def archive_lines(name: str, content: bytes) -> Iterator[tuple[int, str]]:
    """(numéro de ligne à partir de 1, ligne) d'un `.zip` Binance (premier membre) ou d'un fichier texte.

    Les lignes vides sont sautées mais gardent leur numéro : `_line_number` renvoie toujours à la ligne du fichier.
    """
    if name.endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(content)) as z:
            members = [m for m in z.namelist() if not m.endswith("/")]
            if len(members) != 1:
                raise ValueError(f"{name} : 1 fichier attendu dans l'archive, {len(members)} trouvés")
            text = z.read(members[0]).decode("utf-8")
    else:
        text = content.decode("utf-8")
    for i, line in enumerate(text.splitlines(), start=1):
        line = line.rstrip("\r")
        if line.strip():
            yield i, line


def native_id(line: str) -> str:
    """Identifiant natif d'une ligne CSV = premier champ (id de trade, open_time, calc_time, create_time, date FNG)."""
    return line.split(",", 1)[0].strip()


def line_event_id(source: str, symbol: str, line: str) -> str:
    """Même formule que le flux (5.1) : un trade PAXG lu dans l'archive a le même `event_id` que reçu en direct."""
    return make_event_id(source, symbol, native_id(line))


def dukascopy_ticks(path: str, content: bytes) -> tuple[str, datetime, list[Tick]]:
    """(symbole, heure, ticks) d'un fichier `.bi5` ; l'heure vient du chemin (arborescence d'origine conservée)."""
    symbol, hour = hour_from_path(path)
    return symbol, hour, list(decode(content, hour))


def tick_event_id(symbol: str, tick: Tick, index: int) -> str:
    """Plusieurs ticks peuvent partager la même milliseconde : le rang dans le fichier rend l'identifiant unique."""
    return make_event_id("dukascopy", symbol, f"{int(tick.ts.timestamp() * 1000)}-{index}")
