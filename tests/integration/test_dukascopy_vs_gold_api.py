"""P2 — Ticks Dukascopy XAU/USD cohérents avec gold-api : écart < 1 % (CAHIER_DES_CHARGES.md 4.2 et section 9 ; EX-03).

`make itest -k dukascopy` (accès Internet seulement, pas besoin du compose).
L'or spot ne cote pas du vendredi soir au dimanche soir : on remonte heure par heure jusqu'au dernier fichier
non vide (au plus 4 jours) et on compare son dernier prix médian au prix courant de gold-api, qui reste figé
sur la clôture pendant la fermeture. En semaine, l'écart intègre au plus une heure de variation.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta

import pytest

from cryptopulse.dukascopy import decode, hour_url

requests = pytest.importorskip("requests")

pytestmark = pytest.mark.dukascopy

HEADERS = {"User-Agent": "Mozilla/5.0 (cryptopulse-itest)"}
MAX_LOOKBACK_HOURS = 96
TOLERANCE = 0.01


def _get(url: str) -> requests.Response:
    """GET avec 6 essais et backoff (Dukascopy limite le débit et coupe parfois la connexion, Q-31)."""
    last: Exception | None = None
    for attempt in range(6):
        try:
            r = requests.get(url, headers=HEADERS, timeout=60)
            if r.status_code < 500 and r.status_code != 429:
                return r
            last = RuntimeError(f"HTTP {r.status_code} sur {url}")
        except requests.RequestException as exc:
            last = exc
        time.sleep(min(2 ** attempt, 30))
    raise last  # type: ignore[misc]


def _last_dukascopy_tick(symbol: str = "XAUUSD"):
    hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    for _ in range(MAX_LOOKBACK_HOURS):
        r = _get(hour_url(symbol, hour))
        if r.status_code == 200 and r.content:
            ticks = list(decode(r.content, hour))
            if ticks:
                return ticks[-1]
        hour -= timedelta(hours=1)
    pytest.fail(f"aucun tick Dukascopy {symbol} sur les {MAX_LOOKBACK_HOURS} dernières heures")


def test_dukascopy_xau_matches_gold_api_within_1pct():
    tick = _last_dukascopy_tick()
    assert 0 < tick.bid <= tick.ask, tick
    assert 500 < tick.mid < 20_000, f"prix XAU hors bornes (division par 1000 oubliée ?) : {tick.mid}"

    spot = float(_get("https://api.gold-api.com/price/XAU").json()["price"])
    gap = abs(tick.mid - spot) / spot
    print(f"Dukascopy {tick.ts:%Y-%m-%d %H:%M:%S} UTC mid={tick.mid:.3f} ; gold-api={spot:.3f} ; écart={gap:.4%}")
    assert gap < TOLERANCE
