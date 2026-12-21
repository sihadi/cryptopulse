"""Lecture des enveloppes et état courant (fonctions pures, sans Kafka ni PostgreSQL).

Ce chemin sert uniquement à l'affichage en direct : la donnée de référence reste Silver / Gold (Great Expectations,
dédoublonnage). Les primes suivent `cryptopulse.transforms.gold_cross_asset` : prix / référence − 1.
"""

from __future__ import annotations

import math

from cryptopulse.envelope import notional_usd

EXCHANGES = {"binance": ("binance", "spot"), "binance_futures": ("binance", "perp"), "coinbase": ("coinbase", "spot"),
             "kraken": ("kraken", "spot"), "gold_api": ("gold_api", "spot")}
BTC, XAU = ("binance", "spot", "BTCUSDT"), ("gold_api", "spot", "XAU")
PREMIUMS = {
    "paxg_premium_vs_spot": (("binance", "spot", "PAXGUSDT"), XAU),
    "xauusdt_premium_vs_spot": (("binance", "perp", "XAUUSDT"), XAU),
    "btc_premium_coinbase": (("coinbase", "spot", "BTCUSD"), BTC),
    "btc_premium_kraken": (("kraken", "spot", "BTCUSD"), BTC),
}
# Au-delà de cet âge, une cotation ne sert plus à calculer une prime (gold-api est interrogée toutes les 30 s)
MAX_AGE_S = 180


def number(value) -> float | None:
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) and x > 0 else None


def parse_price(env: dict) -> tuple[tuple[str, str, str], str, float, float] | None:
    """((plateforme, marché, symbole), classe, prix, event_ts en s) d'un trade ou d'une cotation spot."""
    if env.get("event_type") not in ("trade", "spot") or env.get("source") not in EXCHANGES:
        return None
    payload = env["payload"]
    price = number(payload.get("p", payload.get("price")))
    return None if price is None else ((*EXCHANGES[env["source"]], env["symbol"]), env["asset_class"], price,
                                       env["event_ts"] / 1000)


def parse_liquidation(env: dict) -> tuple | None:
    """(event_id, event_ts en s, symbole, sens, prix, quantité, montant USD) d'un ordre de liquidation."""
    if env.get("event_type") != "liquidation":
        return None
    order = env["payload"].get("o", {})
    price, qty = number(order.get("ap")) or number(order.get("p")), number(order.get("q"))
    if price is None or qty is None or order.get("S") not in ("BUY", "SELL"):
        return None
    return env["event_id"], env["event_ts"] / 1000, env["symbol"], order["S"], price, qty, notional_usd(
        env["symbol"], price, qty)


def premiums(last: dict, now: float) -> dict[str, float]:
    """Primes calculables avec des cotations récentes des deux côtés ; `last` : clé → (classe, prix, event_ts)."""
    out = {}
    for name, (num, ref) in PREMIUMS.items():
        if num in last and ref in last and all(now - last[k][2] <= MAX_AGE_S for k in (num, ref)):
            out[name] = last[num][1] / last[ref][1] - 1
    return out
