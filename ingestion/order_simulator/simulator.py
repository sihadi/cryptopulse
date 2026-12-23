"""Logique du simulateur de clients / ordres / positions (fonctions pures, testées sans base de données).

Règle 6 : seules les données CLIENTS sont synthétiques. Le prix d'un ordre est le dernier prix de marché réel
(Binance spot), jamais un prix inventé ; sans prix connu, aucun ordre n'est passé.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import ROUND_DOWN, Decimal

# Locale Faker -> pays (ISO 3166-1 alpha-2) : clientèle européenne et nord-américaine.
LOCALES = {"fr_FR": "FR", "de_DE": "DE", "es_ES": "ES", "it_IT": "IT", "nl_NL": "NL", "en_GB": "GB", "en_US": "US"}
RISK_PROFILES = ("conservative", "balanced", "aggressive")
# Montant médian d'un ordre (USD) par profil de risque.
MEDIAN_NOTIONAL = {"conservative": 150.0, "balanced": 600.0, "aggressive": 2500.0}
QTY_STEP = Decimal("0.000001")


@dataclass(frozen=True)
class Client:
    client_id: int
    full_name: str
    email: str
    phone: str
    birth_date: date
    country: str
    risk_profile: str
    created_at: datetime

    def row(self) -> tuple:
        return (self.client_id, self.full_name, self.email, self.phone, self.birth_date, self.country,
                self.risk_profile, self.created_at)


def make_client(fake, rng: random.Random, client_id: int) -> Client:
    """Un client synthétique. `fake` : Faker multi-locales (`Faker(list(LOCALES))`)."""
    locale = rng.choice(list(LOCALES))
    f = fake[locale]
    first, last = f.first_name(), f.last_name()
    return Client(
        client_id=client_id,
        full_name=f"{first} {last}",
        email=f"{first}.{last}.{client_id}@{f.free_email_domain()}".lower().replace(" ", ""),
        phone=f.phone_number(),
        birth_date=f.date_of_birth(minimum_age=18, maximum_age=85),
        country=LOCALES[locale],
        risk_profile=rng.choices(RISK_PROFILES, weights=(0.4, 0.4, 0.2))[0],
        created_at=f.date_time_between(start_date="-3y", end_date="now", tzinfo=UTC),
    )


def plan_order(rng: random.Random, *, price: Decimal, held_qty: Decimal, risk_profile: str) -> tuple[str, Decimal]:
    """(side, qty) d'un ordre : vente partielle si le client détient l'actif (45 %), achat sinon.

    Montant d'achat log-normal autour de la médiane du profil de risque ; quantité tronquée à 1e-6.
    """
    if held_qty > 0 and rng.random() < 0.45:
        qty = (held_qty * Decimal(str(rng.uniform(0.1, 1.0)))).quantize(QTY_STEP, rounding=ROUND_DOWN)
        if qty > 0:
            return "SELL", qty
        return "SELL", held_qty
    notional = Decimal(str(round(rng.lognormvariate(0, 0.9) * MEDIAN_NOTIONAL[risk_profile], 2)))
    qty = (notional / price).quantize(QTY_STEP, rounding=ROUND_DOWN)
    return "BUY", max(qty, QTY_STEP)


def next_position(old_qty: Decimal, old_avg: Decimal | None, side: str, qty: Decimal,
                  price: Decimal) -> tuple[Decimal, Decimal] | None:
    """Position après exécution : prix moyen pondéré à l'achat, inchangé à la vente ; None si soldée."""
    if side == "BUY":
        new_qty = old_qty + qty
        new_avg = ((old_qty * (old_avg or 0)) + qty * price) / new_qty
        return new_qty, new_avg.quantize(Decimal("0.0000000001"))
    new_qty = old_qty - qty
    if new_qty <= 0:
        return None
    return new_qty, old_avg
