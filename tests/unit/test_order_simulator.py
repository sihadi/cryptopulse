"""P1 — Simulateur clients / ordres / positions (EX-02) : clients synthétiques valides, ordres cohérents."""

import random
import re
from decimal import Decimal

import pytest

faker = pytest.importorskip("faker")

from ingestion.order_simulator.simulator import (  # noqa: E402
    LOCALES,
    RISK_PROFILES,
    make_client,
    next_position,
    plan_order,
)


@pytest.fixture(scope="module")
def fake():
    faker.Faker.seed(1)
    return faker.Faker(list(LOCALES))


def test_clients_are_synthetic_and_complete(fake):
    rng = random.Random(1)
    clients = [make_client(fake, rng, i) for i in range(1, 201)]
    assert len({c.email for c in clients}) == 200  # e-mail unique (contient l'id)
    for c in clients:
        assert c.country in LOCALES.values() and c.risk_profile in RISK_PROFILES
        assert re.fullmatch(r"[^@\s]+@[^@\s]+\.[a-z]+", c.email)
        assert c.full_name and c.phone and c.created_at.tzinfo is not None
        assert len(c.row()) == 8


def test_buy_when_nothing_held():
    side, qty = plan_order(random.Random(3), price=Decimal("50000"), held_qty=Decimal(0), risk_profile="balanced")
    assert side == "BUY" and qty > 0 and qty == qty.quantize(Decimal("0.000001"))


def test_sell_never_exceeds_holding():
    rng = random.Random(4)
    held = Decimal("0.5")
    sells = [plan_order(rng, price=Decimal("3000"), held_qty=held, risk_profile="aggressive") for _ in range(500)]
    sells = [q for s, q in sells if s == "SELL"]
    assert sells and all(Decimal(0) < q <= held for q in sells)


def test_next_position_weighted_average_and_close():
    qty, avg = next_position(Decimal("1"), Decimal("100"), "BUY", Decimal("1"), Decimal("200"))
    assert (qty, avg) == (Decimal("2"), Decimal("150.0000000000"))
    assert next_position(Decimal("2"), Decimal("150"), "SELL", Decimal("0.5"), Decimal("999")) == (
        Decimal("1.5"), Decimal("150"))
    assert next_position(Decimal("2"), Decimal("150"), "SELL", Decimal("2"), Decimal("1")) is None
