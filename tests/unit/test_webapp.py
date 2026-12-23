"""P7 — Application web : mise en forme des données, copie locale des vues et liens vers les outils (EX-13)."""

from __future__ import annotations

import re
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import yaml

from webapp import daily, live, tools

ROOT = Path(__file__).resolve().parents[2]
SERVICES = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]


def test_price_change_uses_the_period_really_covered():
    key = {"market": "spot", "exchange": "binance", "symbol": "BTCUSDT"}
    latest = [{**key, "asset_class": "crypto", "price": 110.0, "ts": "2026-12-21T10:30:05Z"},
              {**key, "symbol": "SOLUSDT", "asset_class": "crypto", "price": 57.0, "ts": "2026-12-21T10:30:05Z"}]
    history = [{**key, "minute": f"2026-12-21T10:{m:02d}:00Z", "price": p}
               for m, p in ((0, 100.0), (15, 105.0), (30, 110.0))]
    btc, sol = live.shape_prices(latest, history)
    assert round(btc["change"], 6) == 0.1 and btc["change_minutes"] == 30 and len(btc["points"]) == 3
    assert sol["change"] is None and sol["points"] == []


def test_trino_values_become_valid_json():
    assert daily.clean(datetime(2026, 12, 21, 5, 0)) == "2026-12-21T05:00:00Z"
    assert daily.clean(datetime(2026, 12, 21, 5, 0, tzinfo=UTC)) == "2026-12-21T05:00:00Z"
    assert daily.clean(date(2026, 12, 21)) == "2026-12-21"
    assert daily.clean(Decimal("1.5")) == 1.5
    assert daily.clean(float("nan")) is None and daily.clean(None) is None and daily.clean(0) == 0


def test_store_keeps_the_last_copy_when_trino_fails(tmp_path):
    path = tmp_path / "daily.json"
    assert daily.Store(path, lambda sql: [{"n": 1}]).refresh()

    def broken(sql):
        raise ConnectionError("trino arrêté")

    after_restart = daily.Store(path, broken)
    assert not after_restart.refresh()
    for dataset in after_restart.snapshot().values():
        assert dataset["rows"] == [{"n": 1}] and dataset["updated_at"] and dataset["error"] == "ConnectionError"


def test_every_tool_link_matches_the_compose_file():
    for _, name, _, service, port, env, default, _, _ in tools.TOOLS:
        published = " ".join(map(str, SERVICES[service]["ports"]))
        expected = f"${{{env}:-{default}}}:{port}" if env else f"{default}:{port}"
        assert expected in published, name
        if env:
            assert env in SERVICES["webapp"]["environment"], name


def test_stopped_tools_are_reported():
    states = tools.status(probe=lambda host, port: host == "grafana")
    assert [t["name"] for t in states if t["up"]] == ["Grafana"]


def test_pages_load_nothing_from_the_internet():
    for path in (ROOT / "webapp/static").glob("*.*"):
        text = path.read_text(encoding="utf-8").replace("http://www.w3.org/2000/svg", "")
        assert not re.search(r"https?://", text), path.name
