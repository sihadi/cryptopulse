"""Démonstration en deux temps (Q-57) : l'époque de Bronze et les cibles du Makefile restent cohérentes."""

from __future__ import annotations

import importlib
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def load_bronze(monkeypatch, epoch: str | None):
    if epoch is None:
        monkeypatch.delenv("BRONZE_MARKET_EPOCH", raising=False)
    else:
        monkeypatch.setenv("BRONZE_MARKET_EPOCH", epoch)
    import spark.jobs.bronze_stream as module
    return importlib.reload(module)


def test_bronze_default_keeps_checkpoint(monkeypatch):
    module = load_bronze(monkeypatch, None)
    assert module.QUERY == "bronze_market_events"
    assert module._EPOCH == ""


def test_bronze_epoch_uses_new_checkpoint(monkeypatch):
    module = load_bronze(monkeypatch, "_demo12221430")
    assert module.QUERY == "bronze_market_events_demo12221430"
    assert module.CDC_QUERY == "bronze_cdc_events"  # le CDC garde son checkpoint
    load_bronze(monkeypatch, None)


def test_compose_passes_demo_options_to_bronze():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text("utf-8"))
    command = " ".join(compose["services"]["bronze-stream"]["command"])
    assert "BRONZE_MARKET_EPOCH=${BRONZE_MARKET_EPOCH:-}" in command
    assert "BRONZE_CDC=${BRONZE_CDC:-true}" in command


def test_make_up_never_uses_demo_epoch():
    makefile = (ROOT / "Makefile").read_text("utf-8")
    up = re.search(r"^up:.*?(?=^\S)", makefile, flags=re.S | re.M).group(0)
    assert "EPOCH" not in up
    for target in ("demo-up", "demo-ml", "demo-bad-event", "demo-check"):
        assert re.search(rf"^{target}: .env ## ", makefile, flags=re.M), target


def _make_var(name: str) -> list[str]:
    text = (ROOT / "Makefile").read_text(encoding="utf-8").replace("\\\n", " ")
    m = re.search(rf"^{name} := (.+)$", text, re.M)
    assert m, name
    return m.group(1).split()


def test_make_stop_orders_waves_and_covers_every_service():
    """Q-58 : flux Spark en premier, stockage en dernier, aucun service oublié."""
    waves = [_make_var(f"STOP_{i}") for i in range(1, 5)]
    assert {"bronze-stream", "silver-stream", "scoring-stream"} <= set(waves[0])
    assert set(waves[3]) == {"kafka", "postgres", "seaweedfs"}
    stopped = {s for w in waves for s in w}
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
    one_shot = {n for n, s in services.items() if str(s.get("restart", "")) == "no"}
    assert set(services) - one_shot <= stopped


def test_make_start_relaunches_streams():
    text = (ROOT / "Makefile").read_text(encoding="utf-8")
    block = text.split("\nstart:", 1)[1].split("\n\n", 1)[0]
    assert "up" in block and "stream" in block and "status.py" in block
