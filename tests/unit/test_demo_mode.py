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
