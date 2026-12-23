"""P2 — Archives historiques (EX-18, EX-03) : décodeur `.bi5` Dukascopy et plan de téléchargement."""

import importlib.util
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from cryptopulse.dukascopy import decode, encode, hour_from_path, hour_url

pytest.importorskip("requests")
_spec = importlib.util.spec_from_file_location(
    "download_history", Path(__file__).resolve().parents[2] / "scripts" / "download_history.py"
)
dh = importlib.util.module_from_spec(_spec)
sys.modules["download_history"] = dh
_spec.loader.exec_module(dh)

HOUR = datetime(2026, 11, 27, 14, tzinfo=UTC)


def test_hour_url_uses_zero_based_month():
    assert hour_url("XAUUSD", HOUR) == "https://datafeed.dukascopy.com/datafeed/XAUUSD/2026/10/27/14h_ticks.bi5"
    assert hour_url("XAUUSD", datetime(2026, 1, 5, 0, tzinfo=UTC)).endswith("/2026/00/05/00h_ticks.bi5")


def test_hour_from_path_roundtrip():
    sym, hour = hour_from_path(hour_url("XAUUSD", HOUR))
    assert (sym, hour) == ("XAUUSD", HOUR)
    assert hour_from_path(r"data\landing\dukascopy_ticks\XAUUSD\2026\10\27\14h_ticks.bi5") == ("XAUUSD", HOUR)
    with pytest.raises(ValueError):
        hour_from_path("XAUUSD/2026/27/14h_ticks.bi5")


def test_decode_divides_prices_by_1000_and_offsets_time():
    data = encode([(0, 2_650_125, 2_649_875, 1.5, 2.25), (3_599_999, 2_651_000, 2_650_500, 0.1, 0.2)])
    ticks = list(decode(data, HOUR))
    assert len(ticks) == 2
    first, last = ticks
    assert first.ts == HOUR and first.ask == pytest.approx(2650.125) and first.bid == pytest.approx(2649.875)
    assert first.mid == pytest.approx(2650.0)
    assert first.ask_volume == pytest.approx(1.5) and first.bid_volume == pytest.approx(2.25)
    assert last.ts == datetime(2026, 11, 27, 14, 59, 59, 999000, tzinfo=UTC)


def test_decode_empty_file_means_market_closed():
    assert list(decode(b"", HOUR)) == []


def test_decode_rejects_truncated_records():
    import lzma

    with pytest.raises(ValueError):
        list(decode(lzma.compress(b"\x00" * 19, format=lzma.FORMAT_ALONE), HOUR))


def test_months_back_returns_complete_months_only():
    assert dh.months_back(1, date(2026, 12, 19)) == ["2026-11"]
    assert dh.months_back(3, date(2026, 1, 1)) == ["2025-10", "2025-11", "2025-12"]


def test_days_of_month():
    assert len(dh.days_of("2026-11")) == 30
    assert len(dh.days_of("2028-02")) == 29


def test_plan_counts_and_checksums():
    jobs = dh.plan(dh.DEFAULT_DATASETS, ["2026-11"], {})
    by_ds = {}
    for j in jobs:
        by_ds[j.dataset] = by_ds.get(j.dataset, 0) + 1
    assert by_ds == {
        "binance_spot_klines": 3, "binance_spot_trades": 1, "binance_funding": 2,
        "binance_metrics": 60, "binance_xau_klines": 30, "dukascopy_ticks": 30 * 24, "fng": 1,
    }
    for j in jobs:
        if j.url.startswith(dh.BINANCE):
            assert j.checksum_url == j.url + ".CHECKSUM"
        else:
            assert j.checksum_url is None
    assert len({j.url for j in jobs}) == len(jobs)


def test_binance_urls_match_brief_templates():
    j = dh.binance_monthly("binance_spot_trades", "spot", "trades", "PAXGUSDT", "2026-11")
    assert j.url == "https://data.binance.vision/data/spot/monthly/trades/PAXGUSDT/PAXGUSDT-trades-2026-11.zip"
    j = dh.binance_daily("binance_xau_klines", "futures/um", "klines", "XAUUSDT", date(2026, 11, 3), "1m")
    assert j.url == "https://data.binance.vision/data/futures/um/daily/klines/XAUUSDT/1m/XAUUSDT-1m-2026-11-03.zip"


def test_dukascopy_local_path_keeps_source_tree():
    job = dh.Job("dukascopy_ticks", "XAUUSD", hour_url("XAUUSD", HOUR), None)
    rel = job.path.relative_to(dh.LANDING).as_posix()
    assert rel == "dukascopy_ticks/XAUUSD/2026/10/27/14h_ticks.bi5"
    assert hour_from_path(str(job.path)) == ("XAUUSD", HOUR)
