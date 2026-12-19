"""P2 — Lecture des archives pour bronze_batch (EX-03, EX-19) : lignes brutes intactes, event_id compatible flux."""

import io
import zipfile
from datetime import UTC, datetime

import pytest

from cryptopulse.archives import (
    DATASETS,
    archive_lines,
    dukascopy_ticks,
    line_event_id,
    native_id,
    tick_event_id,
)
from cryptopulse.dukascopy import encode
from cryptopulse.envelope import make_event_id


def _zip(name: str, text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, text)
    return buf.getvalue()


def test_zip_lines_keep_raw_text_headers_and_line_numbers():
    text = "open_time,open\r\n1793491200000,3889.21\r\n\r\n1793491260000,3889.30\r\n"
    lines = list(archive_lines("XAUUSDT-1m-2026-11-01.zip", _zip("XAUUSDT-1m-2026-11-01.csv", text)))
    assert lines == [(1, "open_time,open"), (2, "1793491200000,3889.21"), (4, "1793491260000,3889.30")]


def test_zip_with_several_members_is_rejected():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("a.csv", "1")
        z.writestr("b.csv", "2")
    with pytest.raises(ValueError):
        list(archive_lines("x.zip", buf.getvalue()))


def test_plain_text_file():
    assert list(archive_lines("fng.csv", b"{\n19-12-2026,12,Extreme Fear\n")) == [
        (1, "{"), (2, "19-12-2026,12,Extreme Fear")]


def test_trade_event_id_matches_stream_formula():
    line = "52450516,3899.26000000,0.02570000,100.21098200,1793491201010505,True,True"
    assert native_id(line) == "52450516"
    assert line_event_id("binance", "PAXGUSDT", line) == make_event_id("binance", "PAXGUSDT", "52450516")


def test_dukascopy_ticks_from_path_and_unique_ids():
    data = encode([(10, 2_650_000, 2_649_000, 1.0, 1.0), (10, 2_650_100, 2_649_100, 1.0, 1.0)])
    symbol, hour, ticks = dukascopy_ticks("data/landing/dukascopy_ticks/XAUUSD/2026/10/27/14h_ticks.bi5", data)
    assert (symbol, hour) == ("XAUUSD", datetime(2026, 11, 27, 14, tzinfo=UTC))
    assert len(ticks) == 2 and ticks[0].ts == ticks[1].ts
    ids = {tick_event_id(symbol, t, i) for i, t in enumerate(ticks)}
    assert len(ids) == 2


def test_every_dataset_has_a_bronze_table_from_the_brief():
    brief = {"batch_binance_trades", "batch_binance_klines", "batch_binance_metrics", "batch_dukascopy_ticks",
             "batch_fng"}
    assert {t for t, _ in DATASETS.values()} == brief
