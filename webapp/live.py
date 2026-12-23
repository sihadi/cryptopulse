"""Données en direct : PostgreSQL `serving.*` (24 h glissantes), lues avec le compte `grafana_reader`."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime

WINDOW = "2 hours"
SQL_LATEST = f"""
SELECT DISTINCT ON (market, exchange, symbol) market, exchange, symbol, asset_class, price, ts
FROM serving.live_prices WHERE ts > now() - interval '{WINDOW}' ORDER BY market, exchange, symbol, ts DESC"""
SQL_HISTORY = f"""
SELECT market, exchange, symbol, date_trunc('minute', ts) AS minute, (array_agg(price ORDER BY ts DESC))[1] AS price
FROM serving.live_prices WHERE ts > now() - interval '{WINDOW}' GROUP BY 1, 2, 3, 4 ORDER BY 4"""
SQL_PREMIUMS = """
SELECT DISTINCT ON (name) name, value, ts FROM serving.live_premiums
WHERE ts > now() - interval '15 minutes' ORDER BY name, ts DESC"""
# Un ordre SELL forcé ferme une position acheteuse (long), un BUY une position vendeuse (short).
SQL_LIQ_TOTALS = """
SELECT coalesce(sum(quote_usd) FILTER (WHERE side = 'SELL'), 0) AS long_usd,
       coalesce(sum(quote_usd) FILTER (WHERE side = 'BUY'), 0) AS short_usd, count(*) AS orders
FROM serving.live_liquidations WHERE event_ts > now() - interval '1 hour'"""
SQL_LIQ_TOP = """
SELECT event_ts, symbol, side, quote_usd FROM serving.live_liquidations
WHERE event_ts > now() - interval '1 hour' ORDER BY quote_usd DESC LIMIT 6"""
SQL_PREDICTIONS = """
SELECT DISTINCT ON (symbol) symbol, minute, proba, alert_level, model_version, scored_at
FROM serving.live_predictions ORDER BY symbol, minute DESC"""


def iso(value):
    return value.isoformat().replace("+00:00", "Z") if isinstance(value, datetime) else value


def rows(conn, sql: str) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(sql)
        names = [c.name for c in cur.description]
        return [{k: iso(v) for k, v in zip(names, r, strict=True)} for r in cur.fetchall()]


def shape_prices(latest: list[dict], history: list[dict]) -> list[dict]:
    """Dernier prix de chaque marché, sa courbe à la minute et sa variation sur la période réellement couverte."""
    curves = defaultdict(list)
    for h in history:
        curves[(h["market"], h["exchange"], h["symbol"])].append([h["minute"], h["price"]])
    out = []
    for p in latest:
        points = curves[(p["market"], p["exchange"], p["symbol"])]
        change = minutes = None
        if len(points) > 1 and points[0][1]:
            change = p["price"] / points[0][1] - 1
            start, end = (datetime.fromisoformat(t.replace("Z", "+00:00")) for t in (points[0][0], points[-1][0]))
            minutes = round((end - start).total_seconds() / 60)
        out.append({**p, "points": points, "change": change, "change_minutes": minutes})
    return out


def snapshot(conn) -> dict:
    return {
        "prices": shape_prices(rows(conn, SQL_LATEST), rows(conn, SQL_HISTORY)),
        "premiums": rows(conn, SQL_PREMIUMS),
        "liquidations": {**rows(conn, SQL_LIQ_TOTALS)[0], "top": rows(conn, SQL_LIQ_TOP)},
        "predictions": rows(conn, SQL_PREDICTIONS),
    }
