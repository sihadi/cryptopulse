"""P7 — Grafana provisionné sans action manuelle, avec des données en direct (EX-14) : `make itest -k grafana`."""

import base64
import json
import os
import time
import urllib.error
import urllib.request

import pytest

URL = os.environ.get("GRAFANA_URL", "http://grafana:3000")
PASSWORD = os.environ.get("GRAFANA_ADMIN_PASSWORD")
pytestmark = pytest.mark.skipif(not PASSWORD, reason="GRAFANA_ADMIN_PASSWORD absent")


def api(path, body=None):
    req = urllib.request.Request(URL + path, data=json.dumps(body).encode() if body else None)
    req.add_header("Authorization", "Basic " + base64.b64encode(f"admin:{PASSWORD}".encode()).decode())
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def query(uid, kind, **model):
    out = api("/api/ds/query", {"from": "now-10m", "to": "now", "queries": [
        {"refId": "A", "datasource": {"uid": uid, "type": kind}, "intervalMs": 15000, "maxDataPoints": 100, **model}]})
    return out["results"]["A"]["frames"]


def test_grafana_dashboards_and_rules_are_provisioned():
    uids = {d["uid"] for d in api("/api/search?type=dash-db")}
    assert {"marches-temps-reel", "supervision-technique"} <= uids
    rules = {r["uid"] for r in api("/api/v1/provisioning/alert-rules")}
    assert {"source-muette", "lag-kafka", "quarantaine", "choc-volatilite"} <= rules


def test_every_grafana_panel_query_runs():
    failed = []
    for uid in ("marches-temps-reel", "supervision-technique"):
        for panel in api(f"/api/dashboards/uid/{uid}")["dashboard"]["panels"]:
            if not panel.get("targets"):
                continue
            queries = [{**t, "intervalMs": 15000, "maxDataPoints": 100} for t in panel["targets"]]
            try:
                results = api("/api/ds/query", {"from": "now-10m", "to": "now", "queries": queries})["results"]
                failed += [(panel["title"], r["error"]) for r in results.values() if r.get("error")]
            except urllib.error.HTTPError as exc:
                failed.append((panel["title"], exc.read().decode()[:300]))
    assert not failed, failed


def test_grafana_shows_live_prices():
    frames = query("serving", "grafana-postgresql-datasource", format="table", rawQuery=True, rawSql=(
        "SELECT extract(epoch FROM now() - max(ts))::float AS age, count(DISTINCT symbol)::float AS n "
        "FROM serving.live_prices WHERE ts > now() - interval '2 minutes'"))
    age, n = (c[0] for c in frames[0]["data"]["values"])
    assert age is not None and age < 60, f"dernier prix il y a {age} s"
    assert n >= 3


def test_prometheus_scrapes_the_gateway():
    frames = query("prometheus", "prometheus", expr='up{job="ws-gateway"}', instant=True)
    ts, values = frames[0]["data"]["values"]
    assert values[-1] == 1 and time.time() - ts[-1] / 1000 < 120


def test_grafana_reader_cannot_read_client_keys():
    with pytest.raises(urllib.error.HTTPError) as exc:
        query("serving", "grafana-postgresql-datasource", format="table", rawQuery=True,
              rawSql="SELECT count(*) FROM vault.client_keys")
    assert "permission denied" in exc.value.read().decode()
