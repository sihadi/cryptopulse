"""P7 — Les 4 tableaux de bord Superset sont importés et leurs graphiques interrogent Trino (EX-13)."""

import json
import os
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pytest

URL = os.environ.get("SUPERSET_URL", "http://superset:8088")
PASSWORD = os.environ.get("SUPERSET_ADMIN_PASSWORD")
pytestmark = pytest.mark.skipif(not PASSWORD, reason="SUPERSET_ADMIN_PASSWORD absent")
SLUGS = ("marches-crypto-or", "or-numerique", "risque-clients", "qualite-modele")


def call(path, body=None, token=None):
    req = urllib.request.Request(URL + path, data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/json"})
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=170) as r:
        return json.loads(r.read())


@pytest.fixture(scope="module")
def token():
    return call("/api/v1/security/login", {"username": "admin", "password": PASSWORD, "provider": "db",
                                           "refresh": False})["access_token"]


def chart_query(chart):
    """Requête équivalente à celle du navigateur, à partir des réglages du graphique importé."""
    p = chart["form_data"]
    metrics = p.get("metrics") or [p["metric"]]
    columns = [*([p["x_axis"]] if p.get("x_axis") else []), *p.get("groupby", [])]
    ds_id, ds_type = p["datasource"].split("__")
    filters = " AND ".join(f"({f['sqlExpression']})" for f in p.get("adhoc_filters", []))
    return {"datasource": {"id": int(ds_id), "type": ds_type}, "result_format": "json", "result_type": "full",
            "queries": [{"columns": columns, "metrics": metrics, "row_limit": 100, "filters": [],
                         "extras": {"where": filters} if filters else {}}]}


@pytest.mark.parametrize("slug", SLUGS)
def test_superset_dashboard_charts_return_data(slug, token):
    charts = call(f"/api/v1/dashboard/{slug}/charts", token=token)["result"]
    assert len(charts) >= 5

    def rows(chart):
        try:
            return chart["slice_name"], call("/api/v1/chart/data", chart_query(chart), token)["result"][0]["rowcount"]
        except urllib.error.HTTPError as exc:
            return chart["slice_name"], exc.read().decode()[:300]

    with ThreadPoolExecutor(2) as pool:
        results = dict(pool.map(rows, charts))
    assert all(isinstance(n, int) and n > 0 for n in results.values()), results
