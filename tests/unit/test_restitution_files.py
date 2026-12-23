"""P7 — Les fichiers de restitution sont cohérents entre eux : ZIP Superset, vues Trino, colonnes (EX-13)."""

import importlib.util
import re
import zipfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
ZIPS = sorted((ROOT / "superset/dashboards").glob("*.zip"))
VIEWS = {p.stem: p.read_text("utf-8") for p in (ROOT / "spark/sql/views").glob("*.sql")}


def builder():
    spec = importlib.util.spec_from_file_location("build", ROOT / "scripts/build_superset_dashboards.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def read(path):
    with zipfile.ZipFile(path) as z:
        return {n.split("/", 1)[1]: yaml.safe_load(z.read(n)) for n in z.namelist()}


def test_required_views_exist():
    assert {"v_btc_vs_gold", "v_top_risky_clients", "v_model_performance", "v_reconciliation"} <= set(VIEWS)
    for name, sql in VIEWS.items():
        assert f"CREATE OR REPLACE VIEW delta.gold.{name} AS" in sql


def test_four_dashboards_with_resolved_references():
    assert len(ZIPS) == 4
    for path in ZIPS:
        files = read(path)
        datasets = {c["uuid"]: c for n, c in files.items() if n.startswith("datasets/")}
        charts = {c["uuid"]: c for n, c in files.items() if n.startswith("charts/")}
        board = next(c for n, c in files.items() if n.startswith("dashboards/"))
        placed = {p["meta"]["uuid"] for p in board["position"].values() if isinstance(p, dict) and p["type"] == "CHART"}
        assert placed == set(charts), path.name
        assert all(c["dataset_uuid"] in datasets for c in charts.values())
        assert all(d["table_name"] in VIEWS for d in datasets.values())
        rows = [p for p in board["position"].values() if isinstance(p, dict) and p["type"] == "ROW"]
        assert all(sum(board["position"][c]["meta"]["width"] for c in r["children"]) == 12 for r in rows), path.name


def test_chart_names_are_unique():
    for path in ZIPS:  # deux graphiques de même nom et même vue partageraient le même identifiant
        names = [c["slice_name"] for n, c in read(path).items() if n.startswith("charts/")]
        assert len(names) == len(set(names)), names


def test_zip_files_match_their_definitions():
    b = builder()
    for slug, *spec in b.DASHBOARDS:
        assert read(ROOT / f"superset/dashboards/{slug}.zip") == b.files(slug, *spec), f"{slug} : make superset-zip"


def test_metrics_only_use_known_columns():
    b = builder()
    words = set("SUM COUNT MAX MIN AVG MAX_BY APPROX_PERCENTILE DISTINCT FILTER WHERE model baseline_rule".split())
    for path in ZIPS:
        files = read(path)
        tables = {d["uuid"]: d["table_name"] for n, d in files.items() if n.startswith("datasets/")}
        for c in (c for n, c in files.items() if n.startswith("charts/")):
            params = c["params"]
            for m in [*params.get("metrics", []), *([params["metric"]] if "metric" in params else [])]:
                used = set(re.findall(r"[A-Za-z_][A-Za-z_0-9]*", m["sqlExpression"])) - words
                assert used <= set(b.DATASETS[tables[c["dataset_uuid"]]]), (c["slice_name"], used)


def test_filters_have_no_subquery():
    for path in ZIPS:  # refusé par Superset : ADHOC_SUBQUERY_NOT_ALLOWED_ERROR
        for name, c in read(path).items():
            if name.startswith("charts/"):
                assert not any("SELECT" in f["sqlExpression"].upper() for f in c["params"]["adhoc_filters"]), name


def test_no_personal_data_in_client_views():
    assert not re.search(r"\b(email|phone|name|birth_date)\b", VIEWS["v_top_risky_clients"])
