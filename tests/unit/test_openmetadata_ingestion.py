"""P8 — Workflows d'ingestion OpenMetadata et referentiel de gouvernance (EX-15)."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
GOV = ROOT / "governance" / "openmetadata"
INGESTION = GOV / "ingestion"

EXPECTED_SOURCES = {"kafka", "trino", "postgres", "airflow", "mlflow", "superset"}
OM_HOST = "http://openmetadata-server:8585/api"


def _load_workflows():
    wfs = {}
    for path in sorted(INGESTION.glob("*.yml")):
        wfs[path.stem] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return wfs


def test_all_ingestion_workflows_present():
    wfs = _load_workflows()
    assert set(wfs) == EXPECTED_SOURCES, f"workflows inattendus : {sorted(wfs)}"


def test_workflows_have_required_sections():
    for name, data in _load_workflows().items():
        assert isinstance(data, dict), name
        assert "source" in data and "type" in data["source"], f"{name} : source.type manquant"
        assert "sink" in data, f"{name} : sink manquant"
        wf = data["workflowConfig"]["openMetadataServerConfig"]
        assert wf["hostPort"] == OM_HOST, f"{name} : hostPort {wf['hostPort']}"


def test_glossaire_metier():
    glossaire = yaml.safe_load((GOV / "glossaire.yml").read_text(encoding="utf-8"))
    assert glossaire["catalogue"] == "cryptopulse"
    categories = {cat["name"] for cat in glossaire["categories"]}
    assert {"Marchés", "Clients"} <= categories
    terms = [t["name"] for cat in glossaire["categories"] for t in cat["terms"]]
    assert "choc de volatilité" in terms
    assert "pseudonymisation" in terms


def test_tags_gouvernance():
    tags = yaml.safe_load((GOV / "tags.yml").read_text(encoding="utf-8"))
    assert tags["catalogue"] == "cryptopulse"
    tag_names = {t["name"] for t in tags["tags"]}
    assert {"PII.Sensitive", "Tier.Gold", "Tier.Silver", "Tier.Bronze",
            "Domain.Market", "Domain.Client", "Confidential"} <= tag_names
    pii = next(t for t in tags["tags"] if t["name"] == "PII.Sensitive")
    assert pii["name"].startswith("PII")
    assert "sensible" in pii["description"].lower()
