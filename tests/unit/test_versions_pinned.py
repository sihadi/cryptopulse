"""P0 — Les versions épinglées (versions.yaml) sont reprises à l'identique partout (CAHIER_DES_CHARGES.md section 2)."""

import re
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]

V = yaml.safe_load((REPO_ROOT / "versions.yaml").read_text(encoding="utf-8"))
COMPOSE = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
SPARK_DOCKERFILE = (REPO_ROOT / "docker/spark/Dockerfile").read_text(encoding="utf-8")
HIVE_DOCKERFILE = (REPO_ROOT / "docker/hive/Dockerfile").read_text(encoding="utf-8")
PYPROJECT = (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8")
README = (REPO_ROOT / "README.md").read_text(encoding="utf-8")

IMAGE_KEYS = {
    "kafka": "kafka_image",
    "schema-registry": "schema_registry_image",
    "connect": "debezium_connect_image",
    "nifi": "nifi_image",
    "postgres": "postgres_image",
    "seaweedfs": "seaweedfs_image",
    "s3-init": "seaweedfs_image",
    "trino": "trino_image",
    "grafana": "grafana_image",
    "prometheus": "prometheus_image",
    "pushgateway": "pushgateway_image",
    "kafka-exporter": "kafka_exporter_image",
    "openmetadata-server": "openmetadata_server_image",
    "openmetadata-db": "openmetadata_db_image",
    "openmetadata-opensearch": "openmetadata_opensearch_image",
}


def test_no_latest_tag():
    for name, svc in COMPOSE["services"].items():
        image = svc.get("image", "")
        assert ":" in image and not image.endswith(":latest"), f"{name} : tag non épinglé ({image})"


def test_compose_images_match_versions():
    for service, key in IMAGE_KEYS.items():
        assert COMPOSE["services"][service]["image"] == V[key], service


def test_spark_dockerfile_pins():
    assert f"ARG SPARK_IMAGE={V['spark_image']}" in SPARK_DOCKERFILE
    assert f"ARG DELTA_ARTIFACT={V['delta_artifact']}" in SPARK_DOCKERFILE
    assert f"ARG SPARK_KAFKA_ARTIFACT={V['spark_kafka_artifact']}" in SPARK_DOCKERFILE
    assert f"ARG OPENLINEAGE_ARTIFACT={V['openlineage_artifact']}" in SPARK_DOCKERFILE
    assert f"delta-spark=={V['delta']}" in SPARK_DOCKERFILE
    assert "uv python install 3.12" in SPARK_DOCKERFILE


def test_all_jars_are_scala_2_13():
    for artifact in (V["delta_artifact"], V["spark_kafka_artifact"], V["openlineage_artifact"]):
        assert "_2.13" in artifact and "_2.12" not in artifact


def test_hive_dockerfile_pin():
    assert f"ARG HMS_IMAGE={V['hive_metastore_image']}" in HIVE_DOCKERFILE


def test_pyproject_pins():
    for pin in (
        f"delta-spark=={V['delta']}",
        f"great-expectations=={V['great_expectations']}",
        f"mlflow=={V['mlflow']}",
        f"openmetadata-ingestion=={V['openmetadata_ingestion']}",
    ):
        assert pin in PYPROJECT, pin
    assert 'requires-python = ">=3.12,<3.13"' in PYPROJECT


def test_readme_version_table():
    for value in (V["spark"], V["delta"], V["kafka"], "484", V["great_expectations"], V["mlflow"], "3.4.0",
                  "6.1.0", "13.3.2", "3.15.1", V["openmetadata_ingestion"], "1.55.0", "4.48", "2.13.0"):
        assert re.search(rf"\b{re.escape(value)}\b", README), f"README : version {value} absente du tableau"
