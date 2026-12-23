"""Affiche la version RÉELLEMENT exécutée par chaque service et la compare à versions.yaml (`make versions`).

Code retour 1 si une version diffère de l'épinglage ou si un service démarré ne répond pas.
Les services non démarrés (profil absent) sont signalés « non démarré » sans faire échouer.
Sans dépendance : lisible avec le python3 de WSL.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_versions() -> dict[str, str]:
    pairs = re.findall(r'^(\w+):\s*"([^"]+)"', (ROOT / "versions.yaml").read_text(encoding="utf-8"), re.M)
    return dict(pairs)


def running_services() -> set[str]:
    out = subprocess.run(
        ["docker", "compose", "--env-file", ".env", "--profile", "*", "ps", "--services", "--status", "running"],
        capture_output=True, text=True, cwd=ROOT,
    ).stdout
    return set(out.split())


# Disque Docker lent (OPEN_QUESTIONS Q-12) : `spark-submit --version` peut dépasser 2 min.
EXEC_TIMEOUT = 600


def sh(service: str, command: str) -> str:
    try:
        res = subprocess.run(
            ["docker", "compose", "--env-file", ".env", "exec", "-T", service, "sh", "-c", command],
            capture_output=True, text=True, encoding="utf-8", errors="replace", cwd=ROOT, timeout=EXEC_TIMEOUT,
        )
    except subprocess.TimeoutExpired:
        return f"(pas de réponse en {EXEC_TIMEOUT} s)"
    return (res.stdout + res.stderr).strip()


def tag(image: str) -> str:
    return image.rsplit(":", 1)[1]


def main() -> int:
    v = load_versions()
    # (libellé, service, commande, regex d'extraction, version attendue)
    checks = [
        ("Apache Spark", "spark-master", "/opt/spark/bin/spark-submit --version 2>&1",
         r"version (\d+\.\d+\.\d+)", v["spark"]),
        ("Delta Lake (jar)", "spark-master", "ls /opt/spark/jars", r"delta-spark_4\.2_2\.13-([\d.]+)\.jar", v["delta"]),
        ("spark-sql-kafka (jar)", "spark-master", "ls /opt/spark/jars",
         r"spark-sql-kafka-0-10_2\.13-([\d.]+)\.jar", v["spark"]),
        ("OpenLineage Spark (jar)", "spark-master", "ls /opt/spark/jars",
         r"openlineage-spark_2\.13-([\d.]+)\.jar", "1.55.0"),
        ("hadoop-aws = Hadoop embarqué", "spark-master",
         "echo aws=$(ls /opt/spark/jars | grep -o 'hadoop-aws-[0-9.]*[0-9]') embarque=$(cat /opt/spark/HADOOP_VERSION)",
         r"aws=hadoop-aws-([\d.]+) embarque=\1$", None),
        ("Python (jobs)", "spark-master", "/opt/venv/bin/python --version", r"Python (\d+\.\d+)", v["python"]),
        ("Java", "spark-master", "java -version 2>&1", r'version "(\d+)', v["java"]),
        ("Apache Kafka", "kafka", "/opt/kafka/bin/kafka-topics.sh --version", r"^(\d+\.\d+\.\d+)", v["kafka"]),
        ("Schema Registry", "schema-registry", "ls /usr/share/java/schema-registry/",
         r"kafka-schema-registry-(\d+\.\d+\.\d+)\.jar", tag(v["schema_registry_image"])),
        ("Debezium PostgreSQL", "connect", "curl -s http://localhost:8083/connector-plugins",
         r'PostgresConnector","type":"source","version":"([^"]+)"', tag(v["debezium_connect_image"])),
        ("Apache NiFi", "nifi", "ls /opt/nifi", r"nifi-(\d+\.\d+\.\d+)", tag(v["nifi_image"])),
        ("PostgreSQL", "postgres", "postgres --version", r"\(PostgreSQL\) (\d+)", tag(v["postgres_image"])),
        ("SeaweedFS", "seaweedfs", "weed version", r"(\d+\.\d+)", tag(v["seaweedfs_image"])),
        ("Hive Metastore", "hive-metastore", "ls /opt/hive/lib",
         r"hive-standalone-metastore[\w-]*?-(\d+\.\d+\.\d+)\.jar", "4.2.0"),
        ("Trino", "trino", "trino --execute 'SELECT version()'", r'"?(\d+)"?', tag(v["trino_image"])),
    ]
    running = running_services()
    failures = 0
    print(f"{'Composant':<30} {'Épinglé':<14} {'Exécuté':<16} Statut")
    for label, service, command, pattern, expected in checks:
        if service not in running:
            print(f"{label:<30} {expected or '-':<14} {'-':<16} non démarré")
            continue
        out = sh(service, command)
        m = re.search(pattern, out, re.M)
        actual = m.group(1) if m else "?"
        if expected is None:  # contrôle de cohérence interne (hadoop-aws)
            ok = m is not None
            expected = "= Hadoop"
        else:
            ok = actual == expected or actual.startswith(expected + ".")
        failures += not ok
        print(f"{label:<30} {expected:<14} {actual:<16} {'OK' if ok else 'ÉCART'}")
    print("Toutes les versions correspondent à la section 2." if not failures else f"{failures} écart(s) de version.")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
