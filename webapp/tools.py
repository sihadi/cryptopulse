"""Outils du projet vers lesquels l'application renvoie, et leur état (connexion TCP dans le réseau Docker)."""

from __future__ import annotations

import os
import socket
from concurrent.futures import ThreadPoolExecutor

# (clé, nom, rôle, service interne, port interne, variable du port hôte, port hôte par défaut, chemin, https)
TOOLS = [
    ("superset", "Superset", "Tableaux métier : marchés, or numérique, risque clients, qualité du modèle",
     "superset", 8088, "SUPERSET_HOST_PORT", 8088, "/dashboard/list/", False),
    ("grafana", "Grafana", "Marchés en temps réel, supervision technique et alertes",
     "grafana", 3000, "GRAFANA_HOST_PORT", 3000, "/dashboards", False),
    ("airflow", "Airflow", "Traitements quotidiens : de l'archive au modèle",
     "airflow-apiserver", 8080, "AIRFLOW_HOST_PORT", 8086, "/", False),
    ("mlflow", "MLflow", "Entraînements, métriques et versions du modèle",
     "mlflow", 5000, "MLFLOW_HOST_PORT", 5000, "/", False),
    ("trino", "Trino", "Requêtes SQL sur les tables du projet",
     "trino", 8080, None, 8085, "/ui/", False),
    ("spark", "Spark", "Calculs distribués : jobs et ressources",
     "spark-master", 8080, None, 8080, "/", False),
    ("nifi", "NiFi", "Collecte de l'or au comptant, du sentiment et de l'open interest",
     "nifi", 8443, None, 8443, "/nifi/", True),
    ("seaweedfs", "SeaweedFS", "Stockage des fichiers Delta Lake",
     "seaweedfs", 9333, None, 9333, "/", False),
]


def is_up(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def status(probe=is_up) -> list[dict]:
    with ThreadPoolExecutor(len(TOOLS)) as pool:
        states = list(pool.map(lambda t: probe(t[3], t[4]), TOOLS))
    return [{"key": key, "name": name, "role": role, "up": up, "path": path, "scheme": "https" if https else "http",
             "port": int((env and os.environ.get(env)) or default)}
            for (key, name, role, _, _, env, default, path, https), up in zip(TOOLS, states, strict=True)]
