"""Envoi de métriques au Pushgateway pour les jobs sans port HTTP (Spark, Airflow) ; EX-14.

Sans `PUSHGATEWAY_URL`, ou si le Pushgateway ne répond pas, rien n'est envoyé : la supervision ne bloque jamais un job.
"""

from __future__ import annotations

import os
import urllib.request


def exposition(samples: dict[str, float], labels: dict[str, str] | None = None) -> str:
    """Format texte Prometheus : une jauge par entrée, mêmes étiquettes pour toutes."""
    tags = ",".join(f'{k}="{v}"' for k, v in (labels or {}).items())
    return "".join(f"{name}{{{tags}}} {float(value)}\n" if tags else f"{name} {float(value)}\n"
                   for name, value in samples.items())


def push(job: str, body: str, instance: str = "default") -> bool:
    url = os.environ.get("PUSHGATEWAY_URL")
    if not url or not body:
        return False
    req = urllib.request.Request(f"{url}/metrics/job/{job}/instance/{instance}", data=body.encode(), method="POST")
    try:
        urllib.request.urlopen(req, timeout=3).close()
        return True
    except OSError:
        return False
