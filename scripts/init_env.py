"""Crée .env depuis .env.example en remplaçant chaque valeur change-me par un secret aléatoire (`make env`).

Un .env existant n'est jamais modifié. OPENMETADATA_JWT_TOKEN reste à copier depuis l'interface d'OpenMetadata.
"""

from __future__ import annotations

import base64
import re
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MANUAL = {"OPENMETADATA_JWT_TOKEN"}


def new_secret(name: str) -> str:
    if name == "AIRFLOW_FERNET_KEY":  # Fernet : 32 octets en base64 url-safe
        return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
    return secrets.token_hex(16)


def fill(template: str) -> str:
    def line(m: re.Match) -> str:
        return m.group(0) if m.group(1) in MANUAL else f"{m.group(1)}={new_secret(m.group(1))}"

    return re.sub(r"^([A-Z0-9_]+)=change-me\S*$", line, template, flags=re.M)


def main() -> None:
    env = ROOT / ".env"
    if env.exists():
        print(".env existe déjà : inchangé")
        return
    text = fill((ROOT / ".env.example").read_text(encoding="utf-8").replace("\r\n", "\n"))
    env.write_bytes(text.encode("utf-8"))
    print(".env créé avec des mots de passe aléatoires (à lire dans .env pour se connecter aux interfaces)")


if __name__ == "__main__":
    main()
