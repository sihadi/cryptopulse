"""Synchronise `glossaire.yml` et `tags.yml` vers l'API REST OpenMetadata (P8).

Usage :
  python scripts/om_governance_sync.py
"""

from __future__ import annotations

import base64
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
GOV = ROOT / "governance" / "openmetadata"
BASE_URL = os.environ.get("OPENMETADATA_SERVER_URL", "http://localhost:8585/api").rstrip("/")


def _request(method: str, path: str, body: dict | None = None, token: str | None = None) -> dict:
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(f"{BASE_URL}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {path} -> HTTP {exc.code}: {detail}") from exc


def _login() -> str:
    email = os.environ.get("OPENMETADATA_ADMIN_EMAIL", "admin@open-metadata.org")
    password = os.environ.get("OPENMETADATA_ADMIN_PASSWORD", "admin")
    res = _request(
        "POST",
        "/v1/users/login",
        {"email": email, "password": base64.b64encode(password.encode("utf-8")).decode("ascii")},
    )
    return res["accessToken"]


def sync_glossary(token: str) -> None:
    data = yaml.safe_load((GOV / "glossaire.yml").read_text(encoding="utf-8"))
    glossary_name = data["catalogue"]
    _request(
        "PUT",
        "/v1/glossaries",
        {
            "name": glossary_name,
            "displayName": "CryptoPulse",
            "description": "Glossaire métier CryptoPulse (marchés crypto/or, risque clients, RGPD).",
        },
        token,
    )
    for cat in data.get("categories", []):
        cat_name = cat["name"]
        _request(
            "PUT",
            "/v1/glossaryTerms",
            {
                "glossary": glossary_name,
                "name": cat_name,
                "displayName": cat_name,
                "description": cat["description"].strip(),
            },
            token,
        )
        for term in cat.get("terms", []):
            _request(
                "PUT",
                "/v1/glossaryTerms",
                {
                    "glossary": glossary_name,
                    "parent": f"{glossary_name}.{cat_name}",
                    "name": term["name"],
                    "displayName": term["name"],
                    "description": term["description"].strip(),
                    "synonyms": term.get("synonyms", []),
                },
                token,
            )
    print(f"OK glossaire '{glossary_name}' synchronisé.")


def sync_tags(token: str) -> None:
    data = yaml.safe_load((GOV / "tags.yml").read_text(encoding="utf-8"))
    for tag in data.get("tags", []):
        full_name = tag["name"]
        if "." in full_name:
            classification, tag_name = full_name.split(".", 1)
        else:
            classification, tag_name = "CryptoPulse", full_name
        _request(
            "PUT",
            "/v1/classifications",
            {
                "name": classification,
                "displayName": classification,
                "description": f"Classification de gouvernance CryptoPulse ({classification}).",
            },
            token,
        )
        _request(
            "PUT",
            "/v1/tags",
            {
                "classification": classification,
                "name": tag_name,
                "displayName": tag_name,
                "description": tag["description"].strip(),
                "style": {"color": tag.get("color", "#1890FF")},
            },
            token,
        )
    print(f"OK {len(data.get('tags', []))} tags synchronisés.")


def main() -> int:
    token = _login()
    sync_glossary(token)
    sync_tags(token)
    return 0


if __name__ == "__main__":
    sys.exit(main())
