"""P8 — Sécurité : l'analyste ne lit pas les données personnelles (EX-16).

Vérifie les règles d'accès Trino (`conf/trino/rules/rules.json`, contrôle d'accès par fichier branché par
`conf/trino/access-control.properties`) et l'identité S3 analyste (`security/s3.json.tpl`).
"""

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _rules() -> dict:
    return json.loads((ROOT / "conf" / "trino" / "rules" / "rules.json").read_text(encoding="utf-8"))


def _match(rule: dict, key: str, value: str) -> bool:
    return re.fullmatch(rule.get(key, ".*"), value) is not None


def table_privileges(user: str, catalog: str, schema: str, table: str) -> list[str]:
    """Privilèges de la première règle de table qui s'applique (sémantique de Trino)."""
    for rule in _rules()["tables"]:
        if all(_match(rule, k, v) for k, v in
               (("user", user), ("catalog", catalog), ("schema", schema), ("table", table))):
            return rule["privileges"]
    return []


def test_access_control_is_wired():
    props = (ROOT / "conf" / "trino" / "access-control.properties").read_text(encoding="utf-8")
    assert "access-control.name=file" in props
    assert "/etc/trino/rules/rules.json" in props
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "./conf/trino/access-control.properties:/etc/trino/access-control.properties" in compose


def test_analyst_reads_gold_only():
    assert table_privileges("analyst", "delta", "gold", "client_risk") == ["SELECT"]
    assert table_privileges("analyst", "delta", "silver", "clients") == []
    assert table_privileges("analyst", "delta", "vault", "client_keys") == []
    assert table_privileges("analyst", "delta", "silver", "trades") == []
    assert table_privileges("analyst", "delta", "bronze", "cdc_events") == []


def test_other_users_keep_their_access():
    assert "SELECT" in table_privileges("cryptopulse", "delta", "silver", "clients")


def test_analyst_s3_identity_gold_only():
    identities = json.loads((ROOT / "security" / "s3.json.tpl").read_text(encoding="utf-8"))["identities"]
    actions = next(i for i in identities if i["name"] == "analyst")["actions"]
    assert "Read:gold" in actions and "List:gold" in actions
    assert not any(a.startswith(("Read:silver", "Write:", "Admin")) for a in actions)
