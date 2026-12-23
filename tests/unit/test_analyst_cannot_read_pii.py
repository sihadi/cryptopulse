"""P8 — Securite : l'analyste ne doit pas lire les PII (EX-16).

Valide les regles d'acces Trino (conf/trino/rules/rules.json) et l'identite S3 analyste
(security/s3.json.tpl) : lecture de l'or uniquement, refus sur silver.clients et vault.
"""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _rules():
    return json.loads((ROOT / "conf" / "trino" / "rules" / "rules.json").read_text(encoding="utf-8"))


def test_analyst_cannot_read_silver_clients_or_vault():
    rules = _rules()
    analyst_allows = [r for r in rules if r.get("user") == "analyst" and r.get("type") == "allow"]
    analyst_rejects = [r for r in rules if r.get("user") == "analyst" and r.get("type") == "reject"]
    # L'analyste ne peut lire que gold (pas de silver.clients ni de vault).
    gold_allows = [r for r in analyst_allows
                   if r.get("schema") == "gold" and r.get("table") in ("*", "clients")]
    assert gold_allows, "l'analyste doit pouvoir lire gold"
    for table in ("silver.clients", "vault.*"):
        parts = table.split(".")
        if len(parts) == 2:
            catalog, schema, table_pat = "delta", parts[0], parts[1]
        else:
            catalog, schema, table_pat = parts
        assert any(r for r in analyst_rejects
                   if r.get("catalog") == catalog and r.get("schema") == schema
                   and r.get("table") == table_pat), f"analyste doit etre refuse sur {table}"
    # Rejet par defaut pour tout le reste.
    assert any(r for r in rules if r.get("user") == "analyst" and r.get("type") == "reject"
               and r.get("catalog") == "*")


def test_analyst_s3_identity_gold_only():
    tpl = (ROOT / "security" / "s3.json.tpl").read_text(encoding="utf-8")
    identities = json.loads(tpl)["identities"]
    analyst = next(i for i in identities if i["name"] == "analyst")
    actions = analyst["actions"]
    assert "Read:gold" in actions and "List:gold" in actions
    assert not any(a.startswith(("Read:silver", "Write:", "Admin")) for a in actions)
