"""P3 — Silver + qualité (CAHIER_DES_CHARGES.md section 9 ; EX-06, EX-17).

`make itest -k silver`, socle + bronze-stream + silver-stream démarrés.
1. `scripts/inject_bad_event.py` : un trade au prix négatif arrive dans `silver.quarantine` en moins de 30 s,
   avec la règle `price_positive`.
2. Aucune PII dans `silver.clients` : ni colonne nommée comme une PII, ni valeur ressemblant à un e-mail ou un nom,
   et le pseudonyme est un hexadécimal de 64 caractères.
"""

from __future__ import annotations

import pytest

from cryptopulse.config import Settings

pytestmark = pytest.mark.silver

PII_COLUMNS = {"full_name", "name", "email", "phone", "birth_date", "client_id"}


def _trino():
    import trino

    s = Settings()
    return trino.dbapi.connect(host=s.trino_host, port=s.trino_port, user="cryptopulse", catalog="delta",
                               schema="silver").cursor()


def test_bad_event_reaches_quarantine_within_30s():
    from scripts import inject_bad_event as inj

    env = inj.bad_trade()
    sent = inj.publish(env)
    found = inj.wait_quarantine(env["event_id"], timeout=120)
    assert found is not None, "trade invalide absent de silver.quarantine après 120 s"
    seen, rules = found
    assert "price_positive" in rules
    assert seen - sent < 30, f"quarantaine après {seen - sent:.1f} s (> 30 s)"


def test_no_pii_in_silver_clients():
    cur = _trino()
    cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = 'silver' "
                "AND table_name = 'clients'")
    columns = {r[0] for r in cur.fetchall()}
    assert columns, "silver.clients absente : silver-stream tourne-t-il ?"
    assert not columns & PII_COLUMNS, f"colonnes PII dans silver.clients : {columns & PII_COLUMNS}"
    cur.execute("SELECT count(*), count_if(NOT regexp_like(client_pseudo_id, '^[0-9a-f]{64}$')), "
                "count_if(regexp_like(concat_ws(' ', country, age_band, risk_profile), '@|[A-Z][a-z]+ [A-Z][a-z]+')) "
                "FROM clients")
    total, bad_pseudo, leaks = cur.fetchone()
    assert total > 0 and bad_pseudo == 0 and leaks == 0
