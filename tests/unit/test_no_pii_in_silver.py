"""P8 — RGPD : aucune PII dans silver.clients (EX-17).

La transformation Silver des clients ne doit emitter aucune colonne nominative
(email, phone, name, birth_date, full_name) : seul le pseudonyme et la tranche d'age sont conserves.
"""

import pytest

pytest.importorskip("pyspark")

from cryptopulse.transforms import silver as S  # noqa: E402

PII_COLUMNS = ("email", "phone", "full_name", "name", "birth_date")


def test_clients_columns_sans_pii():
    cols = set(S.CLIENTS_COLUMNS)
    assert not (cols & set(PII_COLUMNS)), f"PII presente dans silver.clients : {cols & set(PII_COLUMNS)}"
    assert "client_pseudo_id" in cols and "age_band" in cols


def test_clients_docstring_interdit_la_pii():
    assert "aucune PII" in S.clients.__doc__
