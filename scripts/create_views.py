"""Crée les vues Trino de `spark/sql/views/` (CAHIER_DES_CHARGES.md 7.1 ; EX-13) et compte leurs lignes.

Une vue par fichier, `CREATE OR REPLACE` : relançable sans risque (`make views`, conteneur dev).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

VIEWS = Path(__file__).resolve().parents[1] / "spark" / "sql" / "views"


def statements() -> dict[str, str]:
    return {p.stem: p.read_text(encoding="utf-8").strip().rstrip(";") for p in sorted(VIEWS.glob("v_*.sql"))}


def main() -> int:
    import trino

    conn = trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino"), port=int(os.environ.get("TRINO_PORT", 8080)),
                               user="etl", catalog="delta", schema="gold")
    failed = 0
    for name, sql in statements().items():
        try:
            cur = conn.cursor()
            cur.execute(sql)
            cur.fetchall()
            cur.execute(f"SELECT count(*) FROM {name}")
            print(f"[views] gold.{name} : {cur.fetchone()[0]} lignes", flush=True)
        except trino.exceptions.TrinoQueryError as exc:
            failed += 1
            print(f"[views] ÉCHEC gold.{name} : {exc.message}", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
