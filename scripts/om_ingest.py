"""Lance les workflows d'ingestion OpenMetadata de gouvernance (P8).

Substitue les placeholders `${VAR}` de `governance/openmetadata/ingestion/*.yml` par les
variables d'environnement (fichier `.env`), puis invoque `metadata ingest -c` pour chacun.

Usage :
  python scripts/om_ingest.py            # tous les workflows
  python scripts/om_ingest.py kafka trino # uniquement ceux cites
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INGESTION = ROOT / "governance" / "openmetadata" / "ingestion"
PLACEHOLDER = re.compile(r"\$\{([A-Z_][A-Z0-9_]*)\}")


def resolve(text: str) -> str:
    def repl(m):
        return os.environ.get(m.group(1), m.group(0))  # inchangé si non definie
    return PLACEHOLDER.sub(repl, text)


def main(names: list[str] | None = None) -> int:
    paths = sorted(INGESTION.glob("*.yml"))
    if names:
        wanted = {f"{n}.yml" for n in names}
        paths = [p for p in paths if p.name in wanted]
        missing = wanted - {p.name for p in paths}
        if missing:
            print(f"workflows introuvables : {sorted(missing)}", file=sys.stderr)
            return 2
    if not paths:
        print("aucun workflow d'ingestion trouve.", file=sys.stderr)
        return 2

    rc = 0
    for path in paths:
        text = resolve(path.read_text(encoding="utf-8"))
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False, encoding="utf-8") as f:
            f.write(text)
            cfg = f.name
        print(f">>> ingestion {path.name}")
        try:
            subprocess.run(["metadata", "ingest", "-c", cfg], check=True)
            print(f"     OK {path.name}")
        except FileNotFoundError:
            print("     ERREUR : binaire 'metadata' introuvable (openmetadata-ingestion installe ?)", file=sys.stderr)
            rc = 1
            break
        except subprocess.CalledProcessError as exc:
            print(f"     ERREUR {path.name} : code {exc.returncode}", file=sys.stderr)
            rc = 1
        finally:
            os.unlink(cfg)
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
