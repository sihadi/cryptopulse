"""Importe les ZIP de tableaux de bord en remplaçant bases, jeux de données et graphiques existants.

`superset import-dashboards` ne remplace que le tableau de bord : un graphique modifié dans le dépôt garderait son
ancienne version. `ImportAssetsCommand`, prévue pour des ressources gérées dans Git, écrase tout.
"""

import sys
import zipfile
from pathlib import Path

import yaml

from superset.app import create_app


def contents(path: Path) -> dict[str, str]:
    with zipfile.ZipFile(path) as z:
        files = {n.split("/", 1)[1]: z.read(n).decode() for n in z.namelist()}
    files["metadata.yaml"] = yaml.safe_dump({**yaml.safe_load(files["metadata.yaml"]), "type": "assets"})
    return files


def main() -> int:
    with create_app().app_context():
        from superset import security_manager
        from superset.commands.importers.v1.assets import ImportAssetsCommand
        from superset.utils.core import override_user

        with override_user(security_manager.find_user("admin")):
            for path in sorted(Path(sys.argv[1]).glob("*.zip")):
                ImportAssetsCommand(contents(path)).run()
                print(f"[superset] importé : {path.name}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
