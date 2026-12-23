"""Copie les jars résolus par Ivy dans $SPARK_HOME/jars sans dupliquer ceux que Spark embarque déjà.

Ivy nomme les jars `groupId_artifactId-version.jar`, Spark `artifactId-version.jar`.
Un jar Ivy est ignoré si un jar du même artifactId existe déjà (Spark garde sa version).
"""
import re
import shutil
import sys
from pathlib import Path

VERSIONED = re.compile(r"^(?P<artifact>.+?)-(?P<version>\d[\w.\-]*)\.jar$")


def artifact_of(filename: str) -> str:
    m = VERSIONED.match(filename)
    return m.group("artifact") if m else filename


def main(src: str, dst: str) -> None:
    dst_dir = Path(dst)
    present = {artifact_of(p.name) for p in dst_dir.glob("*.jar")}
    for jar in sorted(Path(src).glob("*.jar")):
        name = jar.name.split("_", 1)[1] if "_" in jar.name else jar.name
        artifact = artifact_of(name)
        if artifact in present:
            print(f"skip  {name} (déjà fourni par Spark)")
            continue
        shutil.copy2(jar, dst_dir / name)
        present.add(artifact)
        print(f"add   {name}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
