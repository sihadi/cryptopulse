"""État de santé des services Docker Compose (`make status`).

Un service est OK s'il tourne et que son healthcheck est `healthy` (ou s'il n'en a pas),
ou s'il s'agit d'un conteneur ponctuel (s3-init…) terminé avec le code 0.
Code retour 1 si au moins un service n'est pas OK. `--wait N` réessaie pendant N secondes.

Usage : python3 scripts/status.py [--wait 600] --profile core --profile bi ...
"""

from __future__ import annotations

import json
import subprocess
import sys
import time

ONE_SHOT = {"s3-init", "kafka-init", "connect-init", "airflow-init"}


def compose_ps(profile_args: list[str]) -> list[dict]:
    cmd = ["docker", "compose", "--env-file", ".env", *profile_args, "ps", "-a", "--format", "json"]
    out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()
    if not out:
        return []
    if out.startswith("["):
        return json.loads(out)
    return [json.loads(line) for line in out.splitlines() if line.strip()]


def verdict(c: dict) -> tuple[bool, str]:
    service, state, health = c.get("Service"), c.get("State", ""), c.get("Health", "")
    if service in ONE_SHOT:
        ok = state == "exited" and c.get("ExitCode", 1) == 0
        return ok, "completed" if ok else f"{state} (exit {c.get('ExitCode')})"
    if state != "running":
        return False, state
    if health in ("", None):
        return True, "running"
    return health == "healthy", health


def main(argv: list[str]) -> int:
    wait = 0
    if argv[:1] == ["--wait"]:
        wait, argv = int(argv[1]), argv[2:]
    deadline = time.time() + wait
    while True:
        containers = compose_ps(argv)
        rows = [(c.get("Service"), *verdict(c)) for c in containers]
        all_ok = bool(rows) and all(ok for _, ok, _ in rows)
        if all_ok or time.time() >= deadline:
            break
        pending = ", ".join(sorted(s for s, ok, _ in rows if not ok)) or "aucun conteneur"
        print(f"… en attente : {pending}", flush=True)
        time.sleep(10)

    if not rows:
        print("Aucun service démarré (lancez `make up`).")
        return 1
    width = max(len(s) for s, _, _ in rows)
    for service, ok, detail in sorted(rows):
        print(f"{'OK ' if ok else 'KO '} {service:<{width}}  {detail}")
    print("Tous les services sont sains." if all_ok else "Au moins un service n'est pas sain.")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
