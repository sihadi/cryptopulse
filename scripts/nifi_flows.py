"""Flux NiFi de polling REST -> Kafka (CAHIER_DES_CHARGES.md 4.1 et 6.2) : open interest, or/argent spot, Fear & Greed.

    python scripts/nifi_flows.py build    # (re)crée le groupe `rest_polling` par l'API, le démarre, l'exporte
    python scripts/nifi_flows.py deploy   # importe nifi/flows/rest_polling.json (machine neuve), le démarre
    python scripts/nifi_flows.py status   # compteurs du groupe

Chaque flux : GenerateFlowFile (un par symbole, cadencé) → InvokeHTTP → EvaluateJsonPath (horodatage source)
(nouvel essai sur erreur réseau / 5xx pendant 10 min)
→ UpdateAttribute (event_ts, event_id = sha1(source|symbol|native_id), ingest_ts) → JoltTransformJSON (enveloppe
commune 5.1, réponse brute intacte dans `payload`) → PublishKafka (clé = symbol, topic du flux).
L'event_id est calculé comme `cryptopulse.envelope.make_event_id` : un même relevé lu deux fois garde son id.

Identifiants : NIFI_USERNAME / NIFI_PASSWORD lus dans l'environnement ou dans `.env` (jamais écrits ailleurs).
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from pathlib import Path

import requests
import urllib3

urllib3.disable_warnings()  # certificat auto-signé de l'image NiFi (accès local uniquement)

ROOT = Path(__file__).resolve().parents[1]
FLOW_FILE = ROOT / "nifi/flows/rest_polling.json"
GROUP_NAME = "rest_polling"
BASE = os.environ.get("NIFI_API", "https://localhost:8443/nifi-api")
NIFI_VERSION = "2.13.0"
TIMEOUT = 900  # NiFi est lent sur le disque Docker de ce poste (OPEN_QUESTIONS Q-12)


def bundle(artifact: str) -> dict:
    return {"group": "org.apache.nifi", "artifact": artifact, "version": NIFI_VERSION}


GENERATE = ("org.apache.nifi.processors.standard.GenerateFlowFile", bundle("nifi-standard-nar"))
INVOKE = ("org.apache.nifi.processors.standard.InvokeHTTP", bundle("nifi-standard-nar"))
JSONPATH = ("org.apache.nifi.processors.standard.EvaluateJsonPath", bundle("nifi-standard-nar"))
UPDATE = ("org.apache.nifi.processors.attributes.UpdateAttribute", bundle("nifi-update-attribute-nar"))
JOLT = ("org.apache.nifi.processors.jolt.JoltTransformJSON", bundle("nifi-jolt-nar"))
PUBLISH = ("org.apache.nifi.kafka.processors.PublishKafka", bundle("nifi-kafka-nar"))
KAFKA_SERVICE = ("org.apache.nifi.kafka.service.Kafka3ConnectionService", bundle("nifi-kafka-3-service-nar"))



def event_id_el(native_id_el: str) -> str:
    """sha1(source|symbol|native_id). UpdateAttribute évalue toutes ses propriétés à partir des attributs d'ENTRÉE :
    on réutilise donc l'expression du native_id, pas l'attribut `native.id` posé par le même processeur."""
    return f"${{source:append('|'):append(${{symbol}}):append('|'):append({native_id_el}):hash('SHA-1')}}"

# Un flux par source REST. `symbols` : un GenerateFlowFile par symbole, attributs posés sur le FlowFile.
FEEDS = [
    {
        "name": "binance_open_interest", "period": "10 sec", "topic": "raw.crypto.oi",
        "source": "binance_futures", "asset_class": {"BTCUSDT": "crypto", "ETHUSDT": "crypto", "SOLUSDT": "crypto"},
        "event_type": "open_interest",
        "url": "https://fapi.binance.com/fapi/v1/openInterest?symbol=${symbol}",
        "json_paths": {"native.ts": "$.time"},
        "event_ts": "${native.ts}", "native_id": "${native.ts}",
    },
    {
        "name": "gold_api_spot", "period": "30 sec", "topic": "raw.gold.spot",
        "source": "gold_api", "asset_class": {"XAU": "gold", "XAG": "silver"}, "event_type": "spot",
        "url": "https://api.gold-api.com/price/${symbol}",
        "json_paths": {"native.ts": "$.updatedAt"},
        "event_ts": "${native.ts:toDate(\"yyyy-MM-dd'T'HH:mm:ssX\", 'UTC'):toNumber()}", "native_id": "${native.ts}",
    },
    {
        "name": "alternative_me_fng", "period": "1 hour", "topic": "raw.sentiment",
        "source": "alternative_me", "asset_class": {"FNG": "sentiment"}, "event_type": "fng",
        "url": "https://api.alternative.me/fng/?limit=1",
        "json_paths": {"native.ts": "$.data[0].timestamp"},
        "event_ts": "${native.ts:multiply(1000)}", "native_id": "${native.ts}",
    },
]

ENVELOPE_JOLT = json.dumps([
    {"operation": "shift", "spec": {"@": "payload"}},
    {"operation": "default", "spec": {
        "event_id": "${event_id}", "source": "${source}", "source_type": "rest", "asset_class": "${asset_class}",
        "symbol": "${symbol}", "event_type": "${event_type}", "event_ts": "${event_ts}", "ingest_ts": "${ingest_ts}",
    }},
    {"operation": "modify-overwrite-beta", "spec": {"event_ts": "=toLong", "ingest_ts": "=toLong"}},
])


class Nifi:
    def __init__(self) -> None:
        creds = credentials()
        token = requests.post(f"{BASE}/access/token", data=creds, verify=False, timeout=TIMEOUT)
        token.raise_for_status()
        self.s = requests.Session()
        self.s.verify = False
        self.s.headers["Authorization"] = f"Bearer {token.text}"
        self.client_id = str(uuid.uuid4())

    def call(self, method: str, path: str, **kw):
        r = self.s.request(method, f"{BASE}{path}", timeout=TIMEOUT, **kw)
        if not r.ok:
            raise RuntimeError(f"{method} {path} -> {r.status_code} : {r.text[:400]}")
        return r.json() if r.text and r.headers.get("Content-Type", "").startswith("application/json") else r.text

    def rev(self, version: int = 0) -> dict:
        return {"clientId": self.client_id, "version": version}

    # ------------------------------------------------------------------ groupe
    def root_id(self) -> str:
        return self.call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]

    def find_group(self) -> dict | None:
        groups = self.call("GET", f"/flow/process-groups/{self.root_id()}")["processGroupFlow"]["flow"]["processGroups"]
        return next((g for g in groups if g["component"]["name"] == GROUP_NAME), None)

    def schedule(self, group_id: str, state: str) -> None:
        self.call("PUT", f"/flow/process-groups/{group_id}", json={"id": group_id, "state": state})

    def services_state(self, group_id: str, state: str) -> None:
        self.call("PUT", f"/flow/process-groups/{group_id}/controller-services", json={"id": group_id, "state": state})

    def delete_group(self, group: dict) -> None:
        gid = group["id"]
        self.schedule(gid, "STOPPED")
        self.services_state(gid, "DISABLED")
        # vide les files d'attente avant suppression
        drop = self.call("POST", f"/process-groups/{gid}/empty-all-connections-requests")["dropRequest"]
        while not self.call("GET", f"/process-groups/{gid}/empty-all-connections-requests/{drop['id']}")[
                "dropRequest"]["finished"]:
            time.sleep(1)
        self.call("DELETE", f"/process-groups/{gid}/empty-all-connections-requests/{drop['id']}")
        version = self.call("GET", f"/process-groups/{gid}")["revision"]["version"]
        for _ in range(60):  # les composants mettent un moment à s'arrêter
            try:
                self.call("DELETE", f"/process-groups/{gid}", params={"version": version, "clientId": self.client_id})
                return
            except RuntimeError as exc:
                if "running" not in str(exc).lower() and "enabled" not in str(exc).lower():
                    raise
                time.sleep(2)
        raise RuntimeError("le groupe ne s'arrête pas")

    # ------------------------------------------------------------------ composants
    def processor(self, gid: str, name: str, kind: tuple, x: float, y: float, props: dict, *,
                  period: str = "0 sec", terminate: tuple[str, ...] = ()) -> str:
        body = {"revision": self.rev(), "component": {
            "type": kind[0], "bundle": kind[1], "name": name, "position": {"x": x, "y": y},
            "config": {"properties": props, "schedulingPeriod": period, "schedulingStrategy": "TIMER_DRIVEN",
                       "autoTerminatedRelationships": list(terminate)},
        }}
        return self.call("POST", f"/process-groups/{gid}/processors", json=body)["id"]

    def connect(self, gid: str, src: str, dst: str, relationships: list[str], expiration: str = "0 sec") -> None:
        body = {"revision": self.rev(), "component": {
            "source": {"id": src, "groupId": gid, "type": "PROCESSOR"},
            "destination": {"id": dst, "groupId": gid, "type": "PROCESSOR"},
            "selectedRelationships": relationships, "flowFileExpiration": expiration,
        }}
        self.call("POST", f"/process-groups/{gid}/connections", json=body)


def credentials() -> dict:
    env = {}
    dotenv = ROOT / ".env"
    if dotenv.exists():
        for line in dotenv.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    user = os.environ.get("NIFI_USERNAME", env.get("NIFI_USERNAME"))
    password = os.environ.get("NIFI_PASSWORD", env.get("NIFI_PASSWORD"))
    if not user or not password:
        sys.exit("NIFI_USERNAME / NIFI_PASSWORD absents (.env)")
    return {"username": user, "password": password}


def build(nifi: Nifi) -> str:
    existing = nifi.find_group()
    if existing:
        print("suppression de l'ancien groupe", GROUP_NAME)
        nifi.delete_group(existing)
    group = nifi.call("POST", f"/process-groups/{nifi.root_id()}/process-groups", json={
        "revision": nifi.rev(), "component": {"name": GROUP_NAME, "position": {"x": 0, "y": 0}}})
    gid = group["id"]

    service = nifi.call("POST", f"/process-groups/{gid}/controller-services", json={
        "revision": nifi.rev(), "component": {
            "type": KAFKA_SERVICE[0], "bundle": KAFKA_SERVICE[1], "name": "kafka",
            "properties": {"bootstrap.servers": "kafka:9092", "security.protocol": "PLAINTEXT"}}})

    jolt = nifi.processor(gid, "envelope (CAHIER_DES_CHARGES.md 5.1)", JOLT, 1500, 400,
                          {"Jolt Transform": "jolt-transform-chain", "Jolt Specification": ENVELOPE_JOLT},
                          terminate=("failure",))
    publish = nifi.processor(gid, "publish raw.*", PUBLISH, 1900, 400, {
        "Kafka Connection Service": service["id"], "Topic Name": "${kafka.topic}", "Kafka Key": "${symbol}",
        "acks": "all", "compression.type": "lz4", "Transactions Enabled": "false",
    }, terminate=("success", "failure"))
    nifi.connect(gid, jolt, publish, ["success"])

    for row, feed in enumerate(FEEDS):
        y = row * 300
        invoke = nifi.processor(gid, f"{feed['name']} GET", INVOKE, 300, y, {
            "HTTP Method": "GET", "HTTP URL": feed["url"], "Socket Read Timeout": "15 secs",
        }, terminate=("Original", "No Retry"))
        extract = nifi.processor(gid, f"{feed['name']} horodatage", JSONPATH, 700, y, {
            "Destination": "flowfile-attribute", "Return Type": "scalar", **feed["json_paths"],
        }, terminate=("failure", "unmatched"))
        update = nifi.processor(gid, f"{feed['name']} event_id", UPDATE, 1100, y, {
            "native.id": feed["native_id"], "event_ts": feed["event_ts"], "event_id": event_id_el(feed["native_id"]),
            "ingest_ts": "${now():toNumber()}",
        })
        nifi.connect(gid, invoke, extract, ["Response"])
        # erreur réseau ou 5xx : nouvel essai (pénalité NiFi 30 s), abandon au bout de 10 min
        nifi.connect(gid, invoke, invoke, ["Failure", "Retry"], expiration="10 min")
        nifi.connect(gid, extract, update, ["matched"])
        nifi.connect(gid, update, jolt, ["success"])
        for i, (symbol, asset_class) in enumerate(feed["asset_class"].items()):
            gen = nifi.processor(gid, f"{feed['name']} {symbol}", GENERATE, -100, y + i * 90, {
                "symbol": symbol, "asset_class": asset_class, "source": feed["source"],
                "event_type": feed["event_type"], "kafka.topic": feed["topic"],
            }, period=feed["period"])
            nifi.connect(gid, gen, invoke, ["success"])
    return gid


def start(nifi: Nifi, gid: str) -> None:
    nifi.services_state(gid, "ENABLED")
    time.sleep(5)
    nifi.schedule(gid, "RUNNING")


def export(nifi: Nifi, gid: str) -> None:
    flow = nifi.call("GET", f"/process-groups/{gid}/download", params={"includeReferencedServices": "true"})
    data = json.loads(flow) if isinstance(flow, str) else flow
    FLOW_FILE.parent.mkdir(parents=True, exist_ok=True)
    FLOW_FILE.write_bytes((json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode())  # LF sous Windows aussi
    print("exporté :", FLOW_FILE.relative_to(ROOT))


def deploy(nifi: Nifi) -> str:
    existing = nifi.find_group()
    if existing:
        nifi.delete_group(existing)
    files = {"file": (FLOW_FILE.name, FLOW_FILE.read_bytes(), "application/json")}
    data = {"groupName": GROUP_NAME, "positionX": "0", "positionY": "0", "clientId": nifi.client_id}
    group = nifi.call("POST", f"/process-groups/{nifi.root_id()}/process-groups/upload", files=files, data=data)
    return group["id"]


def status(nifi: Nifi) -> None:
    group = nifi.find_group()
    if not group:
        sys.exit(f"groupe {GROUP_NAME} absent")
    snap = nifi.call("GET", f"/flow/process-groups/{group['id']}/status")["processGroupStatus"]["aggregateSnapshot"]
    print(f"{GROUP_NAME} : en marche={group['runningCount']} arrêtés={group['stoppedCount']} "
          f"invalides={group['invalidCount']} | 5 min : envoyés={snap['flowFilesSent']} "
          f"entrés={snap['flowFilesIn']} sortis={snap['flowFilesOut']}")


def main(argv: list[str]) -> int:
    action = argv[1] if len(argv) > 1 else "build"
    nifi = Nifi()
    if action == "build":
        gid = build(nifi)
        start(nifi, gid)
        export(nifi, gid)
    elif action == "deploy":
        start(nifi, deploy(nifi))
    elif action == "status":
        status(nifi)
    else:
        sys.exit(__doc__)
    if action != "status":
        print(f"groupe {GROUP_NAME} démarré")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
