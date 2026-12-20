"""Téléchargement des archives historiques (batch layer, CAHIER_DES_CHARGES.md 4.2) : `make backfill`.

- 8 téléchargements en parallèle (2 vers Dukascopy, qui limite le débit) ; nouvel essai avec backoff sur 429/5xx ;
- SHA-256 vérifié contre le `.CHECKSUM` publié par Binance ; calculé et consigné pour Dukascopy / Fear & Greed ;
- idempotent : un fichier déjà présent et valide n'est pas retéléchargé ;
- manifeste `data/landing/_manifest.jsonl` (une ligne par fichier), chargé dans `ops.batch_manifest` par
  `spark/jobs/bronze_batch.py`.

Fichiers rangés dans `data/landing/<dataset>/<symbole>/` (ignoré par Git, monté dans les conteneurs Spark).

Par défaut : le dernier mois complet (« 1 mois d'archives », critère P2) — klines 1 min BTC/ETH/PAXG, trades PAXG,
funding et metrics BTC/ETH, klines XAUUSDT, ticks XAU/USD Dukascopy, Fear & Greed complet. Les volumes cibles du
brief (12 mois de trades BTC/ETH/PAXG, 3 ans de ticks XAU) : `--months 12 --datasets binance_spot_trades ...`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from cryptopulse.dukascopy import hour_url  # noqa: E402

LANDING = ROOT / "data" / "landing"
MANIFEST = LANDING / "_manifest.jsonl"
BINANCE = "https://data.binance.vision/data"
USER_AGENT = "Mozilla/5.0 (cryptopulse-backfill)"
WORKERS, DUKASCOPY_WORKERS = 8, 2
DUKASCOPY_BREAKER = 5  # échecs consécutifs avant d'abandonner Dukascopy pour ce lancement (Q-31)
RETRIES = 6


@dataclass(frozen=True)
class Job:
    dataset: str
    symbol: str
    url: str
    checksum_url: str | None  # .CHECKSUM Binance ; None = SHA-256 calculé seulement

    @property
    def path(self) -> Path:
        """Binance : <dataset>/<SYM>/<fichier>.zip ; Dukascopy : <dataset>/<SYM>/<YYYY>/<MM0>/<DD>/<HH>h_ticks.bi5
        (arborescence d'origine, relue par `cryptopulse.dukascopy.hour_from_path`)."""
        base = LANDING / self.dataset / self.symbol
        if self.dataset == "dukascopy_ticks":
            return base.joinpath(*self.url.rsplit("/", 4)[1:])
        return base / self.url.rsplit("/", 1)[1]


def months_back(n: int, today: date) -> list[str]:
    """Les n derniers mois COMPLETS, du plus ancien au plus récent : ['2026-10', '2026-11']."""
    first = today.replace(day=1)
    out = []
    for _ in range(n):
        first = (first - timedelta(days=1)).replace(day=1)
        out.append(f"{first:%Y-%m}")
    return sorted(out)


def days_of(month: str) -> list[date]:
    start = datetime.strptime(month + "-01", "%Y-%m-%d").date()
    nxt = (start + timedelta(days=32)).replace(day=1)
    return [start + timedelta(days=i) for i in range((nxt - start).days)]


def binance_monthly(dataset: str, market: str, kind: str, sym: str, month: str, interval: str | None = None) -> Job:
    sub = f"{kind}/{sym}/{interval}" if interval else f"{kind}/{sym}"
    name = f"{sym}-{interval}-{month}.zip" if interval else f"{sym}-{kind}-{month}.zip"
    url = f"{BINANCE}/{market}/monthly/{sub}/{name}"
    return Job(dataset, sym, url, url + ".CHECKSUM")


def binance_daily(dataset: str, market: str, kind: str, sym: str, day: date, interval: str | None = None) -> Job:
    sub = f"{kind}/{sym}/{interval}" if interval else f"{kind}/{sym}"
    name = f"{sym}-{interval}-{day:%Y-%m-%d}.zip" if interval else f"{sym}-{kind}-{day:%Y-%m-%d}.zip"
    url = f"{BINANCE}/{market}/daily/{sub}/{name}"
    return Job(dataset, sym, url, url + ".CHECKSUM")


DAILY_TRADE_SYMBOLS = ("BTCUSDT", "ETHUSDT", "PAXGUSDT")  # réconciliation speed/batch d'un jour (P4)
DEFAULT_DATASETS = ("binance_spot_klines", "binance_spot_trades", "binance_funding", "binance_metrics",
                    "binance_xau_klines", "dukascopy_ticks", "fng")
DEFAULT_SYMBOLS = {
    "binance_spot_klines": ("BTCUSDT", "ETHUSDT", "PAXGUSDT"),
    "binance_spot_trades": ("PAXGUSDT",),
    "binance_funding": ("BTCUSDT", "ETHUSDT"),
    "binance_metrics": ("BTCUSDT", "ETHUSDT"),
    "binance_xau_klines": ("XAUUSDT",),
    "dukascopy_ticks": ("XAUUSD",),
    "fng": ("FNG",),
}


def plan(datasets: tuple[str, ...], months: list[str], symbols: dict[str, tuple[str, ...]]) -> list[Job]:
    jobs: list[Job] = []
    for ds in datasets:
        for sym in symbols.get(ds, DEFAULT_SYMBOLS[ds]):
            for month in months:
                if ds == "binance_spot_klines":
                    jobs.append(binance_monthly(ds, "spot", "klines", sym, month, "1m"))
                elif ds == "binance_spot_trades":
                    jobs.append(binance_monthly(ds, "spot", "trades", sym, month))
                elif ds == "binance_funding":
                    jobs.append(binance_monthly(ds, "futures/um", "fundingRate", sym, month))
                elif ds == "binance_metrics":
                    jobs += [binance_daily(ds, "futures/um", "metrics", sym, d) for d in days_of(month)]
                elif ds == "binance_xau_klines":
                    jobs += [binance_daily(ds, "futures/um", "klines", sym, d, "1m") for d in days_of(month)]
                elif ds == "dukascopy_ticks":
                    for d in days_of(month):
                        for h in range(24):
                            hour = datetime(d.year, d.month, d.day, h, tzinfo=UTC)
                            jobs.append(Job(ds, sym, hour_url(sym, hour), None))
            if ds == "fng":  # historique complet en un fichier
                jobs.append(Job(ds, sym, "https://api.alternative.me/fng/?limit=0&format=csv", None))
    return jobs


def fng_path(job: Job) -> Path:
    return LANDING / job.dataset / job.symbol / f"fng-{date.today():%Y-%m-%d}.csv"


def target(job: Job) -> Path:
    return fng_path(job) if job.dataset == "fng" else job.path


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def get(session: requests.Session, url: str, **kw) -> requests.Response:
    """GET avec nouvel essai (backoff exponentiel) sur erreur réseau, 429 et 5xx."""
    delay = 2.0
    for attempt in range(RETRIES):
        try:
            r = session.get(url, timeout=120, headers={"User-Agent": USER_AGENT}, **kw)
            if r.status_code not in {429, 500, 502, 503, 504}:
                return r
        except requests.RequestException:
            if attempt == RETRIES - 1:
                raise
        time.sleep(delay)
        delay = min(delay * 2, 60)
    return r


def expected_checksum(session: requests.Session, job: Job) -> str | None:
    if job.checksum_url is None:
        return None
    r = get(session, job.checksum_url)
    r.raise_for_status()
    return r.text.split()[0].lower()


@dataclass
class Result:
    dataset: str
    symbol: str
    url: str
    path: str
    status: str  # downloaded | skipped | missing | failed
    sha256: str | None = None
    checksum_source: str | None = None  # binance | computed
    size_bytes: int | None = None
    error: str | None = None
    downloaded_at: str | None = None


def fetch(job: Job, known: dict[str, dict]) -> Result:
    session = requests.Session()
    path = target(job)
    rel = path.relative_to(ROOT).as_posix()
    res = Result(job.dataset, job.symbol, job.url, rel, "failed")
    try:
        expected = expected_checksum(session, job)
        if path.exists():
            digest = sha256(path)
            previous = known.get(rel, {}).get("sha256")
            # Idempotence : fichier déjà valide. Sans checksum publié ni manifeste, un fichier présent est complet
            # (écriture dans `.part` puis renommage atomique) : on le garde avec son SHA-256 calculé.
            if digest == (expected or previous or digest):
                res.status, res.sha256, res.size_bytes = "skipped", digest, path.stat().st_size
                res.checksum_source = "binance" if expected else "computed"
                res.downloaded_at = known.get(rel, {}).get("downloaded_at") or datetime.fromtimestamp(
                    path.stat().st_mtime, UTC).isoformat(timespec="seconds")
                return res
        r = get(session, job.url)
        if r.status_code == 404:
            res.status, res.error = "missing", "HTTP 404 (pas encore publié ?)"
            return res
        r.raise_for_status()
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".part")
        tmp.write_bytes(r.content)
        digest = hashlib.sha256(r.content).hexdigest()
        if expected and digest != expected:
            tmp.unlink()
            res.error = f"SHA-256 {digest} ≠ CHECKSUM {expected}"
            return res
        tmp.replace(path)
        res.status, res.sha256, res.size_bytes = "downloaded", digest, len(r.content)
        res.checksum_source = "binance" if expected else "computed"
        res.downloaded_at = datetime.now(UTC).isoformat(timespec="seconds")
    except Exception as exc:
        res.error = repr(exc)[:300]
    return res


def load_manifest() -> dict[str, dict]:
    if not MANIFEST.exists():
        return {}
    rows = [json.loads(line) for line in MANIFEST.read_text(encoding="utf-8").splitlines() if line.strip()]
    return {r["path"]: r for r in rows}


def write_manifest(rows: dict[str, dict]) -> None:
    MANIFEST.parent.mkdir(parents=True, exist_ok=True)
    tmp = MANIFEST.with_suffix(".part")
    tmp.write_bytes("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows.values()).encode())
    tmp.replace(MANIFEST)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--months", type=int, default=1, help="nombre de mois complets à remonter (défaut : 1)")
    ap.add_argument("--month", action="append", help="mois explicite YYYY-MM (répétable)")
    ap.add_argument("--datasets", nargs="+", default=list(DEFAULT_DATASETS), choices=DEFAULT_DATASETS)
    ap.add_argument("--symbols", nargs="+", help="remplace les symboles par défaut de tous les datasets choisis")
    ap.add_argument("--day", action="append", help="jour YYYY-MM-DD (répétable) : trades spot QUOTIDIENS de ce jour "
                    "pour la réconciliation Lambda (P4), au lieu des archives mensuelles")
    args = ap.parse_args(argv)
    if args.day:
        syms = tuple(args.symbols or DAILY_TRADE_SYMBOLS)
        days = [datetime.strptime(d, "%Y-%m-%d").date() for d in args.day]
        return run_jobs([binance_daily("binance_spot_trades", "spot", "trades", s, d) for s in syms for d in days],
                        ", ".join(args.day))

    months = sorted(args.month) if args.month else months_back(args.months, date.today())
    symbols = {ds: tuple(args.symbols) for ds in args.datasets} if args.symbols else {}
    return run_jobs(plan(tuple(args.datasets), months, symbols), ", ".join(months))


def run_jobs(jobs: list[Job], label: str) -> int:
    known = load_manifest()
    print(f"{len(jobs)} fichiers à vérifier ({label}) → {LANDING.relative_to(ROOT)}")

    lock = threading.Lock()
    counts: dict[str, int] = {}
    duka = threading.BoundedSemaphore(DUKASCOPY_WORKERS)

    duka_failures = [0]  # échecs Dukascopy consécutifs (disjoncteur)

    def run(job: Job) -> Result:
        if job.dataset != "dukascopy_ticks":
            return fetch(job, known)
        with duka:
            if duka_failures[0] >= DUKASCOPY_BREAKER:
                rel = target(job).relative_to(ROOT).as_posix()
                return Result(job.dataset, job.symbol, job.url, rel, "failed",
                              error="Dukascopy injoignable : repris au prochain lancement")
            res = fetch(job, known)
            with lock:
                duka_failures[0] = duka_failures[0] + 1 if res.status == "failed" else 0
            return res

    with ThreadPoolExecutor(WORKERS) as pool:
        for i, fut in enumerate(as_completed(pool.submit(run, j) for j in jobs), 1):
            res = fut.result()
            with lock:
                counts[res.status] = counts.get(res.status, 0) + 1
                if res.status in {"downloaded", "skipped"}:
                    known[res.path] = asdict(res)
                elif res.status == "failed" and not (res.error or "").startswith("Dukascopy injoignable"):
                    print(f"  ÉCHEC {res.url} : {res.error}")
                if i % 10 == 0 or i == len(jobs):
                    write_manifest(known)
                if i % 100 == 0 or i == len(jobs):
                    print(f"  {i}/{len(jobs)} {counts}")
    write_manifest(known)
    print(f"terminé : {counts} ; manifeste : {MANIFEST.relative_to(ROOT)}")
    return 1 if counts.get("failed") else 0


if __name__ == "__main__":
    sys.exit(main())
