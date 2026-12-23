"""Serveur de l'application web : `/api/live`, `/api/daily`, `/api/tools` et les pages statiques."""

from __future__ import annotations

import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from webapp import daily, live, tools

STATIC = Path(__file__).parent / "static"
store = daily.Store(Path(os.environ.get("WEBAPP_DATA", "/data")) / "daily.json", daily.trino_fetch)


class Cached:
    """Un seul calcul pour toutes les fenêtres ouvertes : le résultat sert pendant `ttl` secondes."""

    def __init__(self, compute, ttl: float):
        self.compute, self.ttl, self.lock, self.at, self.value = compute, ttl, threading.Lock(), 0.0, None

    def __call__(self):
        with self.lock:
            if self.value is None or time.monotonic() - self.at > self.ttl:
                self.value, self.at = self.compute(), time.monotonic()
            return self.value


def read_live() -> dict:
    with psycopg.connect(host=os.environ.get("PGHOST", "postgres"), dbname=os.environ["POSTGRES_DB"],
                         user="grafana_reader", password=os.environ["GRAFANA_DB_PASSWORD"], connect_timeout=4,
                         options="-c statement_timeout=8000 -c timezone=UTC") as conn:
        return live.snapshot(conn)


live_cache, tools_cache = Cached(read_live, 3), Cached(tools.status, 10)


@asynccontextmanager
async def lifespan(_app):
    threading.Thread(target=store.run_forever, daemon=True).start()
    yield


app = FastAPI(title="CryptoPulse", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)


@app.middleware("http")
async def headers(request, call_next):
    response: Response = await call_next(request)
    response.headers["Content-Security-Policy"] = ("default-src 'self'; style-src 'self' 'unsafe-inline'; "
                                                   "img-src 'self' data:; frame-ancestors 'none'")
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Cache-Control"] = "no-cache"
    return response


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.get("/api/live")
def api_live():
    try:
        return {"now": live.iso(datetime.now(UTC)), **live_cache()}
    except psycopg.Error as exc:
        print(f"[webapp] live : {type(exc).__name__}", flush=True)
        return JSONResponse({"error": "base des prix injoignable"}, status_code=503)


@app.get("/api/daily")
def api_daily():
    return store.snapshot()


@app.get("/api/tools")
def api_tools():
    return tools_cache()


app.mount("/", StaticFiles(directory=STATIC, html=True), name="static")
