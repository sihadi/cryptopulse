"""
test_sources.py — Vérifie toutes les sources live et batch du projet CryptoPulse (crypto + or).

Usage :
    pip install requests websockets
    python test_sources.py

Pour chaque URL : OK + un extrait de la donnée reçue, ou KO + la raison.
Résultat complet écrit dans sources_report.json (à joindre au rapport / me renvoyer).
"""
import asyncio
import json
import time

import requests
import websockets

TIMEOUT = 15  # secondes max par source

# ---------------------------------------------------------------- REST (polling + amorçage)
REST = {
    # Crypto
    "binance_spot_price":   "https://data-api.binance.vision/api/v3/ticker/price?symbol=BTCUSDT",
    "binance_spot_klines":  "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=5",
    "binance_spot_main":    "https://api.binance.com/api/v3/ticker/price?symbol=ETHUSDT",
    "binance_futures_oi":   "https://fapi.binance.com/fapi/v1/openInterest?symbol=BTCUSDT",
    "binance_futures_fund": "https://fapi.binance.com/fapi/v1/premiumIndex?symbol=BTCUSDT",
    "coinbase_btc":         "https://api.exchange.coinbase.com/products/BTC-USD/ticker",
    "kraken_btc":           "https://api.kraken.com/0/public/Ticker?pair=XBTUSD",
    "mempool_fees":         "https://mempool.space/api/v1/fees/recommended",
    "fear_greed":           "https://api.alternative.me/fng/?limit=1",
    # Or
    "gold_spot_xau":        "https://api.gold-api.com/price/XAU",
    "silver_spot_xag":      "https://api.gold-api.com/price/XAG",
    "gold_perp_xauusdt":    "https://fapi.binance.com/fapi/v1/premiumIndex?symbol=XAUUSDT",
    "gold_token_paxg":      "https://data-api.binance.vision/api/v3/klines?symbol=PAXGUSDT&interval=1m&limit=5",
    "gold_paxg_coinbase":   "https://api.exchange.coinbase.com/products/PAXG-USD/ticker",
    "gold_paxg_kraken":     "https://api.kraken.com/0/public/Ticker?pair=PAXGUSD",
}

# ---------------------------------------------------------------- Archives batch (HEAD seulement)
BATCH = {
    "btc_trades_month":   "https://data.binance.vision/data/spot/monthly/trades/BTCUSDT/BTCUSDT-trades-2026-10.zip",
    "btc_klines_1m":      "https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1m/BTCUSDT-1m-2026-10.zip",
    "btc_funding":        "https://data.binance.vision/data/futures/um/monthly/fundingRate/BTCUSDT/BTCUSDT-fundingRate-2026-10.zip",
    "btc_metrics_daily":  "https://data.binance.vision/data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-2026-11-29.zip",
    "paxg_trades_month":  "https://data.binance.vision/data/spot/monthly/trades/PAXGUSDT/PAXGUSDT-trades-2026-10.zip",
    "xauusdt_klines_day": "https://data.binance.vision/data/futures/um/daily/klines/XAUUSDT/1m/XAUUSDT-1m-2026-11-29.zip",
    # Dukascopy : mois numérotés à partir de 0 -> 2026/09/29 = 29 octobre 2026, 14h UTC
    "dukascopy_xau_ticks": "https://datafeed.dukascopy.com/datafeed/XAUUSD/2026/09/29/14h_ticks.bi5",
    "fear_greed_csv":     "https://api.alternative.me/fng/?limit=0&format=csv",
}

# ---------------------------------------------------------------- WebSockets (flux live)
# (url, message d'abonnement éventuel). Plusieurs variantes par source : on garde la première qui marche.
WS = {
    "binance_spot_trades": [
        ("wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade", None),
        ("wss://stream.binance.com:443/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade", None),
        ("wss://data-stream.binance.vision/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade", None),
    ],
    "binance_spot_book": [
        ("wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker", None),
        ("wss://data-stream.binance.vision/stream?streams=btcusdt@bookTicker", None),
    ],
    "gold_token_paxg": [
        ("wss://stream.binance.com:9443/stream?streams=paxgusdt@trade/paxgusdt@kline_1m", None),
        ("wss://data-stream.binance.vision/stream?streams=paxgusdt@trade/paxgusdt@kline_1m", None),
    ],
    "binance_futures_markprice": [
        ("wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/ethusdt@markPrice@1s", None),
        ("wss://fstream.binance.com/stream?streams=btcusdt@markPrice@1s/ethusdt@markPrice@1s", None),
    ],
    "gold_perp_xauusdt": [
        ("wss://fstream.binance.com/market/stream?streams=xauusdt@markPrice@1s/xauusdt@aggTrade", None),
        ("wss://fstream.binance.com/stream?streams=xauusdt@markPrice@1s/xauusdt@aggTrade", None),
    ],
    # Les liquidations arrivent en rafales : 15 s sans message n'est pas forcément une panne.
    "binance_liquidations": [
        ("wss://fstream.binance.com/market/stream?streams=!forceOrder@arr", None),
        ("wss://fstream.binance.com/ws/!forceOrder@arr", None),
    ],
    "coinbase_trades": [
        ("wss://ws-feed.exchange.coinbase.com",
         {"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD", "PAXG-USD"], "channels": ["matches"]}),
    ],
    "kraken_trades": [
        ("wss://ws.kraken.com/v2",
         {"method": "subscribe", "params": {"channel": "trade", "symbol": ["BTC/USD", "PAXG/USD"]}}),
    ],
    "mempool_btc": [
        ("wss://mempool.space/api/v1/ws", {"action": "want", "data": ["blocks", "stats", "mempool-blocks"]}),
    ],
}

# Messages de contrôle à ignorer (on veut une vraie donnée de marché)
CONTROL = ('"subscriptions"', '"event":"subscribe', '"method":"subscribe"', '"channel":"status"',
           '"channel":"heartbeat"', '"type":"subscriptions"', '"result":null')


def short(x, n=160):
    s = x if isinstance(x, str) else json.dumps(x)
    return s[:n].replace("\n", " ")


def test_rest(name, url):
    t0 = time.time()
    try:
        r = requests.get(url, timeout=TIMEOUT, headers={"User-Agent": "cryptopulse-test/1.0"})
        ok = r.status_code == 200
        return {"name": name, "kind": "rest", "url": url, "ok": ok, "status": r.status_code,
                "ms": int((time.time() - t0) * 1000), "sample": short(r.text)}
    except Exception as e:
        return {"name": name, "kind": "rest", "url": url, "ok": False, "error": repr(e)}


def test_batch(name, url):
    try:
        r = requests.head(url, timeout=TIMEOUT, allow_redirects=True,
                          headers={"User-Agent": "Mozilla/5.0 cryptopulse-test"})
        if r.status_code in (403, 405):  # certains serveurs refusent HEAD
            r = requests.get(url, timeout=TIMEOUT, stream=True, headers={"User-Agent": "Mozilla/5.0"})
        size = r.headers.get("Content-Length")
        return {"name": name, "kind": "batch", "url": url, "ok": r.status_code == 200,
                "status": r.status_code, "size_bytes": int(size) if size else None}
    except Exception as e:
        return {"name": name, "kind": "batch", "url": url, "ok": False, "error": repr(e)}


async def test_ws_one(url, sub):
    t0 = time.time()
    async with websockets.connect(url, open_timeout=TIMEOUT, ping_interval=20, max_size=2**22) as ws:
        if sub:
            await ws.send(json.dumps(sub))
        deadline = time.time() + TIMEOUT
        n = 0
        while time.time() < deadline:
            msg = await asyncio.wait_for(ws.recv(), timeout=deadline - time.time())
            n += 1
            if not any(c in msg for c in CONTROL):
                return {"ok": True, "ms_first_data": int((time.time() - t0) * 1000), "sample": short(msg)}
        return {"ok": False, "error": f"connecté mais aucune donnée de marché en {TIMEOUT}s ({n} msgs de contrôle)"}


async def test_ws(name, variants):
    tried = []
    for url, sub in variants:
        try:
            res = await test_ws_one(url, sub)
        except Exception as e:
            res = {"ok": False, "error": repr(e)[:200]}
        res.update({"url": url, "subscribe": sub})
        tried.append(res)
        if res["ok"]:
            break
    best = next((t for t in tried if t["ok"]), tried[-1])
    return {"name": name, "kind": "ws", **best, "variants_tried": len(tried)}


async def main():
    results = [test_rest(n, u) for n, u in REST.items()]
    results += [test_batch(n, u) for n, u in BATCH.items()]
    results += await asyncio.gather(*(test_ws(n, v) for n, v in WS.items()))

    print(f"\n{'SOURCE':28} {'TYPE':6} RÉSULTAT")
    print("-" * 100)
    for r in results:
        flag = "OK " if r["ok"] else "KO "
        detail = r.get("sample") or (f"{r.get('size_bytes')} octets" if r["kind"] == "batch" else "") \
            if r["ok"] else (r.get("error") or f"HTTP {r.get('status')}")
        print(f"{r['name']:28} {r['kind']:6} {flag} {short(str(detail), 60)}")
        if r["ok"] and r["kind"] == "ws":
            print(f"{'':36}-> {r['url']}")
    ok = sum(r["ok"] for r in results)
    print(f"\n{ok}/{len(results)} sources OK. Détail : sources_report.json")
    with open("sources_report.json", "w", encoding="utf-8") as f:
        json.dump({"tested_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "results": results}, f,
                  ensure_ascii=False, indent=2)


if __name__ == "__main__":
    asyncio.run(main())
