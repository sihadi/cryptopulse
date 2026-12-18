"""Point d'entrée autonome du repli REST : `python -m ingestion.rest_fallback.main`."""

from __future__ import annotations

import asyncio
import logging
import os

from ingestion.kafka_sink import KafkaSink
from ingestion.rest_fallback import binance_rest
from ingestion.ws_gateway import metrics


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    metrics.serve(int(os.environ.get("METRICS_PORT", "8000")))
    sink = KafkaSink()
    try:
        asyncio.run(binance_rest.run(sink))
    finally:
        sink.flush()


if __name__ == "__main__":
    main()
