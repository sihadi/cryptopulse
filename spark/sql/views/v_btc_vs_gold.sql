-- Bitcoin et or, par heure : prix, indice base 100 au début de l'historique, primes et corrélation (7.1 ; EX-13)
CREATE OR REPLACE VIEW delta.gold.v_btc_vs_gold AS
WITH hourly AS (
  SELECT CAST(date_trunc('hour', minute) AT TIME ZONE 'UTC' AS timestamp(3)) AS hour,
         max_by(btc_close, minute) FILTER (WHERE btc_close IS NOT NULL) AS btc_usd,
         max_by(xau_spot, minute) FILTER (WHERE xau_spot IS NOT NULL) AS xau_usd,
         max_by(btc_xau_ratio, minute) FILTER (WHERE btc_xau_ratio IS NOT NULL) AS btc_xau_ratio,
         max_by(btc_xau_corr_24h, minute) FILTER (WHERE btc_xau_corr_24h IS NOT NULL) AS btc_xau_corr_24h,
         avg(paxg_premium_vs_spot) AS paxg_premium_vs_spot,
         avg(xauusdt_premium_vs_spot) AS xauusdt_premium_vs_spot,
         avg(btc_premium_coinbase) AS btc_premium_coinbase,
         avg(btc_premium_kraken) AS btc_premium_kraken,
         bool_and(gold_market_closed) AS gold_market_closed
  FROM delta.gold.cross_asset_1m GROUP BY 1
), paxg AS (
  SELECT CAST(date_trunc('hour', minute) AT TIME ZONE 'UTC' AS timestamp(3)) AS hour, max_by(close, minute) AS paxg_usd
  FROM delta.gold.ohlcv_1m WHERE symbol = 'PAXGUSDT' AND exchange = 'binance' GROUP BY 1
)
SELECT h.*, p.paxg_usd,
       100 * h.btc_usd / first_value(h.btc_usd) IGNORE NULLS OVER w AS btc_index,
       100 * p.paxg_usd / first_value(p.paxg_usd) IGNORE NULLS OVER w AS paxg_index
FROM hourly h LEFT JOIN paxg p ON p.hour = h.hour
WINDOW w AS (ORDER BY h.hour ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
