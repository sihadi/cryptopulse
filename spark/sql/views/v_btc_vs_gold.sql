-- Bitcoin et or, par heure (7.1 ; EX-13). Prix, ratio et corrélation 24 h : historique de features (Binance ; l'or y est
-- le perpétuel XAUUSDT, coté aussi le week-end). Or spot et primes sur le spot : gold.cross_asset_1m, jours récents.
CREATE OR REPLACE VIEW delta.gold.v_btc_vs_gold AS
WITH hist AS (
  SELECT CAST(date_trunc('hour', minute) AT TIME ZONE 'UTC' AS timestamp(3)) AS hour,
         max_by(close, minute) FILTER (WHERE symbol = 'BTCUSDT') AS btc_usd,
         max_by(close, minute) FILTER (WHERE symbol = 'PAXGUSDT') AS paxg_usd,
         max_by(close, minute) FILTER (WHERE symbol = 'XAUUSDT') AS xauusdt_usd,
         max_by(btc_xau_corr_24h, minute) FILTER (WHERE symbol = 'BTCUSDT' AND btc_xau_corr_24h IS NOT NULL)
           AS btc_xau_corr_24h,
         avg(paxg_premium_vs_xauusdt) FILTER (WHERE symbol = 'PAXGUSDT') AS paxg_premium_vs_xauusdt
  FROM delta.gold.features_vol_shock WHERE exchange = 'binance' GROUP BY 1
), spot AS (
  SELECT CAST(date_trunc('hour', minute) AT TIME ZONE 'UTC' AS timestamp(3)) AS hour,
         max_by(xau_spot, minute) FILTER (WHERE xau_spot IS NOT NULL) AS xau_usd,
         avg(paxg_premium_vs_spot) AS paxg_premium_vs_spot, avg(xauusdt_premium_vs_spot) AS xauusdt_premium_vs_spot,
         avg(btc_premium_coinbase) AS btc_premium_coinbase, avg(btc_premium_kraken) AS btc_premium_kraken
  FROM delta.gold.cross_asset_1m GROUP BY 1
)
SELECT coalesce(h.hour, s.hour) AS hour, h.btc_usd, h.paxg_usd, h.xauusdt_usd, s.xau_usd,
       h.btc_usd / h.xauusdt_usd AS btc_xau_ratio, h.btc_xau_corr_24h, h.paxg_premium_vs_xauusdt,
       s.paxg_premium_vs_spot, s.xauusdt_premium_vs_spot, s.btc_premium_coinbase, s.btc_premium_kraken,
       100 * h.btc_usd / first_value(h.btc_usd) IGNORE NULLS OVER w AS btc_index,
       100 * h.paxg_usd / first_value(h.paxg_usd) IGNORE NULLS OVER w AS paxg_index,
       100 * h.xauusdt_usd / first_value(h.xauusdt_usd) IGNORE NULLS OVER w AS xauusdt_index
FROM hist h FULL JOIN spot s ON s.hour = h.hour
WINDOW w AS (ORDER BY coalesce(h.hour, s.hour) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
