-- Bitcoin et or, par heure (7.1 ; EX-13). Prix, ratio et corrélation 24 h : historique de features (Binance ; l'or y est
-- le perpétuel XAUUSDT, coté aussi le week-end). Or spot et primes sur le spot : gold.cross_asset_1m, jours récents.
-- `hours` contient aussi les heures sans données (valeurs nulles) : les courbes s'y interrompent au lieu d'être reliées.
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
), base AS (  -- départ commun des indices : première heure où les trois prix existent
  SELECT hour AS h0, btc_usd AS btc0, paxg_usd AS paxg0, xauusdt_usd AS xau0 FROM hist
  WHERE btc_usd IS NOT NULL AND paxg_usd IS NOT NULL AND xauusdt_usd IS NOT NULL ORDER BY hour LIMIT 1
), hours AS (
  SELECT t.hour FROM (SELECT min(hour) AS lo, max(hour) AS hi FROM (SELECT hour FROM hist UNION ALL SELECT hour FROM spot))
  CROSS JOIN UNNEST(sequence(lo, hi, INTERVAL '1' HOUR)) AS t(hour)
)
SELECT c.hour, h.btc_usd, h.paxg_usd, h.xauusdt_usd, s.xau_usd,
       h.btc_usd / h.xauusdt_usd AS btc_xau_ratio, h.btc_xau_corr_24h, h.paxg_premium_vs_xauusdt,
       s.paxg_premium_vs_spot, s.xauusdt_premium_vs_spot, s.btc_premium_coinbase, s.btc_premium_kraken,
       CASE WHEN c.hour >= b.h0 THEN 100 * h.btc_usd / b.btc0 END AS btc_index,
       CASE WHEN c.hour >= b.h0 THEN 100 * h.paxg_usd / b.paxg0 END AS paxg_index,
       CASE WHEN c.hour >= b.h0 THEN 100 * h.xauusdt_usd / b.xau0 END AS xauusdt_index
FROM hours c CROSS JOIN base b LEFT JOIN hist h ON h.hour = c.hour LEFT JOIN spot s ON s.hour = c.hour
