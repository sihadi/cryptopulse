-- Cube marché quotidien (CAHIER_DES_CHARGES.md 6.10, 7.1 ; EX-09) — exécuté par spark/jobs/cube.py.
-- Grain de base : jour × classe d'actif × symbole × plateforme × session ; puis CUBE sur les 4 dimensions.
-- GROUPING_ID(date, asset_class, symbol, exchange, market_session) : Spark exige toutes les colonnes de regroupement ;
-- date n'est jamais agrégée (bit de poids fort = 0), donc 0 = détail, 15 = total des 4 dimensions du jour.
WITH minutes AS (
  SELECT o.symbol, o.exchange, o.asset_class, o.minute, to_date(o.minute) AS date,
         CASE WHEN dayofweek(o.minute) IN (1, 7) THEN 'Week-end'
              WHEN hour(o.minute) < 8 THEN 'Asie' WHEN hour(o.minute) < 13 THEN 'Europe'
              WHEN hour(o.minute) < 21 THEN 'US' ELSE 'Nuit' END AS market_session,
         o.quote_volume, o.trades, ln(o.close / o.open) AS log_ret,
         coalesce(l.long_liq_usd, 0) + coalesce(l.short_liq_usd, 0) AS liq_usd
  FROM gold.ohlcv_1m o
  LEFT JOIN gold.liquidations_1m l ON l.symbol = o.symbol AND l.minute = o.minute AND o.exchange = 'binance'
  WHERE o.open > 0 AND o.close > 0
),
base AS (
  SELECT date, asset_class, symbol, exchange, market_session,
         sum(quote_volume) AS quote_volume_usd, sum(trades) AS trades,
         100 * (exp(sum(log_ret)) - 1) AS return_pct,
         stddev_pop(log_ret) * sqrt(count(*)) AS realized_vol,
         sum(liq_usd) AS liq_usd,
         CAST(0 AS BIGINT) AS shock_alerts,  -- P5 : gold.predictions_vol_shock (alert_level = 'rouge')
         CAST(0 AS BIGINT) AS anomalies      -- P5 : gold.anomalies (is_anomaly)
  FROM minutes
  GROUP BY date, asset_class, symbol, exchange, market_session
)
SELECT date, asset_class, symbol, exchange, market_session,
       GROUPING_ID(date, asset_class, symbol, exchange, market_session) AS grouping_id,
       sum(quote_volume_usd) AS quote_volume_usd, sum(trades) AS trades,
       avg(return_pct) AS return_pct, avg(realized_vol) AS realized_vol,
       sum(liq_usd) AS liq_usd, sum(shock_alerts) AS shock_alerts, sum(anomalies) AS anomalies,
       current_timestamp() AS _gold_ts
FROM base
GROUP BY date, CUBE(asset_class, symbol, exchange, market_session)
