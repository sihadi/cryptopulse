-- Clients les plus exposés, par actif (7.1) : pseudonymes seulement ; var_95_1d = perte potentielle en USD
CREATE OR REPLACE VIEW delta.gold.v_top_risky_clients AS
SELECT CAST(r.day AS timestamp(3)) AS day, r.rank, substr(r.client_pseudo_id, 1, 10) AS client,
       e.asset, e.asset_exposure_usd, r.exposure_usd, r.var_95_1d AS var_95_1d_usd,
       r.var_95_1d / nullif(r.exposure_usd, 0) AS var_95_1d_pct, r.history_days,
       r.day = (SELECT max(day) FROM delta.gold.client_risk) AS is_latest  -- Superset refuse les sous-requêtes en filtre
FROM delta.gold.client_risk r CROSS JOIN UNNEST(r.exposure_by_asset) AS e (asset, asset_exposure_usd)
