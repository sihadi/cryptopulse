-- Détail du cube marché (grouping_id = 0) : une ligne par jour, symbole, plateforme et session (EX-09, EX-13)
CREATE OR REPLACE VIEW delta.gold.v_market_sessions AS
SELECT CAST(date AS timestamp(3)) AS day, asset_class, symbol, exchange, market_session, quote_volume_usd, trades,
       return_pct, realized_vol, liq_usd
FROM delta.gold.cube_market_daily WHERE grouping_id = 0
