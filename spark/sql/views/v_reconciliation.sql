-- Écart temps réel / batch par jour (7.1 ; EX-08)
CREATE OR REPLACE VIEW delta.gold.v_reconciliation AS
SELECT CAST(day AS timestamp(3)) AS day, symbol, exchange, minutes_batch, minutes_compared, missing_minutes_speed,
       100.0 * minutes_compared / nullif(minutes_batch, 0) AS speed_coverage_pct, close_mae, volume_diff_pct,
       trades_diff_pct
FROM delta.gold.reconciliation_report
