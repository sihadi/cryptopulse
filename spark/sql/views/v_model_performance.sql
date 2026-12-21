-- Prédictions face au résultat observé 15 min plus tard (7.1). Le résultat suit la règle d'étiquetage de
-- ml/features.py et vient de gold.features_vol_shock : NULL tant que l'historique de features ne couvre pas la minute.
CREATE OR REPLACE VIEW delta.gold.v_model_performance AS
SELECT p.symbol, CAST(p.minute AT TIME ZONE 'UTC' AS timestamp(3)) AS minute, p.proba, p.alert_level, p.model_version, p.mlflow_run_id,
       date_diff('second', p.minute, p._gold_ts) / 60.0 AS latency_min,
       f.label AS observed_shock,
       CASE WHEN f.label IS NULL THEN 'non observé'
            WHEN p.proba >= 0.4 AND f.label = 1 THEN 'choc annoncé'
            WHEN p.proba >= 0.4 THEN 'fausse alerte'
            WHEN f.label = 1 THEN 'choc manqué' ELSE 'calme confirmé' END AS outcome
FROM delta.gold.predictions_vol_shock p
LEFT JOIN delta.gold.features_vol_shock f ON f.symbol = p.symbol AND f.exchange = p.exchange AND f.minute = p.minute
