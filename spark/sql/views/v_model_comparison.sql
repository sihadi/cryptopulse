-- Métriques de test des modèles suivis dans MLflow (7.1, 7.2) : une ligne par modèle, dernier run terminé
CREATE OR REPLACE VIEW delta.gold.v_model_comparison AS
WITH runs AS (
  SELECT CAST(run_uuid AS varchar) AS run_id, CAST(name AS varchar) AS model,
         CAST(from_unixtime(start_time / 1000.0) AT TIME ZONE 'UTC' AS timestamp(3)) AS trained_at,
         row_number() OVER (PARTITION BY name ORDER BY start_time DESC) AS rn
  FROM mlflow.public.runs WHERE status = 'FINISHED' AND lifecycle_stage = 'active'
), m AS (
  SELECT CAST(run_uuid AS varchar) AS run_id, map_agg(CAST(key AS varchar), value) AS v
  FROM mlflow.public.latest_metrics WHERE key LIKE 'test_%' GROUP BY 1
)
SELECT r.model, r.run_id, r.trained_at, v['test_auc_pr'] AS auc_pr, element_at(v, 'test_auc_roc') AS auc_roc,
       element_at(v, 'test_f1') AS f1, element_at(v, 'test_precision') AS precision_score,
       element_at(v, 'test_recall') AS recall_score, element_at(v, 'test_early_warning_5min') AS early_warning_5min,
       element_at(v, 'test_tp') AS true_positives, element_at(v, 'test_fp') AS false_positives,
       element_at(v, 'test_fn') AS false_negatives, element_at(v, 'test_tn') AS true_negatives
FROM runs r JOIN m ON m.run_id = r.run_id
WHERE r.rn = 1 AND element_at(v, 'test_auc_pr') IS NOT NULL
