# Matrice de traçabilité — exigences ↔ code ↔ tests ↔ commits

Tenue à jour à chaque commit (CAHIER_DES_CHARGES.md, règle 2). Statuts : `TODO` / `EN COURS` / `OK`.

| ID | Exigence | Fichiers | Test | Statut | Commit |
|---|---|---|---|---|---|
| EX-01 | Ingestion en flux (Kafka Connect, Debezium, NiFi) | `connect/`, `nifi/flows/rest_polling.json`, `scripts/nifi_flows.py`, `ingestion/ws_gateway/` (binance, binance_futures, coinbase, kraken, mempool), `ingestion/rest_fallback/`, `cryptopulse/envelope.py`, `docker/kafka/create-topics.sh` | `tests/integration/test_topics_receive_data.py`, `tests/unit/test_envelope.py`, `tests/unit/test_ingestion.py`, `tests/unit/test_ws_sources.py` | EN COURS (P1 : `test_sources.py` 32/32 OK ; 10/10 topics `raw.*` alimentés (ws-gateway + NiFi) ; reste Debezium + simulateur → `cdc.*`) | voir `git log --grep EX-01` |
| EX-02 | Au moins une source flux ou CDC | `connect/debezium-clients.json`, `ingestion/order_simulator/`, `docker-compose.yml` (connect, connect-init, order-simulator) | `tests/integration/test_cdc_roundtrip.py`, `tests/unit/test_order_simulator.py` | EN COURS (P1 : simulateur 50 000 clients + ~20 ordres/s, Debezium pgoutput → `cdc.public.clients|orders|positions`) | voir `git log --grep EX-02` |
| EX-03 | Lakehouse Delta Lake | `conf/spark-defaults.conf`, `docker/spark/Dockerfile`, `spark/jobs/bronze_stream.py`, `spark/jobs/bronze_batch.py`, `cryptopulse/dukascopy.py`, `cryptopulse/archives.py` | `tests/integration/test_smoke.py`, `tests/integration/test_dukascopy_vs_gold_api.py`, `tests/unit/test_history.py`, `tests/unit/test_archives.py`, `test_delta_tables_exist.py` | EN COURS (P0 : Delta 4.4.1 sur SeaweedFS relu par Trino ; P2 : `bronze.batch_*` et `ops.batch_manifest` depuis les archives, décodeur `.bi5`) | voir `git log --grep EX-03` |
| EX-04 | Médaillon Bronze/Silver/Gold | `spark/jobs/`, `cryptopulse/transforms/`, `cryptopulse/config.py` | `test_medallion_counts.py` | EN COURS (P0 : buckets et emplacements par couche) | voir `git log --grep EX-04` |
| EX-05 | Bronze brut, sans perte, horodaté, source | `spark/jobs/bronze_stream.py`, `spark/jobs/bronze_batch.py`, `cryptopulse/transforms/bronze.py` | `tests/integration/test_bronze_no_loss.py`, `tests/unit/test_bronze_transform.py`, `tests/unit/test_cdc_bronze_privacy.py` | EN COURS (P2 : `bronze.market_events` et `bronze.cdc_events` en continu, `bronze.batch_*` depuis les archives) | voir `git log --grep EX-05` |
| EX-06 | Great Expectations à l'entrée de Silver | `quality/`, `cryptopulse/quality.py` | `test_ge_rejects_bad_rows.py` | TODO | |
| EX-07 | Gold métier (cube, features, indicateurs) | `spark/jobs/gold_*.py` | `test_gold_schemas.py` | TODO | |
| EX-08 | Lambda + réconciliation dans Gold | `spark/jobs/gold_reconcile.py` | `test_speed_batch_same_logic.py` | TODO | |
| EX-09 | Cube Spark SQL | `spark/sql/cube_market_daily.sql` | `test_cube_grouping_ids.py` | TODO | |
| EX-10 | Modèle MLlib + feature engineering | `ml/` | `test_no_label_leakage.py`, `test_train_smoke.py` | TODO | |
| EX-11 | DAG Airflow de toute la chaîne | `airflow/dags/` | `test_dag_integrity.py` | TODO | |
| EX-12 | Suivi MLflow | `ml/train.py`, `ml/promote.py` | `test_mlflow_run_logged.py` | TODO | |
| EX-13 | Dashboard métier Superset | `superset/dashboards/` | `test_superset_import.py` | TODO | |
| EX-14 | Monitoring temps réel Grafana | `grafana/`, `prometheus/` | `test_grafana_datasources.py` | TODO | |
| EX-15 | Catalogue de métadonnées | `governance/openmetadata/` | `test_openmetadata_ingestion.py` | TODO | |
| EX-16 | Sécurité | `security/`, `.env.example`, `.gitignore` | `test_analyst_cannot_read_pii.py` | EN COURS (P0 : secrets hors Git, identités S3 par couche, ports internes) | voir `git log --grep EX-16` |
| EX-17 | RGPD | `governance/rgpd/`, `cryptopulse/privacy.py`, `cryptopulse/vault.py`, `cryptopulse/transforms/bronze.py` | `tests/unit/test_cdc_bronze_privacy.py`, `tests/integration/test_bronze_no_loss.py` (PII), `test_right_to_erasure.py`, `test_no_pii_in_silver.py` | EN COURS (P2 : PII clients chiffrées AES-256-GCM par client avant Bronze, clés dans `vault.client_keys`, pseudonyme HMAC-SHA256 ; effacement en P8) | voir `git log --grep EX-17` |
| EX-18 | Docker Compose, README, script de données | `docker-compose.yml`, `Makefile`, `README.md`, `versions.yaml`, `scripts/`, `scripts/download_history.py` | `make test` (`tests/unit/test_versions_pinned.py`, `test_spark_local.py`, `test_history.py`) | EN COURS (P0 : compose `core`, Makefile, README ; P2 : `make backfill`, `make bronze-batch`) | voir `git log --grep EX-18` |
| EX-19 | Traçabilité ligne à ligne | `cryptopulse/lineage.py`, `cryptopulse/audit.py`, `cryptopulse/transforms/bronze.py` | `test_technical_columns_present.py`, `tests/unit/test_bronze_transform.py`, `tests/unit/test_cdc_bronze_privacy.py` | EN COURS (Bronze speed : `_source`, `_source_type`, `_kafka_*`, `_ingest_ts`, `_bronze_ts`, `_pipeline_run_id` ; Bronze batch : `_source_file`, `_file_checksum`, `_line_number`, `_dataset`) | voir `git log --grep EX-19` |
| EX-20 | Traçabilité modèles | `ml/train.py` | `test_prediction_links_to_run.py` | TODO | |
