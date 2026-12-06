# Validations humaines des phases

Règle (CAHIER_DES_CHARGES.md, règle 10) : à la fin de chaque phase, l'agent s'arrête et présente ses preuves. Un membre du
trinôme exécute lui-même les commandes d'acceptation, puis remplit la ligne ci-dessous. L'agent ne commence pas
la phase suivante tant que la phase courante n'est pas `VALIDÉE`.

| Phase | Date | Valideur | Critères vérifiés (commandes lancées) | Décision | Remarques |
|---|---|---|---|---|---|
| P0 Socle | | | `make up` · `make status` · `make test` · `make itest -k smoke` · `make versions` | | |
| P1 Sources | | | `python scripts/test_sources.py` (≥ 80 % OK) · `make itest -k topics` | | |
| P2 Bronze | | | lignes Bronze = offsets · 1 mois d'archives · checksums · Dukascopy vs gold-api < 1 % | | |
| P3 Silver + qualité | | | `scripts/inject_bad_event.py` → quarantaine < 30 s · aucune PII dans `silver.clients` | | |
| P4 Gold + Lambda | | | `test_speed_batch_same_logic.py` · `gold.reconciliation_report` J-1 · cube `GROUPING_ID` | | |
| P5 ML | | | `test_no_label_leakage.py` · run MLflow · AUC-PR GBT > baseline · prédictions chaque minute | | |
| P6 Orchestration | | | `test_dag_integrity.py` · `airflow dags test cryptopulse_end_to_end <J-1>` | | |
| P7 Restitution | | | 4 dashboards Superset importés · Grafana live sans action manuelle | | |
| P8 Gouvernance | | | lignage `raw.crypto.trades` → dashboard · `test_right_to_erasure.py` · `test_analyst_cannot_read_pii.py` | | |
| P9 Livrables | | | `make demo` · toutes les EX-xx en `OK` | | |
