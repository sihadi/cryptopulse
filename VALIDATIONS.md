# Validations humaines des phases

Règle (CAHIER_DES_CHARGES.md, règle 10) : à la fin de chaque phase, l'agent s'arrête et présente ses preuves. Un membre du
trinôme exécute lui-même les commandes d'acceptation, puis remplit la ligne ci-dessous. L'agent ne commence pas
la phase suivante tant que la phase courante n'est pas `VALIDÉE`.

| Phase | Date | Valideur | Critères vérifiés (commandes lancées) | Décision | Remarques |
|---|---|---|---|---|---|
| P0 Socle | 2026-12-18 | Aya Sihadi | `make up` (par vagues) · `make status` : 14/14 sains · `make test` : ruff OK, 18 tests unitaires réussis · `make itest -k smoke` : 3/3 (Spark 4.2.1 écrit une table Delta 4.4.1 sur SeaweedFS, Trino 484 la relit) · `make versions` : 15/15 conformes à la section 2 | VALIDÉE | Commandes lancées par l'agent à la demande de la valideuse (`make` absent sous Windows : commandes équivalentes `docker compose` / `python`). Disque Docker lent (Q-12) : socle sain en ~1 h, test de fumée en 47 min. Corrections : Q-05, Q-14, Q-18 à Q-20. |
| P1 Sources | | | `python scripts/test_sources.py` (≥ 80 % OK) · `make itest -k topics` | | |
| P2 Bronze | | | lignes Bronze = offsets · 1 mois d'archives · checksums · Dukascopy vs gold-api < 1 % | | |
| P3 Silver + qualité | | | `scripts/inject_bad_event.py` → quarantaine < 30 s · aucune PII dans `silver.clients` | | |
| P4 Gold + Lambda | | | `test_speed_batch_same_logic.py` · `gold.reconciliation_report` J-1 · cube `GROUPING_ID` | | |
| P5 ML | | | `test_no_label_leakage.py` · run MLflow · AUC-PR GBT > baseline · prédictions chaque minute | | |
| P6 Orchestration | | | `test_dag_integrity.py` · `airflow dags test cryptopulse_end_to_end <J-1>` | | |
| P7 Restitution | | | 4 dashboards Superset importés · Grafana live sans action manuelle | | |
| P8 Gouvernance | | | lignage `raw.crypto.trades` → dashboard · `test_right_to_erasure.py` · `test_analyst_cannot_read_pii.py` | | |
| P9 Livrables | | | `make demo` · toutes les EX-xx en `OK` | | |
