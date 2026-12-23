# Contributions du trinôme

Membres :

| Membre | Compte GitHub |
|---|---|
| Aya Sihadi | `sihadi` |
| Youssef Abdelmounim | `youssefabdelmounim` |
| Jihane Tahrane | — |

## Répartition par phase

| Phase | Contenu | Réalisée par | État |
|---|---|---|---|
| P0 Socle | Compose, versions épinglées, réglages Spark 4, tests de fumée | Aya, Youssef, Jihane | Validée |
| P1 Sources | `test_sources.py`, ws-gateway, flux NiFi, Debezium + simulateur | Aya, Youssef | Validée |
| P2 Bronze | `bronze_stream`, `bronze_batch`, `download_history.py`, décodeur `.bi5` | Aya | Validée |
| P3 Silver + qualité | Transforms Silver, suites Great Expectations, quarantaine | Aya, Youssef | Validée |
| P4 Gold + Lambda | OHLCV, indicateurs, cross-asset, VaR, réconciliation, cube | Aya, Youssef, Jihane | Validée |
| P5 ML | Features, 4 modèles, KMeans, MLflow, scoring streaming | Aya, Youssef | Validée (avec réserves) |
| P6 Orchestration | 3 DAG Airflow, OpenLineage | Aya, Youssef | Validée (avec réserves) |
| P7 Restitution | Trino, Superset, Grafana, Prometheus, application web | Aya, Youssef, Jihane | En cours |
| P8 Gouvernance | OpenMetadata, RGPD, sécurité | Jihane | À faire |
| P9 Livrables | README, documentation, rapport, soutenance, `make demo` | Aya, Youssef, Jihane | En cours (rapport et documentation) |

## Correspondance avec l'historique Git

Une branche par phase (`phase-N-nom`). Les commits d'une phase réalisée à plusieurs portent les lignes
`Co-authored-by:` des autres membres, ce que GitHub affiche sur chaque commit. La décision de validation
de chaque phase est consignée dans [VALIDATIONS.md](../VALIDATIONS.md).
