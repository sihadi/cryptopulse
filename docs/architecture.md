# Architecture de CryptoPulse

> *« Quels actifs (crypto ou or) vont subir un choc de volatilité dans les 15 prochaines minutes,
> et quels clients y sont trop exposés ? »*

Ce document décrit l'architecture de la plateforme : les blocs, leur rôle et les choix qui les justifient.
Le détail de chaque job est dans [pipeline.md](pipeline.md), les versions dans [versions.yaml](../versions.yaml).

![Architecture globale](rapport/schemas/architecture.svg)

## 1. Vue d'ensemble

La chaîne suit cinq étapes — **sources → ingestion → stockage et traitement → analyse → restitution** — et quatre
préoccupations transverses : **orchestration**, **gouvernance et sécurité**, **observabilité**, **infrastructure**.

```mermaid
flowchart LR
  subgraph Sources
    WS[WebSocket<br/>Binance, Coinbase,<br/>Kraken, mempool]
    REST[API REST<br/>gold-api, Fear & Greed,<br/>open interest]
    PG[(PostgreSQL clients<br/>simulateur Faker)]
    ARC[Archives<br/>data.binance.vision,<br/>Dukascopy]
  end
  WS --> GW[ws-gateway]
  REST --> NIFI[NiFi]
  PG --> DBZ[Debezium]
  GW --> K[(Kafka)]
  NIFI --> K
  DBZ --> K
  ARC --> DL[download_history.py]
  K --> BR[Bronze]
  DL --> BR
  BR --> SI[Silver<br/>Great Expectations]
  SI --> GO[Gold]
  GO --> TR[Trino] --> SS[Superset]
  GO --> ML[Spark ML + MLflow]
  ML --> GO
  K --> SINK[serving-sink] --> SRV[(serving.*)]
  GO --> SRV
  SRV --> GF[Grafana]
  SRV --> APP[Application web]
```

## 2. Sources

| Famille | Exemples | Transport | Topic Kafka |
|---|---|---|---|
| Marché crypto temps réel | transactions, carnet, mark price, funding, liquidations | WebSocket (`ws-gateway`), repli REST | `raw.crypto.*` |
| Or temps réel | XAUUSDT, PAXG, XAU/XAG spot | WebSocket + NiFi (30 s) | `raw.gold.*` |
| Contexte | Fear & Greed, on-chain bitcoin, open interest | NiFi, WebSocket mempool | `raw.sentiment`, `raw.onchain.btc`, `raw.crypto.oi` |
| Clients (synthétiques) | clients, ordres, positions | CDC Debezium sur PostgreSQL | `cdc.public.*` |
| Historique | trades, klines, metrics, ticks or | fichiers ZIP / `.bi5` | — (chargés par Spark batch) |

Toutes les données de marché sont réelles ; seules les données clients sont générées (Faker). Chaque message
Kafka porte la même **enveloppe JSON** (`event_id`, `source`, `source_type`, `asset_class`, `symbol`,
`event_type`, `event_ts`, `ingest_ts`, `payload` intact). Clé = symbole, 3 partitions, 7 jours de rétention.

## 3. Stockage : lakehouse Delta en médaillon

- **Stockage objet** : SeaweedFS (API S3), buckets `bronze`, `silver`, `gold`, `ops`, `mlflow`, `checkpoints`.
- **Format** : Delta Lake 4.4 (transactions ACID, MERGE, time travel, VACUUM).
- **Catalogue** : Hive Metastore 4.2 partagé par Spark et Trino.

| Couche | Contenu | Règle |
|---|---|---|
| Bronze | événements bruts, CDC (PII chiffrées AES-GCM), archives | append-only, sans perte, horodaté, traçable (topic/partition/offset ou fichier/checksum) |
| Silver | tables typées en UTC, dédupliquées sur `event_id` | validées par Great Expectations ; rejets dans `silver.quarantine` ; aucune PII en clair |
| Gold | OHLCV 1 min, indicateurs, crypto × or, liquidations, features, prédictions, anomalies, VaR clients, cube, rapport de réconciliation | tables métier ; colonne `layer_source` (`speed` / `batch`) |
| Ops | `dq_results`, `pipeline_runs`, `batch_manifest`, `rgpd_audit` | suivi technique |

Une base PostgreSQL `serving.*` garde les 24 dernières heures pour l'affichage temps réel (Grafana, application web).

## 4. Traitement : architecture Lambda

```mermaid
flowchart LR
  K[(Kafka)] --> BS[bronze_stream] --> SS[silver_stream] --> GS[gold_stream] --> G[(Gold<br/>layer_source=speed)]
  A[Archives] --> BB[bronze_batch] --> SB[silver_batch] --> REC[gold_reconcile] --> G2[(Gold<br/>layer_source=batch)]
  T{{cryptopulse/transforms<br/>une seule logique métier}}
  T -.-> SS & GS & SB & REC
  G --> REC
```

- **Couche speed** : Spark 4.2 Structured Streaming, `foreachBatch`, triggers de 5 à 30 s.
- **Couche batch** : chaque nuit, les archives officielles du jour J-1 sont rejouées par les **mêmes fonctions**.
- **Réconciliation** : `gold_reconcile.py` compare les deux couches minute par minute, écrit
  `gold.reconciliation_report`, puis les lignes batch remplacent les lignes speed.
- **Pourquoi Lambda plutôt que Kappa** : les archives Binance et Dukascopy sont plus complètes que ce que l'on
  capte en direct, et Kafka ne garde que 7 jours : rejouer le journal ne suffit pas à reconstruire l'historique.
- **Le piège de la double logique est évité** : toute la logique vit dans `cryptopulse/transforms/` (fonctions pures
  `DataFrame → DataFrame`), appelée par les deux chemins ; `test_speed_batch_same_logic.py` le vérifie.

Un chemin court, `serving-sink` (Kafka → PostgreSQL toutes les 5 s), alimente l'affichage « en direct » même
quand Gold a du retard.

## 5. Analyse

- **Cube Spark SQL** `gold.cube_market_daily` : `GROUP BY CUBE(asset_class, symbol, exchange, market_session), date`
  avec `GROUPING_ID()`.
- **Vues Trino** (`spark/sql/views/`) : `v_btc_vs_gold`, `v_top_risky_clients`, `v_model_performance`,
  `v_model_comparison`, `v_reconciliation`, `v_market_sessions`.
- **Apprentissage automatique** : pipeline Spark ML (Imputer → StringIndexer → VectorAssembler → StandardScaler →
  modèle), baseline, régression logistique, forêt aléatoire, GBT ; KMeans pour les anomalies. Suivi et registre
  dans MLflow (alias `champion`), scoring en continu par `scoring_stream.py`.

## 6. Restitution

| Outil | Public | Contenu |
|---|---|---|
| Superset | métier | 4 tableaux de bord : Marchés crypto et or, Or numérique ?, Risque clients, Qualité du modèle |
| Grafana | exploitation | prix et prédictions en direct (`serving.*`), métriques techniques (Prometheus), 7 alertes |
| Application web | démonstration | prix en direct, risque de choc, or et bitcoin, clients exposés, accès aux outils |

## 7. Préoccupations transverses

- **Orchestration** : Airflow 3.4 (LocalExecutor) — `cryptopulse_end_to_end` (02:15 UTC), `streaming_supervisor`
  (10 min), `backfill_history` (manuel).
- **Gouvernance et sécurité** : lignage OpenLineage (Spark et Airflow) ; pseudonyme HMAC-SHA256, chiffrement
  AES-GCM par client, effacement par destruction de clé ; OpenMetadata, règles d'accès Trino, identités S3 par couche
  et rôles Superset en phase 8.
- **Observabilité** : Prometheus (ws-gateway, serving-sink, Kafka Exporter, Pushgateway pour les jobs Spark et Airflow),
  tableaux et alertes Grafana.
- **Infrastructure** : Docker Compose, versions épinglées, profils `core`, `ml`, `orchestration`, `bi`, `gov`,
  `streaming`, `tools` ; secrets dans `.env` (jamais dans Git) ; cible : portable de 16 Go.

## 8. Traçabilité

| Niveau | Mécanisme |
|---|---|
| Exigence → code → test | [TRACEABILITY.md](../TRACEABILITY.md) |
| Ligne à ligne | colonnes techniques (`event_id`, `_kafka_*`, `_source_file`, `_file_checksum`, `_pipeline_run_id`, horodatages par couche) |
| Lignage | événements OpenLineage des jobs Spark et des tâches Airflow |
| Qualité | `ops.dq_results`, `silver.quarantine` (règles en échec, version de suite) |
| Modèles | chaque prédiction porte `model_version` et `mlflow_run_id` |
| Décisions | [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md), [VALIDATIONS.md](../VALIDATIONS.md) |
