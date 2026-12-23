# Pipeline de données de CryptoPulse

Ce document suit une donnée de sa source jusqu'aux tableaux de bord, job par job. L'architecture d'ensemble est
décrite dans [architecture.md](architecture.md) ; les commandes sont dans le [README](../README.md).

## 1. Ingestion

### 1.1 `ws-gateway` (WebSocket → Kafka)

`ingestion/ws_gateway/` — un module par plateforme (`binance.py`, `binance_futures.py`, `coinbase.py`, `kraken.py`,
`mempool.py`), une coroutine par connexion.

- reconnexion avec attente exponentielle (1 s → 30 s), ping/pong ;
- chaque message est emballé dans l'enveloppe commune (`event_id = sha1(source|symbol|id natif)`) ;
- production Kafka idempotente, `acks=all`, clé = symbole normalisé (`BTC-USD` → `BTCUSD`, colonne `exchange` à part) ;
- métriques Prometheus sur `:8000/metrics` : `events_total`, `ws_reconnects_total`, `last_event_age_seconds` ;
- repli REST (`ingestion/rest_fallback/`, polling 1 à 2 s) activable par source avec `USE_REST_FALLBACK`.

### 1.2 NiFi (REST → Kafka)

Flux versionné dans `nifi/flows/rest_polling.json` (`make nifi-flows`) : `InvokeHTTP` → `JoltTransformJSON`
(enveloppe) → `PublishKafka`. Or spot XAU/XAG toutes les 30 s, open interest toutes les 10 s, Fear & Greed toutes les heures.

### 1.3 Debezium (CDC PostgreSQL → Kafka)

`order_simulator` crée 50 000 clients au premier démarrage puis environ 20 ordres par seconde au prix réel de Binance.
Le connecteur `connect/debezium-clients.json` (`pgoutput`, instantané initial) publie `cdc.public.clients`,
`cdc.public.orders` et `cdc.public.positions`.

### 1.4 Archives historiques

`scripts/download_history.py` télécharge les archives Binance (8 workers), vérifie chaque fichier contre son
`.CHECKSUM`, ne retélécharge pas un fichier déjà valide et écrit un manifeste. `scripts/dukascopy_bi5.py` décode les
ticks d'or Dukascopy (LZMA, enregistrements `>3i2f`, prix ÷ 1000).

## 2. Bronze — brut et sans perte

| Job | Entrée | Sortie | Points clés |
|---|---|---|---|
| `bronze_stream.py` | Kafka `raw\..*` et `cdc\..*` | `bronze.market_events`, `bronze.cdc_events` | append Delta exactement une fois, checkpoint S3, trigger 5 s, `failOnDataLoss=true` ; PII des clients chiffrées AES-GCM (clé par client dans `vault.client_keys`) **avant** écriture |
| `bronze_batch.py` | manifeste + fichiers d'archive | `bronze.batch_*` | SHA-256 recalculé dans Spark : un fichier modifié n'est pas chargé ; chargement idempotent |

Colonnes de traçabilité : `_kafka_topic`, `_kafka_partition`, `_kafka_offset` (flux) ou `_source_file`,
`_file_checksum` (batch), `_ingest_ts`, `_bronze_ts`, `_pipeline_run_id`. Partitionnement : `ingest_date`, `_source`.

## 3. Silver — typé, dédupliqué, contrôlé

`silver_stream.py` lance deux requêtes `foreachBatch` (trigger 5 s) ; `silver_batch.py` applique les mêmes étapes aux archives.

1. **Transformation** (`cryptopulse/transforms/silver.py`) : parse par `event_type`, `try_cast` / `try_to_timestamp`
   (mode ANSI de Spark 4 conservé), UTC, symboles normalisés ;
2. **Dédoublonnage** sur `event_id` ;
3. **Great Expectations** (`cryptopulse/quality.py`, suites dans `quality/expectations/`) : prix et quantités
   positifs, horodatage plausible, symbole et plateforme autorisés, saut de prix limité, bornes de l'or spot,
   format du pseudonyme et absence de colonne PII pour les clients ;
4. **Lignes rejetées** → `silver.quarantine` (règles en échec, version de la suite) ; **résultats par règle** → `ops.dq_results` ;
5. **Lignes valides** → `MERGE` sur `event_id` (une seule ligne par événement, WebSocket et REST confondus).

Tables : `trades`, `book_ticks`, `funding`, `liquidations`, `open_interest`, `gold_spot`, `sentiment`, `onchain_btc`,
et côté clients `clients` (pseudonyme HMAC-SHA256, tranche d'âge, aucune PII), `orders`, `positions`.
Seuil du DAG : le lot batch échoue si plus de 5 % des lignes partent en quarantaine.

## 4. Gold — métier, speed et batch réconciliés

| Job | Rôle |
|---|---|
| `gold_stream.py` | trigger 30 s : recalcule **en entier** chaque minute touchée depuis `silver.trades` (`transforms.gold_market`), `MERGE` dans `gold.ohlcv_1m` avec `layer_source='speed'` sans jamais écraser une ligne batch ; recalcule les indicateurs des séries touchées (70 min de contexte) |
| `gold_batch.py` | après la réconciliation, recalcule pour le jour les indicateurs, le transversal crypto × or, les liquidations et la VaR ; `speed_replay(ds)` reconstruit les bougies speed d'un jour où les flux ne tournaient pas |
| `gold_reconcile.py` | pour le jour `ds` : bougies batch (archives) contre bougies speed, rapport dans `gold.reconciliation_report` (minutes comparées, erreur sur la clôture, écarts de volume et de transactions, minutes manquantes), puis les lignes batch remplacent les lignes speed |
| `cube.py` | `gold.cube_market_daily` : `CUBE(asset_class, symbol, exchange, market_session), date` + `GROUPING_ID()` ; sessions Asie 00–08, Europe 08–13, US 13–21, Nuit 21–24 UTC, Week-end |
| `batch_day.py` | enchaîne archives → Bronze → Silver → réconciliation → Gold → cube dans une seule session Spark (`make batch-day DAY=…`) |

Principales tables : `ohlcv_1m`, `indicators_1m` (RSI, MACD, Bollinger, ATR, volatilités réalisées), `cross_asset_1m`
(ratio et corrélation BTC/or, primes PAXG et XAUUSDT, primes inter-plateformes), `liquidations_1m` (z-score, cascade),
`client_risk` (VaR 95 % à 1 jour par simulation historique, top 20).

## 5. Apprentissage automatique

| Étape | Fichier | Détail |
|---|---|---|
| Features | `ml/features.py` | une ligne par symbole × minute, fenêtres **passées uniquement** ; label = volatilité réalisée sur ]t, t+15] > p95 des 7 jours précédents |
| Entraînement | `ml/train.py` | split chronologique 70/15/15 avec trou de 15 min, `weightCol` ; baseline, régression logistique, forêt aléatoire, GBT (`TrainValidationSplit`) ; ablation sans les features or |
| Évaluation / promotion | `ml/evaluate.py`, `ml/promote.py` | AUC-PR principale ; alias `champion` si meilleur que le champion actuel **et** que la baseline |
| Anomalies | `ml/anomalies.py` | KMeans, k choisi par silhouette, anomalie si distance > p99 → `gold.anomalies` |
| Scoring | `spark/jobs/scoring_stream.py` | charge `models:/vol_shock_classifier@champion`, toutes les 60 s prédit les minutes closes avec le même code de features ; `alert_level` vert < 0,4 ≤ orange < 0,7 ≤ rouge ; écrit `gold.predictions_vol_shock` et `serving.live_predictions` |

Chaque run MLflow enregistre paramètres, métriques, courbes, importance des variables, version Delta des features
et commit Git ; chaque prédiction porte `model_version` et `mlflow_run_id`.

## 6. Service temps réel

`serving-sink` (`ingestion/serving_sink/`) lit Kafka et écrit toutes les 5 s dans PostgreSQL `serving.live_prices`,
`serving.live_premiums` et `serving.live_liquidations` (24 h glissantes). Il part toujours des messages les plus récents :
l'affichage reste « en direct » même si Gold a du retard.

## 7. Orchestration — `cryptopulse_end_to_end`

Tous les jours à 02:15 UTC (`catchup=True`), `retries=3`, Deadline Alert de 2 h, callback d'échec vers Grafana.

```mermaid
flowchart LR
  A[check_sources<br/>test_sources, enough_sources] --> B[batch_bronze<br/>download_day, bronze_batch]
  B --> C[silver<br/>silver_batch]
  C --> D[gold<br/>gold_reconcile, gold_batch, cube]
  D --> E[ml<br/>should_train → features, train,<br/>anomalies, evaluate, promotion]
  E --> F[serve<br/>trino_reads_gold]
  F --> G[governance<br/>audit_runs]
```

L'entraînement n'a lieu que le dimanche ou avec `dag_run.conf.train=true`. `streaming_supervisor` vérifie toutes
les 10 minutes les requêtes streaming et `ws-gateway` ; `backfill_history` recharge l'historique à la demande.
Chaque job écrit une ligne dans `ops.pipeline_runs` et des événements OpenLineage.

## 8. Restitution

- **Trino** lit Gold via le métastore ; vues dans `spark/sql/views/` (`make views`).
- **Superset** importe ses 4 tableaux de bord à chaque démarrage (`superset/dashboards/`).
- **Grafana** est entièrement provisionné (`grafana/provisioning/`) : sources, 2 tableaux de bord, 7 alertes
  (source muette, retard Kafka, quarantaine, probabilité de choc > 0,7…).
- **Application web** (`webapp/`) : lit `serving.*` en lecture seule et une copie locale des vues Trino.
