# AGENT_BRIEF.md — CryptoPulse : plateforme décisionnelle Big Data crypto + or

> Ce fichier est le cahier des charges exécutable du projet. Tu es l'agent de code chargé de construire
> tout le dépôt. Lis-le en entier avant d'écrire la moindre ligne. Copie-le à la racine du dépôt
> sous le nom `CAHIER_DES_CHARGES.md` (ou `AGENTS.md`) pour qu'il reste ton contexte permanent.

---

## 0. Mission

Construire, dans un dépôt Git qui démarre avec `make up` sur un portable de 16 Go (Docker Compose), avec les versions épinglées de la section 2,
une plateforme de bout en bout qui :

1. ingère en continu des données de marché **crypto et or** (WebSocket, REST, CDC) et des archives historiques ;
2. les stocke en **Delta Lake** sur un stockage S3 (SeaweedFS) selon un **médaillon Bronze / Silver / Gold** ;
3. contrôle la qualité avec **Great Expectations** à l'entrée de Silver ;
4. suit une **architecture Lambda** (speed + batch, réconciliés dans Gold) ;
5. expose un **cube Spark SQL** et des vues via **Trino** ;
6. entraîne un modèle **Spark MLlib** qui prédit un **choc de volatilité à 15 min**, suivi dans **MLflow** ;
7. orchestre tout dans **Airflow** ;
8. restitue dans **Superset** (métier) et **Grafana** (temps réel) ;
9. assure **gouvernance, sécurité, RGPD** (OpenMetadata, pseudonymisation, crypto-shredding) ;
10. garantit une **traçabilité complète** (exigence → code → test, lignage, ligne à ligne, modèles, audit).

Question métier : *« Quels actifs (crypto ou or) vont subir un choc de volatilité dans les 15 prochaines
minutes, et quels clients y sont trop exposés ? »*

---

## 1. Règles de travail de l'agent (non négociables)

1. **Travaille par phases** (section 9). Une phase = une branche `phase-N-nom` + un commit par tâche, message
   au format `[EX-xx] verbe + objet` (EX-xx = ID d'exigence, section 10). Ne commence pas une phase tant que
   les critères d'acceptation de la précédente ne passent pas.
2. **Tiens `TRACEABILITY.md` à jour** à chaque commit : pour chaque exigence EX-xx, les fichiers, le test, le statut
   (`TODO` / `EN COURS` / `OK`) et le commit.
3. **Une seule implémentation de la logique métier** : tout calcul vit dans `cryptopulse/transforms/` (fonctions
   pures `DataFrame -> DataFrame`) et est appelé à la fois par les jobs streaming (`foreachBatch`) et batch.
   Jamais de copier-coller de logique entre les deux chemins.
4. **Aucun secret dans Git.** Tout passe par `.env` (ignoré). Fournis `.env.example` avec des valeurs factices.
5. **Tout est testable** : `make test` lance ruff + pytest (unitaires sur Spark local) ; `make itest` lance les
   tests d'intégration contre le compose démarré.
6. **Pas d'invention de données de marché.** Seules les données clients sont synthétiques (Faker). Les données de marché
   viennent des URLs de la section 4.
7. **Avant toute ingestion**, exécute `python scripts/test_sources.py` (fourni) et n'utilise que les URLs marquées OK.
   Si un WebSocket est KO, bascule sur la variante REST en polling (1 à 2 s) — c'est prévu pour chaque source.
8. **Documente en français** (README, docstrings des modules publics, rapport). Code et noms de tables en anglais.
9. Si une exigence est ambiguë ou bloquante, écris la question dans `OPEN_QUESTIONS.md`, choisis l'option la plus
   simple qui respecte le cahier des charges, note ton choix, et continue.
10. **Validation humaine à chaque phase (porte bloquante).** À la fin de chaque phase, l'agent s'arrête, présente
    les preuves (sorties des commandes d'acceptation de la section 9, `TRACEABILITY.md` à jour) et attend la
    validation écrite d'un membre du trinôme. Le valideur consigne sa décision dans `VALIDATIONS.md`
    (phase, date, nom, critères vérifiés, décision `VALIDÉE` / `À REPRENDRE`, remarques). L'agent ne crée pas la
    branche de la phase suivante tant que la phase courante n'est pas `VALIDÉE` dans ce fichier.

---

## 2. Stack imposée et versions

Versions vérifiées le 6 décembre 2026. **Épingle exactement ces versions** (pas de tag `latest`) dans
`docker-compose.yml`, `pyproject.toml` et `conf/spark-defaults.conf`, et recopie ce tableau dans `README.md`.
Règle : dernière version stable **compatible avec les autres**, pas la plus récente à tout prix.

| Rôle | Outil | Version épinglée | Image / artefact | Raison |
|---|---|---|---|---|
| Traitement | Apache Spark | **4.2.1** | `apache/spark:4.2.1` (Scala 2.13, Java 17, Python 3 — vérifier le tag exact `-scala2.13-java17-python3-ubuntu`) | Spark 4.3.0 existe mais Delta ne le supporte pas encore |
| Lakehouse | Delta Lake | **4.4.1** | Maven `io.delta:delta-spark_4.2_2.13:4.4.1` ; pip `delta-spark==4.4.1` | Construit pour Spark 4.2.0 (suffixe de version Spark dans l'artefact) |
| Connecteur Kafka Spark | spark-sql-kafka | **4.2.1** | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1` | Même version que Spark |
| Bus d'événements | Apache Kafka (KRaft, 1 broker) | **4.4.0** | `apache/kafka:4.4.0` | KRaft seul (ZooKeeper supprimé en 4.0) |
| Schémas | Confluent Schema Registry | **8.x** | `confluentinc/cp-schema-registry:8.x` → **fige le numéro exact en P0** | Ligne alignée sur Kafka 4.x |
| CDC | Kafka Connect + Debezium PostgreSQL | **3.7.x.Final** | `quay.io/debezium/connect:3.7` (dernier correctif) | Dernière ligne stable |
| Polling REST | Apache NiFi | **2.13.0** | `apache/nifi:2.13.0` | NiFi Registry déprécié → flux JSON versionnés dans Git |
| WebSocket → Kafka | Service `ws-gateway` | Python **3.12** | `websockets`, `confluent-kafka`, `prometheus-client` (dernières versions, épinglées dans `requirements.txt`) | — |
| Base clients + serving + métastores | PostgreSQL | **17** | `postgres:17` (`wal_level=logical`) | Max supporté par Airflow 3 |
| Stockage objet S3 | **SeaweedFS** (remplace MinIO) | **4.48+** | `chrislusf/seaweedfs:4.48` (ou plus récent), mode `server -s3` | MinIO open source archivé (avril 2026), images retirées de Docker Hub (sept. 2026). Plan B : RustFS 1.0 |
| Catalogue tables | Hive Metastore standalone | **4.2.0** | `apache/hive:standalone-metastore-4.2.0` (backend PostgreSQL) | Partagé Spark + Trino |
| SQL de restitution | Trino (connecteur `delta_lake`) | **484** | `trinodb/trino:484` | — |
| Qualité | Great Expectations (GX Core) | **1.25.0** | `great-expectations==1.25.0` | Spark 4 + mode ANSI supportés depuis 1.19 |
| ML | Spark MLlib + MLflow | **3.18.0** | `mlflow==3.18.0` (backend Postgres, artefacts S3 SeaweedFS) | Registre par **alias** (les stages sont abandonnés) |
| Orchestration | Apache Airflow | **3.4.0** | `apache/airflow:3.4.0`, LocalExecutor ; providers `apache-spark`, `openlineage`, `postgres` | Airflow 2 en fin de vie (22 avril 2026) |
| BI | Apache Superset | **6.1.0** | `apache/superset:6.1.0` + driver `trino` | 7.0 encore en RC |
| Monitoring | Grafana / Prometheus | **13.3.2** / **3.15.1** | `grafana/grafana:13.3.2`, `prom/prometheus:v3.15.1`, Pushgateway et Kafka Exporter (dernières stables, épinglées) | — |
| Catalogue / lignage | OpenMetadata | **2.1.x** | serveur 2.1.x ; `openmetadata-ingestion==2.1.0.1` (**pas** 2.1.0.0, paquet défectueux) | — |
| Lignage Spark | OpenLineage | **1.55.0** | `io.openlineage:openlineage-spark_2.13:1.55.0` | Spark 4.2 validé depuis 1.54 ; le jar `_2.12` ne se charge pas sous Spark 4 |
| Runtimes | Python / Java | **3.12** / **17** | — | Communs à Spark 4.2, Airflow 3.4, GX, OpenLineage |

### 2.1 Pièges Spark 4 / Airflow 3 à traiter dès P0

1. **ANSI activé par défaut** (`spark.sql.ansi.enabled=true`) : un `CAST` invalide lève une erreur. Dans
   `cryptopulse/transforms/silver.py`, utilise `try_cast` / `try_to_timestamp` ; une valeur `null` issue d'un
   try_cast fait échouer la règle GE correspondante → quarantaine. Ne désactive pas ANSI.
2. **Scala 2.13 partout** : tous les jars en `_2.13`. Java 17 minimum.
3. **S3A** : `hadoop-aws` doit avoir **exactement** la version du Hadoop embarqué dans Spark 4.2.1 (lis-la dans
   `$SPARK_HOME/jars/hadoop-client-api-*.jar`), avec l'`aws-java-sdk-bundle`/SDK v2 correspondant.
   Réglages SeaweedFS : `fs.s3a.endpoint=http://seaweedfs:8333`, `fs.s3a.path.style.access=true`,
   `fs.s3a.connection.ssl.enabled=false`.
4. **Hive Metastore 4** : test de P0 = créer une table Delta depuis Spark puis la lire depuis Trino. En cas d'échec
   de connexion, régler `spark.sql.hive.metastore.version` / `spark.sql.hive.metastore.jars` selon la doc
   Spark 4.2 ; documente le réglage retenu dans `OPEN_QUESTIONS.md`.
5. **Delta lu par Trino** : n'active pas de fonctionnalité de table Delta que Trino 484 ne lit pas (vérifie avec
   le test ci-dessus après chaque `ALTER TABLE ... SET TBLPROPERTIES`).
6. **Airflow 3** : services `airflow-apiserver` (remplace webserver), `airflow-scheduler`, `airflow-dag-processor`
   (et `airflow-triggerer` si besoin) ; imports via `airflow.sdk` ; paramètre `schedule=` ; **pas de `sla=`**
   (supprimé) → utilise les **Deadline Alerts** ; pas de `execution_date` → `logical_date` / `ds`.
7. **MLflow 3** : `mlflow.spark.log_model`, registre via `set_registered_model_alias(name, "champion", version)`,
   chargement `models:/vol_shock_classifier@champion`.

Profils Docker Compose (pour tenir en mémoire) :
- `core` : kafka, schema-registry, connect, nifi, ws-gateway, order-simulator, postgres, seaweedfs, s3-init (création des buckets `bronze`, `silver`, `gold`, `ops`, `mlflow`, `checkpoints`), spark-master, spark-worker, hive-metastore
- `ml` : mlflow
- `orchestration` : airflow-init, airflow-apiserver, airflow-scheduler, airflow-dag-processor
- `bi` : trino, superset, grafana, prometheus, pushgateway, kafka-exporter
- `gov` : openmetadata-server, openmetadata-db, openmetadata-opensearch, openmetadata-ingestion

`make up` = `core ml orchestration bi` ; `make up-all` ajoute `gov`.

---

## 3. Arborescence cible du dépôt

```
cryptopulse/
├── CAHIER_DES_CHARGES.md                      # ce brief
├── README.md                      # démarrage, architecture, démo, ports
├── TRACEABILITY.md                # matrice exigences ↔ code ↔ tests ↔ commits (tenue à jour)
├── OPEN_QUESTIONS.md
├── Makefile                       # up, up-all, down, status, versions, test, itest, backfill, demo, clean
├── docker-compose.yml
├── .env.example
├── conf/
│   ├── spark-defaults.conf        # Delta, S3A SeaweedFS, Hive metastore, OpenLineage listener
│   ├── trino/                     # catalog delta.properties, access-control rules.json
│   └── hive/
├── ingestion/
│   ├── ws_gateway/                # producer WebSocket → Kafka (un module par plateforme)
│   │   ├── main.py  binance.py  coinbase.py  kraken.py  mempool.py  envelope.py  metrics.py
│   │   └── Dockerfile
│   ├── rest_fallback/             # polling REST → Kafka (plan B si WS bloqué)
│   └── order_simulator/           # génère clients/ordres/positions Faker dans PostgreSQL
├── connect/debezium-clients.json  # config connecteur CDC
├── nifi/flows/rest_polling.json   # gold-api, fear&greed, open interest
├── postgres/init/                 # schémas clients, serving, vault, rgpd_requests
├── cryptopulse/                   # librairie partagée (pip install -e .)
│   ├── config.py  schemas.py  envelope.py  lineage.py  audit.py
│   ├── transforms/                # bronze.py silver.py gold_market.py gold_cross_asset.py gold_risk.py indicators.py
│   ├── quality.py                 # exécution GE + quarantaine + ops.dq_results
│   └── privacy.py                 # HMAC pseudonymes, AES-GCM, crypto-shredding
├── spark/
│   ├── jobs/                      # bronze_stream.py silver_stream.py gold_stream.py scoring_stream.py
│   │                              # bronze_batch.py silver_batch.py gold_batch.py gold_reconcile.py cube.py
│   └── sql/cube_market_daily.sql  + vues Trino
├── quality/expectations/          # suites GE (JSON) par table Silver
├── ml/  features.py train.py evaluate.py promote.py anomalies.py
├── airflow/dags/  cryptopulse_end_to_end.py  streaming_supervisor.py  backfill_history.py
├── superset/dashboards/           # exports ZIP des 4 tableaux de bord
├── grafana/provisioning/          # datasources + dashboards JSON + alertes
├── prometheus/prometheus.yml
├── governance/
│   ├── openmetadata/              # workflows d'ingestion YAML, glossaire, tags
│   └── rgpd/                      # registre_traitements.md, aipd.md, erasure.py
├── security/                      # identités S3 SeaweedFS (s3.json), règles Trino
├── scripts/  test_sources.py  download_history.py  dukascopy_bi5.py  inject_bad_event.py
├── tests/  unit/  integration/
└── docs/  architecture.md  pipeline.md  rapport/  soutenance/
```

---

## 4. Sources de données (URLs)

Statut : ✅ = vérifié le 1er décembre 2026 ; ⏳ = à valider par `scripts/test_sources.py` sur la machine cible.

### 4.1 Temps réel (speed layer)

| Source | Topic Kafka | URL principale | Plan B (REST polling) |
|---|---|---|---|
| Binance spot trades BTC/ETH/SOL | `raw.crypto.trades` | ⏳ `wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade` (variantes : port 443, `wss://data-stream.binance.vision/stream?...`) | ✅ `https://data-api.binance.vision/api/v3/trades?symbol=BTCUSDT&limit=100` |
| Binance spot carnet (best bid/ask) | `raw.crypto.book` | ⏳ `...stream?streams=btcusdt@bookTicker/ethusdt@bookTicker` | ✅ `https://data-api.binance.vision/api/v3/ticker/bookTicker?symbol=BTCUSDT` |
| Binance futures mark price + funding | `raw.crypto.funding` | ⏳ `wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/ethusdt@markPrice@1s` | ⏳ `https://fapi.binance.com/fapi/v1/premiumIndex?symbol=BTCUSDT` |
| Binance liquidations (tous symboles) | `raw.crypto.liquidations` | ⏳ `wss://fstream.binance.com/market/stream?streams=!forceOrder@arr` | aucun (flux en rafales) |
| Binance open interest | `raw.crypto.oi` | NiFi 10 s : ⏳ `https://fapi.binance.com/fapi/v1/openInterest?symbol=BTCUSDT` | — |
| Coinbase trades | `raw.crypto.trades` | ⏳ `wss://ws-feed.exchange.coinbase.com` + `{"type":"subscribe","product_ids":["BTC-USD","ETH-USD","PAXG-USD"],"channels":["matches"]}` | ✅ `https://api.exchange.coinbase.com/products/BTC-USD/ticker` |
| Kraken trades | `raw.crypto.trades` | ⏳ `wss://ws.kraken.com/v2` + `{"method":"subscribe","params":{"channel":"trade","symbol":["BTC/USD","PAXG/USD"]}}` | ✅ `https://api.kraken.com/0/public/Ticker?pair=XBTUSD,PAXGUSD` |
| Bitcoin on-chain | `raw.onchain.btc` | ⏳ `wss://mempool.space/api/v1/ws` + `{"action":"want","data":["blocks","stats","mempool-blocks"]}` | ✅ `https://mempool.space/api/v1/fees/recommended` |
| **Or** perpétuel XAUUSDT (+ argent XAGUSDT) | `raw.gold.perp` | ⏳ `wss://fstream.binance.com/market/stream?streams=xauusdt@markPrice@1s/xauusdt@aggTrade/xagusdt@aggTrade` | ⏳ `https://fapi.binance.com/fapi/v1/premiumIndex?symbol=XAUUSDT` |
| **Or** jeton PAXG | `raw.gold.token` | ⏳ `wss://stream.binance.com:9443/stream?streams=paxgusdt@trade/paxgusdt@bookTicker` | ✅ `https://data-api.binance.vision/api/v3/klines?symbol=PAXGUSDT&interval=1m&limit=5`, ✅ `https://api.exchange.coinbase.com/products/PAXG-USD/ticker` |
| **Or** spot XAU / XAG | `raw.gold.spot` | NiFi 30 s : ✅ `https://api.gold-api.com/price/XAU`, `https://api.gold-api.com/price/XAG` (sans clé, cache 30 s) | — |
| Sentiment Fear & Greed | `raw.sentiment` | NiFi 1 h : ✅ `https://api.alternative.me/fng/?limit=1` | — |
| Clients / ordres / positions | `cdc.public.clients`, `cdc.public.orders`, `cdc.public.positions` | Debezium sur PostgreSQL `cryptopulse_invest` | — |

### 4.2 Historique (batch layer)

| Source | URL modèle (boucler sur les dates) | Statut |
|---|---|---|
| Trades spot mensuels | `https://data.binance.vision/data/spot/monthly/trades/{SYM}/{SYM}-trades-{YYYY}-{MM}.zip` (+ `.CHECKSUM`) | ✅ BTCUSDT jusqu'à 2026-10 |
| Trades spot quotidiens | `https://data.binance.vision/data/spot/daily/trades/{SYM}/{SYM}-trades-{YYYY-MM-DD}.zip` | ⏳ |
| Klines 1 min | `https://data.binance.vision/data/spot/monthly/klines/{SYM}/1m/{SYM}-1m-{YYYY}-{MM}.zip` | ⏳ |
| Funding rate | `https://data.binance.vision/data/futures/um/monthly/fundingRate/{SYM}/{SYM}-fundingRate-{YYYY}-{MM}.zip` | ⏳ |
| Metrics (OI, long/short) | `https://data.binance.vision/data/futures/um/daily/metrics/{SYM}/{SYM}-metrics-{YYYY-MM-DD}.zip` | ⏳ |
| **Or** PAXG trades | `https://data.binance.vision/data/spot/monthly/trades/PAXGUSDT/PAXGUSDT-trades-{YYYY}-{MM}.zip` | ✅ 2020-08 → 2026-10 |
| **Or** XAUUSDT klines 1 min | `https://data.binance.vision/data/futures/um/daily/klines/XAUUSDT/1m/XAUUSDT-1m-{YYYY-MM-DD}.zip` | ✅ jusqu'au 2026-11-29 (perp lancé en janvier 2026) |
| **Or** ticks XAU/USD Dukascopy | `https://datafeed.dukascopy.com/datafeed/XAUUSD/{YYYY}/{MM0}/{DD}/{HH}h_ticks.bi5` — **MM0 = mois − 1 (00 à 11)** ; fichier LZMA, lignes de 20 octets big-endian `>3i2f` = (ms depuis l'heure, ask×1000, bid×1000, ask_vol, bid_vol) | ⏳ |
| Fear & Greed complet | `https://api.alternative.me/fng/?limit=0&format=csv` | ✅ |
| Lister les fichiers Binance | `https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?delimiter=/&prefix=data/spot/monthly/trades/{SYM}/` (XML S3) | ✅ |

Remarques :
- Les prix Dukascopy XAU sont stockés ×1000 (point décimal à 3 chiffres) : **diviser par 1000**, et vérifier contre `gold-api` (écart < 1 %) dans un test.
- L'or spot ne cote pas du vendredi soir au dimanche soir : ces trous sont normaux (flag `market_closed`).
- Volumes cibles du backfill : 12 mois BTCUSDT + ETHUSDT + PAXGUSDT (trades) + 3 ans XAUUSD Dukascopy.
- Le script `scripts/download_history.py` télécharge en parallèle (8 workers), vérifie le SHA-256, est **idempotent** (ne retélécharge pas un fichier déjà valide) et écrit un manifeste `ops.batch_manifest`.

---

## 5. Contrats de données

### 5.1 Enveloppe Kafka commune (JSON, enregistrée dans le Schema Registry)

```json
{
  "event_id": "sha1(source|symbol|native_id)",
  "source": "binance|binance_futures|coinbase|kraken|mempool|gold_api|alternative_me|postgres",
  "source_type": "ws|rest|cdc|file",
  "asset_class": "crypto|gold|silver|sentiment|onchain|client",
  "symbol": "BTCUSDT",
  "event_type": "trade|book|mark_price|liquidation|open_interest|spot|fng|block|stats|cdc",
  "event_ts": 1764590000123,
  "ingest_ts": 1764590000456,
  "payload": { "...message brut de la source, intact..." }
}
```
Clé Kafka = `symbol`. Rétention 7 jours. 3 partitions par topic.
Symboles normalisés : `BTCUSDT` (Binance), `BTC-USD` → `BTCUSD`, `BTC/USD` → `BTCUSD` ; colonne `exchange` séparée.

### 5.2 Colonnes techniques obligatoires (traçabilité ligne à ligne)

| Colonne | Bronze | Silver | Gold |
|---|---|---|---|
| `event_id` | ✓ | ✓ | — |
| `_source`, `_source_type` | ✓ | ✓ | ✓ (si pertinent) |
| `_kafka_topic`, `_kafka_partition`, `_kafka_offset` | ✓ speed | ✓ speed | — |
| `_source_file`, `_file_checksum` | ✓ batch | ✓ batch | — |
| `_ingest_ts`, `_bronze_ts`, `_silver_ts`, `_gold_ts` | selon couche | | |
| `_pipeline_run_id` | ✓ | ✓ | ✓ |
| `_dq_suite_version` | — | ✓ | — |
| `layer_source` (`speed`/`batch`) | — | — | ✓ |

### 5.3 Tables

**Bronze** (append-only, partition `ingest_date`, `_source`) : `bronze.market_events`, `bronze.cdc_events`,
`bronze.batch_binance_trades`, `bronze.batch_binance_klines`, `bronze.batch_binance_metrics`, `bronze.batch_dukascopy_ticks`, `bronze.batch_fng`.

**Silver** (typé, UTC, dédupliqué sur `event_id`) :
- `silver.trades(exchange, symbol, asset_class, trade_id, price, qty, quote_qty, side, event_ts, ...)`
- `silver.book_ticks(exchange, symbol, bid, bid_qty, ask, ask_qty, event_ts)`
- `silver.funding(symbol, mark_price, index_price, funding_rate, next_funding_ts, event_ts)`
- `silver.liquidations(symbol, side, price, qty, quote_qty, event_ts)`
- `silver.open_interest(symbol, oi, event_ts)`
- `silver.gold_spot(symbol ∈ {XAU, XAG}, price, source ∈ {gold_api, dukascopy}, bid, ask, event_ts, market_closed)`
- `silver.sentiment(fng_value, fng_class, day)` ; `silver.onchain_btc(...)`
- `silver.clients(client_pseudo_id, country, age_band, risk_profile, created_at)` — **aucune PII en clair**
- `silver.orders`, `silver.positions` (rattachés à `client_pseudo_id`)
- `silver.quarantine(table_name, event_id, raw, failed_rules, _dq_suite_version, _quarantine_ts)`

**Gold** :
- `gold.ohlcv_1m(symbol, exchange, asset_class, minute, open, high, low, close, volume, quote_volume, trades, vwap, taker_buy_ratio, layer_source)`
- `gold.indicators_1m` (rsi_14, macd, macd_signal, bb_upper, bb_lower, bb_pctb, atr_14, rv_5, rv_15, rv_60)
- `gold.cross_asset_1m` (btc_xau_ratio, btc_xau_corr_24h, paxg_premium_vs_spot, xauusdt_premium_vs_spot, btc_premium_coinbase, btc_premium_kraken, gold_market_closed)
- `gold.liquidations_1m` (long_liq_usd, short_liq_usd, liq_zscore, cascade_flag)
- `gold.features_vol_shock` (une ligne par symbole × minute, features + `label`)
- `gold.predictions_vol_shock(symbol, minute, proba, alert_level, model_version, mlflow_run_id, _gold_ts)`
- `gold.anomalies(symbol, minute, cluster, distance, is_anomaly)`
- `gold.client_risk(client_pseudo_id, day, exposure_by_asset, var_95_1d, rank)`
- `gold.cube_market_daily` (voir 7.1)
- `gold.reconciliation_report(day, symbol, minutes_compared, close_mae, volume_diff_pct, trades_diff_pct, missing_minutes_speed)`

**Ops** : `ops.dq_results`, `ops.pipeline_runs`, `ops.batch_manifest`, `ops.rgpd_audit`.
**Serving (PostgreSQL, 24 h glissantes, pour Grafana)** : `serving.live_prices`, `serving.live_predictions`, `serving.live_liquidations`, `serving.live_premiums`.

---

## 6. Pipeline détaillé (ce que chaque job doit faire)

1. **ws-gateway** : une coroutine par plateforme ; reconnexion avec backoff exponentiel (1 s → 30 s) ; ping/pong ;
   enveloppe (5.1) ; production Kafka avec `acks=all`, idempotence activée ; métriques Prometheus
   (`events_total{source}`, `ws_reconnects_total{source}`, `last_event_age_seconds{source}`) sur `:8000/metrics`.
   Flag `USE_REST_FALLBACK=true` par source pour basculer vers `ingestion/rest_fallback`.
2. **NiFi** : `InvokeHTTP` → `JoltTransformJSON` (enveloppe) → `PublishKafka` ; flux exporté en JSON versionné.
3. **Debezium** : connecteur `pgoutput`, tables `clients, orders, positions`, topic prefix `cdc`, snapshot initial.
   L'`order_simulator` génère 50 000 clients au premier démarrage puis ~20 ordres/s.
4. **bronze_stream.py** : `readStream` Kafka `subscribePattern=raw\..*|cdc\..*`, `startingOffsets=earliest` à la
   première exécution ; écriture Delta append ; checkpoint sur S3 (bucket `checkpoints`) ; trigger 5 s. Les colonnes PII des événements CDC
   `clients` sont chiffrées (AES-GCM, clé par client dans `vault.client_keys`) **avant** écriture.
5. **silver_stream.py** (`foreachBatch`) : parse par `event_type` → appelle `cryptopulse.transforms.silver.*` →
   `cryptopulse.quality.validate(df, suite)` → lignes OK : `MERGE` sur `event_id` ; lignes KO : `silver.quarantine`.
   Watermark 10 min sur `event_ts`.
6. **gold_stream.py** (`foreachBatch`, trigger 30 s) : recalcule les minutes touchées (fenêtre 1 min + 60 min de
   contexte pour les indicateurs) via `cryptopulse.transforms.gold_*`, `MERGE` dans Gold avec `layer_source='speed'`,
   et upsert des 24 h glissantes dans `serving.*`.
7. **scoring_stream.py** : charge `models:/vol_shock_classifier@champion` au démarrage ; à chaque minute close,
   construit les features de la dernière minute (même code que `ml/features.py`), prédit, écrit
   `gold.predictions_vol_shock` + `serving.live_predictions`. `alert_level` = vert < 0,4 ≤ orange < 0,7 ≤ rouge.
8. **bronze_batch.py / silver_batch.py / gold_batch.py** : mêmes fonctions `transforms`, source = fichiers.
9. **gold_reconcile.py** : pour le jour `ds`, compare speed vs batch dans `gold.ohlcv_1m`, écrit le rapport,
   puis `MERGE` : les lignes batch remplacent les lignes speed.
10. **cube.py** + `sql/cube_market_daily.sql` : `GROUP BY CUBE(asset_class, symbol, exchange, market_session), date`
    + `GROUPING_ID()`. `market_session` : Asie 00–08 UTC, Europe 08–13, US 13–21, Nuit 21–24, Week-end.
11. **gold_risk** : VaR 95 % 1 jour par client par simulation historique (250 derniers rendements journaliers
    par actif × positions du client), top 20.

### Règles Great Expectations minimales (une suite par table Silver)

- `trades` : `price > 0`, `qty > 0`, `event_ts` non nul et ≤ now + 5 s, `symbol` dans la liste autorisée,
  `exchange` dans {binance, coinbase, kraken}, rendement absolu 1 s < 20 %, `event_id` unique dans le batch.
- `gold_spot` : `price` entre 500 et 20 000 USD (XAU), entre 5 et 500 (XAG) ; écart vs dernière valeur < 5 %.
- `liquidations` : `side` ∈ {BUY, SELL}, `qty > 0`.
- `clients` : `client_pseudo_id` au format hex 64 ; **aucune** colonne nommée email/phone/name/birth_date.
- Seuil d'échec du DAG : quarantaine > 5 % d'un lot batch.

---

## 7. Analytics, ML, restitution

### 7.1 Cube et vues
Mesures du cube : `quote_volume_usd`, `trades`, `return_pct`, `realized_vol`, `liq_usd`, `shock_alerts`, `anomalies`.
Vues Trino : `v_btc_vs_gold`, `v_top_risky_clients`, `v_model_performance`, `v_reconciliation`.

### 7.2 Modèle principal
- Label : vol réalisée (écart-type des log-rendements 1 min) sur ]t, t+15] > p95 de cette mesure sur [t-7 j, t], par symbole.
- Features : voir tableau de la section 5.2 du doc (rendements, volatilité, momentum, microstructure, dérivés,
  multi-plateformes, **crypto × or**, contexte). Toutes calculées avec des fenêtres **passées uniquement**.
- Pipeline MLlib : `Imputer` → `StringIndexer(symbol, asset_class)` → `VectorAssembler` → `StandardScaler` → modèle.
- Split chronologique 70/15/15 avec trou de 15 min ; `weightCol` pour le déséquilibre.
- Modèles : baseline règle, `LogisticRegression`, `RandomForestClassifier`, `GBTClassifier` ; `TrainValidationSplit`
  (grille GBT : `maxDepth` {4,6}, `maxIter` {50,100}, `stepSize` {0.05,0.1}).
- Métriques test : AUC-PR (principale), AUC-ROC, F1, précision/rappel, matrice de confusion, % de chocs annoncés ≥ 5 min avant.
- Ablation : même GBT **sans** les features or → logguer le delta d'AUC-PR (argument clé du rapport).
- Promotion : alias `champion` si AUC-PR > champion actuel ET > baseline.
- MLflow : params, métriques, features, `delta_version` de `gold.features_vol_shock`, `git_commit`, courbes PR/ROC, importance des features.

### 7.3 Modèle secondaire
`KMeans` (k ∈ [4,10] par silhouette) sur rendement 5 min, volume relatif, trades relatifs, prime inter-plateformes ;
anomalie si distance > p99.

### 7.4 Superset (4 tableaux de bord, exportés en ZIP)
Marchés crypto et or · Or numérique ? · Risque clients · Qualité du modèle.

### 7.5 Grafana (provisionné en code)
Panneaux métier (PostgreSQL `serving.*`, refresh 5 s) et techniques (Prometheus). Alertes : source muette > 60 s
(or : jours ouvrés seulement), lag Kafka > 10 000, quarantaine > 1 %, proba de choc > 0,7.

---

## 8. Orchestration, gouvernance, sécurité

### 8.1 Airflow
- `cryptopulse_end_to_end` (02:15 UTC quotidien, `catchup=True` pour le backfill) — TaskGroups :
  `check_sources` → `batch_bronze` → `silver` → `gold` → `ml` (train le dimanche ou si `dag_run.conf.train=true` ;
  `BranchPythonOperator` evaluate_vs_champion) → `serve` → `governance`.
- `streaming_supervisor` (*/10 min) : vérifie les 4 requêtes streaming et ws-gateway, relance si besoin.
- `backfill_history` (manuel, conf `{"months": 12, "symbols": [...]}`).
- `retries=3`, `retry_delay=5min`, Deadline Alert 2 h (Airflow 3, `sla=` n'existe plus), callback d'échec vers webhook Grafana. Provider OpenLineage activé.

### 8.2 RGPD
- Pseudonyme : `HMAC-SHA256(PSEUDO_SECRET, client_id)` (hex 64).
- PII (nom, e-mail, téléphone, date de naissance) chiffrées AES-GCM par client dès Bronze ; jamais en Silver/Gold.
- Date de naissance → `age_band` (tranches de 10 ans).
- Effacement : table `rgpd_requests` → tâche `process_rgpd_requests` : supprime la clé (crypto-shredding),
  `DELETE` Silver/Gold, `VACUUM RETAIN 168 HOURS`, ligne dans `ops.rgpd_audit`. Test d'intégration obligatoire.
- Documents : `governance/rgpd/registre_traitements.md`, `governance/rgpd/aipd.md`.

### 8.3 Sécurité
Identités S3 SeaweedFS par couche (`ingest`, `etl`, `analyst`, droits par bucket dans `security/s3.json`) ; règles d'accès Trino (`analyst` : lecture `gold` seulement,
refus sur `silver.clients` et `vault`) ; rôles Superset ; RBAC Airflow ; secrets dans `.env`.

### 8.4 OpenMetadata
Ingestion des métadonnées : Kafka, Trino, PostgreSQL, Airflow, MLflow, Superset. Lignage via OpenLineage.
Tags `PII.Sensitive`, `Tier.Gold`, `Domain.Market` / `Domain.Client` ; glossaire métier ; propriétaire par table ;
résultats GE poussés en Data Quality.

---

## 9. Phases d'exécution et critères d'acceptation

| Phase | Contenu | Critères d'acceptation (commandes à faire passer) |
|---|---|---|
| **P0 Socle** | Arborescence, Makefile, compose `core` avec les versions épinglées (section 2), `.env.example`, `pyproject.toml`, CI locale, réglages Spark 4 (section 2.1) | `make up` démarre `core` ; `make status` = tous `healthy` ; `make test` vert ; `make itest -k smoke` : Spark 4.2.1 écrit une table Delta 4.4.1 sur SeaweedFS, Trino 484 la relit ; `make versions` affiche les versions réelles de chaque service et elles correspondent à la section 2 |
| **P1 Sources** | `scripts/test_sources.py`, `ws-gateway`, `rest_fallback`, flux NiFi, Debezium + simulateur | `python scripts/test_sources.py` ≥ 80 % OK ; `make itest -k topics` : chaque topic `raw.*` et `cdc.*` reçoit > 0 message en 60 s |
| **P2 Bronze** | `bronze_stream.py`, `bronze_batch.py`, `download_history.py`, décodeur `.bi5` | Nombre de lignes Bronze = offsets consommés ; 1 mois d'archives chargé ; checksums vérifiés ; test Dukascopy vs gold-api < 1 % |
| **P3 Silver + qualité** | transforms silver, suites GE, quarantaine, `ops.dq_results` | `scripts/inject_bad_event.py` → la ligne arrive dans `silver.quarantine` en < 30 s ; aucune PII dans `silver.clients` (test) |
| **P4 Gold + Lambda** | OHLCV, indicateurs, cross-asset, liquidations, VaR, réconciliation, cube | `test_speed_batch_same_logic.py` vert ; `gold.reconciliation_report` rempli pour J-1 ; cube avec `GROUPING_ID` |
| **P5 ML** | features, 4 modèles, KMeans, MLflow, promotion, scoring streaming | `test_no_label_leakage.py` vert ; run MLflow complet ; GBT AUC-PR > baseline (sinon documenter) ; `gold.predictions_vol_shock` alimentée chaque minute |
| **P6 Orchestration** | 3 DAG, OpenLineage | `test_dag_integrity.py` vert ; `airflow dags test cryptopulse_end_to_end <J-1>` succès |
| **P7 Restitution** | Trino, Superset (4 dashboards), Grafana (provisioning + alertes), Prometheus | Les 4 dashboards s'importent ; Grafana affiche les données live sans action manuelle |
| **P8 Gouvernance** | OpenMetadata, RGPD, sécurité | Lignage visible de `raw.crypto.trades` à un dashboard ; `test_right_to_erasure.py` vert ; `test_analyst_cannot_read_pii.py` vert |
| **P9 Livrables** | README, `docs/architecture.md`, `docs/pipeline.md`, rapport, slides, `make demo` | `make demo` exécute le scénario de soutenance de bout en bout ; `TRACEABILITY.md` : toutes les EX-xx en `OK` |

---

## 10. Matrice de traçabilité (à recopier dans `TRACEABILITY.md` et compléter)

| ID | Exigence | Fichiers | Test | Statut | Commit |
|---|---|---|---|---|---|
| EX-01 | Ingestion en flux (Kafka Connect, Debezium, NiFi) | `connect/`, `nifi/`, `ingestion/ws_gateway/` | `tests/integration/test_topics_receive_data.py` | TODO | |
| EX-02 | Au moins une source flux ou CDC | `connect/debezium-clients.json`, `ingestion/order_simulator/` | `test_cdc_roundtrip.py` | TODO | |
| EX-03 | Lakehouse Delta Lake | `conf/spark-defaults.conf`, `spark/jobs/bronze_*.py` | `test_delta_tables_exist.py` | TODO | |
| EX-04 | Médaillon Bronze/Silver/Gold | `spark/jobs/`, `cryptopulse/transforms/` | `test_medallion_counts.py` | TODO | |
| EX-05 | Bronze brut, sans perte, horodaté, source | `spark/jobs/bronze_stream.py` | `test_bronze_no_loss.py` | TODO | |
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
| EX-16 | Sécurité | `security/` | `test_analyst_cannot_read_pii.py` | TODO | |
| EX-17 | RGPD | `governance/rgpd/`, `cryptopulse/privacy.py` | `test_right_to_erasure.py`, `test_no_pii_in_silver.py` | TODO | |
| EX-18 | Docker Compose, README, script de données | `docker-compose.yml`, `README.md`, `scripts/download_history.py` | `make test` | TODO | |
| EX-19 | Traçabilité ligne à ligne | `cryptopulse/lineage.py`, `cryptopulse/audit.py` | `test_technical_columns_present.py` | TODO | |
| EX-20 | Traçabilité modèles | `ml/train.py` | `test_prediction_links_to_run.py` | TODO | |

---

## 11. Livrables finaux attendus

1. Dépôt Git : README (démarrage en 3 commandes, ports, comptes de démo), `docker-compose.yml`, scripts de données.
2. `docs/rapport/` : rapport technique 15–20 pages (problématique, architecture + schéma, justification Lambda et
   limites, choix techniques, résultats ML avec ablation or, gouvernance et RGPD, limites).
3. `docs/soutenance/` : 10–15 diapositives.
4. `make demo` : scénario de 10 min (voir section 9.4 du doc projet).
5. `docs/contributions.md` : qui a fait quoi (rôles A, B, C), cohérent avec l'historique Git.

## 12. Définition de « terminé »

- `make up && make itest && make demo` passent sur une machine propre.
- Toutes les lignes de `TRACEABILITY.md` sont `OK` avec un commit.
- Aucun secret dans l'historique Git (`git log -p | grep -i password` ne renvoie que `.env.example`).
- Le lignage OpenMetadata montre le chemin complet d'au moins une source crypto **et** d'une source or jusqu'à un dashboard.
