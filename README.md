# CryptoPulse — plateforme décisionnelle Big Data (crypto + or)

> *« Quels actifs (crypto ou or) vont subir un choc de volatilité dans les 15 prochaines minutes,
> et quels clients y sont trop exposés ? »*

Plateforme de bout en bout : ingestion en flux (WebSocket, REST, CDC) et historique, lakehouse Delta Lake
en médaillon Bronze / Silver / Gold sur SeaweedFS, qualité Great Expectations, architecture Lambda,
cube Spark SQL, modèle Spark MLlib suivi dans MLflow, orchestration Airflow, restitution Superset et Grafana,
gouvernance OpenMetadata et RGPD.

Le cahier des charges exécutable est [CAHIER_DES_CHARGES.md](CAHIER_DES_CHARGES.md). L'avancement est suivi dans
[TRACEABILITY.md](TRACEABILITY.md) et les validations de phase dans [VALIDATIONS.md](VALIDATIONS.md).

## Démarrage

Prérequis : WSL2 (Ubuntu 24.04) ou Linux avec Python 3.11 ou plus, Docker Desktop / Docker Engine avec **au moins
12 Go de RAM** alloués, et les outils `make` et `python3` :
`sudo apt update && sudo apt install -y make python3-requests python3-yaml python3-websockets`.

```bash
make env      # crée .env avec des mots de passe aléatoires (à lire dans .env pour se connecter)
make deps     # une seule fois : images, client Hive de Spark, paquets Python des jobs, d'Airflow et de MLflow
make up       # démarre core + ml + orchestration + bi, attend qu'ils soient sains
make status   # tous les services doivent être OK
```

Autres commandes : `make versions` (versions réellement exécutées), `make test` (ruff + tests unitaires),
`make itest -k smoke` (tests d'intégration), `make down`, `make clean` (supprime aussi les volumes).

### Premier lancement sur une machine neuve

`make up` démarre une plateforme vide : les tables, le modèle et les tableaux de bord se remplissent avec les
étapes suivantes, à lancer dans l'ordre depuis la racine du dépôt (terminal WSL2 ou Linux).

```bash
# 0. Outils côté hôte (scripts de téléchargement, de déploiement NiFi et de contrôle)
sudo apt update && sudo apt install -y make python3-requests python3-yaml python3-websockets

# 1. Socle (20 à 40 min au premier lancement : construction des images)
make env                                  # .env avec des mots de passe aléatoires
make deps                                 # images, client Hive, paquets Python
make up && make status

# 2. Temps réel : flux NiFi (or spot, sentiment, open interest) et requêtes Spark Structured Streaming
make nifi-flows
make stream                               # Bronze, Silver, scoring (le scoring attend un modèle champion, étape 4)

# 3. Historique (batch layer) : archives Binance / Dukascopy, puis chaîne batch jour par jour
make backfill MONTHS=1
make bronze-batch
for d in $(seq 14 -1 1); do make batch-day DAY=$(date -u -d "-$d day" +%F); done
make views                                # vues Trino utilisées par Superset et l'application

# 4. Modèle : features, entraînement des 4 modèles + ablation or (MLflow), promotion champion, KMeans
make features && make train && make anomalies

# 5. Gouvernance (profil gov, environ 4 Go de mémoire en plus : arrêter Spark si besoin)
make up-all
#   dans http://localhost:8585 : Settings > Bots > ingestion-bot, copier le jeton dans OPENMETADATA_JWT_TOKEN (.env)
make om-ingest
```

Les 4 tableaux de bord Superset sont importés automatiquement au démarrage de Superset, et Grafana est
provisionné en code : ils affichent les données dès que les étapes 2 à 4 ont tourné. L'application web est sur
`http://localhost:8090`. Ensuite, le DAG Airflow `cryptopulse_end_to_end` enchaîne chaque nuit les étapes 3 et 4.

### Arrêt et redémarrage

```bash
make stop      # AVANT d'éteindre le PC : arrêt ordonné (flux Spark → applications → Spark → Kafka, PostgreSQL, SeaweedFS)
make start     # au redémarrage : socle par vagues, flux Spark, puis contrôle de santé (make status)
make restart   # les deux à la suite
```

Quittez Docker Desktop seulement après `make stop`, et n'éteignez pas le PC sur batterie avec Docker lancé : un arrêt
brutal impose à Kafka, PostgreSQL et NiFi une réparation de leurs journaux au démarrage suivant (Q-36, Q-58).

### Conseils Windows / WSL2

- Travaillez dans un terminal Ubuntu (WSL2) : `cd /mnt/c/.../cryptopulse`.
- Allouez la mémoire à WSL2 dans `%UserProfile%\.wslconfig` : `[wsl2]` puis `memory=12GB`, puis `wsl --shutdown`.
- Les images et volumes Docker occupent plusieurs dizaines de Go : placez le disque de Docker Desktop sur un
  disque qui a de la place (*Settings → Resources → Advanced → Disk image location*).

### Démonstration de soutenance

Sur un portable de 16 Go, la démo se fait en deux temps (Q-57) : `make demo-up` (prix en direct, Grafana, Superset,
Trino, application web), puis `make demo-ml` environ 40 min avant (Bronze, Silver, MLflow et scoring ; Superset et
Trino sont arrêtés). `make demo-check` suit l'état, `make demo-bad-event` montre la quarantaine dans Grafana.
Déroulé, scénario et écrans à filmer : [docs/demo.md](docs/demo.md).

## Ports (interfaces web uniquement)

| Service | URL | Profil |
|---|---|---|
| Spark master | http://localhost:8080 | core |
| NiFi | https://localhost:8443/nifi (identifiants `.env`) | core |
| SeaweedFS (master) | http://localhost:9333 | core |
| Trino | http://localhost:8085 | bi |
| Grafana | http://localhost:3000 (compte `admin`, mot de passe `GRAFANA_ADMIN_PASSWORD` du `.env`) | bi |
| Application CryptoPulse | http://localhost:8090 | bi |
| Superset | http://localhost:8088 (compte `admin`, mot de passe `SUPERSET_ADMIN_PASSWORD` du `.env`) | bi |
| OpenMetadata | http://localhost:8585 (catalogue, glossaire, tags, lignage) | gov |
| Airflow | http://localhost:8086 (comptes `admin` et `viewer`, mots de passe générés dans `data/airflow/simple_auth_manager_passwords.json.generated`) | orchestration |

Kafka, PostgreSQL, le Schema Registry, Kafka Connect et le Hive Metastore ne sont joignables que sur le
réseau Docker interne.

## Profils Docker Compose

| Profil | Services | Mémoire indicative |
|---|---|---|
| `core` | kafka, schema-registry, connect, nifi, ws-gateway, order-simulator, postgres, seaweedfs, s3-init, hive-metastore, spark-master, spark-worker | ~8 Go |
| `streaming` | bronze-stream, silver-stream, scoring-stream (avec gold-stream) | 1,5 à 3,5 Go par flux |
| `batch` | bronze-batch | ~2 Go pendant le chargement |
| `ml` | mlflow | ~0,5 Go |
| `orchestration` | airflow-init, airflow-apiserver, airflow-scheduler, airflow-dag-processor | ~2 Go au repos, jusqu'à 6 Go pendant un job Spark |
| `bi` | trino, superset, grafana, prometheus, pushgateway, kafka-exporter, serving-sink, webapp | ~4 Go |
| `gov` | openmetadata-* (phase 8) | ~4 Go |
| `tools` | dev (tests et CI locale) | — |

## Restitution (Trino, Superset, Grafana)

- **Application web** : http://localhost:8090 (`webapp/`). Prix en direct, risque de choc, or et bitcoin, clients exposés,
  et une page « Outils » qui mène à Superset, Grafana, Airflow, MLflow, etc. Elle lit `serving.*` avec un compte en lecture
  seule et garde sur disque une copie des vues Trino, relue toutes les heures : ses pages n'attendent jamais Trino.
- `make views` crée les vues Trino de `spark/sql/views/` (à relancer après les avoir modifiées).
- **Superset** importe ses 4 tableaux de bord à chaque démarrage : Marchés crypto et or, Or numérique ?, Risque clients,
  Qualité du modèle. Leurs définitions sont dans `scripts/build_superset_dashboards.py` (`make superset-zip`).
- **Grafana** charge ses sources, 2 tableaux de bord et 7 alertes depuis `grafana/provisioning/`. Les prix viennent de
  `serving-sink` (Kafka → PostgreSQL, toutes les 5 s, Q-51) ; les prédictions, de `scoring-stream`.
- **Prometheus** collecte ws-gateway, serving-sink, Kafka Exporter et le Pushgateway (jobs Spark, alertes d'Airflow).

## Orchestration (Airflow)

| DAG | Déclenchement | Rôle |
|---|---|---|
| `cryptopulse_end_to_end` | 02:15 UTC chaque jour | sources → Bronze → Silver → Gold réconcilié → cube → ML (le dimanche) → contrôles |
| `streaming_supervisor` | toutes les 10 min | surveille les jobs streaming et `ws-gateway`, demande une relance si besoin |
| `backfill_history` | manuel (`months`, `symbols`) | recharge l'historique |

Tester la chaîne complète sur un jour : `make dag-test DAY=2026-12-20`. Les DAG sont en pause à leur création : activez-les
dans l'interface. Le journal des jobs est dans `ops.pipeline_runs`, le lignage OpenLineage dans `data/airflow/openlineage-*.jsonl`.

## Gouvernance (P8)

- **OpenMetadata** (profil `gov`, ajouté par `make up-all`) : serveur sur `http://localhost:8585`, avec MySQL + OpenSearch en back-end.
  Les workflows d'ingestion de `governance/openmetadata/ingestion/` cataloguent Kafka, Trino, PostgreSQL, Airflow, MLflow et Superset,
  et collectent le lignage OpenLineage de `raw.crypto.trades` jusqu'aux dashboards Superset.
- `make om-ingest` démarre OpenMetadata et lance une ingestion des workflows ; `make gov-status` en donne la santé.
- **Glossaire et tags** (`governance/openmetadata/glossaire.yml`, `tags.yml`) : `choc de volatilité`, `or numérique`, `client à risque`,
  `pseudonymisation` ; tags `PII.Sensitive`, `Tier.Gold/Silver/Bronze`, `Domain.Market/Client`, `Confidential`.
- Règles d'accès Trino (`conf/trino/rules/rules.json`) : `analyst` ne lit que `gold`, refusé sur `silver.clients` et `vault`.
- **RGPD** (`governance/rgpd/`) : registre des traitements, AIPD, et `erasure.py` (crypto-shredding de la clé client, suppression
  Silver/Gold, `VACUUM RETAIN 168 HOURS`, audit dans `ops.rgpd_audit`).

## Stack et versions épinglées

Versions vérifiées le 6 décembre 2026 (source unique : [versions.yaml](versions.yaml)). Règle : dernière version
stable **compatible avec les autres**, pas la plus récente à tout prix.

| Rôle | Outil | Version épinglée | Image / artefact |
|---|---|---|---|
| Traitement | Apache Spark | **4.2.1** | `apache/spark:4.2.1-scala2.13-java17-python3-ubuntu` |
| Lakehouse | Delta Lake | **4.4.1** | `io.delta:delta-spark_4.2_2.13:4.4.1`, `delta-spark==4.4.1` |
| Connecteur Kafka Spark | spark-sql-kafka | **4.2.1** | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1` |
| Bus d'événements | Apache Kafka (KRaft) | **4.4.0** | `apache/kafka:4.4.0` |
| Schémas | Confluent Schema Registry | **8.1.0** | `confluentinc/cp-schema-registry:8.1.0` |
| CDC | Debezium PostgreSQL | **3.7** | `quay.io/debezium/connect:3.7` |
| Polling REST | Apache NiFi | **2.13.0** | `apache/nifi:2.13.0` |
| WebSocket → Kafka | ws-gateway | Python **3.12** | service maison (P1) |
| Base clients / serving / métastores | PostgreSQL | **17** | `postgres:17` (`wal_level=logical`) |
| Stockage objet S3 | SeaweedFS | **4.48** | `chrislusf/seaweedfs:4.48` |
| Catalogue tables | Hive Metastore | **4.2.0** | `apache/hive:standalone-metastore-4.2.0` |
| SQL de restitution | Trino | **484** | `trinodb/trino:484` |
| Qualité | Great Expectations | **1.25.0** | `great-expectations==1.25.0` |
| ML | Spark MLlib + MLflow | **3.18.0** | `mlflow==3.18.0` |
| Orchestration | Apache Airflow | **3.4.0** | paquet `apache-airflow==3.4.0` dans l'image Spark (Q-45) |
| BI | Apache Superset | **6.1.0** | `apache/superset:6.1.0` |
| Monitoring | Grafana / Prometheus | **13.3.2** / **3.15.1** | `grafana/grafana:13.3.2`, `prom/prometheus:v3.15.1` |
| Catalogue / lignage | OpenMetadata | **2.1.x** | `openmetadata-ingestion==2.1.0.1` |
| Lignage Spark | OpenLineage | **1.55.0** | `io.openlineage:openlineage-spark_2.13:1.55.0` |
| Runtimes | Python / Java | **3.12** / **17** | — |

## Arborescence

Voir [CAHIER_DES_CHARGES.md, section 3](CAHIER_DES_CHARGES.md).

## Documentation

- [docs/architecture.md](docs/architecture.md) : architecture, choix techniques, Lambda, médaillon, traçabilité ;
- [docs/pipeline.md](docs/pipeline.md) : chaque job, de la source au tableau de bord ;
- [docs/rapport/rapport_cryptopulse.pdf](docs/rapport/rapport_cryptopulse.pdf) : rapport de projet
  (sources dans `docs/rapport/`, `python docs/rapport/build_rapport.py` pour le régénérer) ;
- [docs/soutenance/soutenance_cryptopulse.pdf](docs/soutenance/soutenance_cryptopulse.pdf) : diapositives de soutenance
  (`docs/soutenance/slides.html`, `python docs/soutenance/build_slides.py` pour les régénérer) ;
- [docs/contributions.md](docs/contributions.md) : qui a fait quoi.

## Avancement

| Phase | Statut |
|---|---|
| P0 Socle → P4 Gold + Lambda | validées |
| P5 ML, P6 Orchestration | validées avec réserves |
| P7 Restitution | validée |
| P8 Gouvernance, P9 Livrables | à faire |

Le détail des décisions est dans [VALIDATIONS.md](VALIDATIONS.md).
