# Questions ouvertes et choix faits

Format : question → option retenue (la plus simple qui respecte le cahier des charges) → statut.

## P0 — Socle

| # | Question | Choix retenu | Statut |
|---|---|---|---|
| Q-01 | Numéro exact du Schema Registry 8.x (« à figer en P0 ») | `confluentinc/cp-schema-registry:8.1.0`. Si `make versions` ou le pull échouent, prendre le dernier correctif 8.x publié et mettre à jour `versions.yaml` + compose. | À confirmer au premier `make up` |
| Q-02 | Debezium « 3.7.x.Final, dernier correctif » | Tag `quay.io/debezium/connect:3.7` (ligne 3.7, suit le dernier correctif). La version exacte exécutée est affichée par `make versions`. | À confirmer |
| Q-03 | Python 3.12 exigé, mais le Python de l'image `apache/spark` dépend de sa distribution de base | Python 3.12 installé par `uv` dans `/opt/venv` de l'image Spark ; `PYSPARK_PYTHON` pointe dessus (driver et exécuteurs identiques). | Choix fait |
| Q-04 | Version de `hadoop-aws` | Lue à la construction dans `hadoop-client-api-*.jar` (`/opt/spark/HADOOP_VERSION`) ; `hadoop-aws` et son SDK AWS sont résolus par Ivy pour cette version exacte. `make versions` contrôle l'égalité. | Choix fait |
| Q-05 | Client Hive de Spark 4.2 vs Hive Metastore 4.2.0 | On part du client Hive intégré (Thrift compatible). Si `make itest -k smoke` échoue à la connexion : régler `spark.sql.hive.metastore.version` / `spark.sql.hive.metastore.jars` (CAHIER_DES_CHARGES.md 2.1.4) et consigner le réglage ici. | À confirmer par le test de fumée |
| Q-06 | Trino est dans le profil `bi`, mais le critère P0 demande que Trino relise la table | `make up` démarre déjà `core ml orchestration bi` : Trino est donc lancé dès P0 (les autres services `bi` arrivent en P7). | Choix fait |
| Q-07 | `ws-gateway` et `order-simulator` sont listés dans le profil `core` | Ils sont développés en P1 : en P0, `core` contient l'infrastructure (Kafka, Schema Registry, Connect, NiFi, PostgreSQL, SeaweedFS, Hive Metastore, Spark). | Choix fait |
| Q-08 | `make itest -k smoke` : `-k` est une option de make (keep-going) | Le Makefile récupère le mot qui suit (`smoke`, `topics`…) comme filtre pytest ; `make itest K=smoke` marche aussi. | Choix fait |
| Q-09 | OpenLineage avant OpenMetadata (P8) | Listener chargé dès P0 avec un transport `file` (`/tmp/openlineage-events.jsonl`) ; bascule vers HTTP OpenMetadata en P8. | Choix fait |
| Q-10 | Identités S3 par couche avant P8 | Le gabarit `security/s3.json.tpl` définit déjà `admin`, `ingest`, `etl`, `analyst`. Spark et Trino utilisent `etl` en P0 ; le cloisonnement fin (Spark par bucket, Trino `analyst`) est fait en P8. | Choix fait |
| Q-11 | Ressources : disque C: presque plein, 16 Go de RAM | Dépôt dans `Projet/cryptopulse` ; disque de Docker Desktop déplacé sur D: (540 Go libres) ; WSL2 limité à 12 Go (`.wslconfig`). | Action humaine requise (voir README) |
| Q-12 | Disque Docker très lent (disque externe) : services qui dépassent leurs délais de santé, builds parallèles de la même image qui se corrompent | `make up` démarre par vagues (`--wait`), `start_period` portés à 300–600 s, Schema Registry `KAFKASTORE_INIT_TIMEOUT_MS=300000`, image Spark construite par le seul `spark-master`. Mesuré le 2026-12-17 : ~45 min pour que le socle soit sain. | Choix fait (contournement) |
