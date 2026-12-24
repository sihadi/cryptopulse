# CryptoPulse — commandes du projet (à lancer depuis WSL2 / Linux / macOS).
#   make up | up-all | stop | start | down | status | versions | test | itest | backfill | demo | clean
# Filtre des tests d'intégration : `make itest -k smoke` (forme du brief) ou `make itest K=smoke`.

SHELL := /bin/bash
DC := docker compose --env-file .env
# Conteneur dev avec les paquets du volume job-deps (Great Expectations, MLflow : `make job-deps`, Q-49)
DEV_PYTHONPATH := /opt/spark/python:/opt/cryptopulse:/opt/jobdeps
CORE_PROFILES := --profile core --profile ml --profile orchestration --profile bi
ALL_PROFILES := $(CORE_PROFILES) --profile gov
PY := python3

# `make itest -k smoke` : make avale `-k` (keep-going) et voit `smoke` comme une cible ;
# on récupère donc les mots qui suivent `itest` comme filtre pytest.
ITEST_WORDS := smoke topics cdc bronze dukascopy silver gold ml dag superset grafana openmetadata rgpd security
K ?= $(strip $(filter $(ITEST_WORDS),$(MAKECMDGOALS)))

.PHONY: images deps hive-client restart demo-up demo-ml demo-check demo-bad-event views superset-zip test-dags job-deps airflow-deps dag-test mlflow-deps help env build up up-all stop start down status versions test itest ci stream stream-stop inject-bad-event nifi-flows backfill bronze-batch demo clean logs $(ITEST_WORDS)

help:
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

env: ## Crée .env depuis .env.example, avec des mots de passe aléatoires (un .env existant n'est pas modifié)
	@$(PY) scripts/init_env.py
	@mkdir -p data/airflow data/landing && chmod -R a+rwX data 2>/dev/null || true

.env:
	@echo "ERREUR : .env absent. Lancez 'make env' puis renseignez les secrets." >&2; exit 1

build: .env ## Construit les images locales (Spark, Hive Metastore)
	$(DC) --profile core --profile bi build

images: .env ## Construit les images locales seulement s'il en manque une
	@docker image inspect $(LOCAL_IMAGES) >/dev/null 2>&1 || $(MAKE) build

# Client Hive 4.1 lu par tous les jobs Spark (conf/spark-defaults.conf, Q-05) : 256 jars, environ 380 Mo.
# Le cache Maven est gardé dans un volume : après une coupure réseau, relancer la commande reprend où elle en était.
hive-client: ## Télécharge une fois le client Hive de Spark dans .hive-client/
	@ls .hive-client/hive-exec-*.jar >/dev/null 2>&1 && echo ".hive-client déjà présent" || \
	docker run --rm -v "$(CURDIR):/work" -v cryptopulse_maven-cache:/root/.m2 maven:3-eclipse-temurin-17 sh -c \
		"for i in 1 2 3; do mvn -q -B -Daether.connector.http.retryHandler.count=10 -f /work/docker/spark/hive-client-pom.xml dependency:copy-dependencies -DoutputDirectory=/tmp/hive-client \
		&& ok=1 && break; echo 'coupure réseau : nouvel essai'; sleep 10; done; [ \"\$$ok\" = 1 ] && mkdir -p /work/.hive-client && cp /tmp/hive-client/*.jar /work/.hive-client/"

deps: images hive-client ## Une seule fois, avant le premier make up : images et toutes les dépendances
	@$(MAKE) --no-print-directory job-deps
	@$(MAKE) --no-print-directory airflow-deps
	@$(MAKE) --no-print-directory mlflow-deps

# Démarrage échelonné (disque Docker lent, cf. OPEN_QUESTIONS Q-12, Q-36) : seule la chaîne
# critique (stockage -> Kafka -> Spark -> métastore) est attendue vague par vague ; Schema Registry,
# Connect, NiFi, Trino et le reste démarrent ensuite en arrière-plan, sans bloquer la commande.
WAVE_TIMEOUT ?= 900
WAVE_1 := postgres seaweedfs
WAVE_2 := kafka
WAVE_3 := spark-master spark-worker
WAVE_4 := hive-metastore

LOCAL_IMAGES := cryptopulse/spark:4.2.1 cryptopulse/hive-metastore:4.2.0 cryptopulse/ws-gateway:0.1.0 cryptopulse/order-simulator:0.1.0 cryptopulse/serving-sink:0.1.0 cryptopulse/superset:6.1.0 cryptopulse/webapp:0.1.0

up: .env hive-client ## Démarre core + ml + orchestration + bi : attend la chaîne critique, lance le reste en fond
	@docker image inspect $(LOCAL_IMAGES) >/dev/null 2>&1 || $(MAKE) build
	@for wave in "$(WAVE_1)" "$(WAVE_2)" "$(WAVE_3)" "$(WAVE_4)"; do \
	  echo ">>> vague : $$wave"; \
	  $(DC) $(CORE_PROFILES) up -d --no-build --wait --wait-timeout $(WAVE_TIMEOUT) $$wave || exit 1; \
	done
	$(DC) $(CORE_PROFILES) up -d --no-build
	@echo ">>> chaîne critique prête ; NiFi, Connect et Trino finissent de démarrer en fond (make status)"

# Arrêt dans l'ordre inverse des dépendances (Q-58) : les flux Spark valident leur checkpoint pendant que
# Kafka et SeaweedFS répondent encore, les applications ferment leurs connexions avant PostgreSQL, et le
# stockage s'arrête en dernier. Chaque service dispose de son stop_grace_period (docker-compose.yml).
STOP_1 := bronze-stream silver-stream scoring-stream bronze-batch
STOP_2 := openmetadata-ingestion openmetadata-server airflow-scheduler airflow-dag-processor airflow-apiserver \
	superset grafana webapp trino mlflow ws-gateway nifi connect order-simulator serving-sink \
	prometheus pushgateway kafka-exporter dev
STOP_3 := schema-registry spark-worker spark-master hive-metastore openmetadata-opensearch openmetadata-db
STOP_4 := kafka postgres seaweedfs
ALL_STOP_PROFILES := $(ALL_PROFILES) --profile streaming --profile batch --profile tools

stop: .env ## Arrêt propre et ordonné, conteneurs conservés : à lancer AVANT d'éteindre le PC (Q-36, Q-58)
	@for wave in "$(STOP_1)" "$(STOP_2)" "$(STOP_3)" "$(STOP_4)"; do \
	  echo ">>> arrêt : $$wave"; \
	  $(DC) $(ALL_STOP_PROFILES) stop $$wave || exit 1; \
	done
	@echo ">>> plateforme arrêtée proprement : vous pouvez quitter Docker Desktop puis éteindre le PC"

start: .env ## Redémarrage complet après make stop : socle par vagues, flux Spark, puis contrôle de santé
	@$(MAKE) --no-print-directory up
	@$(MAKE) --no-print-directory stream
	$(PY) scripts/status.py --wait 900 $(CORE_PROFILES)

restart: .env ## make stop puis make start
	@$(MAKE) --no-print-directory stop
	@$(MAKE) --no-print-directory start

up-all: up ## Comme up, plus le profil gov (OpenMetadata)
	$(DC) $(ALL_PROFILES) up -d --no-build
	$(PY) scripts/status.py --wait 900 $(ALL_PROFILES)

down: .env ## Arrête tout (les volumes sont conservés)
	$(DC) $(ALL_PROFILES) --profile streaming --profile tools down

status: .env ## État de santé de chaque service (code retour 1 si un service n'est pas sain)
	$(PY) scripts/status.py $(ALL_PROFILES)

gov-status: .env ## État de santé des services de gouvernance (profil gov)
	$(PY) scripts/status.py --profile gov

om-ingest: .env ## P8 : demarre OpenMetadata et lance les workflows d'ingestion de gouvernance (un coup)
	$(DC) --profile gov up -d --no-build --wait openmetadata-db openmetadata-opensearch openmetadata-server
	$(DC) --profile gov run --rm --no-deps openmetadata-ingestion
	@echo ">>> ingestion OpenMetadata terminee ; consulter http://localhost:8585"

versions: .env ## Versions réellement exécutées vs versions épinglées (versions.yaml)
	$(PY) scripts/versions.py

test: .env ## ruff + tests unitaires (Spark local) dans le conteneur dev
	$(DC) --profile tools run --rm --no-deps -e PYTHONPATH=$(DEV_PYTHONPATH) dev bash -c "ruff check --no-cache . && pytest tests/unit"
	@$(MAKE) --no-print-directory test-dags

test-dags: .env ## P6 : intégrité des DAG avec les paquets d'Airflow (volume airflow-deps)
	$(DC) --profile core --profile orchestration run --rm --no-deps -e AIRFLOW_HOME=/tmp/airflow airflow-init \
		python -m pytest tests/unit/test_dag_integrity.py -v

itest: .env ## Tests d'intégration contre le compose démarré (filtre : -k smoke ou K=smoke)
	$(DC) --profile tools run --rm -e PYTHONPATH=$(DEV_PYTHONPATH) dev pytest tests/integration $(if $(K),-k "$(K)") -v

ci: test ## CI locale : validation du compose + ruff + tests unitaires
	$(DC) $(ALL_PROFILES) --profile tools config --quiet && echo "docker-compose.yml valide"

nifi-flows: .env ## Déploie les flux NiFi de polling REST (nifi/flows/rest_polling.json) ; NiFi doit être sain
	$(PY) scripts/nifi_flows.py deploy

stream: .env ## Démarre les requêtes Structured Streaming (bronze-stream) sur le socle démarré
	$(DC) $(CORE_PROFILES) --profile streaming up -d --no-build bronze-stream silver-stream scoring-stream

stream-stop: .env ## Arrête les requêtes streaming (le checkpoint permet de reprendre sans perte)
	$(DC) --profile streaming stop scoring-stream silver-stream bronze-stream

inject-bad-event: .env ## P3 : trade invalide -> silver.quarantine en moins de 30 s (streams démarrés)
	$(DC) --profile tools run --rm --no-deps dev python scripts/inject_bad_event.py

MONTHS ?= 1
backfill: .env ## Télécharge les MONTHS derniers mois complets d'archives (make backfill MONTHS=12)
	$(PY) scripts/download_history.py --months $(MONTHS)

bronze-batch: .env ## Charge les archives téléchargées dans bronze.batch_* + ops.batch_manifest (socle démarré)
	$(DC) $(CORE_PROFILES) --profile batch run --rm --no-deps bronze-batch

# Jobs Spark ponctuels dans le conteneur dev, en Spark local (n'occupent pas les cœurs du worker).
DEV_JOB := $(DC) --profile tools run --rm --no-deps -e SPARK_MASTER_URL=local[2] -e PYTHONPATH=$(DEV_PYTHONPATH) dev
DAY ?= $(shell date -u -d yesterday +%F)

batch-day: .env ## P4 : chaîne batch du jour DAY (archive → Silver → réconciliation → Gold → cube), DAY=AAAA-MM-JJ
	$(PY) scripts/download_history.py --day $(DAY)
	$(DEV_JOB) python spark/jobs/batch_day.py --day $(DAY)

mlflow-deps: ## P5 : paquets du serveur MLflow pour Linux dans .mlflowdeps/ (sans construire d'image, Q-39)
	docker run --rm -v "$(CURDIR)/docker/mlflow:/req:ro" -v "$(CURDIR):/work" python:3.11-slim-bookworm sh -c \
		"pip install -q --target /tmp/deps --python-version 3.12 --implementation cp \
		--platform manylinux_2_28_x86_64 --platform manylinux2014_x86_64 --platform manylinux_2_17_x86_64 \
		--only-binary=:all: -r /req/requirements.txt && rm -rf /work/.mlflowdeps && cp -r /tmp/deps /work/.mlflowdeps"

job-deps: images ## Installe les paquets Python des jobs Spark dans le volume Docker job-deps (Q-49)
	$(DC) --profile tools run --rm --no-deps --user 0 -v cryptopulse_job-deps:/deps -e PYTHONPATH= \
		-e UV_CACHE_DIR=/tmp/uv dev uv pip install --target /deps --python /opt/venv/bin/python --no-deps \
		--only-binary :all: --link-mode copy --compile-bytecode -r /opt/cryptopulse/docker/jobs/requirements.txt

airflow-deps: images ## P6 : installe Airflow 3.4.0 dans le volume Docker airflow-deps (sans construire d'image, Q-45)
	$(DC) --profile core --profile orchestration run --rm --no-deps --user 0 -v cryptopulse_airflow-deps:/deps -e PYTHONPATH= \
		-e UV_CACHE_DIR=/tmp/uv airflow-init uv pip install --target /deps --python /opt/venv/bin/python \
		--only-binary :all: --link-mode copy --compile-bytecode \
		-c https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt \
		-r /opt/cryptopulse/docker/airflow/requirements.txt

dag-test: .env ## P6 : exécute cryptopulse_end_to_end pour le jour DAY (AAAA-MM-JJ, hier par défaut)
	$(DC) --profile core --profile orchestration run --rm --no-deps airflow-scheduler python -m airflow dags test cryptopulse_end_to_end $(DAY)

views: .env ## P7 : crée les vues Trino de spark/sql/views
	$(DC) --profile tools run --rm --no-deps dev python scripts/create_views.py

superset-zip: ## P7 : régénère superset/dashboards/*.zip depuis leurs définitions
	$(PY) scripts/build_superset_dashboards.py

features: .env ## P5 : construit gold.features_vol_shock depuis l'historique
	$(DEV_JOB) python ml/features.py

train: .env ## P5 : entraîne baseline, LR, RF, GBT (grille) + ablation or, MLflow, promotion champion
	$(DEV_JOB) python ml/train.py

anomalies: .env ## P5 : KMeans (k par silhouette) -> gold.anomalies
	$(DEV_JOB) python ml/anomalies.py

# ---------- Démonstration de soutenance en deux temps (Q-57) ----------
# Tout ne tient pas en même temps dans 12 Go : demo-up lance la base (prix en direct, Grafana, Superset, Trino,
# application web) ; demo-ml arrête Superset et Trino puis lance Bronze, Silver, MLflow et le scoring. Les onglets
# Superset déjà ouverts gardent leurs graphiques. Voir docs/demo.md.
DEMO_PROFILES := --profile core --profile bi
DEMO_BASE := kafka-init ws-gateway serving-sink trino superset grafana prometheus pushgateway kafka-exporter webapp
DEMO_STAMP := $(shell date -u +%m%d%H%M)
DEMO_BRONZE_MASTER ?= local[1]
DEMO_SILVER_MASTER ?= local[2]

demo-up: .env ## Démo, temps 1 : prix en direct, Grafana, Superset, Trino, application (sans Spark ni NiFi)
	@docker image inspect $(LOCAL_IMAGES) >/dev/null 2>&1 || $(MAKE) build
	@for wave in "postgres seaweedfs" "kafka" "hive-metastore"; do \
	  echo ">>> vague : $$wave"; \
	  $(DC) $(DEMO_PROFILES) up -d --no-build --wait --wait-timeout $(WAVE_TIMEOUT) $$wave || exit 1; \
	done
	$(DC) $(DEMO_PROFILES) up -d --no-build $(DEMO_BASE)
	@echo ">>> base de démo lancée ; make demo-check pour suivre, puis ouvrir http://localhost:8090, :3000 et :8088"

demo-ml: .env ## Démo, temps 2 : libère Superset/Trino, lance Bronze, Silver, MLflow et le scoring (~30 min avant)
	$(DC) $(DEMO_PROFILES) stop superset trino
	$(DC) $(DEMO_PROFILES) --profile ml up -d --no-build --wait --wait-timeout $(WAVE_TIMEOUT) spark-master mlflow
	BRONZE_MARKET_EPOCH=_demo$(DEMO_STAMP) BRONZE_CDC=false BRONZE_MASTER_URL=$(DEMO_BRONZE_MASTER) \
	  $(DC) $(DEMO_PROFILES) --profile streaming up -d --no-build --no-deps bronze-stream
	SILVER_MARKET_EPOCH=_demo$(DEMO_STAMP) SILVER_MASTER_URL=$(DEMO_SILVER_MASTER) \
	  $(DC) $(DEMO_PROFILES) --profile streaming up -d --no-build --no-deps silver-stream
	$(DC) $(DEMO_PROFILES) --profile ml --profile streaming up -d --no-build --no-deps scoring-stream
	@echo ">>> flux lancés depuis les derniers messages ; premières prédictions dans 15 à 20 min (Grafana, application)"
	@echo ">>> quarantaine : make demo-bad-event, puis Grafana > Supervision technique"

demo-bad-event: .env ## Démo : trade au prix -1 publié dans Kafka (visible dans Grafana, sans Trino)
	$(DC) --profile tools run --rm --no-deps dev python scripts/inject_bad_event.py --no-wait

demo-check: .env ## Démo : état des conteneurs lancés et réponse des interfaces web
	@$(DC) $(DEMO_PROFILES) --profile ml --profile streaming ps --format 'table {{.Name}}\t{{.Status}}'
	@for u in http://localhost:8090 http://localhost:3000/api/health http://localhost:8088/health http://localhost:8085/v1/info; do \
	  printf '%-36s ' $$u; curl -s -o /dev/null -m 5 -w '%{http_code}\n' $$u || echo "pas de réponse"; done

demo: .env ## Scénario de soutenance (disponible en P9)
	@echo "demo : implémenté en phase P9" >&2; exit 1

logs: .env ## Journaux d'un service : make logs S=kafka
	$(DC) $(ALL_PROFILES) logs -f --tail=200 $(S)

clean: .env ## Arrête tout ET supprime les volumes (données perdues)
	$(DC) $(ALL_PROFILES) --profile tools down -v --remove-orphans

$(ITEST_WORDS):
	@:
