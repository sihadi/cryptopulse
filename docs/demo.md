# Démonstration de soutenance

Tout ne tient pas en même temps dans les 12 Go de Docker d'un portable de 16 Go (Q-43, Q-57) : la démonstration se
fait donc **en deux temps**. Chaque écran reste fonctionnel, mais Superset et les flux Spark ne tournent pas ensemble.

| Temps | Commande | Ce qui tourne | Mémoire indicative |
|---|---|---|---|
| 1 | `make demo-up` | Kafka, ws-gateway, serving-sink, PostgreSQL, SeaweedFS, Hive Metastore, Trino, Superset, Grafana, Prometheus, application web | ~6 Go |
| 2 | `make demo-ml` | arrête Superset et Trino, ajoute Spark master, MLflow, Bronze, Silver et le scoring (avec Gold) | ~8 à 9 Go |

Ne démarrent jamais pendant la démo : NiFi, Kafka Connect / Debezium, Schema Registry, le worker Spark (les flux
tournent en mode local) et Airflow. Les données déjà calculées (Gold, cube, VaR, modèle champion) sont réutilisées.

## Déroulé le jour J

| Quand | Action |
|---|---|
| H − 1 h 30 | PC **branché sur secteur**, mise en veille désactivée. Démarrer Docker Desktop. |
| H − 1 h 15 | `make demo-up`, puis `make demo-check` jusqu'à ce que les 4 adresses répondent `200`. |
| H − 45 min | Ouvrir **et laisser charger** dans le navigateur les 4 tableaux Superset (http://localhost:8088), un onglet chacun. |
| H − 40 min | `make demo-ml`. Les onglets Superset gardent leurs graphiques, même une fois Superset arrêté. |
| H − 15 min | Vérifier dans Grafana et l'application que des prédictions récentes apparaissent. |
| Démo | Suivre le scénario ci-dessous. |
| Après | `make stop`. Le prochain `make up` (sans époque) fait rattraper à Bronze les messages sautés, restés dans Kafka 7 jours. |

`make demo-ml` fait repartir Bronze et Silver des **derniers** messages, avec un checkpoint neuf (option
`BRONZE_MARKET_EPOCH` / `SILVER_MARKET_EPOCH`) : sans cela, Bronze devrait d'abord rattraper des jours de retard.
L'ancien checkpoint n'est pas touché.

## Scénario (environ 8 minutes)

1. **Application web** (http://localhost:8090) — page « En direct » : prix qui bougent toutes les 5 s ; page « Risque de choc » : probabilité par actif ;
   page « Or et bitcoin » ; page « Clients exposés » ; page « Outils ».
2. **Grafana** (http://localhost:3000) — tableau « CryptoPulse · Marchés en temps réel » : prix, primes entre plateformes, liquidations,
   prédictions ; tableau « CryptoPulse · Supervision technique » : débit par source, retard Kafka, alertes.
3. **Superset** (onglets préchargés) — Marchés crypto et or, Or numérique ?, Risque clients, Qualité du modèle.
4. **Qualité en direct** — `make demo-bad-event` : un trade au prix −1 est publié dans Kafka ; il apparaît en
   quelques secondes dans Grafana, Supervision technique, panneau « Lignes mises en quarantaine ».
5. **MLflow** (http://localhost:5000, port `MLFLOW_HOST_PORT` du `.env`) — expérience `cryptopulse-vol-shock`, comparaison des runs, modèle `vol_shock_classifier`
   avec l'alias `champion`.

## Écrans à filmer pour la vidéo de secours

Enregistrer avec la Xbox Game Bar (Win + G) ou OBS, en 1080p, un jour où tout tourne. Environ 30 s par écran.

| # | Écran | Ce qu'il faut montrer |
|---|---|---|
| 1 | Terminal | `make demo-check` : services lancés, interfaces qui répondent |
| 2 | Application — En direct | les prix qui changent, en clair puis en sombre |
| 3 | Application — Risque de choc | probabilités de choc et niveaux vert / orange / rouge |
| 4 | Application — Or et bitcoin, Clients exposés | comparaison bitcoin / or, top des clients exposés |
| 5 | Application — Outils | les liens vers chaque outil |
| 6 | Grafana — Marchés en temps réel | rafraîchissement 5 s, prédictions |
| 7 | Grafana — Supervision technique | débit par source, retard Kafka, alertes |
| 8 | Superset — Marchés crypto et or | volumes, liquidations, bitcoin contre or |
| 9 | Superset — Or numérique ? | primes PAXG et XAUUSDT |
| 10 | Superset — Risque clients | VaR des 20 clients les plus exposés |
| 11 | Superset — Qualité du modèle | AUC-PR des modèles, prédictions contre résultat observé |
| 12 | Quarantaine | `make demo-bad-event` puis le panneau Grafana qui monte |
| 13 | MLflow | runs comparés, registre et alias `champion` |
| 14 | Airflow (optionnel, `--profile orchestration`) | grille du DAG `cryptopulse_end_to_end` réussi |

## Si quelque chose ne répond pas

| Symptôme | Action |
|---|---|
| `make demo-up` bloque sur une vague | `docker compose ps` ; relancer `make demo-up` (les services déjà sains ne redémarrent pas) |
| Pas de prédictions après 25 min | `make logs S=scoring-stream` ; sinon montrer les dernières prédictions et la vidéo |
| Machine saturée | `docker compose stop scoring-stream` : prix, Grafana et application continuent |
| Coupure de courant | rebrancher, `make demo-up` ; passer la vidéo pendant le redémarrage |
