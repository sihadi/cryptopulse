# Registre des traitements — CryptoPulse (RGPD, article 30 ; P8, EX-17).
# DPO : dpo@cryptopulse.example. Responsable de traitement : CryptoPulse.

## Traitement T1 — Gestion des clients, ordres et positions
- Finalité : constitution et suivi du portefeuille clients ; exécution des ordres sur les marchés crypto et or.
- Base juridique : exécution du contrat (art. 6.1.b RGPD).
- Données traitées : identifiant client, pseudonyme (HMAC-SHA256), pays, tranche d'âge, profil de risque,
  ordres et positions (liés au pseudonyme), créations/mises à jour/suppressions.
- PII (nom, e-mail, téléphone, date de naissance) : chiffrees AES-256-GCM par client dès Bronze, jamais en Silver/Gold.
  Clé par client dans vault.client_keys ; date de naissance convertie en tranche d'âge (10 ans).
- Destinataires : service ETL (lecture or), analyste (lecture or uniquement, pas de PII), modèle de risque client.
- Durée de conservation : tant que le client est actif ; archivage puis suppression sur exercice du droit à l'effacement.
- Transferts hors UE : aucun.
- Securite : cles dans vault (pas de passage par Kafka), HMAC pour le pseudonyme, RBAC Trino/Superset, secrets dans .env.

## Traitement T2 — Prediction de choc de volatilité et scoring client
- Finalité : detecter les chocs de volatilité a 15 min (crypto et or) et identifier les clients trop exposes.
- Base juridique : interet legitime (amélioration du service, gestion des risques) — art. 6.1.f RGPD.
- Données traitées : prix de marche (publiques), positions des clients lies au pseudonyme, score de choc par actif,
  classement client_risk (Var 95 %, top 20).
- Aucune PII : le scoring utilise uniquement client_pseudo_id.
- Destinataires : application web (lecture or), Grafana (alertes), Superset (dashboard Risque clients).
- Duree : 24 h glissantes dans serving.* ; historique dans Gold (Delta) jusque suppression sur demande.

## Traitement T3 — Ingestion en flux et historique des donnees de marche
- Finalité : constitution du lakehouse Delta (médaillon Bronze/Silver/Gold).
- Base juridique : interet legitime (donnees de marche publiques) ; donnees clients CDC par contrat.
- Données traitées : trades, carnet, prix de financement, liquidations, or spot/jeton, sentiment, on-chain.
- CDC clients (Debezium) : PII chiffrees avant Bronze ; pas de PII dans les topics Kafka (clés de chiffrement exclues).

## Traitement T4 — Traçabilité, lignage et audit
- Finalité : traçabilité ligne à ligne, lignage OpenLineage, journal des jobs (ops.pipeline_runs), audit RGPD (ops.rgpd_audit).
- Données traitées : colonnes techniques (_pipeline_run_id, _source, _kafka_*, _bronze_ts, ...), event_id,
  resultats Great Expectations, traces d'effacement.
- Base juridique : obligation légale (comptabilité/archivage) et interet legitime (securite du systeme d'information).

## Droits des personnes
- Accès, rectification, opposition, portabilité, limitation, effacement (droit à l'oubli) :
  exercices records dans public.rgpd_requests ; traites par le traitement d'effacement P8 (erasure.py).
- Délai de reponse : 1 mois.
- Contact : dpo@cryptopulse.example.

## Mesures de securite generales
- Pseudonymisation HMAC-SHA256(PSEUDO_SECRET, client_id) ; chiffrement AES-256-GCM des PII par client ;
- crypto-shredding (destruction definitive de la cle de chiffrement) lors de l'effacement ;
- identités S3 separees par couche (ingest/etl/analyst) ; acces Trino restreint (analyst : or uniquement) ;
- secrets hors Git (.env ignore) ; journal d'audit immuable (append-only Delta).
