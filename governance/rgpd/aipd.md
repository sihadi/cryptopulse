# Analyse d'impact relative à la protection des données (AIPD / PIA) — CryptoPulse (P8, EX-17).
# Couverture : traitements T1 (clients/ordres), T2 (scoring client), T4 (audit).

## 1. Description du traitement
Plateforme de marché crypto/or qui prédit les chocs de volatilité à 15 minutes et identifie les clients trop exposés.
Les données de marché sont publiques ; seules les données clients (contrat) font l'objet d'un traitement à haut risque
en raison du profilage (score de risque par client, classement top 20) et de la présence de PII (nom, e-mail, téléphone,
date de naissance).

## 2. Necessite et proportionnalite
- Pseudonyme (HMAC-SHA256) utilisé partout sauf besoin identite (service client, effacement).
- Date de naissance reduite a une tranche d'age de 10 ans (pas de conservation de la date brute).
- PII chiffrees AES-256-GCM par client des l'ecriture Bronze ; cle stockee dans vault.client_keys (hors Kafka).
- Silver et Gold ne contiennent aucune colonne email/phone/name/birth_date (regle Great Expectations no_pii_columns).
- Le scoring client repose exclusivement sur client_pseudo_id et les positions liees au pseudonyme.

## 3. Risques identifies
| Risque | Gravite | Probabilite | Niveau |
|---|---|---|---|
| Reidentification d'un client via le pseudonyme | Elevee | Faible (cle secrete, HMAC) | Moyen |
| Fuite de PII en clair dans Silver/Gold | Elevee | Faible (chiffrement + regle GE) | Moyen |
| Accès non autorise d'un analyst aux PII | Elevee | Faible (RBAC Trino/S3) | Moyen |
| Conservation excessive apres effacement demande | Elevee | Moyenne (delta time travel) | Eleve (atténue par VACUUM) |
| Perte de cle de chiffrement (indisponibilite) | Faible | Faible | Faible |

## 4. Measures d'atténuation
- Pseudonymisation + chiffrement par client ; cle jamais transporte par Kafka.
- Crypto-shredding : destruction definitive de la cle sur effacement (les chiffres devient illisibles).
- Suppression des lignes Silver/Gold liees au client + VACUUM RETAIN 168 HOURS (purge des anciennes versions Delta).
- Journal d'effacement dans ops.rgpd_audit (qui, quoi, quand).
- RBAC : role analyst = lecture or uniquement ; refus sur silver.clients et vault.
- Tests obligatoires : test_right_to_erasure.py, test_no_pii_in_silver.py, test_analyst_cannot_read_pii.py.

## 5. Residual risk et validation
Risque residual accepté avec les mesures ci-dessus. L'AIPD est reexaminee a chaque evolution du modele de scoring
ou de la couche donnees clients. Validation humaine en phase P8 (porte bloquante, VALIDATIONS.md).
