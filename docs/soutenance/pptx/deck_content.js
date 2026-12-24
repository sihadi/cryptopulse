// Texte des diapositives et script oral (notes de l'orateur) — CryptoPulse, soutenance.
// speaker : répartition suggérée entre les trois membres (à ajuster).
module.exports = {
  cover: {
    speaker: "Aya",
    notes: `Bonjour Madame Karim, bonjour à tous. Nous sommes Aya Sihadi, Youssef Abdelmounim et Jihane Tahrane, et nous allons vous présenter CryptoPulse, notre projet du module Processus décisionnel en Big Data.

CryptoPulse est une plateforme décisionnelle complète, de la collecte des données jusqu'aux tableaux de bord, appliquée aux marchés des crypto-actifs et de l'or. Toutes les données de marché sont réelles et captées en continu ; seules les données clients sont simulées.

Nous allons d'abord vous présenter le plan, puis la problématique, l'architecture, et enfin les résultats, avant une courte démonstration.`,
  },
  plan: {
    speaker: "Aya",
    notes: `Notre présentation suit huit parties.

D'abord le contexte et la question métier. Ensuite l'architecture : une vue d'ensemble, puis un zoom sur chaque couche et chaque composant, pour que vous voyiez le rôle précis de chaque technologie.

Nous détaillerons ensuite l'ingestion, à la lumière du chapitre 2 du cours : modes push et pull, approche EtLT, capture des changements avec Debezium et garanties de livraison ; puis le traitement, avec l'architecture Lambda, le médaillon Delta et le contrôle qualité. Viendra le modèle d'apprentissage automatique : le fonctionnement de Spark ML, les modèles comparés, le suivi MLflow et les métriques. Viendront l'orchestration et la restitution, la gouvernance, puis notre démarche, les difficultés rencontrées et la conclusion. Nous terminerons par la démonstration.`,
  },
  probleme: {
    speaker: "Aya",
    notes: `Les crypto-actifs s'échangent vingt-quatre heures sur vingt-quatre et connaissent des chocs de volatilité très brutaux, souvent amplifiés par des cascades de liquidations sur les marchés à terme. Dans le même temps, l'or s'échange désormais sur les mêmes plateformes, sous forme de jeton, le PAXG, ou de contrat perpétuel, le XAUUSDT.

D'où notre question métier : quels actifs, crypto ou or, vont subir un choc de volatilité dans les quinze prochaines minutes, et quels clients y sont trop exposés ?

Pour y répondre, il faut trois capacités : capter le marché en temps réel depuis sept sources publiques, anticiper le choc grâce à un modèle qui estime chaque minute une probabilité, et protéger les clients en mesurant leur exposition et leur risque.`,
  },
  overview: {
    speaker: "Aya",
    notes: `Voici l'architecture complète. Elle se lit de gauche à droite, en cinq couches : les sources, l'ingestion, le stockage et le traitement, l'analyse, et la restitution.

En bas, quatre bandes représentent les préoccupations transverses : l'orchestration avec Airflow, la gouvernance et la sécurité, l'observabilité avec Prometheus, et l'infrastructure Docker Compose.

Le principe est simple : toutes les données entrent par Kafka, sont stockées dans un lakehouse Delta en trois couches, Bronze, Silver et Gold, puis sont exploitées par Trino, par le modèle et par les tableaux de bord. Nous allons maintenant zoomer sur chaque couche.`,
  },
  z1: {
    speaker: "Aya",
    notes: `Premier zoom : les sources. Toutes les données de marché sont réelles. Binance nous fournit, par WebSocket, les transactions, les meilleurs prix, le funding, les liquidations et l'or. Coinbase et Kraken servent à comparer les prix entre plateformes. Mempool.space donne l'activité du réseau bitcoin.

Par API REST, nous récupérons le prix spot de l'or et de l'argent toutes les trente secondes et l'indice de sentiment Fear and Greed.

La seule donnée synthétique concerne les clients : cinquante mille clients générés avec Faker, qui passent environ vingt ordres par seconde, toujours au dernier prix réel de Binance.

Enfin, les archives historiques de Binance et de Dukascopy alimentent la couche batch. Un script vérifie les sources avant chaque ingestion : trente-deux points d'accès sur trente-deux sont valides, et le flux Binance spot dispose d'un repli automatique en REST.`,
  },
  z2: {
    speaker: "Youssef",
    notes: `Deuxième zoom : l'ingestion. Tout converge vers Apache Kafka, en mode KRaft, sans ZooKeeper.

Trois chemins y mènent. Le ws-gateway, un service Python que nous avons écrit, maintient une connexion par plateforme, se reconnecte automatiquement et emballe chaque message dans une enveloppe JSON commune. Apache NiFi interroge les API REST sans code, avec un flux versionné dans Git. Et Debezium capture les changements de la base clients PostgreSQL : chaque insertion devient un événement Kafka.

Kafka découple les producteurs des consommateurs : treize topics, trois partitions, sept jours de rétention, et la clé de message est le symbole. À côté, le script download_history télécharge les archives en parallèle et vérifie l'empreinte SHA-256 de chaque fichier.`,
  },
  z3: {
    speaker: "Youssef",
    notes: `Troisième zoom, le cœur du système : le stockage et le traitement.

Le stockage repose sur SeaweedFS, un stockage objet compatible S3 qui remplace MinIO, dont la version libre a été archivée. Les tables sont au format Delta Lake, qui apporte les transactions ACID, le MERGE et le voyage dans le temps. Le Hive Metastore sert de catalogue partagé : une table écrite par Spark est lue telle quelle par Trino.

Le traitement est fait par Spark 4.2 : en streaming pour la couche speed, avec des micro-lots de cinq à trente secondes, et en batch pour rejouer les archives. Great Expectations contrôle chaque ligne à l'entrée de Silver.

Enfin, un petit service, serving-sink, copie toutes les cinq secondes les derniers prix dans PostgreSQL, pour un affichage réellement en direct.`,
  },
  z4: {
    speaker: "Youssef",
    notes: `Quatrième zoom : l'analyse.

Le cube Spark SQL agrège les marchés par classe d'actif, symbole, plateforme et session de marché, avec GROUPING_ID, soit seize niveaux d'agrégation.

Trino est notre moteur SQL de restitution : il lit les tables Gold via le métastore et expose des vues métier, comme la comparaison bitcoin-or ou le classement des clients les plus à risque.

Côté apprentissage, nous utilisons Spark ML, l'API à base de DataFrame : une chaîne de préparation puis un modèle de gradient boosting. MLflow suit toutes les expériences et tient le registre des modèles : le modèle en production porte l'alias champion, et chaque prédiction garde la référence de son run.`,
  },
  z5: {
    speaker: "Jihane",
    notes: `Cinquième zoom : la restitution, avec trois outils pour trois publics.

Superset s'adresse aux métiers : quatre tableaux de bord sur Trino, les marchés crypto et or, l'or numérique, le risque clients et la qualité du modèle. Ils sont importés automatiquement au démarrage.

Grafana s'adresse à l'exploitation et au temps réel : prix toutes les cinq secondes, prédictions, métriques techniques et sept alertes. Tout est provisionné en code, sans aucune action manuelle.

Enfin, nous avons développé une application web, la vitrine du projet : marchés en direct, risque de choc, comparaison or et bitcoin, clients exposés, et une page qui donne accès à tous les outils.`,
  },
  z6: {
    speaker: "Jihane",
    notes: `Dernier zoom : les préoccupations transverses.

L'orchestration est assurée par Airflow 3 : un DAG quotidien exécute toute la chaîne batch, un second surveille les flux toutes les dix minutes, un troisième recharge l'historique à la demande.

Pour la gouvernance, OpenLineage enregistre le lignage de chaque job Spark et Airflow, et la protection des données repose sur la pseudonymisation et le chiffrement par client  ; le catalogue OpenMetadata porte le glossaire métier, et des règles d'accès Trino limitent l'analyste à la couche Gold.

Prometheus collecte les métriques de tous les services, et l'infrastructure tient dans un Docker Compose de trente-deux services aux versions épinglées, avec des profils pour ne démarrer que le nécessaire. Aucun secret n'est versionné.`,
  },
  lambda: {
    speaker: "Youssef",
    notes: `Passons au traitement. Nous avons choisi une architecture Lambda, avec deux chemins.

La couche speed traite les événements dès leur arrivée, en Spark Structured Streaming. La couche batch rejoue chaque nuit les archives officielles de la veille, plus complètes que ce que l'on capte en direct. Puis une étape de réconciliation compare les deux, minute par minute, et les données batch remplacent les données speed.

Le reproche classique fait à Lambda est de devoir écrire deux fois la même logique. Nous l'avons évité : toutes les transformations vivent dans une seule bibliothèque, appelée par les deux chemins, et un test vérifie qu'elles produisent le même résultat.

Les données sont organisées en médaillon : Bronze brut et sans perte, Silver typé et contrôlé, Gold métier.`,
  },
  qualite: {
    speaker: "Youssef",
    notes: `La qualité est contrôlée par Great Expectations, à l'entrée de Silver, avec une suite de règles par table.

Pour les transactions, nous vérifions par exemple que le prix et la quantité sont positifs, que l'horodatage est plausible et que le symbole est autorisé. Pour l'or, que le prix reste dans des bornes réalistes. Pour les clients, qu'aucune colonne personnelle comme le nom ou l'e-mail n'apparaît.

Une ligne qui échoue n'est pas perdue : elle part en quarantaine avec la liste des règles en échec et la version de la suite. Les résultats de chaque règle sont historisés. Nous le montrerons en démonstration en injectant une transaction au prix de moins un.`,
  },
  gold: {
    speaker: "Jihane",
    notes: `La couche Gold contient les tables métier : les bougies d'une minute, les indicateurs techniques comme le RSI, le MACD ou les bandes de Bollinger, les indicateurs croisés crypto et or, les liquidations par minute avec détection de cascade, et le risque clients, calculé par une VaR à 95 % sur un jour.

Le cube Spark SQL permet l'analyse multidimensionnelle.

La réconciliation fonctionne : pour le 18 décembre, plus de trois cent quatre-vingt-dix minutes ont été comparées sur le bitcoin et l'ether, avec une erreur moyenne sur le prix de clôture de quatre-vingt-un centimes pour le bitcoin. Les vues Trino exposent ces résultats à Superset.`,
  },
  ing1: {
    speaker: "Youssef",
    notes: `Revenons sur l'ingestion, en suivant le chapitre 2 du cours.

Nous utilisons les deux modes de déclenchement. En push, les plateformes nous envoient chaque transaction par WebSocket, reçue par notre service ws-gateway, et PostgreSQL pousse ses changements par son journal, que Debezium suit. En pull, NiFi interroge les API REST : l'or spot toutes les trente secondes, l'open interest toutes les dix secondes, le sentiment toutes les heures. Les archives de la veille sont téléchargées chaque nuit avec un contrôle SHA-256, et un mode de secours interroge l'API REST de Binance toutes les une à deux secondes si son WebSocket spot tombe : on dégrade la latence plutôt que de perdre le flux.

Notre approche est EtLT. Le petit t, avant le chargement, met chaque message dans une enveloppe commune et chiffre les données personnelles des clients avant même Bronze. Le L charge tout en brut dans Bronze, en ajout seul, ce qui permet de tout rejouer. Le grand T est fait ensuite par Spark : typage, dédoublonnage et qualité en Silver, puis agrégats, indicateurs et VaR en Gold.`,
  },
  ing2: {
    speaker: "Youssef",
    notes: `Pour les données clients, nous avons choisi la capture des changements par le journal, avec Debezium.

Voici l'extrait réel de notre configuration. Le plugin pgoutput est natif de PostgreSQL ; le préfixe cdc donne les topics cdc.public.clients, orders et positions ; et le mode de snapshot initial copie d'abord les cinquante mille clients, avec des événements de type r, avant de suivre le journal avec des insertions, mises à jour et suppressions.

Pourquoi ce choix ? Une extraction incrémentale par colonne ne verrait pas les positions supprimées, et la VaR d'un client compterait des positions fantômes. Les triggers alourdiraient chaque écriture. Le journal, lui, voit tout, avec quelques secondes de latence et une charge très faible. La position de lecture est mémorisée dans les offsets de Kafka Connect, et aucun mot de passe n'apparaît dans le fichier versionné.`,
  },
  ing3: {
    speaker: "Youssef",
    notes: `Que se passe-t-il quand une panne survient en plein flux ? Chaque étape a sa garantie.

Le producteur Kafka de ws-gateway utilise acks égal all et l'idempotence : ses nouvelles tentatives ne créent pas de doublon. Debezium reprend à sa dernière position, au moins une fois. Spark garde ses offsets dans un checkpoint sur S3 et ne les valide qu'après le commit Delta, avec une taille de lot bornée à cinquante mille messages pour ne pas saturer la mémoire après une longue coupure.

Enfin, Silver dédoublonne et fait un MERGE sur l'identifiant d'événement, avec un watermark de dix minutes sur l'heure de l'événement. C'est la formule du cours : au moins une fois, plus un récepteur idempotent, donne un effet exactement une fois. Les lignes invalides partent en quarantaine, qui joue le rôle de file des messages en erreur : rien n'est perdu, et rien n'entre en silence.`,
  },
  sparkml: {
    speaker: "Youssef",
    notes: `Le modèle est construit avec Spark ML, qui repose sur deux notions.

Un transformer prend un DataFrame et en rend un autre, en ajoutant des colonnes, sans rien apprendre : c'est le cas du VectorAssembler. Un estimator, lui, apprend : sa méthode fit renvoie un modèle, qui est à son tour un transformer. L'Imputer apprend les médianes, le StandardScaler la moyenne et l'écart-type, et les classifieurs apprennent leurs paramètres.

Un pipeline enchaîne ces étapes. Voici notre code réel : imputation par la médiane, indexation du symbole et de la classe d'actif, assemblage des vingt-cinq variables en un vecteur, puis standardisation. Point important : ce pipeline est ajusté sur le jeu d'entraînement seulement, ce qui évite toute fuite d'information vers la validation et le test. Le modèle obtenu est réutilisé tel quel par le scoring en streaming.`,
  },
  modeles: {
    speaker: "Youssef",
    notes: `Nous comparons quatre approches. Une règle de référence, qui rapporte la volatilité récente à son 95e centile sur sept jours ; une régression logistique ; une forêt aléatoire de cent arbres ; et un gradient boosting, dont nous testons huit combinaisons de profondeur, d'itérations et de pas d'apprentissage. Un KMeans sert en complément à détecter les minutes anormales.

Le protocole respecte le temps : découpage chronologique 70, 15, 15, avec un trou de quinze minutes, pour que le test soit toujours dans le futur. Comme il n'y a qu'environ 3 % de chocs, chaque ligne reçoit un poids. Le meilleur gradient boosting et le seuil d'alerte sont choisis sur la validation.

Tout est suivi dans MLflow : paramètres, métriques, courbes, liste des variables, version Delta des données et commit Git. Le modèle est enregistré sous le nom vol_shock_classifier, et ne reçoit l'alias champion que s'il bat à la fois la règle et le champion actuel ; c'est ce champion que charge le scoring.`,
  },
  ml: {
    speaker: "Youssef",
    notes: `Voici les résultats sur le jeu de test : environ vingt-cinq mille six cents minutes, dont huit cent quatorze chocs, soit 3,2 %.

Avec si peu de chocs, l'AUC-ROC flatte tous les modèles, autour de 0,83 à 0,85. La métrique principale est donc l'AUC-PR, qui mesure la qualité des alertes ; le hasard vaut environ 0,03. Le gradient boosting retenu obtient 0,193, contre 0,189 pour la règle de référence. La forêt aléatoire fait mieux sur le test, à 0,248, mais elle a été moins bonne sur la validation, qui seule sert à choisir.

Au seuil choisi, le champion détecte 217 chocs, en manque 597, et émet 736 fausses alertes. Notre constat est donc honnête : le modèle fait bien mieux que le hasard, mais à peine mieux qu'une règle simple, car la volatilité passée reste le meilleur prédicteur. L'ablation montre que les variables liées à l'or n'apportent rien sur notre historique : moins 0,011 d'AUC-PR.`,
  },
  airflow: {
    speaker: "Youssef",
    notes: `Toute la chaîne batch est orchestrée par Airflow 3.

Le DAG principal tourne chaque jour à 2 h 15 UTC : il vérifie les sources, charge les archives en Bronze, passe en Silver, réconcilie Gold, recalcule le cube, entraîne le modèle le dimanche, puis exécute des contrôles. Il a été exécuté avec succès sur la journée du 20 décembre.

Chaque tâche a trois tentatives et une alerte de délai de deux heures. Un second DAG surveille les flux streaming toutes les dix minutes. Chaque job laisse une trace dans une table de suivi et émet des événements de lignage OpenLineage.`,
  },
  superset: {
    speaker: "Jihane",
    notes: `Voici deux des quatre tableaux de bord Superset.

À gauche, Marchés crypto et or : volumes, liquidations, évolution comparée du bitcoin et de l'or, et volatilité par session de marché. À droite, Risque clients : la VaR des vingt clients les plus exposés et la répartition de leur exposition par actif.

Les deux autres tableaux traitent de l'or numérique, c'est-à-dire l'écart entre le jeton PAXG, le perpétuel et le prix spot, et de la qualité du modèle. Tous sont importés automatiquement au démarrage de Superset.`,
  },
  grafana: {
    speaker: "Jihane",
    notes: `Pour le temps réel, Grafana affiche les prix rafraîchis toutes les cinq secondes, les primes entre plateformes, les liquidations et les prédictions du modèle. Sept alertes sont définies : source muette depuis plus d'une minute, retard Kafka, taux de quarantaine, ou probabilité de choc supérieure à 0,7.

À droite, notre application web, qui présente les marchés en direct, le risque de choc par actif, l'or et le bitcoin, les clients exposés, et une page d'accès à tous les outils. Elle fonctionne en mode clair, sombre et sur mobile.`,
  },
  gouvernance: {
    speaker: "Jihane",
    notes: `La gouvernance couvre le RGPD, la sécurité et la traçabilité.

Ce qui est déjà en place : les données personnelles des clients sont chiffrées en AES-GCM avec une clé par client dès la couche Bronze ; en Silver, le client n'est plus identifié que par un pseudonyme HMAC, et la date de naissance devient une tranche d'âge. Aucune donnée personnelle n'existe en Silver ni en Gold.

La traçabilité est complète : colonnes techniques sur chaque ligne, lignage OpenLineage, et chaque prédiction reliée à son modèle.

Le catalogue OpenMetadata porte le glossaire métier. Le droit à l'effacement repose sur la destruction de clé : supprimer la clé d'un client rend ses données illisibles partout, puis ses lignes sont effacées de Silver et Gold. Un registre des traitements et une analyse d'impact complètent le dispositif, avec des règles d'accès Trino qui limitent l'analyste à Gold.`,
  },
  demarche: {
    speaker: "Aya",
    notes: `Notre démarche a suivi dix phases, de P0, le socle technique, à P9, les livrables. Chaque phase avait des critères d'acceptation mesurables, et nous ne passions à la suivante qu'après une validation écrite d'un membre du trinôme, consignée dans le dépôt.

Les dix phases ont été menées à terme, de l'ingestion à la gouvernance et aux livrables.

Quelques chiffres : trente-deux services Docker aux versions épinglées, cent dix-neuf tests unitaires réussis en plus des tests d'intégration, cinquante-cinq décisions techniques documentées, et vingt exigences suivies dans une matrice de traçabilité qui relie chaque exigence à son code et à son test.`,
  },
  difficultes: {
    speaker: "Aya",
    notes: `La principale difficulté a été matérielle : faire tourner l'équivalent d'un cluster sur un portable de 16 Go, avec les données Docker sur un disque USB externe. Nous avons dû adapter : une seule JVM par flux, des micro-lots réglables, un mode de rattrapage, et un démarrage par vagues.

Nous avons aussi subi des coupures de courant. PostgreSQL restait bloqué trente-cinq minutes au redémarrage ; après diagnostic, un réglage a ramené ce délai à quarante-deux secondes. Surtout, aucune donnée n'a été perdue, grâce aux journaux Delta, aux checkpoints Spark et aux offsets Kafka.

Enfin, les tableaux de bord nous ont révélé une erreur métier : une liquidation de 17,9 millions de dollars invraisemblable, car un contrat BTCUSD vaut cent dollars et non un bitcoin. Nous l'avons corrigée à un seul endroit.`,
  },
  conclusion: {
    speaker: "Aya",
    notes: `Pour conclure, CryptoPulse est une chaîne décisionnelle complète et reproductible : ingestion temps réel, lakehouse, architecture Lambda, qualité, apprentissage automatique, orchestration et restitution. Nos choix sont justifiés et tracés, et la logique métier est unique pour le flux et le batch.

Les prochaines étapes sont la gouvernance avec OpenMetadata et l'effacement RGPD, le scénario de démonstration automatisé, plus d'historique pour améliorer le modèle, et un déploiement sur une machine plus puissante.

Nous allons maintenant vous faire une courte démonstration, puis nous répondrons à vos questions. Merci de votre attention.`,
  },
  video: {
    speaker: "Aya",
    notes: `Voici la démonstration de CryptoPulse en vidéo : l'application web section par section, puis les services de la plateforme et leurs interfaces.`,
  },
};
