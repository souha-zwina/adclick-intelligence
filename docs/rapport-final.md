# Pipeline Big Data de bout en bout – AdClick Intelligence

**Version de travail – 17 décembre 2026**  
**Équipe : Hajar AITLAKSSIR et Souhaila EL MOUJIBI**  
**Modules : Big Data Plateformes et Big Data Analytics**

> À finaliser avant remise : citer la provenance et les conditions d’utilisation du fichier, confirmer avec l’enseignante la composition du binôme face à la fiche de groupe à quatre, puis enregistrer la vidéo demandée. Les contrôles PostgreSQL et la reprise de l’archiveur sont validés.

## 1. Cas métier et objectif

Le projet étudie la prédiction du clic sur une impression publicitaire. Chaque événement porte une cible binaire `label` et les variables numériques `I1..I13` et catégorielles anonymisées `C1..C26`. L’unité d’analyse est une impression. Le but technique est de collecter les événements, conserver un historique, produire des indicateurs, entraîner un classifieur Spark ML et scorer les nouveaux messages Kafka.

Le sujet a été validé par l’enseignante. Le fichier effectivement lu est `data/sample.tsv`; la provenance précise et les conditions d’utilisation de cette copie restent à citer dans le rapport final. Le producteur ajoute un `event_id` égal au numéro de ligne et un `event_time` correspondant au rejeu ; ces champs ne sont pas des métadonnées natives de la source. Les résultats chiffrés ci-dessous décrivent l’exécution observée, pas une garantie de performance en production.

## 2. Architecture et reproduction

```mermaid
flowchart LR
    A[TSV source] --> B[Producteur Python]
    B --> C[(Kafka KRaft<br/>3 partitions)]
    C -->|Structured Streaming| D[(HDFS Parquet<br/>réplication 2)]
    D --> L[Déduplication par event_id<br/>copie HDFS]
    L --> E[Spark SQL<br/>indicateurs]
    D --> F[Spark ML<br/>train / test]
    F --> G[PipelineModel versionné<br/>dans HDFS]
    C --> H[Structured Streaming<br/>inférence]
    G --> H
    E --> I[(PostgreSQL)]
    H --> J[(HDFS prédictions)]
    J --> K[Contrôle Spark<br/>et publication JDBC]
    K --> I
```

L’infrastructure Compose comprend Kafka 3.7.0, Spark 3.5.6 (un master et deux workers), HDFS Hadoop 3.2.1 (un NameNode et deux DataNodes), PostgreSQL 16.6 et des jobs PySpark. Les volumes HDFS, Kafka et PostgreSQL sont persistants. Tous les jobs Spark sont soumis au master du cluster. Les commandes détaillées et les ports sont maintenus dans `README.md`.

## 3. Stockage et indicateurs batch

Le flux Kafka est archivé en Parquet dans `/data/impressions`, avec un checkpoint sous `/checkpoints/archiver`. Après le test de reprise, le snapshot HDFS comprend **301 500 lignes physiques** et **300 500 événements distincts**, IDs 0 à 300 499. Les lignes physiques portent 75 451 clics (CTR = 25,025 %). Après déduplication par `event_id`, il reste 300 500 événements et 75 224 clics (CTR = **25,033 %**). Les 1 000 répétitions préexistantes sont visibles dans `distinct_events`; les 500 nouveaux IDs ont été archivés une seule fois. Le job ML déduplique par ID. Répartition finale : 100 339, 100 716 et 100 445 messages par partition.

L'archive brute reste conservée dans `/data/impressions`. Le job `batch/deduplicate.py` a créé `/data/impressions_dedup`, une occurrence par `event_id`; les indicateurs utilisent cette copie par défaut. Il faut reconstruire la copie après chaque nouvelle ingestion. Le calcul final sur la copie donne **300 500 lignes, 300 500 IDs distincts et 75 224 clics** (CTR 25,033 %), et les six tables batch PostgreSQL ont été actualisées. Répartition de cette copie : 100 013, 100 386 et 100 101 événements par partition.

Le contrôle `hdfs fsck /` final a rapporté `HEALTHY`, 2 DataNodes, un facteur de réplication par défaut de 2, une réplication moyenne de 2.0, 126 blocs validés, 0 bloc manquant et 0 bloc corrompu ou sous-répliqué. Spark calcule aussi les taux de valeurs manquantes, les statistiques numériques, le CTR par C1 et le CTR par tranche de I1.

Le code de restitution publie les six sorties d’indicateurs dans PostgreSQL via JDBC. L’exécution a confirmé les six tables batch ; `batch_summary` contient maintenant 300 500 lignes / IDs distincts et 75 224 clics, calculés sur la copie dédupliquée. La table `predictions` reste un snapshot distinct.

## 4. Apprentissage automatique

Le découpage chronologique par `event_id` donne 179 869 lignes d’entraînement, 59 913 de validation et 60 218 de test. Les transformations du pipeline sont ajustées sur l’entraînement. Le pipeline impute les valeurs numériques manquantes, normalise les variables numériques et hache les catégories avec FeatureHasher. La cible est `label` ; les métadonnées `event_id`, `event_time` et Kafka ne sont pas des variables d’entrée.

### Comparaison sur validation

| Modèle | AUC-PR | AUC-ROC | Précision | Rappel | F1 | Exactitude |
|---|---:|---:|---:|---:|---:|---:|
| Régression logistique | 0,4741 | 0,7127 | 0,3968 | 0,6916 | 0,5043 | 0,6334 |
| Forêt aléatoire | 0,4768 | 0,7100 | 0,4173 | 0,6362 | 0,5040 | 0,6625 |
| GBT | **0,5048** | **0,7264** | 0,4146 | 0,6807 | **0,5153** | 0,6548 |

GBT est retenu selon l’AUC-PR. Le réglage teste quatre combinaisons : profondeur 3 / 20 itérations (0,4952), profondeur 3 / 40 (0,5083), profondeur 5 / 20 (0,5162), profondeur 5 / 40 (**0,5267**). Le modèle final utilise `maxDepth=5` et `maxIter=40`.

### Test final

| Modèle | AUC-PR | AUC-ROC | Précision | Rappel | F1 | Exactitude |
|---|---:|---:|---:|---:|---:|---:|
| GBT réglé | **0,4971** | **0,7345** | 0,4082 | 0,6890 | 0,5126 | 0,6589 |
| Référence « jamais de clic » | 0,2604 | 0,5000 | 0 | 0 | 0 | 0,7396 |

Matrice de confusion : TP 10 803, FP 15 664, FN 4 876, TN 28 875. La référence obtient une exactitude élevée en prédisant toujours la classe majoritaire, mais ne détecte aucun clic. L’AUC-PR, le rappel et le F1 sont donc plus utiles ici que l’exactitude seule. Le GBT améliore l’AUC-PR par rapport à la référence, mais le nombre de faux positifs reste élevé. Le pipeline complet a été sauvegardé dans `/models/adclick_v20261217_184549` et `/models/adclick_latest`.

## 5. Inférence et restitution

Le job Structured Streaming charge le pipeline depuis HDFS, consomme les messages Kafka et écrit les scores ainsi que `latency_seconds` en Parquet dans `/predictions`. Un checkpoint est conservé dans `/checkpoints/predictor`. Après un premier démarrage trop tôt qui n’avait prédit que 150 événements, le prédicteur a été relancé après confirmation des logs de disponibilité. Le contrôle final contient **1 150 prédictions distinctes**, dont 500 IDs hors historique (300 000–300 499).

Sur le snapshot complet : 266 clics réels, 434 prédictions positives ; TN 640, FP 244, FN 76, TP 190. Pour les seuls 500 IDs hors historique, la matrice est TN 254, FP 115, FN 43, TP 88. Le délai global observé est de **3,35 s en moyenne**, 1,68 s médian, 11,11 s au 95e centile et 12,25 s au maximum ; il inclut les démarrages à froid.

Les IDs 80 350–80 999 sont des relectures d’exemples du jeu d’entraînement, tandis que les IDs 300 000–300 499 sont hors historique. Le test de reprise de l’archiveur a arrêté le service, publié ces 500 événements, puis redémarré l’archiveur. Les indicateurs sont passés à 301 500 lignes / 300 500 IDs distincts et `fsck` a confirmé la réplication 2 sans perte de blocs.

## 6. Reprise, limites et travaux restants

La reprise de l’archiveur a été démontrée avec 500 événements publiés pendant son arrêt. Les IDs ont été ajoutés une fois après reprise ; les 1 000 doublons existants proviennent de relectures source antérieures. Le prédicteur a aussi été recréé puis a traité les nouveaux événements une fois le modèle chargé.

Le dashboard bonus Streamlit est implémenté et se lance avec `docker compose --profile dashboard up -d --build dashboard` ; il visualise les six indicateurs, la qualité des données et les prédictions quand la table est présente. Il reste à citer la provenance et les conditions d’utilisation du fichier, confirmer avec l’enseignante la présentation de l’équipe de deux étudiantes alors que la fiche indique quatre, et préparer la vidéo de 10 minutes. Le dépôt doit être reproductible et ne doit pas contenir de secrets (`.env`).

## 7. Contributions individuelles

À compléter avec les contributions réellement effectuées. La fiche fournie prévoit quatre étudiants, alors que l’équipe déclarée pour ce projet est un binôme ; demander à l’enseignante comment présenter cette différence, sans ajouter de membre fictif.

| Étudiante | Contributions exactes | Preuves / livrables |
|---|---|---|
| Hajar AITLAKSSIR | Proposition : orchestration Docker, démarrage et dépannage du cluster Spark/HDFS/Kafka, intégration et exécution du pipeline ML et streaming | `docker-compose.yml`, `infra/`, traces d’exécution, vérifications d’intégration |
| Souhaila EL MOUJIBI | Proposition : préparation et documentation du jeu de données, producteur Kafka, indicateurs Spark SQL, interprétation des résultats et rédaction des livrables | `ingestion/`, `batch/indicators.py`, `docs/`, sections données et résultats |

Cette répartition est une proposition à confirmer ensemble afin qu’elle reflète le travail réellement effectué par chacune.

## 8. Conclusion

Le parcours technique ingestion → Kafka → HDFS → Spark SQL → Spark ML → prédiction streaming → PostgreSQL est opérationnel selon les sorties observées. La reprise de l’archiveur est validée et HDFS est sain. La validité métier des scores dépend de la provenance exacte du fichier ; la vidéo demandée par la fiche reste à enregistrer.
