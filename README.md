# AdClick Intelligence – Ingestion, stockage, apprentissage et inférence en streaming

Projet « Pipeline Big Data de bout en bout » (modules Big Data Plateformes et Big Data Analytics) réalisé par **Souhaila ELMOUJIBI** et **Hajar AITLAKSSIR**.

Objectif du projet : prédire le clic sur une publicité (classification binaire) à partir du dataset **Criteo Display Advertising Challenge**.

> **Périmètre actuel : ingestion + stockage + apprentissage automatique + inférence en streaming.**
> - **Ingestion** : un broker **Kafka** et un **producteur Python** qui rejoue un échantillon du dataset sous forme d'événements.
> - **Stockage (voie froide)** : un cluster **HDFS** (1 NameNode, 2 DataNodes, réplication 2), un cluster **Spark** (1 master, 2 workers) et un job **Spark Structured Streaming** qui archive Kafka dans HDFS en **Parquet**, puis un job batch qui relit cet historique et calcule les premiers indicateurs.
>
> - **Apprentissage (voie froide)** : un job **Spark ML** (`batch/train_model.py`) relit l'historique Parquet, compare 3 techniques, règle la meilleure et sauvegarde un **modèle versionné** (pipeline complet) dans HDFS.
> - **Inférence (voie chaude)** : un job **Spark Structured Streaming** (`streaming/predict_stream.py`) charge ce modèle au démarrage et prédit le clic sur les nouveaux événements Kafka ; les prédictions sont écrites dans HDFS avec le délai observé.
> - **Restitution** : les indicateurs batch et le snapshot des prédictions sont publiés dans PostgreSQL. Le tableau de bord Streamlit reste un bonus.
>
> Les résultats d'exécution du 17/12/2026 portent sur 300 000 lignes lues depuis `data/sample.tsv`. Avant le dépôt final, préciser la provenance exacte du fichier et joindre la validation du sujet/dataset par l'enseignante. Ne pas présenter les mesures comme des résultats métier si le fichier est synthétique.

## 1. Architecture globale du pipeline (cible)

Le pipeline suit les quatre couches demandées : ingestion, stockage (voie froide), streaming (voie chaude) et restitution, avec Spark SQL, Spark Structured Streaming et Spark ML pour l'analytique. PostgreSQL stocke les six tables d'indicateurs batch et un snapshot de la table de prédictions produit par le contrôle Spark.

```mermaid
flowchart LR
    A[data/sample.tsv<br/>Criteo] --> B[Producteur Python]
    B --> C[(Kafka KRaft<br/>topic ad-impressions<br/>3 partitions)]

    subgraph FROIDE[Voie froide]
      C -->|Structured Streaming<br/>archivage Parquet| D[(HDFS<br/>NameNode + 2 DataNodes<br/>réplication 2)]
      D -->|Spark SQL| E[Indicateurs batch]
      D -->|Spark ML| F[Entraînement<br/>3 modèles + tuning]
      F --> G[Modèle sauvegardé<br/>PipelineModel dans HDFS]
    end

    subgraph CHAUDE[Voie chaude]
      C -->|Structured Streaming| H[Inférence en temps réel]
      G -.->|chargé au démarrage| H
    end

    E --> I[(PostgreSQL)]
    H --> I
    I --> J[Tableau de bord<br/>Streamlit, bonus]

    subgraph SPARK[Cluster Spark]
      S1[Spark master] --- S2[Worker 1]
      S1 --- S3[Worker 2]
    end
```

Tous les traitements Spark (archivage, indicateurs, entraînement, inférence) sont soumis au cluster Spark (1 master et 2 workers). Les jobs en streaming utilisent des checkpoints stockés dans HDFS pour permettre la reprise après arrêt.

| Couche | Composant | Rôle | Image / version | État |
|---|---|---|---|---|
| Ingestion | `kafka` | Broker en mode KRaft (sans Zookeeper) | `apache/kafka:3.7.0` | **Implémenté** |
| Ingestion | `kafka-init` | Crée le topic `ad-impressions` (3 partitions) | `apache/kafka:3.7.0` | **Implémenté** |
| Ingestion | `producer` | Rejoue le fichier Criteo en événements JSON | Python 3.11, `kafka-python==2.0.2` | **Implémenté** |
| Ingestion | `consumer-check` | Relit le topic pour vérifier l'ingestion | Python 3.11 | **Implémenté** |
| Stockage | `namenode` | Métadonnées HDFS | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` (Hadoop 3.2.1) | **Implémenté** |
| Stockage | `datanode1`, `datanode2` | Blocs HDFS, réplication 2, deux volumes distincts | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | **Implémenté** |
| Stockage | `hdfs-init` | Attend les 2 DataNodes, crée `/data`, `/checkpoints`, `/models`, `/indicators` | image NameNode | **Implémenté** |
| Traitement | `spark-master` | Ordonnanceur du cluster Spark | `apache/spark:3.5.6` + connecteur Kafka (`infra/spark`) | **Implémenté** |
| Traitement | `spark-worker-1`, `spark-worker-2` | Exécution des jobs Spark | même image | **Implémenté** |
| Stockage | `archiver` | Job Structured Streaming Kafka → HDFS (Parquet) | PySpark (`streaming/kafka_to_hdfs.py`) | **Implémenté** |
| Stockage | `spark-job` | Jobs batch à la demande (indicateurs) | PySpark (`batch/indicators.py`) | **Implémenté** |
| Traitement | `spark-job` (ML) | Entraînement : 3 techniques, réglage, modèle versionné dans HDFS | PySpark (`batch/train_model.py`) | **Implémenté** |
| Traitement | `predictor` | Voie chaude : Kafka → modèle → prédictions dans HDFS (profil `inference`) | PySpark (`streaming/predict_stream.py`) | **Implémenté** |
| Restitution | `postgres` | Tables des indicateurs batch et des prédictions contrôlées | PostgreSQL 16.6 | **Implémenté** |
| Restitution | `dashboard` | Indicateurs batch, qualité des données et prédictions (bonus) | Streamlit + Plotly | Implémenté (profil `dashboard`) |

Le tableau de bord Streamlit est un bonus. PostgreSQL est démarré par Compose et conserve ses données dans le volume `postgres-data`.

## 2. Détail de la couche d'ingestion (implémentée)

```
data/sample.tsv ──► producer.py ──► Kafka (topic ad-impressions, 3 partitions) ──► consommateurs
 (échantillon          (JSON, 1 événement          KRaft, sans Zookeeper           (check_topic.py ici ;
  Criteo)               par impression)                                             Spark Structured Streaming ensuite)
```

| Service | Image | Rôle |
|---|---|---|
| `kafka` | `apache/kafka:3.7.0` | Broker en mode KRaft (broker + contrôleur) |
| `kafka-init` | `apache/kafka:3.7.0` | Crée le topic `ad-impressions` (3 partitions) puis s'arrête |
| `producer` | build `./ingestion` (Python 3.11) | Rejoue le fichier TSV vers Kafka (profil `tools`) |
| `consumer-check` | build `./ingestion` | Lit le topic pour vérifier le contenu (profil `tools`) |

## 3. Détail de la couche de stockage (implémentée)

```
Kafka (ad-impressions, 3 partitions)
   │  Spark Structured Streaming (job « archiver », sur le cluster Spark)
   ▼
HDFS : /data/impressions (archive brute) ──► Spark deduplicate.py ──► /data/impressions_dedup
                                                                  └──► Spark SQL (indicators.py) ──► /indicators
   │                       │
   │                       └─ blocs répartis sur datanode1 et datanode2 (volumes distincts)
   └─ /checkpoints/archiver : offsets Kafka déjà archivés (reprise après arrêt)
```

| Élément | Choix |
|---|---|
| Format d'archivage | **Parquet** (colonnes typées : `label` int, `I1..I13` int, `C1..C26` string, `event_id` long, `event_time` timestamp) + métadonnées Kafka (`kafka_partition`, `kafka_offset`, `kafka_timestamp`) |
| Réplication HDFS | **2** (`HDFS_CONF_dfs_replication` dans `infra/hadoop/hadoop.env`, et `spark.hadoop.dfs.replication=2` côté clients Spark) |
| Volumes persistants | `namenode-data`, `datanode1-data`, `datanode2-data` (un volume par DataNode) et `kafka-data` |
| Cluster Spark | 1 master + 2 workers (2 cœurs et 1 Go chacun, soit 4 cœurs ; `archiver` n'en garde qu'1, les 3 autres restent disponibles pour les jobs batch, le ML et le streaming). Tous les jobs sont soumis avec `spark-submit --master spark://spark-master:7077` (script `infra/spark/submit.sh`) |
| Micro-lots | un lot toutes les 30 s, 100 000 messages maximum par lot (`--trigger-seconds`, `--max-offsets`) |
| Reprise | `checkpointLocation` dans HDFS : le job relancé reprend aux offsets Kafka mémorisés |
| Garantie | Écriture **exactement une fois** vers HDFS : source Kafka rejouable + checkpoint + journal des fichiers du sink Parquet de Spark. Un doublon n'apparaît que si le producteur renvoie les mêmes lignes ; il se détecte avec `event_id` (`rows` ≠ `distinct_events` dans `summary`) |

`batch/deduplicate.py` construit d'abord la copie analytique `/data/impressions_dedup`, sans modifier l'archive brute. `batch/indicators.py` calcule ensuite `summary`, `by_partition`, `missing`, `numeric_stats`, `ctr_by_c1` et `ctr_by_i1_range` sur cette copie, puis publie les résultats dans PostgreSQL.

Un récapitulatif de conformité à la fiche et les résultats obtenus figurent dans [`docs/livrable3-stockage.md`](docs/livrable3-stockage.md).

### Concepts HDFS et Spark utilisés

- **NameNode** : garde les métadonnées (quel fichier = quels blocs, sur quels DataNodes). Il ne stocke pas les données.
- **DataNode** : stocke les blocs (128 Mo par défaut) et envoie un heartbeat au NameNode toutes les 3 secondes.
- **Réplication 2** : chaque bloc existe sur les 2 DataNodes ; la perte d'un DataNode ne perd aucune donnée.
- **Parquet** : format en colonnes, compressé, rapide à lire pour l'analyse.
- **Structured Streaming** : traite le flux Kafka par micro-lots et écrit en HDFS ; le **checkpoint** permet la reprise sans perte.
- **Cluster Spark** : le master répartit les tâches entre les workers ; les 3 partitions Kafka sont lues en parallèle par les tâches.

## 4. Données

- Source : Criteo Display Advertising Challenge (Kaggle / Criteo AI Lab).
- **Conditions d'utilisation** : dataset destiné à la recherche et à un usage **non commercial** (licence indiquée par Criteo : CC BY-NC-SA 3.0 ; à reconfirmer sur la page officielle du dataset et à citer dans le rapport). Notre usage est strictement pédagogique.
- Fichier d'origine `train.txt` : TSV, colonne 1 = `label` (1 = clic), colonnes 2–14 = `I1…I13` (numériques, valeurs manquantes), colonnes 15–40 = `C1…C26` (catégorielles hachées et anonymisées).
- Volume : environ 45 millions de lignes (≈ 11 Go). Nous travaillerons sur un **échantillon** (les 2 000 000 premières lignes) pour tenir sur des machines d'étudiants.
- Sens d'un événement : une impression publicitaire affichée à un internaute ; `label` indique s'il a cliqué.
- Le fichier d'origine n'a **ni identifiant ni horodatage** : le producteur ajoute `event_id` (numéro de ligne) et `event_time` (heure d'envoi). Ces deux champs sont **simulés**.
- Variables explicatives : `I1…I13` et `C1…C26`, toutes disponibles au moment de la prédiction. Cible : `label`.
- L'exécution documentée utilise `data/sample.tsv`. Confirmer sa provenance et distinguer données réelles et synthétiques avant de présenter les métriques comme résultats métier.

### Format d'un événement (JSON)

```json
{"label": "0", "I1": "1", "I2": null, "...": "...", "C1": "68fd1e64", "C2": "80e26c9b", "...": "...",
 "event_id": 12, "event_time": 1762358400.123}
```

Les valeurs manquantes sont envoyées à `null`. Les champs `I*` et `label` sont des chaînes à ce stade : le typage est fait côté Spark.

## 5. Prérequis

- Docker Desktop (ou Docker Engine) avec Docker Compose v2. Sous Windows, Docker Desktop avec WSL2.
- Ressources : **8 Go de RAM au minimum sur la machine** (testé sur 8 Go) et environ **8 Go de disque** pour les images (Hadoop, Spark, Kafka) et les volumes. Sous Windows, limiter Docker à 5 Go dans le fichier `%USERPROFILE%\.wslconfig` (lignes `[wsl2]`, `memory=5GB`, `swap=2GB`), puis `wsl --shutdown` et relancer Docker Desktop. Avec 16 Go ou plus, aucun réglage particulier n'est nécessaire.
- Accès Internet au premier lancement (téléchargement des images et du connecteur Kafka de Spark).
- Ports libres sur la machine : 29092 (Kafka), 9870 (NameNode), 9864 et 9865 (DataNodes), 8080 (Spark master), 8081 et 8082 (workers), 4040 (job d'archivage).
- Python 3.11 (ou `py` sous Windows) pour générer le faux échantillon.
- Pour les vraies données : le fichier `train.txt` de Criteo (non fourni dans ce dépôt).

## 6. Lancement pas à pas

### Linux / macOS / Git Bash / WSL

```bash
# 1. Variables d'environnement
cp .env.example .env

# 2. Échantillon
python scripts/generate_fake_sample.py 100000 data/sample.tsv    # DONNÉES FICTIVES (test)
#    ou, avec le vrai dataset :
scripts/make_sample.sh /chemin/vers/train.txt 2000000
```

### Windows (PowerShell)

```powershell
copy .env.example .env
python scripts\generate_fake_sample.py 100000 data\sample.tsv    # DONNÉES FICTIVES (test)
# vrai dataset :
python -c "import itertools; open('data/sample.tsv','w',encoding='utf-8',newline='\n').writelines(itertools.islice(open(r'C:\chemin\train.txt',encoding='utf-8'),2000000))"
```

Vérifier que `data/sample.tsv` n'est pas vide (`dir data` : taille supérieure à 0).

### Démarrage de Kafka et test (toutes plateformes)

```bash
# 3. Démarrer Kafka et créer le topic
docker compose up -d kafka kafka-init
docker compose logs kafka-init          # DOIT afficher « PartitionCount: 3 »

# 4. Publier des événements (ex. 20 000 lignes à 500 msg/s)
docker compose run --rm producer producer.py --rate 500 --end 20000

# 5. Vérifier ce qui est dans Kafka
docker compose run --rm consumer-check check_topic.py --show 3 --group test1 --timeout 20
```

Résultat attendu à l'étape 5 : `Total lu : 20000 | par partition : {0: ~6700, 1: ~6700, 2: ~6700} | clics (label=1) : ...`.

### Pièges connus

- **Vérifiez `PartitionCount: 3` avant de lancer le producteur ou un consommateur.** Si un client se connecte avant que `kafka-init` ait créé le topic, Kafka le crée automatiquement avec **1 seule partition** (tous les messages arrivent alors dans la partition 0). Correction :
  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic ad-impressions
  docker compose up kafka-init
  ```
- Un consommateur reprend là où son groupe s'est arrêté : pour relire le topic depuis le début, utilisez un **nouveau nom de groupe** (`--group test2`, etc.). Sinon il affiche `Total lu : 0`.
- Si `data/sample.tsv` est vide (0 octet), le producteur n'envoie rien : régénérez le fichier.

### Couche de stockage : HDFS, Spark et archivage (toutes plateformes)

Les commandes sont identiques sous PowerShell, Git Bash et Linux. Prérequis : l'ingestion fonctionne (étapes 3 à 5 ci-dessus) et `data/sample.tsv` contient 100 000 lignes.

```bash
# 6. Démarrer HDFS et le cluster Spark
#    (1er lancement : téléchargement des images et construction de l'image Spark, plusieurs minutes)
docker compose build spark-master        # construit l'image Spark UNE SEULE FOIS (évite une construction en parallèle)
docker compose up -d namenode datanode1 datanode2 hdfs-init spark-master spark-worker-1 spark-worker-2
docker compose logs hdfs-init            # doit finir par « HDFS prêt : 2 DataNodes, réplication 2 »

# 7. Vérifier le cluster
docker compose exec namenode hdfs dfsadmin -report     # « Live datanodes (2) »
#    Interfaces : http://localhost:9870 (onglet Datanodes : 2 nœuds)  http://localhost:8080 (2 workers ALIVE)

# 8. Constituer l'historique : publier les 80 000 premières lignes dans Kafka (vitesse maximale)
docker compose run --rm producer producer.py --rate 0 --end 80000

# 9. Lancer l'archivage Kafka -> HDFS (job permanent, démarre aussi Kafka et crée le topic si besoin)
docker compose up -d archiver
docker compose logs archiver             # attendre « Archivage démarré » (Ctrl+C pour quitter les logs)

# 10. Vérifier l'historique dans HDFS (compter ~1 minute : un lot toutes les 30 s)
docker compose exec namenode hdfs dfs -ls /data/impressions
docker compose exec namenode hdfs fsck /data/impressions -files -blocks -locations
#    fsck doit afficher « Default replication factor: 2 », « Average block replication: 2.0 » et 0 « Under-replicated blocks »

# 11. Arrêter brièvement l'archiveur, produire la copie sans doublons puis calculer les indicateurs
docker compose stop archiver
docker compose run --rm spark-job --driver-memory 512m /app/batch/deduplicate.py
docker compose run --rm spark-job --driver-memory 512m /app/batch/indicators.py
docker compose start archiver
#    impressions_dedup : rows = distinct_events ; pour 80 000 IDs, les deux valent 80 000
```

**Test de reprise (aperçu)** : arrêter le job, publier des événements pendant l'arrêt, relancer, puis vérifier qu'aucun événement n'est perdu ni dupliqué.

```bash
docker compose stop archiver
docker compose run --rm producer producer.py --rate 0 --start 80000 --end 90000
docker compose start archiver
#    après ~1 minute : arrêter archiver puis relancer l'étape 11 pour rafraîchir la copie et les indicateurs
```

**Test unitaire local de la logique Spark** (sans Docker ni Kafka) : `pip install pyspark==3.5.6 numpy pytest` puis `python -m pytest tests -q`.

### Apprentissage automatique : Spark ML (toutes plateformes)

Prérequis : l'archive HDFS est constituée (`rows = distinct_events` à l'étape 11). Sur une machine à 8 Go de RAM, **arrêter `archiver`** pendant l'entraînement : il libère des cœurs et de la mémoire.

```bash
# 12. Reconstruire l'image Spark (une seule fois : elle contient numpy, requis par Spark ML)
docker compose build spark-master
docker compose up -d --force-recreate spark-master spark-worker-1 spark-worker-2

# 13. Libérer le cluster, puis entraîner, comparer, régler et sauvegarder le modèle
docker compose stop archiver
docker compose run --rm spark-job --driver-memory 512m /app/batch/train_model.py

# 14. Vérifier le modèle et les métriques dans HDFS
docker compose exec namenode hdfs dfs -ls /models          # adclick_v<date> (conservée) et adclick_latest
docker compose exec namenode hdfs dfs -ls /indicators      # model_comparison, model_tuning, model_final
```

Méthode appliquée par `batch/train_model.py` :

| Étape | Choix | Raison |
|---|---|---|
| Découpage | **chronologique** par `event_id` : 60 % entraînement, 20 % validation, 20 % test | le modèle ne voit jamais le futur (pas de fuite de données) ; le test n'est utilisé qu'une fois |
| Variables numériques `I1..I13` | `Imputer` (médiane), assemblage, `StandardScaler` | valeurs manquantes ≈ 15 % ; échelles très différentes |
| Variables catégorielles `C1..C26` | `FeatureHasher` (1024 dimensions) | cardinalité très élevée ; pas de dictionnaire, valeurs inconnues acceptées, valeur manquante ignorée |
| Transformations apprises | sur l'**entraînement seulement** | pas de fuite d'information du test vers le modèle |
| Déséquilibre (≈ 25 % de clics) | poids de classe « balanced » (`weightCol`) | évite un modèle qui prédit toujours « pas de clic » |
| 3 techniques comparées | régression logistique, forêt aléatoire, GBT | linéaire, bagging d'arbres, boosting d'arbres |
| Choix de la technique | **AUC-PR** sur la validation | métrique adaptée aux classes déséquilibrées |
| Réglage | grille de 2 à 4 combinaisons sur la meilleure technique, évaluée sur la validation | machine de développement limitée |
| Évaluation finale | AUC-PR, AUC-ROC, précision, rappel, F1, matrice de confusion, comparée à la référence « jamais de clic » | l'exactitude seule serait trompeuse (≈ 75 % pour la référence) |
| Sauvegarde **versionnée** | `PipelineModel` complet (variables + classifieur) dans `/models/adclick_v<date>` (conservé) et `/models/adclick_latest` (version courante) | traçabilité de chaque entraînement ; le modèle inclut les préparations nécessaires à l'inférence |

Options : `--max-rows N` (limiter les lignes), `--hash-features N`, `--skip-tuning`.

Si le fichier est synthétique avec des labels tirés au hasard, les métriques ne mesurent que le fonctionnement technique. Les résultats réellement observés le 17/12/2026 sont consignés dans [`docs/livrable4-ml-streaming.md`](docs/livrable4-ml-streaming.md) ; confirmer la provenance de `data/sample.tsv` avant leur interprétation métier.

### Voie chaude : inférence en streaming (toutes plateformes)

Prérequis : le modèle `/models/adclick_latest` existe (étape 14). `predict_stream.py` le charge **une seule fois au démarrage**, lit les **nouveaux** événements du topic Kafka (`startingOffsets=latest` au premier démarrage), applique le pipeline complet (variables + classifieur) et écrit les prédictions dans `/predictions` (Parquet) avec `latency_seconds`, le délai entre le message Kafka et la prédiction. Un checkpoint (`/checkpoints/predictor`) permet la reprise.

```bash
# 15. Démarrer la voie chaude (démarre aussi Kafka si besoin ; l'archivage peut rester arrêté)
docker compose up -d predictor
docker compose logs predictor            # attendre « Modèle chargé » puis « Prédiction démarrée » (Ctrl+C pour quitter les logs)

# 16. Publier de NOUVEAUX événements (lignes 80000 à 80500 de data/sample.tsv), à 50 messages/s
docker compose run --rm producer producer.py --rate 50 --start 80000 --end 80500

# 17. Contrôler les prédictions (compter ~30 s) : nombre, matrice de confusion, délai observé
docker compose run --rm spark-job --driver-memory 512m /app/batch/check_predictions.py
#    summary : predictions = distinct_events = 500 ; latency : délai moyen, médian, 95e centile, maximum

# 18. Arrêter la voie chaude
docker compose stop predictor
```

Si le modèle n'existe pas, `predictor` s'arrête avec le message « Modèle introuvable » et la commande à lancer (étape 13). Interface web du job : http://localhost:4041.

### Restitution dans PostgreSQL

PostgreSQL est lancé par Compose avec le volume persistant `postgres-data`. Les jobs Spark utilisent le driver JDBC PostgreSQL embarqué dans l'image Spark. Ajoutez `POSTGRES_DB=adclick`, `POSTGRES_USER=adclick` et un mot de passe local choisi dans votre `.env` existant (ne remplacez pas ce fichier et ne le commitez jamais). Reconstruisez l'image Spark pour inclure le driver, puis démarrez PostgreSQL :

```powershell
docker compose build spark-master
docker compose up -d postgres
```

`batch/indicators.py` publie les résultats sous `batch_summary`, `batch_by_partition`, `batch_missing`, `batch_numeric_stats`, `batch_ctr_by_c1` et `batch_ctr_by_i1_range`. Après le contrôle d'inférence, `batch/check_predictions.py` actualise la table `predictions` depuis le snapshot Parquet dans HDFS. Les tables sont recréées à chaque exécution du job correspondant (publication idempotente).

Vérifier les tables et quelques mesures :

```powershell
docker compose exec postgres psql -U adclick -d adclick -c "\dt"
docker compose exec postgres psql -U adclick -d adclick -c "SELECT * FROM batch_summary;"
docker compose exec postgres psql -U adclick -d adclick -c "SELECT COUNT(*) AS predictions, COUNT(DISTINCT event_id) AS distinct_events FROM predictions;"
```

Les commandes ci-dessus utilisent les valeurs locales par défaut. Si `.env` définit un autre utilisateur ou une autre base, remplacez `adclick` dans les options `-U` et `-d`.

### Tableau de bord Streamlit (bonus)

Le tableau de bord lit les tables PostgreSQL publiées par Spark. Il présente le volume d'impressions, le CTR, la répartition par partition, les CTR par tranche I1 et catégorie C1, les valeurs manquantes, les statistiques numériques et, lorsque la table `predictions` existe, les latences et la matrice de confusion. Le cache se rafraîchit toutes les 30 secondes ; le bouton latéral déclenche une actualisation immédiate.

```powershell
docker compose --profile dashboard up -d --build dashboard
```

Ouvrir [http://localhost:8501](http://localhost:8501). Pour arrêter le dashboard :

```powershell
docker compose stop dashboard
```

Le profil est optionnel : les services du pipeline restent indépendants du dashboard. Les identifiants PostgreSQL sont transmis par les variables Compose existantes et ne sont pas enregistrés dans l'image.

### Pièges connus du stockage

- **Ne remettre à zéro qu'un seul côté (Kafka ou HDFS) rend le checkpoint incohérent** : le job échoue en signalant que des offsets Kafka ont changé. Pour repartir proprement, tout effacer ensemble : `docker compose down -v` (voir ci-dessous).
- Si `hdfs-init` affiche longtemps « attente des 2 DataNodes... », consulter `docker compose logs datanode1 datanode2`.
- Relancer le producteur sur les mêmes lignes crée des **doublons** dans l'archive (mêmes `event_id`) : `rows` devient supérieur à `distinct_events` dans `summary`.
- Si un port est déjà utilisé (par exemple 8080), modifier le mapping de ports dans `docker-compose.yml` (ex. `"8088:8080"`).
- **Machine à 8 Go de RAM** : ne démarrer que les services utiles à l'étape en cours (Kafka et `archiver` ne sont pas nécessaires pour relire l'historique), arrêter `archiver` pendant les jobs batch (`docker compose stop archiver`) et réduire la mémoire du job avec `docker compose run --rm spark-job --driver-memory 512m /app/batch/indicators.py`.
- Si Docker répond `500 Internal Server Error` : le moteur a manqué de mémoire. Quitter Docker Desktop, `wsl --shutdown`, relancer Docker Desktop (ne jamais utiliser « Clean / Purge data », qui efface HDFS et Kafka).
- Les images Hadoop utilisées (`bde2020`) sont anciennes (Hadoop 3.2.1) mais très répandues ; elles sont compatibles avec le client Hadoop de Spark 3.5.

Options du producteur : `--rate` (messages/s, 0 = vitesse max), `--start` / `--end` (plage de lignes), `--topic`, `--dry-run` (affiche le JSON sans Kafka).

Découpage prévu pour la suite : lignes 0 → 1 600 000 pour constituer l'historique (envoi rapide), lignes 1 600 000 → 2 000 000 pour la démonstration en direct (20 à 50 msg/s).

### Observer plusieurs consommateurs

```bash
# Même groupe dans deux terminaux : les 3 partitions se répartissent entre les deux consommateurs
docker compose run --rm consumer-check check_topic.py --group g1
# Groupe différent : il reçoit tous les messages indépendamment
docker compose run --rm consumer-check check_topic.py --group g2
```

Depuis la machine hôte, Kafka est joignable sur `localhost:29092`.

### Arrêt et nettoyage

```bash
docker compose stop        # met tout en pause, conserve les conteneurs et les données
docker compose down        # supprime les conteneurs, CONSERVE les volumes (Kafka, HDFS, checkpoints) : état cohérent
docker compose down -v     # remise à zéro COMPLÈTE : supprime aussi Kafka, HDFS et les checkpoints
```

## 7. Concepts Kafka utilisés

- **Topic** : flux nommé d'événements (`ad-impressions`), divisé en **partitions** (3) pour le parallélisme.
- **Clé** : le producteur utilise `event_id` comme clé, ce qui répartit les messages entre les partitions.
- **Producteurs / consommateurs multiples** : plusieurs producteurs peuvent écrire dans le même topic ; plusieurs consommateurs peuvent lire, soit en se partageant les partitions (même groupe), soit chacun l'intégralité (groupes différents). C'est ce qui permettra à Spark (archivage et inférence) de lire le même flux indépendamment.
- **Garanties** : `acks=all` côté producteur ; un seul broker ici (facteur de réplication 1), ce qui est suffisant pour un cluster simulé.

## 8. Structure du dépôt

```
ingestion/   producer.py, check_topic.py, Dockerfile        streaming/  kafka_to_hdfs.py (archivage), predict_stream.py (voie chaude)
batch/       indicators.py, train_model.py, check_predictions.py  dashboard/  app.py, Dockerfile, requirements.txt
infra/       hadoop/hadoop.env, spark/Dockerfile, spark/submit.sh
scripts/     échantillon (fictif ou réel)                    tests/      test_storage_logic.py, test_ml_logic.py, test_streaming_logic.py (Spark local)
data/        non versionné                                   docs/       livrable3-stockage.md (conformité, résultats)
docker-compose.yml   .env.example   .gitattributes   README.md
```

## 9. Limites connues et suite

- `event_id` et `event_time` sont simulés ; `event_time` représente l'heure du rejeu, pas celle de l'impression réelle. Pour le découpage temporel train/test, l'ordre de `event_id` fera foi.
- Les doublons causés par un renvoi des mêmes lignes par le producteur restent dans l'archive brute `/data/impressions`. `batch/deduplicate.py` reconstruit `/data/impressions_dedup` en gardant la première occurrence par `event_id`; l'analyse batch lit cette copie et doit être relancée après chaque nouveau lot archivé. L'entraînement retire lui aussi les doublons à la lecture.
- Un micro-lot toutes les 30 s produit de petits fichiers Parquet ; un compactage pourra être ajouté.
- Un seul NameNode (pas de haute disponibilité) : acceptable pour un cluster simulé.
- Le sujet a été validé par l'enseignante ; citer la provenance exacte et les conditions d'utilisation du fichier `data/sample.tsv`.
- Le réglage reste volontairement petit (grille de 2 à 4 combinaisons) ; avec le vrai dataset, on pourra élargir la grille et augmenter `--hash-features`.
- Les indicateurs et le snapshot de prédictions sont publiés dans PostgreSQL depuis les jobs batch ; le dashboard bonus Streamlit se lance avec `docker compose --profile dashboard up -d --build dashboard`.
- Le job `predictor` charge le modèle au démarrage : pour utiliser une nouvelle version, le redémarrer (`docker compose restart predictor`).
- Contrôles PostgreSQL et reprise de l’archiveur exécutés ; les indicateurs finaux lisent la copie dédupliquée (300 500 lignes/IDs, 75 224 clics). `hdfs fsck /` confirme un état HEALTHY, 126 blocs et réplication moyenne 2.0. Après nouvelle ingestion, régénérer `/data/impressions_dedup` avant les indicateurs.
- Avant la remise : citer la provenance et les conditions d’utilisation de `data/sample.tsv`, et enregistrer la vidéo de 10 minutes. Le dashboard est un bonus.

## 10. Contributions

Le groupe est composé de deux étudiantes.

- **Hajar AITLAKSSIR** — orchestration Docker Compose et intégration de l'infrastructure ; mise en service et diagnostic de HDFS, Spark et Kafka ; intégration du modèle, de l'inférence, de PostgreSQL et du tableau de bord ; tests de reprise et contrôles HDFS ; intégration au dépôt de l'équipe par pull request.
- **Souhaila EL MOUJIBI** — préparation et documentation de l'échantillon ; producteur Kafka ; archivage, indicateurs Spark SQL, entraînement et inférence ; déduplication et contrôles associés ; synthèse des résultats.
- **Travail commun** — validation des métriques, test de reprise, vérification de HDFS, README, rapport et préparation de la démonstration.
