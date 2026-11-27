# Livrable 3 – Couche de stockage (voie froide)

Équipe : Souhaila ELMOUJIBI, Hajar AITLAKSSIR. Jalon visé : « Kafka → Spark → HDFS → analyse batch » (semaine 2 de la fiche). L'entraînement du modèle ML fera l'objet du livrable suivant.

> Toutes les valeurs ci-dessous viennent d'une exécution sur des **données fictives** au format Criteo
> (`scripts/generate_fake_sample.py`, 80 000 lignes). Ce sont des preuves de fonctionnement, pas des résultats métier.

## 1. Conformité à la fiche

| Exigence de la fiche | Réalisation | Où le vérifier | État |
|---|---|---|---|
| 1 master Spark + 2 workers distincts | `spark-master`, `spark-worker-1`, `spark-worker-2` (2 cœurs, 1 Go chacun) | http://localhost:8080 : 2 workers ALIVE | Fait |
| 1 NameNode + 2 DataNodes | `namenode`, `datanode1`, `datanode2` | `hdfs dfsadmin -report` : « Live datanodes (2) » | Fait |
| Réplication HDFS 2 | `HDFS_CONF_dfs_replication=2` + `spark.hadoop.dfs.replication=2` | `hdfs fsck /data/impressions` : « Average block replication: 2.0 » | Fait |
| Volumes persistants distincts | `namenode-data`, `datanode1-data`, `datanode2-data`, `kafka-data` | `docker volume ls` | Fait |
| Tous les traitements Spark sur le cluster | `submit.sh` : `--master spark://spark-master:7077` pour tous les jobs | http://localhost:8080 : applications listées | Fait |
| Source Structured Streaming = Kafka | `streaming/kafka_to_hdfs.py` (`readStream` format `kafka`) | `docker compose logs archiver` | Fait |
| Archivage dans HDFS en Parquet | `/data/impressions` (Parquet), checkpoint `/checkpoints/archiver` | `hdfs dfs -ls /data/impressions` | Fait |
| Lire l'historique avec Spark et calculer des indicateurs | `batch/indicators.py` (DataFrame + **Spark SQL** sur la vue `impressions`) | sorties `summary`, `missing`, `ctr_by_i1_range`… | Fait |
| Entraîner un modèle ML (3 techniques + tuning), modèle versionné | — | — | Hors périmètre de ce livrable (livrable suivant) |
| Reprise après arrêt | checkpoint HDFS ; procédure dans le README (§6) | test à exécuter et à documenter | **Non exécuté** |
| Dépôt : `/ingestion`, `/batch`, `/streaming`, `/infra`, `/docs` | présents (`/dashboard` viendra avec la restitution) | arborescence du dépôt | Fait |
| `docker-compose.yml`, Dockerfiles, versions fixées, `.env.example` | images à version fixée (Kafka 3.7.0, Hadoop 3.2.1, Spark 3.5.6, Python 3.11, kafka-python 2.0.2) | fichiers `infra/`, `ingestion/` | Fait |
| Données documentées (provenance, volume, identifiant, horodatage, variables, cible) | README §4 | README | Fait |
| Rapport, vidéo, vrai dataset Criteo, validation du sujet | — | — | **À faire** |

## 2. Résultats de l'analyse batch (données fictives)

Contrôle d'intégrité de l'archive après ingestion de 80 000 lignes :

| Indicateur | Valeur | Lecture |
|---|---|---|
| `rows` / `distinct_events` | 80 000 / 80 000 | aucune perte, aucun doublon |
| `min_event_id` / `max_event_id` | 0 / 79 999 | identifiants continus |
| Répartition par partition Kafka | 26 764 / 26 690 / 26 546 | les 3 partitions sont équilibrées (clé = `event_id`) |
| Clics / CTR | 19 993 / 0,2499 | classes déséquilibrées (≈ 25 % de clics) : l'exactitude seule est trompeuse |
| Valeurs manquantes | ≈ 15 % pour `I1..I13`, ≈ 5 % pour `C1..C26` | à traiter avant l'apprentissage (livrable suivant) |
| Moyenne des `I*` | ≈ 9,5 pour chaque colonne | cohérent avec la loi exponentielle du générateur fictif |

## 3. Limites connues de cette couche

- Un micro-lot toutes les 30 s produit de petits fichiers Parquet (compactage possible).
- Un seul NameNode, sans haute disponibilité : acceptable pour un cluster simulé.
- Permissions HDFS désactivées (`dfs.permissions.enabled=false`) pour simplifier : à ne pas reproduire en production.
- Cluster de développement limité en mémoire : l'archivage permanent n'utilise qu'1 cœur sur 4 pour laisser de la place aux autres jobs.
