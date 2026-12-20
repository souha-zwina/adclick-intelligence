# Livrable 3 – Ingestion, stockage et analyse batch

Équipe : Hajar AITLAKSSIR et Souhaila EL MOUJIBI. Exécution observée le 17 décembre 2026.

## Résumé de conformité

| Exigence | Implémentation / preuve | État |
|---|---|---|
| Ingestion Kafka | Producteur Python, topic `ad-impressions`, 3 partitions ; 300 000 messages publiés sans ligne ignorée | Réalisé |
| Cluster de calcul | 1 master Spark et 2 workers distincts ; les jobs passent par `spark-submit` sur le cluster | Réalisé |
| Cluster HDFS | 1 NameNode, 2 DataNodes et volumes persistants distincts | Réalisé |
| Réplication | Facteur 2 ; `fsck` : système HEALTHY, réplication moyenne 2.0, 0 bloc manquant, 0 sous-répliqué | Réalisé |
| Archivage froid | Structured Streaming lit Kafka et écrit les événements en Parquet dans `/data/impressions`, avec checkpoint HDFS | Réalisé |
| Analyse historique | Spark DataFrame et Spark SQL calculent les volumes, taux de valeurs manquantes, statistiques numériques et taux de clic | Réalisé |
| Restitution | Les six tables d’indicateurs batch sont publiées par JDBC et visibles dans PostgreSQL | Validé : 6 tables batch présentes |
| Reprise après arrêt | Archiveur arrêté ; 500 nouveaux événements publiés pendant l’arrêt, puis repris depuis le checkpoint ; compteurs et fsck revérifiés | Validé |
| Copie analytique sans doublons | `batch/deduplicate.py` écrit `/data/impressions_dedup` en gardant une occurrence par `event_id`; l'archive brute reste conservée | Validé : 300 500 lignes / IDs distincts |

## Résultats de l’exécution

Après la reprise, HDFS contient **301 500 lignes physiques et 300 500 événements distincts**, IDs 0 à 300 499. Le total compte 75 451 clics (CTR physique = **25,025 %**). Les 1 000 répétitions préexistantes restent visibles dans `rows` versus `distinct_events`; les 500 nouveaux IDs ont été archivés une seule fois. Dédupliqué par `event_id`, l'ensemble contient 75 224 clics sur 300 500 événements (CTR = **25,033 %**). Répartition Kafka finale : partition 0 = 100 339, partition 1 = 100 716, partition 2 = 100 445.

Le brut reste dans `/data/impressions`. Le job `batch/deduplicate.py` a créé `/data/impressions_dedup`, avec une ligne par `event_id`. Les indicateurs ont été recalculés sur cette copie et publiés dans PostgreSQL. `batch/indicators.py` lit cette copie par défaut ; il faut la reconstruire après chaque nouvelle ingestion avant de rafraîchir les indicateurs.

Résultat analytique dédupliqué : **300 500 lignes, 300 500 IDs distincts, 75 224 clics**, CTR = **25,033 %**. Répartition par partition dans cette copie : 100 013, 100 386 et 100 101. Le résumé physique brut reste à 301 500 lignes / 300 500 IDs / 75 451 clics ; les deux nombres décrivent deux chemins différents.

Le contrôle HDFS final sur `/` a validé **126 blocs** et 53 881 668 octets, sans bloc corrompu, manquant ou sous-répliqué. État `HEALTHY`, 2 DataNodes, réplication par défaut 2 et réplication moyenne 2.0.

Quelques constats qualité calculés par Spark : valeurs manquantes de 42,95 % pour I1, 76,79 % pour I12 et 77,81 % pour C22. Les résultats complets sont dans la sortie conservée de `batch/indicators.py` et les tables HDFS sous `/indicators`.

## Restitution PostgreSQL

Les tables `batch_summary`, `batch_by_partition`, `batch_missing`, `batch_numeric_stats`, `batch_ctr_by_c1` et `batch_ctr_by_i1_range` sont écrites depuis Spark via JDBC. L’image Spark contient le driver PostgreSQL. Les six tables ont été publiées ; le dernier `batch_summary` reflète la copie dédupliquée : 300 500 lignes, 300 500 événements distincts et 75 224 clics.

## Provenance et limites à documenter

Le sujet métier a été validé par l’enseignante. Le producteur lit `data/sample.tsv` ; il reste à indiquer la provenance exacte et les conditions d’utilisation de cette copie. Les résultats ne doivent être qualifiés de résultats métier que si le fichier provient bien du dataset validé.

