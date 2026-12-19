# Livrable 4 – Apprentissage et inférence en streaming

Équipe : Hajar AITLAKSSIR et Souhaila EL MOUJIBI. Exécution observée le 17 décembre 2026.

## Conformité ML

| Exigence | Réalisation | État |
|---|---|---|
| Découpage train / validation / test | Chronologique par `event_id` : 179 869 / 59 913 / 60 218 lignes | Réalisé |
| Transformations sans fuite | Pipeline Spark ML ajusté sur l’entraînement ; variables I1..I13 imputées et normalisées, C1..C26 hachées | Réalisé |
| Trois techniques comparées | Régression logistique, forêt aléatoire et GBT | Réalisé |
| Réglage | Grille de 4 couples `maxDepth` / `maxIter` sur le meilleur modèle | Réalisé |
| Évaluation et référence | AUC-PR, AUC-ROC, précision, rappel, F1, exactitude, matrice de confusion et référence « jamais de clic » | Réalisé |
| Modèle versionné | Pipeline sauvegardé dans `/models/adclick_v20261217_184549` et `/models/adclick_latest` | Réalisé |
| Inférence temps réel | Spark Structured Streaming lit Kafka, charge le modèle, écrit les prédictions Parquet dans HDFS et mesure le délai | Réalisé |
| Écriture en base | `batch/check_predictions.py` publie le snapshot HDFS dans la table PostgreSQL `predictions` | Validé : 1 150 lignes / 1 150 IDs distincts |
| Reprise du pipeline | Archiveur arrêté pendant l’envoi de 500 nouveaux IDs, puis redémarré depuis le checkpoint ; HDFS et PostgreSQL vérifiés | Validé |

## Comparaison sur validation

| Technique | AUC-PR | AUC-ROC | Précision | Rappel | F1 | Exactitude |
|---|---:|---:|---:|---:|---:|---:|
| Régression logistique | 0,4741 | 0,7127 | 0,3968 | 0,6916 | 0,5043 | 0,6334 |
| Forêt aléatoire | 0,4768 | 0,7100 | 0,4173 | 0,6362 | 0,5040 | 0,6625 |
| GBT | **0,5048** | **0,7264** | 0,4146 | 0,6807 | **0,5153** | 0,6548 |

La meilleure AUC-PR sur validation est obtenue par GBT. Réglage : profondeur 3 / 20 itérations = 0,4952 ; 3 / 40 = 0,5083 ; 5 / 20 = 0,5162 ; 5 / 40 = **0,5267**. Le modèle final utilise `maxDepth=5` et `maxIter=40`.

## Résultat final sur test

| Modèle | AUC-PR | AUC-ROC | Précision | Rappel | F1 | Exactitude |
|---|---:|---:|---:|---:|---:|---:|
| GBT réglé | **0,4971** | **0,7345** | 0,4082 | 0,6890 | 0,5126 | 0,6589 |
| Référence « jamais de clic » | 0,2604 | 0,5000 | 0 | 0 | 0 | 0,7396 |

Matrice de confusion sur le test : TP = 10 803, FP = 15 664, FN = 4 876, TN = 28 875. La référence a une exactitude supérieure parce qu’elle prédit toujours la classe majoritaire, mais elle ne trouve aucun clic. L’AUC-PR, le rappel et le F1 sont donc plus informatifs que l’exactitude seule. Le GBT améliore nettement l’AUC-PR par rapport au taux de base (0,2604), tout en conservant des faux positifs nombreux.

## Inférence en continu

Le modèle a été chargé depuis `/models/adclick_latest`. Après un premier démarrage trop tôt, 150 événements seulement avaient été prédits. Une fois les logs `Modèle chargé` et `Prédiction démarrée` observés, 500 événements de l’historique ont été envoyés, puis 500 IDs hors historique. Le snapshot final contient **1 150 prédictions pour 1 150 événements distincts**, IDs 80 350 à 80 999 et 300 000 à 300 499.

| Mesure | Résultat |
|---|---:|
| Clics réels / clics prédits | 266 / 434 |
| Vrais négatifs / faux positifs | 640 / 244 |
| Faux négatifs / vrais positifs | 76 / 190 |
| Délai moyen | 3,35 s |
| Délai médian | 1,68 s |
| Délai au 95e centile | 11,11 s |
| Délai maximum | 12,25 s |

### Limite de la démonstration streaming

La tranche 80 350–80 999 appartient à l’historique d’entraînement. En revanche, les IDs 300 000–300 499 sont hors historique et ont bien produit 500 prédictions supplémentaires. Sur cette tranche, la matrice de confusion dérivée des sorties globales est TN=254, FP=115, FN=43, TP=88 (131 clics réels, 203 clics prédits). Les délais affichés ci-dessus agrègent les 1 150 événements, y compris les démarrages à froid.

Pendant que l’archiveur était arrêté, les 500 IDs 300 000–300 499 ont été publiés. Après reprise, le brut a atteint 301 500 lignes et 300 500 IDs distincts. La copie analytique dédupliquée `/data/impressions_dedup` contient 300 500 lignes et le `batch_summary` actualisé rapporte 75 224 clics. `fsck /` a confirmé HDFS `HEALTHY`, deux DataNodes, réplication moyenne 2.0, 126 blocs validés, aucun bloc manquant, corrompu ou sous-répliqué.

## Provenance, équipe et livrables

Le dépôt utilise `data/sample.tsv`. Confirmer la provenance exacte, les conditions d’utilisation et la validation préalable par l’enseignante avant d’affirmer que les scores représentent des résultats sur le dataset Criteo authentique. La fiche de projet mentionne quatre étudiants, tandis que l’équipe déclarée ici comprend Hajar AITLAKSSIR et Souhaila EL MOUJIBI : demander à l’enseignante comment présenter le binôme si la composition à quatre n’est pas modifiable. Le rapport final doit préciser les contributions réellement effectuées par chacune, rester sous 20 pages et être accompagné de la vidéo de 10 minutes demandée.
