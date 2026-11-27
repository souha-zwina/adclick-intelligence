# Livrable 4 – Apprentissage automatique et inférence en streaming

Équipe : Souhaila ELMOUJIBI, Hajar AITLAKSSIR. Suite du [livrable 3](livrable3-stockage.md) (ingestion et stockage).

> Toutes les valeurs ci-dessous viennent d'exécutions sur le cluster Docker, avec des **données fictives** au format
> Criteo (`scripts/generate_fake_sample.py`, 80 000 lignes). Leur étiquette (clic) est tirée au hasard,
> indépendamment des variables : **aucun modèle ne peut y apprendre**. Ces résultats prouvent le fonctionnement
> technique de la chaîne, pas la qualité d'un modèle. Les performances du projet seront celles du vrai dataset Criteo.

## 1. Conformité à la fiche

| Exigence de la fiche | Réalisation | État |
|---|---|---|
| Lire l'historique HDFS avec Spark pour entraîner un modèle | `batch/train_model.py`, exécuté sur le cluster (2 exécuteurs, 1 par worker) | Fait |
| Transformations apprises sur l'entraînement seulement | pipeline Spark ML ajusté sur le jeu d'entraînement (médiane, normalisation) ; hachage sans apprentissage | Fait |
| Variables disponibles au moment de la prédiction uniquement | seules `I1..I13` et `C1..C26` ; `event_id`, `event_time` et métadonnées Kafka exclus | Fait |
| Découpage sans fuite de données | découpage **chronologique** par `event_id` : 60 % / 20 % / 20 % | Fait |
| Référence simple de comparaison | « jamais de clic » (exactitude 0,7558 sur le test) | Fait |
| Comparer au moins 3 techniques | régression logistique, forêt aléatoire, GBT | Fait |
| Régler une technique | grille sur `regParam` de la régression logistique (3 valeurs), évaluée sur la validation | Fait |
| Métriques adaptées au déséquilibre | AUC-PR, AUC-ROC, précision, rappel, F1, matrice de confusion | Fait |
| Modèle sauvegardé, versionné, prêt pour l'inférence | `/models/adclick_v20261127_022430` (conservée) et `/models/adclick_latest` | Fait |
| Inférence en streaming avec source Kafka | `streaming/predict_stream.py` (Structured Streaming), charge le modèle au démarrage | Fait |
| Délai de prédiction observé | colonne `latency_seconds`, relue par `batch/check_predictions.py` | Fait |
| Reprise après arrêt de la voie chaude | checkpoint `/checkpoints/predictor` | **Non exécuté** (à faire et à documenter) |
| Écriture dans une base de données, tableau de bord | couche de restitution | À faire (livrable suivant) |
| Vrai dataset Criteo, rapport, vidéo | — | À faire |

## 2. Apprentissage : résultats (données fictives)

Découpage chronologique de 80 000 lignes : entraînement 47 969 (25,13 % de clics), validation 15 968 (25,14 %), test 16 063 (24,42 %).

**Comparaison sur la validation** (poids de classe équilibrés) :

| Technique | AUC-PR | AUC-ROC | Précision | Rappel | F1 | Exactitude | Durée |
|---|---|---|---|---|---|---|---|
| Régression logistique | 0,2573 | 0,5090 | 0,2597 | 0,4904 | 0,3395 | 0,5203 | 77 s |
| Forêt aléatoire | 0,2518 | 0,4995 | 0,2538 | 0,3843 | 0,3057 | 0,5611 | 74 s |
| GBT | 0,2524 | 0,5012 | 0,2526 | 0,5270 | 0,3415 | 0,4889 | 160 s |

Technique retenue (meilleure AUC-PR de validation) : régression logistique. Réglage de `regParam` : 0,001 → 0,2574 ; 0,01 → 0,2573 ; 0,1 → 0,2572. Le réglage ne change rien d'utile.

**Évaluation finale sur le test** (utilisé une seule fois) :

| | AUC-PR | AUC-ROC | Précision | Rappel | F1 | Exactitude |
|---|---|---|---|---|---|---|
| Régression logistique réglée | 0,2425 | 0,4938 | 0,2375 | 0,4486 | 0,3105 | 0,5135 |
| Référence « jamais de clic » | 0,2442 | 0,5000 | 0,0000 | 0,0000 | 0,0000 | 0,7558 |

Matrice de confusion (test) : TP = 1 760, FP = 5 652, FN = 2 163, TN = 6 488.

**Lecture.**
- L'AUC-ROC (0,49 à 0,51 pour les trois techniques) et l'AUC-PR (proche du taux de clic de 0,24 à 0,25) montrent que le modèle ne fait pas mieux que le hasard. Les écarts entre techniques (0,2573, 0,2518, 0,2524) et l'effet du réglage (0,0002) sont du bruit : **le choix de la technique n'est pas interprétable sur ces données**.
- L'exactitude du modèle (0,5135) est inférieure à celle de la référence (0,7558). Ce n'est pas une anomalie : les poids de classe équilibrés poussent le modèle à prédire « clic » sur environ 46 % des lignes (TP + FP = 7 412 sur 16 063). L'exactitude seule est trompeuse sur des classes déséquilibrées ; la précision de 0,2375 est le taux de clic de base, ce qui confirme l'absence de signal.
- La durée totale de l'entraînement (comparaison, réglage, réentraînement, sauvegarde) est d'environ 8 minutes sur le cluster de développement (2 cœurs au total, exécuteurs de 512 Mo).

## 3. Inférence en streaming : résultats (données fictives)

Procédure : `predictor` démarré, puis 500 nouveaux événements publiés (lignes 80 000 à 80 499) à 50 messages par seconde. Contrôle par `batch/check_predictions.py` :

| Indicateur | Valeur |
|---|---|
| Prédictions / événements distincts | 500 / 500 (identifiants 80 000 à 80 499, aucun doublon) |
| Clics réels / clics prédits | 127 (25,4 %) / 226 (45,2 %) |
| Matrice de confusion (réel, prédit) | (0,0) = 207 ; (0,1) = 166 ; (1,0) = 67 ; (1,1) = 60 |
| Précision / rappel / F1 / exactitude | 0,2655 / 0,4724 / 0,3399 / 0,534 |
| Probabilités de clic | comprises entre 0,39 et 0,55 sur les exemples : modèle quasi indécis |

**Délai observé entre le message Kafka et la prédiction (secondes) :**

| Moyenne | Médiane | 95e centile | Maximum |
|---|---|---|---|
| 17,06 | 4,64 | 38,75 | 39,25 |

**Lecture.**
- La médiane de 4,6 s est cohérente avec un micro-lot de 5 secondes : en régime normal, un événement est prédit dans les secondes qui suivent sa publication.
- La distribution est très étalée (moyenne bien supérieure à la médiane, maximum proche de 39 s) : une partie des événements a attendu plusieurs dizaines de secondes. La cause n'a pas été diagnostiquée. Hypothèses plausibles : démarrage à froid du premier micro-lot (chargement des classes, du modèle) et ressources très limitées (1 cœur, 512 Mo pour l'exécuteur, machine de développement de 8 Go de RAM). Le détail durée par micro-lot est consultable dans l'interface du job (http://localhost:4041, onglet « Structured Streaming »).
- Les probabilités et la matrice de confusion confirment le constat de l'apprentissage : sans signal dans les données fictives, les prédictions sont proches du hasard.

## 4. Limites connues

- Données fictives : aucune conclusion sur la qualité du modèle ; vrai dataset Criteo et validation du sujet par l'enseignant à faire.
- Réglage volontairement minimal (une grille de 3 valeurs), imposé par la machine de développement.
- Le modèle est chargé une seule fois au démarrage de `predictor` : pour utiliser une nouvelle version, redémarrer le job.
- Délai de prédiction non stabilisé sur cette machine (voir §3).
- Les prédictions sont écrites dans HDFS (`/predictions`) ; leur écriture en base de données et le tableau de bord relèvent de la couche de restitution.
- Test de reprise de la voie chaude non encore exécuté.
