#!/usr/bin/env python3
"""Spark ML : entraîne un modèle de prédiction de clic sur l'historique Parquet stocké dans HDFS.

Étapes (toutes exécutées sur le cluster Spark) :
  1. Lecture de <HDFS_URL>/data/impressions, suppression des doublons (event_id).
  2. Découpage CHRONOLOGIQUE par event_id (l'ordre d'arrivée simule le temps) :
        60 % entraînement | 20 % validation | 20 % test.
     Pas de découpage aléatoire : le modèle ne doit jamais voir le « futur » (fuite de données).
  3. Préparation des variables (Pipeline Spark ML), ajustée sur l'entraînement seulement :
        I1..I13 : valeurs manquantes -> médiane (Imputer), puis assemblage + normalisation ;
        C1..C26 : hachage (FeatureHasher) vers un vecteur de taille fixe -> pas de dictionnaire à
                  maintenir, valeurs jamais vues acceptées, valeur manquante ignorée.
  4. Déséquilibre (~25 % de clics) : chaque ligne reçoit un poids inversement proportionnel à la
     fréquence de sa classe (weightCol). Les métriques utilisées sont AUC-PR, précision, rappel, F1 :
     l'exactitude (accuracy) seule serait trompeuse.
  5. Comparaison de 3 techniques (régression logistique, forêt aléatoire, GBT) sur la VALIDATION.
  6. Réglage d'hyperparamètres de la meilleure technique (petite grille, évaluée sur la validation).
  7. Réentraînement final (entraînement + validation), évaluation UNE SEULE FOIS sur le TEST,
     comparaison avec une base de référence « ne jamais prédire de clic ».
  8. Sauvegarde VERSIONNÉE du PipelineModel complet : <HDFS_URL>/models/adclick_v<AAAAMMJJ_HHMMSS>
     (conservé à chaque entraînement) et copie <HDFS_URL>/models/adclick_latest (version que charge
     l'inférence en streaming). Métriques et version dans <HDFS_URL>/indicators/model_*.

Lancement (voir README) : docker compose run --rm spark-job /app/batch/train_model.py
"""
import argparse
import itertools
import os
import time

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import FeatureHasher, Imputer, StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

INT_COLS = ["I%d" % i for i in range(1, 14)]
CAT_COLS = ["C%d" % i for i in range(1, 27)]
SEED = 42


# ----------------------------------------------------------------------------- données
def load_events(spark, path, max_rows=0):
    """Lit l'archive, retire les doublons et ne garde que les lignes avec une étiquette."""
    df = spark.read.parquet(path).dropDuplicates(["event_id"]).where(F.col("label").isNotNull())
    if max_rows:
        df = df.orderBy("event_id").limit(max_rows)
    return df


def chrono_split(df, train=0.6, val=0.2):
    """Découpe par ordre d'event_id : (entraînement, validation, test)."""
    q = df.approxQuantile("event_id", [train, train + val], 0.001)
    cut_train, cut_val = q[0], q[1]
    tr = df.where(F.col("event_id") <= cut_train)
    va = df.where((F.col("event_id") > cut_train) & (F.col("event_id") <= cut_val))
    te = df.where(F.col("event_id") > cut_val)
    return tr, va, te


def add_class_weights(df, pos, neg):
    """Poids de classe « balanced » : n / (2 * n_classe). Les deux classes pèsent autant au total."""
    n = float(pos + neg)
    w_pos, w_neg = n / (2.0 * max(pos, 1)), n / (2.0 * max(neg, 1))
    return df.withColumn("weight", F.when(F.col("label") == 1, F.lit(w_pos)).otherwise(F.lit(w_neg)))


# ----------------------------------------------------------------------------- variables
def build_feature_pipeline(hash_features=1024):
    """Pipeline de préparation des variables : colonnes brutes -> colonne vectorielle « features »."""
    imputer = Imputer(strategy="median", inputCols=INT_COLS, outputCols=[c + "_imp" for c in INT_COLS])
    num_vec = VectorAssembler(inputCols=[c + "_imp" for c in INT_COLS], outputCol="num_raw")
    scaler = StandardScaler(inputCol="num_raw", outputCol="num_scaled", withMean=False, withStd=True)
    hasher = FeatureHasher(inputCols=CAT_COLS, outputCol="cat_hashed", numFeatures=hash_features,
                           categoricalCols=CAT_COLS)
    assembler = VectorAssembler(inputCols=["num_scaled", "cat_hashed"], outputCol="features")
    return Pipeline(stages=[imputer, num_vec, scaler, hasher, assembler])


# ----------------------------------------------------------------------------- techniques
def candidates():
    """Les 3 techniques comparées, avec leurs paramètres par défaut du projet."""
    common = dict(featuresCol="features", labelCol="label", weightCol="weight")
    return {
        "LogisticRegression": lambda **p: LogisticRegression(
            **common, **dict(dict(maxIter=30, regParam=0.01), **p)),
        "RandomForest": lambda **p: RandomForestClassifier(
            **common, seed=SEED, **dict(dict(numTrees=30, maxDepth=6), **p)),
        "GBT": lambda **p: GBTClassifier(
            **common, seed=SEED, **dict(dict(maxIter=20, maxDepth=4), **p)),
    }


def param_grids():
    """Petites grilles (4 combinaisons au plus) : la machine de développement est limitée."""
    return {
        "LogisticRegression": {"regParam": [0.001, 0.01, 0.1], "elasticNetParam": [0.0]},
        "RandomForest": {"numTrees": [20, 50], "maxDepth": [5, 8]},
        "GBT": {"maxDepth": [3, 5], "maxIter": [20, 40]},
    }


def expand_grid(grid):
    keys = sorted(grid)
    return [dict(zip(keys, values)) for values in itertools.product(*(grid[k] for k in keys))]


# ----------------------------------------------------------------------------- métriques
def evaluate(pred):
    """AUC-PR, AUC-ROC (sur rawPrediction) + matrice de confusion, précision, rappel, F1 (seuil 0.5)."""
    auc_pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(pred)
    auc_roc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred)
    c = {(r["label"], int(r["prediction"])): r["count"]
         for r in pred.groupBy("label", "prediction").count().collect()}
    tp, fp, fn, tn = c.get((1, 1), 0), c.get((0, 1), 0), c.get((1, 0), 0), c.get((0, 0), 0)
    total = tp + fp + fn + tn
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {
        "auc_pr": auc_pr, "auc_roc": auc_roc, "precision": precision, "recall": recall, "f1": f1,
        "accuracy": (tp + tn) / total if total else 0.0, "tp": tp, "fp": fp, "fn": fn, "tn": tn,
    }


def baseline_never_click(test_rows, test_clicks):
    """Référence : prédire « pas de clic » partout. Bonne exactitude, rappel nul : le piège du déséquilibre."""
    rate = test_clicks / test_rows if test_rows else 0.0
    return {"auc_pr": rate, "auc_roc": 0.5, "precision": 0.0, "recall": 0.0, "f1": 0.0,
            "accuracy": 1.0 - rate, "tp": 0, "fp": 0, "fn": test_clicks, "tn": test_rows - test_clicks}


def fmt(m):
    return "AUC-PR=%.4f AUC-ROC=%.4f precision=%.4f recall=%.4f F1=%.4f accuracy=%.4f" % (
        m["auc_pr"], m["auc_roc"], m["precision"], m["recall"], m["f1"], m["accuracy"])


def save_rows(spark, rows, path):
    spark.createDataFrame(rows).coalesce(1).write.mode("overwrite").parquet(path)


# ----------------------------------------------------------------------------- programme
def main():
    hdfs = os.getenv("HDFS_URL", "hdfs://namenode:9000")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", default=hdfs + "/data/impressions")
    ap.add_argument("--models-dir", default=hdfs + "/models", help="dossier des versions du modèle")
    ap.add_argument("--metrics-dir", default=hdfs + "/indicators")
    ap.add_argument("--hash-features", type=int, default=1024, help="taille du vecteur des variables C*")
    ap.add_argument("--max-rows", type=int, default=0, help="limiter le nombre de lignes (0 = tout)")
    ap.add_argument("--skip-tuning", action="store_true", help="sauter l'étape 6 (réglage)")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("adclick-train-model").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = load_events(spark, args.input, args.max_rows)
    train, val, test = chrono_split(df)

    feat_model = build_feature_pipeline(args.hash_features).fit(train)
    cols = ["event_id", "label"]

    def prepare(d):
        return feat_model.transform(d).select(*cols, "features")

    train_f, val_f, test_f = prepare(train).cache(), prepare(val).cache(), prepare(test).cache()
    n_tr, n_va, n_te = train_f.count(), val_f.count(), test_f.count()
    pos_tr = train_f.where("label = 1").count()
    pos_va = val_f.where("label = 1").count()
    pos_te = test_f.where("label = 1").count()
    print("Découpage chronologique : train=%d (clics %.2f%%) | val=%d (%.2f%%) | test=%d (%.2f%%)" % (
        n_tr, 100.0 * pos_tr / n_tr, n_va, 100.0 * pos_va / max(n_va, 1), n_te, 100.0 * pos_te / max(n_te, 1)),
        flush=True)

    train_w = add_class_weights(train_f, pos_tr, n_tr - pos_tr).cache()
    trval_w = add_class_weights(train_f.unionByName(val_f), pos_tr + pos_va,
                                (n_tr - pos_tr) + (n_va - pos_va)).cache()

    # 5. Comparaison de 3 techniques (entraînement -> validation)
    print("\n=== Comparaison des 3 techniques (jeu de VALIDATION) ===", flush=True)
    comparison, rows = {}, []
    for name, make in candidates().items():
        t0 = time.time()
        model = make().fit(train_w)
        m = evaluate(model.transform(val_f))
        secs = time.time() - t0
        comparison[name] = m
        print("%-19s %s  (%.0f s)" % (name, fmt(m), secs), flush=True)
        rows.append({"technique": name, "seconds": float(secs), **{k: float(v) for k, v in m.items()}})
    save_rows(spark, rows, args.metrics_dir + "/model_comparison")

    best = max(comparison, key=lambda n: comparison[n]["auc_pr"])
    print("\nMeilleure technique (AUC-PR validation) : %s" % best, flush=True)

    # 6. Réglage d'hyperparamètres de la meilleure technique (grille évaluée sur la validation)
    best_params = {}
    if not args.skip_tuning:
        print("\n=== Réglage de %s ===" % best, flush=True)
        trials, best_score = [], -1.0
        for params in expand_grid(param_grids()[best]):
            m = evaluate(candidates()[best](**params).fit(train_w).transform(val_f))
            print("%s -> AUC-PR validation = %.4f" % (params, m["auc_pr"]), flush=True)
            trials.append({"params": str(params), "auc_pr_validation": float(m["auc_pr"])})
            if m["auc_pr"] > best_score:
                best_score, best_params = m["auc_pr"], params
        save_rows(spark, trials, args.metrics_dir + "/model_tuning")
        print("Meilleurs paramètres : %s (AUC-PR validation %.4f)" % (best_params, best_score), flush=True)

    # 7. Réentraînement final puis évaluation unique sur le test
    final_clf = candidates()[best](**best_params).fit(trval_w)
    final_m = evaluate(final_clf.transform(test_f))
    base_m = baseline_never_click(n_te, pos_te)
    print("\n=== Résultat final sur le TEST (%s) ===" % best, flush=True)
    print("Modèle   : %s" % fmt(final_m), flush=True)
    print("Référence « jamais de clic » : %s" % fmt(base_m), flush=True)
    print("Matrice de confusion (test) : TP=%d FP=%d FN=%d TN=%d" % (
        final_m["tp"], final_m["fp"], final_m["fn"], final_m["tn"]), flush=True)
    version = time.strftime("%Y%m%d_%H%M%S")
    info = {"version": version, "train_rows": n_tr, "val_rows": n_va, "test_rows": n_te,
            "hash_features": args.hash_features}
    save_rows(spark, [
        {"model": best + " (réglé)", "params": str(best_params), **info, **{k: float(v) for k, v in final_m.items()}},
        {"model": "baseline jamais de clic", "params": "", **info, **{k: float(v) for k, v in base_m.items()}},
    ], args.metrics_dir + "/model_final")

    # 8. Sauvegarde VERSIONNÉE du pipeline complet : variables + classifieur
    #    (le pipeline accepte des lignes brutes : il est réutilisable tel quel par l'inférence en streaming)
    full = PipelineModel(stages=feat_model.stages + [final_clf])
    versioned = "%s/adclick_v%s" % (args.models_dir, version)
    latest = "%s/adclick_latest" % args.models_dir
    full.write().overwrite().save(versioned)
    full.write().overwrite().save(latest)
    print("\nModèle sauvegardé : %s (version conservée) et %s (version courante)" % (versioned, latest), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
