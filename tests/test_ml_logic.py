"""Test local (Spark en mode local, sans Docker) de la couche ML : batch/train_model.py.

Données synthétiques AVEC un signal (le clic dépend de I1 et de C1) pour vérifier que :
  1. le découpage est chronologique, sans chevauchement ni perte ;
  2. les poids de classe équilibrent les deux classes ;
  3. le pipeline de variables gère les valeurs manquantes ;
  4. le modèle apprend (AUC-PR bien au-dessus de la base de référence) ;
  5. le programme complet tourne, sauvegarde le modèle et celui-ci se recharge et prédit.

Lancement :  pip install pyspark==3.5.6 numpy pytest && python -m pytest tests -q
"""
import os
import random
import sys

import pytest

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "batch"))

pyspark = pytest.importorskip("pyspark")
from pyspark.ml import PipelineModel  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType  # noqa: E402

import train_model  # noqa: E402

SCHEMA = StructType(
    [StructField("event_id", LongType()), StructField("label", IntegerType())]
    + [StructField(c, IntegerType()) for c in train_model.INT_COLS]
    + [StructField(c, StringType()) for c in train_model.CAT_COLS]
)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test-ml")
         .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def synthetic_rows(n=3000, seed=7):
    rnd = random.Random(seed)
    pool = ["%08x" % rnd.getrandbits(32) for _ in range(8)]
    rows = []
    for i in range(n):
        nums = [None if rnd.random() < 0.15 else rnd.randint(0, 100) for _ in range(13)]
        cats = [None if rnd.random() < 0.05 else rnd.choice(pool) for _ in range(26)]
        # signal : I1 élevé et C1 = pool[0] -> beaucoup plus de clics (≈ 25 % au total)
        p = 0.05 + (0.5 if (nums[0] or 0) > 70 else 0.0) + (0.25 if cats[0] == pool[0] else 0.0)
        rows.append((i, 1 if rnd.random() < p else 0, *nums, *cats))
    return rows


@pytest.fixture(scope="module")
def parquet_path(spark, tmp_path_factory):
    path = str(tmp_path_factory.mktemp("impressions") / "data")
    spark.createDataFrame(synthetic_rows(), SCHEMA).write.parquet(path)
    return path


def test_chrono_split_is_ordered_and_complete(spark, parquet_path):
    df = train_model.load_events(spark, parquet_path)
    tr, va, te = train_model.chrono_split(df)
    n = df.count()
    assert tr.count() + va.count() + te.count() == n
    assert tr.agg(F.max("event_id")).first()[0] < va.agg(F.min("event_id")).first()[0]
    assert va.agg(F.max("event_id")).first()[0] < te.agg(F.min("event_id")).first()[0]
    assert abs(tr.count() / n - 0.6) < 0.02


def test_class_weights_balance_classes(spark, parquet_path):
    df = train_model.load_events(spark, parquet_path)
    pos = df.where("label = 1").count()
    neg = df.count() - pos
    w = train_model.add_class_weights(df, pos, neg)
    sums = {r["label"]: r["s"] for r in w.groupBy("label").agg(F.sum("weight").alias("s")).collect()}
    assert abs(sums[0] - sums[1]) < 1e-6


def test_duplicates_are_removed(spark, parquet_path):
    doubled = spark.read.parquet(parquet_path).union(spark.read.parquet(parquet_path))
    path = parquet_path + "_dup"
    doubled.write.parquet(path)
    assert train_model.load_events(spark, path).count() == 3000


def test_metrics_on_known_predictions(spark):
    from pyspark.ml.linalg import Vectors
    rows = [(1, 1.0, [0.2, 0.8]), (1, 0.0, [0.6, 0.4]), (0, 0.0, [0.9, 0.1]), (0, 1.0, [0.3, 0.7]),
            (0, 0.0, [0.8, 0.2]), (0, 0.0, [0.7, 0.3])]
    pred = spark.createDataFrame([(l, p, Vectors.dense(v)) for l, p, v in rows],
                                 ["label", "prediction", "rawPrediction"])
    m = train_model.evaluate(pred)
    assert (m["tp"], m["fp"], m["fn"], m["tn"]) == (1, 1, 1, 3)
    assert m["precision"] == 0.5 and m["recall"] == 0.5 and abs(m["f1"] - 0.5) < 1e-9
    b = train_model.baseline_never_click(6, 2)
    assert b["recall"] == 0.0 and abs(b["accuracy"] - 4 / 6) < 1e-9


def test_end_to_end_training_saves_and_reloads_model(spark, parquet_path, tmp_path, monkeypatch):
    models_dir = str(tmp_path / "models")
    metrics = str(tmp_path / "metrics")
    monkeypatch.setattr(sys, "argv", ["train_model.py", "--input", parquet_path, "--models-dir", models_dir,
                                      "--metrics-dir", metrics, "--hash-features", "256"])
    train_model.main()                                  # main() arrête la session : on la recrée
    s = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()

    final = {r["model"]: r for r in s.read.parquet(metrics + "/model_final").collect()}
    tuned = [k for k in final if k != "baseline jamais de clic"][0]
    base = final["baseline jamais de clic"]
    assert final[tuned]["auc_pr"] > base["auc_pr"] + 0.05       # le modèle apprend vraiment
    assert final[tuned]["recall"] > 0.0
    assert s.read.parquet(metrics + "/model_comparison").count() == 3
    assert s.read.parquet(metrics + "/model_tuning").count() >= 1

    # le pipeline sauvegardé accepte des lignes BRUTES (comme celles de l'inférence en streaming)
    versions = [d for d in os.listdir(models_dir) if d.startswith("adclick_v")]
    assert len(versions) == 1 and os.path.isdir(os.path.join(models_dir, "adclick_latest"))
    assert final[tuned]["version"] in versions[0]
    model = PipelineModel.load(os.path.join(models_dir, "adclick_latest"))
    raw = s.read.parquet(parquet_path).limit(50)
    out = model.transform(raw)
    assert out.count() == 50
    assert {"prediction", "probability"} <= set(out.columns)
    s.stop()                                            # libère la session pour les autres fichiers de test
