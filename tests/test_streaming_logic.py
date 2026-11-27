"""Test local (Spark en mode local, sans Docker ni Kafka) de la voie chaude : streaming/predict_stream.py.

Vérifie, avec des messages EXACTEMENT au format du producteur (ingestion/producer.py) :
  1. messages bruts -> parse_events -> modèle : colonnes, types et valeurs de la sortie ;
  2. le même calcul appliqué à un FLUX (Structured Streaming, source fichiers) donne les mêmes
     prédictions que le calcul statique ;
  3. un modèle absent provoque un arrêt propre avec un message clair.

La lecture Kafka elle-même est celle de l'archivage (déjà validée sur le cluster) ; seule la source
change ici, car aucun broker n'est disponible pour un test unitaire.

Lancement :  pip install pyspark==3.5.6 numpy pytest && python -m pytest tests -q
"""
import json
import os
import random
import sys
from datetime import datetime, timedelta

import pytest

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for sub in ("ingestion", "streaming", "batch"):
    sys.path.insert(0, os.path.join(ROOT, sub))

pyspark = pytest.importorskip("pyspark")
from pyspark.ml import PipelineModel  # noqa: E402
from pyspark.ml.classification import LogisticRegression  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

import check_predictions  # noqa: E402
import kafka_to_hdfs  # noqa: E402
import predict_stream  # noqa: E402
import producer  # noqa: E402
import train_model  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test-streaming")
         .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def tsv_lines(n, seed=3):
    """Lignes au format Criteo avec un signal (I1 élevé ou C1 = valeur 0 -> plus de clics)."""
    rnd = random.Random(seed)
    pool = ["%08x" % rnd.getrandbits(32) for _ in range(6)]
    lines = []
    for _ in range(n):
        nums = ["" if rnd.random() < 0.15 else str(rnd.randint(0, 100)) for _ in range(13)]
        cats = ["" if rnd.random() < 0.05 else rnd.choice(pool) for _ in range(26)]
        p = 0.05 + (0.5 if nums[0] and int(nums[0]) > 70 else 0.0) + (0.25 if cats[0] == pool[0] else 0.0)
        label = "1" if rnd.random() < p else "0"
        lines.append("\t".join([label] + nums + cats) + "\n")
    return lines


def raw_kafka_df(spark, lines, first_offset=0):
    """Imite ce que lit Spark : value = JSON produit par producer.parse_line, plus partition/offset."""
    sent = datetime.now() - timedelta(seconds=3)
    rows = [(json.dumps(producer.parse_line(line, first_offset + i)).encode("utf-8"),
             i % 3, (first_offset + i) // 3, sent) for i, line in enumerate(lines)]
    rows.append((b"{ceci n'est pas du json", 0, 999999, sent))          # message illisible
    return spark.createDataFrame(rows, ["value", "partition", "offset", "timestamp"])


@pytest.fixture(scope="module")
def model(spark):
    """Petit modèle entraîné comme le fait batch/train_model.py (pipeline de variables + classifieur)."""
    events = kafka_to_hdfs.parse_events(raw_kafka_df(spark, tsv_lines(3000)))
    feat = train_model.build_feature_pipeline(256).fit(events)
    prepared = feat.transform(events).select("event_id", "label", "features")
    pos = prepared.where("label = 1").count()
    weighted = train_model.add_class_weights(prepared, pos, prepared.count() - pos)
    clf = LogisticRegression(featuresCol="features", labelCol="label", weightCol="weight",
                             maxIter=20, regParam=0.01).fit(weighted)
    return PipelineModel(stages=feat.stages + [clf])


def test_predictions_from_raw_messages(spark, model):
    n = 200
    raw = raw_kafka_df(spark, tsv_lines(n, seed=99), first_offset=10000)
    out = predict_stream.build_predictions(kafka_to_hdfs.parse_events(raw), model)

    assert out.columns == ["event_id", "event_time", "label", "prediction", "click_probability",
                           "kafka_partition", "kafka_offset", "kafka_timestamp", "predicted_at",
                           "latency_seconds"]
    rows = out.collect()
    assert len(rows) == n                                         # le message illisible est écarté
    assert {r["event_id"] for r in rows} == set(range(10000, 10000 + n))
    assert all(r["prediction"] in (0, 1) for r in rows)
    assert all(0.0 <= r["click_probability"] <= 1.0 for r in rows)
    assert all(r["latency_seconds"] >= 2.0 for r in rows)         # le message a été « envoyé » il y a 3 s
    assert 0 < sum(r["prediction"] for r in rows) < n             # le modèle ne prédit pas une seule classe


def test_streaming_gives_same_predictions_as_batch(spark, model, tmp_path):
    n = 300
    events = kafka_to_hdfs.parse_events(raw_kafka_df(spark, tsv_lines(n, seed=5), first_offset=20000))
    src = str(tmp_path / "events")
    events.write.parquet(src)                                     # événements typés, comme dans l'archive

    batch = {r["event_id"]: (r["prediction"], round(r["click_probability"], 6))
             for r in predict_stream.build_predictions(spark.read.parquet(src), model).collect()}

    stream_in = spark.readStream.schema(spark.read.parquet(src).schema).parquet(src)
    out_dir, ckpt = str(tmp_path / "predictions"), str(tmp_path / "ckpt")
    (predict_stream.build_predictions(stream_in, model).writeStream.format("parquet")
     .option("path", out_dir).option("checkpointLocation", ckpt)
     .outputMode("append").trigger(availableNow=True).start().awaitTermination())

    streamed = {r["event_id"]: (r["prediction"], round(r["click_probability"], 6))
                for r in spark.read.parquet(out_dir).collect()}
    assert len(streamed) == n
    assert streamed == batch                                      # même modèle, mêmes résultats


def test_missing_model_stops_with_clear_message(spark, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["predict_stream.py", "--model", str(tmp_path / "absent")])
    with pytest.raises(SystemExit) as exc:
        predict_stream.main()
    assert exc.value.code == 1
    assert "train_model.py" in capsys.readouterr().err


def test_check_predictions_report(spark, model, tmp_path, monkeypatch, capsys):
    n = 120
    events = kafka_to_hdfs.parse_events(raw_kafka_df(spark, tsv_lines(n, seed=8), first_offset=30000))
    out_dir = str(tmp_path / "predictions")
    predict_stream.build_predictions(events, model).write.parquet(out_dir)

    monkeypatch.setattr(sys, "argv", ["check_predictions.py", "--input", out_dir])
    check_predictions.main()
    report = capsys.readouterr().out
    assert "=== summary ===" in report and "=== confusion" in report and "=== latency" in report
    assert "120" in report                                        # nombre de prédictions et d'événements distincts


def test_predict_stream_does_not_need_pandas():
    """L'image Docker n'a pas pandas : le module doit s'importer sans lui (régression constatée sur le cluster)."""
    import subprocess
    code = ("import sys\n"
            "sys.modules['pandas'] = None\n"                       # tout 'import pandas' échoue
            "sys.path.insert(0, %r)\n"
            "import predict_stream\n"
            "print('ok')\n") % os.path.join(ROOT, "streaming")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr[-800:]
    assert "ok" in out.stdout
