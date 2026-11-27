#!/usr/bin/env python3
"""Voie chaude : prédit le clic sur les NOUVEAUX événements Kafka avec le modèle sauvegardé dans HDFS.

Kafka (topic ad-impressions) --> parse du JSON + typage --> PipelineModel --> Parquet dans HDFS.

- Source   : Kafka (Spark Structured Streaming), comme l'archivage de la voie froide.
- Modèle   : chargé UNE FOIS au démarrage depuis <HDFS_URL>/models/adclick_latest. C'est un
             PipelineModel complet : imputation, normalisation, hachage des variables C* et
             classifieur. Les événements bruts suffisent, aucune préparation n'est refaite ici.
- Sortie   : <HDFS_URL>/predictions (Parquet, mode append) avec, pour chaque événement :
             prediction (0/1), click_probability, label (vrai clic, connu dans la simulation, pour
             contrôler le modèle), les métadonnées Kafka et latency_seconds, le délai entre
             l'horodatage du message Kafka et la prédiction.
- Reprise  : le checkpoint (<HDFS_URL>/checkpoints/predictor) mémorise les offsets déjà traités.
             startingOffsets=latest ne s'applique qu'au tout premier démarrage : seuls les
             événements publiés APRÈS le démarrage sont prédits.
- Plus tard: la couche de restitution lira /predictions (ou une écriture en base sera ajoutée
             ici avec foreachBatch).

Lancement (voir README) : docker compose up -d predictor
"""
import argparse
import os
import sys

from pyspark import SparkContext
from pyspark.ml import PipelineModel
from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.column import _to_java_column

from kafka_to_hdfs import parse_events   # même fonction que l'archivage : mêmes types de colonnes


def vector_to_array(col):
    """Convertit une colonne vecteur en tableau de doubles (fonction JVM de Spark).

    Équivalent de pyspark.ml.functions.vector_to_array, mais sans importer ce module : il exige
    pandas, qui n'est pas installé dans l'image Docker (inutile pour le reste du projet)."""
    jvm = SparkContext._active_spark_context._jvm
    return Column(jvm.org.apache.spark.ml.functions.vector_to_array(_to_java_column(col), "float64"))


def build_predictions(events, model):
    """Applique le modèle aux événements typés (voir kafka_to_hdfs.parse_events) et ne garde que
    les colonnes utiles à la restitution. Fonctionne sur un DataFrame statique comme sur un flux."""
    scored = model.transform(events)
    return (
        scored.select(
            "event_id",
            "event_time",
            "label",
            F.col("prediction").cast("int").alias("prediction"),
            vector_to_array("probability")[1].alias("click_probability"),
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            F.current_timestamp().alias("predicted_at"),
        )
        .withColumn("latency_seconds",
                    F.col("predicted_at").cast("double") - F.col("kafka_timestamp").cast("double"))
    )


def main():
    hdfs = os.getenv("HDFS_URL", "hdfs://namenode:9000")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "ad-impressions"))
    ap.add_argument("--model", default=hdfs + "/models/adclick_latest")
    ap.add_argument("--output", default=hdfs + "/predictions")
    ap.add_argument("--checkpoint", default=hdfs + "/checkpoints/predictor")
    ap.add_argument("--trigger-seconds", type=int, default=5, help="intervalle entre deux micro-lots")
    ap.add_argument("--max-offsets", type=int, default=20000, help="messages max par micro-lot")
    ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"],
                    help="utilisé seulement au tout premier démarrage (sans checkpoint)")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("adclick-predictor").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        model = PipelineModel.load(args.model)
    except Exception as exc:                                   # modèle absent : message clair
        print("Modèle introuvable ou illisible : %s\n"
              "Entraînez-le d'abord : docker compose run --rm spark-job /app/batch/train_model.py\n"
              "Détail : %s" % (args.model, str(exc).splitlines()[0]), file=sys.stderr, flush=True)
        sys.exit(1)
    print("Modèle chargé : %s (%d étapes)" % (args.model, len(model.stages)), flush=True)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
    )

    query = (
        build_predictions(parse_events(raw), model).writeStream.format("parquet")
        .option("path", args.output)
        .option("checkpointLocation", args.checkpoint)
        .outputMode("append")
        .trigger(processingTime="%d seconds" % args.trigger_seconds)
        .start()
    )
    print("Prédiction démarrée : %s -> %s (checkpoint %s)" % (args.topic, args.output, args.checkpoint),
          flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
