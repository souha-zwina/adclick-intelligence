#!/usr/bin/env python3
"""Contrôle de la voie chaude : relit les prédictions écrites dans HDFS et les analyse avec Spark SQL.

Affiche : nombre de prédictions et d'événements distincts (doublons ?), répartition des prédictions,
matrice de confusion contre le vrai label (connu dans la simulation), délai observé entre le message
Kafka et la prédiction (moyenne, médiane, 95e centile, maximum) et quelques lignes.

Lancement (voir README) : docker compose run --rm spark-job /app/batch/check_predictions.py
"""
import argparse
import os

from pyspark.sql import SparkSession
from postgres import save_to_postgres

SUMMARY_SQL = """
SELECT COUNT(*)                         AS predictions,
       COUNT(DISTINCT event_id)         AS distinct_events,
       MIN(event_id)                    AS min_event_id,
       MAX(event_id)                    AS max_event_id,
       SUM(prediction)                  AS predicted_clicks,
       SUM(label)                       AS real_clicks
FROM predictions
"""

CONFUSION_SQL = """
SELECT label, prediction, COUNT(*) AS n
FROM predictions
GROUP BY label, prediction
ORDER BY label, prediction
"""

LATENCY_SQL = """
SELECT ROUND(AVG(latency_seconds), 2)                        AS avg_s,
       ROUND(percentile_approx(latency_seconds, 0.5), 2)     AS median_s,
       ROUND(percentile_approx(latency_seconds, 0.95), 2)    AS p95_s,
       ROUND(MAX(latency_seconds), 2)                        AS max_s
FROM predictions
"""


def main():
    hdfs = os.getenv("HDFS_URL", "hdfs://namenode:9000")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", default=hdfs + "/predictions")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("adclick-check-predictions").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    predictions = spark.read.parquet(args.input)
    save_to_postgres(predictions, "predictions")
    predictions.createOrReplaceTempView("predictions")

    for title, sql in (("summary", SUMMARY_SQL), ("confusion (label réel, prédiction)", CONFUSION_SQL),
                       ("latency (secondes, message Kafka -> prédiction)", LATENCY_SQL)):
        print("\n=== %s ===" % title)
        spark.sql(sql).show(truncate=False)

    print("=== exemples ===")
    spark.sql("SELECT event_id, label, prediction, ROUND(click_probability, 4) AS p_click, "
              "ROUND(latency_seconds, 2) AS latency_s, kafka_partition "
              "FROM predictions ORDER BY event_id DESC LIMIT 10").show(truncate=False)


if __name__ == "__main__":
    main()
