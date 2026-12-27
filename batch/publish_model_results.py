#!/usr/bin/env python3
"""Publie dans PostgreSQL les rÃ©sultats ML dÃ©jÃ  calculÃ©s par train_model.py.

Lit les trois jeux de mÃ©triques Ã©crits dans HDFS (<HDFS_URL>/indicators/model_*) et les publie dans
les tables model_comparison, model_tuning et model_final, que lit l'onglet Â« ModÃ¨les Â» du dashboard.
Aucun rÃ©entraÃ®nement : ce job ne fait que relire et copier les rÃ©sultats (quelques secondes).

Lancement (voir README) :
    docker compose run --rm spark-job --driver-memory 512m /app/batch/publish_model_results.py
"""
import argparse
import os

from pyspark.sql import SparkSession
from postgres import save_to_postgres

TABLES = ["model_comparison", "model_tuning", "model_final"]


def main():
    hdfs = os.getenv("HDFS_URL", "hdfs://namenode:9000")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--metrics-dir", default=hdfs + "/indicators")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("adclick-publish-model-results").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for name in TABLES:
        df = spark.read.parquet("%s/%s" % (args.metrics_dir, name))
        print("\n=== %s (%d lignes) ===" % (name, df.count()))
        df.show(truncate=False)
        save_to_postgres(df, name)
    spark.stop()


if __name__ == "__main__":
    main()
