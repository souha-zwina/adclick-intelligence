#!/usr/bin/env python3
"""Construit une copie Parquet dédupliquée sans modifier l'archive brute HDFS."""
import argparse
import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def main():
    hdfs = os.getenv("HDFS_URL", "hdfs://namenode:9000")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=hdfs + "/data/impressions")
    parser.add_argument("--output", default=hdfs + "/data/impressions_dedup")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("adclick-deduplicate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    df = spark.read.parquet(args.input)
    ordering = [F.col("kafka_timestamp").asc_nulls_last()]
    if "kafka_partition" in df.columns:
        ordering.append(F.col("kafka_partition").asc_nulls_last())
    if "kafka_offset" in df.columns:
        ordering.append(F.col("kafka_offset").asc_nulls_last())
    w = Window.partitionBy("event_id").orderBy(*ordering)
    unique = df.withColumn("_row_num", F.row_number().over(w)).where(F.col("_row_num") == 1).drop("_row_num")
    # Écriture dans un chemin distinct : l'historique brut et son checkpoint restent intacts.
    unique.write.mode("overwrite").parquet(args.output)
    check = spark.read.parquet(args.output).agg(
        F.count("*").alias("rows"), F.countDistinct("event_id").alias("distinct_events"),
        F.sum("label").alias("clicks"), F.min("event_id").alias("min_event_id"),
        F.max("event_id").alias("max_event_id"),
    )
    print("Archive brute conservée : %s" % args.input)
    print("Copie dédupliquée écrite : %s" % args.output)
    check.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
