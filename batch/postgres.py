#!/usr/bin/env python3
"""Utilities for publishing Spark results to the local PostgreSQL service."""
import os


def save_to_postgres(frame, table, mode="overwrite"):
    """Write a Spark DataFrame to PostgreSQL when database settings are present."""
    url = os.getenv("POSTGRES_JDBC_URL")
    if not url:
        print("PostgreSQL non configuré : table %s non publiée." % table)
        return False

    (frame.write.format("jdbc")
     .option("url", url)
     .option("dbtable", table)
     .option("user", os.getenv("POSTGRES_USER", "adclick"))
     .option("password", os.getenv("POSTGRES_PASSWORD", "adclick_local_only"))
     .option("driver", "org.postgresql.Driver")
     .mode(mode)
     .save())
    print("Table PostgreSQL publiée : %s" % table)
    return True
