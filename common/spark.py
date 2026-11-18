"""Environment-configured Spark sessions with Iceberg SQL support."""

from __future__ import annotations

import os


def create_spark(config: dict, app_name: str = "PrismaLake"):
    from pyspark.sql import SparkSession

    catalog = config["catalog"]
    prefix = f"spark.sql.catalog.{catalog['name']}"
    settings = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": catalog["type"],
        f"{prefix}.warehouse": catalog["warehouse"],
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.timestampType": "TIMESTAMP_LTZ",
    }
    settings.update(config["spark"].get("conf", {}))
    jars = config.get("dependencies", {}).get("jars", [])
    packages = config.get("dependencies", {}).get("packages", [])
    if jars:
        settings["spark.jars"] = ",".join(jars)
    if packages:
        settings["spark.jars.packages"] = ",".join(packages)
    builder = SparkSession.builder.appName(app_name)
    if config["spark"].get("master"):
        builder = builder.master(config["spark"]["master"])
    for key, value in settings.items():
        builder = builder.config(key, str(value))
    os.environ.setdefault("PYSPARK_PYTHON", "python3")
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session
