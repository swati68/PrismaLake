"""Environment-configured Spark sessions with Iceberg SQL support."""

from __future__ import annotations

import os

EXECUTOR_MEASUREMENT = "peak_registered_workers"


def _load_submit_driver_jars(jars, settings):
    """Put configured jars on the already-running spark-submit driver's classpath."""
    from pyspark import SparkContext

    SparkContext._ensure_initialized()
    jvm = SparkContext._jvm
    loader = jvm.org.apache.spark.util.Utils.getContextOrSparkClassLoader()
    spark_conf = jvm.org.apache.spark.SparkConf()
    for key, value in settings.items():
        spark_conf.set(key, str(value))
    hadoop_conf = jvm.org.apache.spark.deploy.SparkHadoopUtil.get().newConfiguration(spark_conf)
    dependencies = jvm.org.apache.spark.util.DependencyUtils
    cache = jvm.org.apache.spark.util.Utils.createTempDir()
    for jar in jars:
        local_jar = dependencies.downloadFile(jar, cache, spark_conf, hadoop_conf)
        dependencies.addJarToClasspath(local_jar, loader)


def catalog_settings(catalog: dict) -> dict:
    prefix = f"spark.sql.catalog.{catalog['name']}"
    return {
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": catalog["type"],
        f"{prefix}.warehouse": catalog["warehouse"],
    }


def observed_executors(spark, started_at, finished_at):
    """Measure peak simultaneously registered workers during the attempt."""
    context = spark.sparkContext
    if context.master == "local" or context.master.startswith("local["):
        return 1

    start = int(started_at.timestamp() * 1000)
    finish = int(finished_at.timestamp() * 1000)
    jvm_context = context._jsc.sc()
    # The status store updates asynchronously. Capture the time window before
    # waiting so registrations for the manifest write itself cannot count.
    jvm_context.listenerBus().waitUntilEmpty(5000)
    executors = jvm_context.statusStore().executorList(False).iterator()
    events = []
    while executors.hasNext():
        executor = executors.next()
        if executor.id() == "driver":
            continue
        added = executor.addTime().getTime()
        removal = executor.removeTime()
        removed = removal.get().getTime() if removal.isDefined() else None
        active_from = max(start, added)
        if added > finish or (removed is not None and removed <= active_from):
            continue
        events.append((active_from, 1))
        if removed is not None and removed <= finish:
            events.append((removed, -1))

    active = peak = 0
    # Sort removals before registrations at the same millisecond.
    for _, change in sorted(events):
        active += change
        peak = max(peak, active)
    return peak


def create_spark(config: dict, app_name: str = "PrismaLake"):
    from pyspark.sql import SparkSession

    settings = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        **catalog_settings(config["catalog"]),
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.timestampType": "TIMESTAMP_LTZ",
    }
    for key, value in config["spark"].get("conf", {}).items():
        if key in settings and str(value) != str(settings[key]):
            raise ValueError(f"Spark config cannot override {key}; use the catalog profile")
        settings[key] = value
    if config["spark"].get("fixed_executors", False):
        settings["spark.dynamicAllocation.enabled"] = "false"
        settings["spark.executor.instances"] = config["spark"]["num_executors"]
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
    if jars and os.environ.get("PYSPARK_GATEWAY_PORT"):
        _load_submit_driver_jars(jars, settings)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session
