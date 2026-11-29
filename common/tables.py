"""Generic named-table I/O; no ingestion, scoring, or publication algorithm."""

from __future__ import annotations

from common.config import ROOT, table_name
from common.contracts import schema, spark_schema
from common.jdbc import jdbc_options, jdbc_partition_predicates


class LakeLayoutError(ValueError):
    """An existing Iceberg table is incompatible with its frozen contract."""


def verify_lake_layout(spark, config, logical):
    actual_name = table_name(config, logical)
    actual = spark.table(actual_name).schema
    expected = spark_schema(logical)
    if actual != expected:
        raise LakeLayoutError(
            f"{actual_name}: schema differs from frozen {logical}; "
            f"expected {expected.simpleString()} with contract nullability, "
            f"found {actual.simpleString()}. Use a fresh warehouse or review the migration."
        )
    iceberg = spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, actual_name
    )
    iceberg.refresh()
    partition = iceberg.spec()
    fields = [
        (partition.schema().findColumnName(field.sourceId()), str(field.transform()))
        for field in partition.fields()
    ]
    expected_fields = [(name, "identity") for name in schema(logical)["x-partition-by"]]
    if fields != expected_fields:
        raise LakeLayoutError(
            f"{actual_name}: partition spec {fields} differs from frozen {expected_fields}. "
            "Use a fresh warehouse or review the migration."
        )


def initialize_lake(spark, config: dict) -> None:
    sql = (ROOT / "contracts" / "iceberg.sql").read_text()
    tables = []
    for logical in sorted(config["tables"], key=len, reverse=True):
        token = "{{" + logical + "}}"
        if logical.startswith("lake.") and token in sql:
            sql = sql.replace(token, table_name(config, logical))
            tables.append(logical)
    sql = sql.replace(
        "{{namespace}}", f"{config['catalog']['name']}.{config['catalog']['namespace']}"
    )
    if "{{" in sql:
        raise ValueError("Unresolved DDL table mapping")
    missing = []
    for logical in tables:
        if spark.catalog.tableExists(table_name(config, logical)):
            verify_lake_layout(spark, config, logical)
        else:
            missing.append(logical)
    for statement in sql.split(";"):
        if statement.strip():
            spark.sql(statement)
    for logical in missing:
        verify_lake_layout(spark, config, logical)


def read_table(
    spark,
    config: dict,
    logical: str,
    *,
    snapshot_id: int | None = None,
    jdbc_partition_column: str | None = None,
):
    name = table_name(config, logical)
    if logical.startswith("lake."):
        if jdbc_partition_column is not None:
            raise ValueError("JDBC partitioning requires a PostgreSQL table")
        reader = spark.read
        if snapshot_id is not None:
            reader = reader.option("snapshot-id", str(int(snapshot_id)))
        return reader.table(name)
    if snapshot_id is not None:
        raise ValueError("Snapshot reads require an Iceberg table")
    role = "source" if logical.startswith("app.") else "serving"
    options = jdbc_options(config, role)
    if jdbc_partition_column is not None:
        predicates = jdbc_partition_predicates(config["postgres"][role], jdbc_partition_column)
        if predicates:
            url = options.pop("url")
            return spark.read.jdbc(url, name, predicates=predicates, properties=options)
    return spark.read.format("jdbc").options(**options, dbtable=name).load()


def append_rows(dataframe, config: dict, logical: str) -> None:
    if not logical.startswith("lake."):
        raise ValueError("Generic append is restricted to Iceberg")
    dataframe.writeTo(table_name(config, logical)).append()


def replace_fixture_table(dataframe, config: dict, logical: str) -> None:
    """Explicitly local test seeding, never a stage write API."""
    if config["environment"] != "local":
        raise ValueError("Fixture replacement is local-only")
    if schema(logical)["x-write-mode"] == "append-only":
        raise ValueError("Append-only ledgers cannot be replaced")
    from pyspark.sql.functions import lit

    dataframe.writeTo(table_name(config, logical)).overwrite(lit(True))


def current_snapshot_id(spark, config: dict, logical: str) -> int | None:
    rows = spark.sql(
        f"SELECT snapshot_id FROM {table_name(config, logical)}.refs " "WHERE name = 'main'"
    ).collect()
    return rows[0][0] if rows else None
