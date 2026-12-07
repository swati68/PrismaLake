"""Generic named-table I/O; no ingestion, scoring, or publication algorithm."""

from __future__ import annotations

from common.config import ROOT, table_name
from common.contracts import schema
from common.jdbc import jdbc_options


def initialize_lake(spark, config: dict) -> None:
    sql = (ROOT / "contracts" / "iceberg.sql").read_text()
    for logical in sorted(config["tables"], key=len, reverse=True):
        if logical.startswith("lake."):
            sql = sql.replace("{{" + logical + "}}", table_name(config, logical))
    sql = sql.replace(
        "{{namespace}}", f"{config['catalog']['name']}.{config['catalog']['namespace']}"
    )
    if "{{" in sql:
        raise ValueError("Unresolved DDL table mapping")
    for statement in sql.split(";"):
        if statement.strip():
            spark.sql(statement)


def read_table(spark, config: dict, logical: str, *, snapshot_id: int | None = None):
    name = table_name(config, logical)
    if logical.startswith("lake."):
        reader = spark.read.format("iceberg")
        if snapshot_id is not None:
            reader = reader.option("snapshot-id", str(int(snapshot_id)))
        return reader.load(name)
    if snapshot_id is not None:
        raise ValueError("Snapshot reads require an Iceberg table")
    role = "source" if logical.startswith("app.") else "serving"
    return spark.read.format("jdbc").options(**jdbc_options(config, role), dbtable=name).load()


def append_rows(dataframe, config: dict, logical: str) -> None:
    if not logical.startswith("lake."):
        raise ValueError("Generic append is restricted to Iceberg")
    dataframe.writeTo(table_name(config, logical)).append()


def replace_rows(dataframe, config: dict, logical: str, filters: dict[str, str]) -> None:
    """Atomically replace the rows matching literal column filters (one Iceberg commit).

    Stages use this to make reruns idempotent for one slice, such as a run's
    feature rows or one ``(run_id, matcher)`` slice of ``lake.matches``. The
    literal filters also scope Iceberg's conflict detection to that slice.
    """
    if not logical.startswith("lake."):
        raise ValueError("Slice replacement is restricted to Iceberg")
    if not filters:
        raise ValueError("Slice replacement requires at least one filter")
    if schema(logical)["x-write-mode"] == "append-only":
        raise ValueError("Append-only ledgers cannot be replaced")
    from pyspark.sql.functions import col, lit

    condition = None
    for name, value in filters.items():
        if not isinstance(value, str) or not value:
            raise ValueError(f"Slice filter {name} must be a nonempty string")
        term = col(name) == lit(value)
        condition = term if condition is None else condition & term
    dataframe.writeTo(table_name(config, logical)).overwrite(condition)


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
        f"SELECT snapshot_id FROM {table_name(config, logical)}.refs " "WHERE name = 'main'"  # noqa: S608 - table name from config, checked by identifier()
    ).collect()
    return rows[0][0] if rows else None
