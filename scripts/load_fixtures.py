"""Seed local tables directly with precomputed examples; never run stage logic."""

from __future__ import annotations

import argparse

from psycopg import sql

from common.config import ROOT, load_config, table_name
from common.contracts import schema, spark_rows, spark_schema, utc
from common.jdbc import connect
from common.spark import create_spark
from common.tables import initialize_lake, replace_fixture_table
from scripts.validate_fixtures import validate_fixtures


def seed_postgres(config, data):
    with connect(config, "bootstrap") as connection:
        connection.execute((ROOT / "contracts/postgres.sql").read_text())
        for logical, rows in data.items():
            if logical.startswith("lake."):
                continue
            contract = schema(logical)
            names = list(contract["properties"])
            key = contract["x-primary-key"]
            update = [name for name in names if name not in key]
            statement = sql.SQL(
                "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}"
            ).format(
                sql.Identifier(*table_name(config, logical).split(".")),
                sql.SQL(",").join(map(sql.Identifier, names)),
                sql.SQL(",").join(sql.Placeholder() for _ in names),
                sql.SQL(",").join(map(sql.Identifier, key)),
                sql.SQL(",").join(
                    sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(name), sql.Identifier(name))
                    for name in update
                ),
            )
            with connection.cursor() as cursor:
                if contract["x-write-mode"] == "append-only":
                    statement = sql.SQL(
                        "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING"
                    ).format(
                        sql.Identifier(*table_name(config, logical).split(".")),
                        sql.SQL(",").join(map(sql.Identifier, names)),
                        sql.SQL(",").join(sql.Placeholder() for _ in names),
                        sql.SQL(",").join(map(sql.Identifier, key)),
                    )
                cursor.executemany(statement, [tuple(row[name] for name in names) for row in rows])
                if contract["x-write-mode"] == "append-only":
                    query = sql.SQL("SELECT {} FROM {} WHERE {}").format(
                        sql.SQL(",").join(map(sql.Identifier, names)),
                        sql.Identifier(*table_name(config, logical).split(".")),
                        sql.SQL(" AND ").join(
                            sql.SQL("{} = %s").format(sql.Identifier(name)) for name in key
                        ),
                    )
                    for row in rows:
                        actual = cursor.execute(query, [row[name] for name in key]).fetchone()
                        expected = tuple(
                            utc(row[name])
                            if contract["properties"][name].get("format") == "date-time"
                            and row[name] is not None
                            else row[name]
                            for name in names
                        )
                        if actual != expected:
                            raise ValueError(f"Conflicting immutable fixture record in {logical}")


def seed_lake(spark, config, data):
    initialize_lake(spark, config)
    for logical, rows in data.items():
        if not logical.startswith("lake.") or logical == "lake.run_manifest":
            continue
        frame = spark.createDataFrame(spark_rows(logical, rows), spark_schema(logical))
        replace_fixture_table(frame, config, logical)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="conf/local.yaml")
    parser.add_argument("--target", choices=["all", "postgres", "lake"], default="all")
    parser.add_argument(
        "--confirm-local-fixtures",
        action="store_true",
        required=True,
        help="Acknowledge replacement of local fixture lake tables; do not use on valuable data",
    )
    args = parser.parse_args()
    config = load_config(args.config)
    if config["environment"] != "local":
        raise SystemExit("Fixture seeding is restricted to the local environment")
    data = validate_fixtures()
    if args.target in {"all", "postgres"}:
        seed_postgres(config, data)
    if args.target in {"all", "lake"}:
        spark = create_spark(config, "PrismaLake fixture seed")
        try:
            seed_lake(spark, config, data)
        finally:
            spark.stop()
    print(
        "Loaded static local fixtures. No pipeline stages ran; example manifest rows were not loaded."
    )


if __name__ == "__main__":
    main()
