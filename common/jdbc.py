"""PostgreSQL connection and JDBC options; never log returned credentials."""

from __future__ import annotations

import psycopg

from common.config import identifier


def jdbc_read_setting(settings: dict, name: str, default: int) -> int:
    value = settings.get("jdbc", {}).get(name, default)
    if isinstance(value, bool) or not str(value).isascii() or not str(value).isdigit():
        raise ValueError(f"JDBC {name} must be a positive integer")
    value = int(value)
    if not 1 <= value <= 2**31 - 1:
        raise ValueError(f"JDBC {name} must be a positive 32-bit integer")
    return value


def jdbc_partition_predicates(settings: dict, column: str) -> list[str]:
    """Assign each row to one PostgreSQL JDBC partition, including null keys."""
    column = identifier(column)
    if "." in column:
        raise ValueError("JDBC partition column must be a single identifier")
    count = jdbc_read_setting(settings, "num_partitions", 1)
    if count == 1:
        return []
    bucket = f'(coalesce(hashtext("{column}"::text), 0)::bigint + 2147483648) % {count}'
    return [f"({bucket}) = {index}" for index in range(count)]


def connect(config: dict, role: str = "source", **kwargs):
    settings = config["postgres"][role]
    options = dict(
        host=settings["host"],
        port=int(settings["port"]),
        dbname=settings["database"],
        user=settings["user"],
        password=settings["password"],
        sslmode=settings["sslmode"],
        connect_timeout=int(settings.get("connect_timeout", 10)),
        options="-c timezone=UTC",
    )
    if settings.get("sslrootcert"):
        options["sslrootcert"] = settings["sslrootcert"]
    return psycopg.connect(**options, **kwargs)


def jdbc_options(config: dict, role: str = "source") -> dict:
    settings = config["postgres"][role]
    result = {
        "url": settings["jdbc_url"],
        "user": settings["user"],
        "password": settings["password"],
        "driver": "org.postgresql.Driver",
        "sslmode": settings["sslmode"],
        "sessionInitStatement": "SET TIME ZONE 'UTC'",
        "fetchsize": str(jdbc_read_setting(settings, "fetchsize", 1000)),
    }
    if settings.get("sslrootcert"):
        result["sslrootcert"] = settings["sslrootcert"]
    return result
