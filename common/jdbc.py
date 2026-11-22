"""PostgreSQL connection and JDBC options; never log returned credentials."""

from __future__ import annotations

import psycopg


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
        "fetchsize": "1000",
    }
    if settings.get("sslrootcert"):
        result["sslrootcert"] = settings["sslrootcert"]
    return result
