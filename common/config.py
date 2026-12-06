"""Load inherited YAML, explicit overlays, and required environment values."""

from __future__ import annotations

import copy
import os
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
_ENV = re.compile(r"\$\{([A-Z][A-Z0-9_]*)(?::-([^}]*))?\}")
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class Config(dict):
    """Keep diagnostic reprs (including pytest fixture output) free of passwords."""

    def __repr__(self):
        return repr(redacted(dict(self)))


def merge(base: dict, overlay: dict) -> dict:
    result = copy.deepcopy(base)
    for key, value in overlay.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def _read(path: Path, seen: tuple[Path, ...] = ()) -> dict:
    path = path.resolve()
    if path in seen:
        raise ValueError("Configuration inheritance cycle")
    content = yaml.safe_load(path.read_text())
    if not isinstance(content, dict):
        raise TypeError("Configuration must be a mapping")
    parent = content.pop("extends", None)
    return merge(_read(path.parent / parent, (*seen, path)), content) if parent else content


def _expand(value, environ):
    if isinstance(value, dict):
        return {key: _expand(item, environ) for key, item in value.items()}
    if isinstance(value, list):
        return [_expand(item, environ) for item in value]
    if not isinstance(value, str):
        return value

    def replace(match):
        name, default = match.groups()
        result = environ.get(name, default)
        if result is None or (result == "" and default is None):
            raise ValueError(f"Missing required environment variable: {name}")
        return result

    expanded = _ENV.sub(replace, value)
    if "${" in expanded:
        raise ValueError("Unresolved environment substitution")
    return expanded


def identifier(value: str) -> str:
    """Validate configured SQL identifiers before constructing SQL."""
    if not isinstance(value, str) or not all(_IDENTIFIER.fullmatch(x) for x in value.split(".")):
        raise ValueError("Invalid SQL identifier")
    return value


def load_config(path: str | Path, overlays=(), *, environ=None) -> dict:  # noqa: C901 - allow list in tests/unit/test_complexity_allow_list.py
    content = _read(Path(path))
    for overlay in overlays:
        content = merge(content, _read(Path(overlay)))
    config = _expand(content, os.environ if environ is None else environ)
    config["postgres"] = {
        role: value for role, value in config["postgres"].items() if value is not None
    }
    if config.get("version") != 1:
        raise ValueError("Unsupported configuration version")
    if config.get("environment") not in {"local", "dataproc", "supabase"}:
        raise ValueError("Unsupported environment")
    for name in ("name", "namespace"):
        identifier(config["catalog"][name])
        if "." in config["catalog"][name]:
            raise ValueError("Catalog and namespace must be single identifiers")
    warehouse = config["catalog"]["warehouse"]
    if config["environment"] == "dataproc" and not warehouse.startswith("hdfs://"):
        raise ValueError("Dataproc requires an explicit HDFS warehouse URI")
    if config["catalog"]["type"] != "hadoop":
        raise ValueError("This foundation supports the Hadoop catalog")
    for logical, physical in config["tables"].items():
        identifier(logical)
        identifier(physical)
    for settings in config["postgres"].values():
        if "@" in settings["jdbc_url"] or re.search(
            r"(?i)[?&](user|password)=", settings["jdbc_url"]
        ):
            raise ValueError("Keep JDBC credentials in separate configuration fields")
        if settings["sslmode"] not in {"disable", "require", "verify-ca", "verify-full"}:
            raise ValueError("Invalid PostgreSQL sslmode")
        if config["environment"] != "local" and settings["sslmode"] == "disable":
            raise ValueError("Remote PostgreSQL connections must enable TLS")
        if not 1 <= int(settings["port"]) <= 65535:
            raise ValueError("Invalid PostgreSQL port")
    if int(config["ingestion"]["lookback_seconds"]) < 0:
        raise ValueError("Watermark lookback must be nonnegative")
    if int(config["spark"]["num_executors"]) < 1:
        raise ValueError("Executor count must be positive")
    if config["features"]["embedding_dimensions"] != 384 or config["matching"]["top_k"] != 50:
        raise ValueError("Embedding dimensions and top_k must match the official contracts")
    return Config(config)


def table_name(config: dict, logical: str) -> str:
    """Resolve logical contract names without baking infrastructure into stages."""
    physical = identifier(config["tables"][logical])
    return f"{config['catalog']['name']}.{physical}" if logical.startswith("lake.") else physical


def redacted(config: dict) -> dict:
    def visit(value, key=""):
        if any(word in key.lower() for word in ("password", "secret", "token", "fernet")):
            return "<redacted>"
        if isinstance(value, dict):
            return {k: visit(v, k) for k, v in value.items()}
        if isinstance(value, list):
            return [visit(item) for item in value]
        return value

    return visit(config)
