"""Load inherited YAML, explicit overlays, and required environment values."""

from __future__ import annotations

import copy
import os
import re
from itertools import combinations
from pathlib import Path
from posixpath import normpath
from urllib.parse import unquote, urlsplit

import yaml

from common.matching_config import validate_input_snapshots, validate_matching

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


def validate_scale_warehouses(
    source: str, destination: str, environment: str, *, siblings=()
) -> None:
    roots = []
    scheme = "hdfs" if environment == "dataproc" else "file"
    for warehouse in (source, destination, *siblings):
        parsed = urlsplit(warehouse)
        decoded = unquote(parsed.path)
        if (
            parsed.scheme != scheme
            or not decoded.startswith("/")
            or "\x00" in decoded
            or parsed.query
            or parsed.fragment
            or (scheme == "file" and parsed.netloc not in ("", "localhost"))
        ):
            raise ValueError(
                "Scale warehouses require absolute filesystem URIs for the environment"
            )
        # HDFS authorities can be aliases for the same nameservice. Compare
        # paths conservatively even when authority spelling differs.
        path = Path(normpath("/" + decoded.lstrip("/")))
        roots.append(path.resolve() if parsed.scheme == "file" else path)
    for first, second in combinations(roots, 2):
        if first.is_relative_to(second) or second.is_relative_to(first):
            raise ValueError("Scale warehouses must have pairwise disjoint paths")


def load_config(path: str | Path, overlays=(), *, environ=None, lake_only=False) -> dict:  # noqa: C901 - allow list in tests/unit/test_complexity_allow_list.py
    content = _read(Path(path))
    for overlay in overlays:
        content = merge(content, _read(Path(overlay)))
    if "version" not in content:
        raise ValueError("Configuration is missing version")
    if "postgres" not in content:
        raise ValueError("Configuration requires a postgres mapping")
    if not isinstance(content["postgres"], dict):
        raise TypeError("Configuration requires a postgres mapping")
    if lake_only:
        content["postgres"] = {}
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
    scale = config["scale"]
    factor = scale["factor"]
    if type(factor) is not int or factor not in (1, 10, 100):
        raise ValueError("Scale factor must be 1, 10 or 100")
    scale.setdefault("synthetic_direct_to_lake", factor != 1)
    if scale["synthetic_direct_to_lake"] is not (factor != 1):
        raise ValueError("Only 10x and 100x scales are synthetic")
    if factor != 1 and not scale.get("source_warehouse"):
        raise ValueError("Synthetic scale requires a source warehouse")
    destinations = scale.get("warehouses", {})
    if "source_warehouse" in scale:
        if config["environment"] == "dataproc" and any(
            not destinations.get(name) for name in ("1x", "10x", "100x")
        ):
            raise ValueError("Dataproc scale profiles require all 1x, 10x and 100x warehouse roots")
        validate_scale_warehouses(
            scale["source_warehouse"],
            warehouse,
            config["environment"],
            siblings=(
                value for key, value in destinations.items() if key != f"{factor}x" and value
            ),
        )
    elif configured := [value for value in destinations.values() if value]:
        validate_scale_warehouses(
            warehouse, configured[0], config["environment"], siblings=configured[1:]
        )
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
    if int(config["ingestion"]["safety_lag_seconds"]) < 0:
        raise ValueError("Watermark safety lag must be nonnegative")
    if int(config["spark"]["num_executors"]) < 1:
        raise ValueError("Executor count must be positive")
    fixed = str(config["spark"].get("fixed_executors", False)).lower()
    if fixed not in {"true", "false"}:
        raise ValueError("spark.fixed_executors must be true or false")
    config["spark"]["fixed_executors"] = fixed == "true"
    if config["features"]["embedding_dimensions"] != 384 or config["matching"]["top_k"] != 50:
        raise ValueError("Embedding dimensions and top_k must match the official contracts")
    validate_matching(config["matching"])
    validate_input_snapshots(config)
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
