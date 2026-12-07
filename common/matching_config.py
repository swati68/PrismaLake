"""Validation for matcher settings shared by launchers and stages."""

import math

COMPONENTS = ("semantic", "skill", "experience")
MAX_BASELINE_JOBS = 1000


def validate_weights(weights):
    if not isinstance(weights, dict) or set(weights) != set(COMPONENTS):
        raise ValueError(f"matching.weights must set exactly {COMPONENTS}")
    if any(type(value) not in (int, float) for value in weights.values()):
        raise ValueError("matching.weights must be numeric")
    values = {name: float(weights[name]) for name in COMPONENTS}
    if any(not math.isfinite(value) or value < 0 for value in values.values()):
        raise ValueError("matching.weights must be finite and nonnegative")
    total = sum(values.values())
    if not math.isfinite(total) or total <= 0 or values["skill"] + values["experience"] <= 0:
        raise ValueError("matching.weights must have a positive finite total for each matcher")
    return values


def validate_matching(settings):
    settings["weights"] = validate_weights(settings.get("weights"))
    limit = settings.get("baseline_job_sample")
    if type(limit) is not int or not 1 <= limit <= MAX_BASELINE_JOBS:
        raise ValueError(f"matching.baseline_job_sample must be between 1 and {MAX_BASELINE_JOBS}")
    params = settings.get("lsh")
    if not isinstance(params, dict):
        raise TypeError("matching.lsh must be a mapping")
    for name in ("bucket_length", "max_distance"):
        value = params.get(name)
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"matching.lsh.{name} must be positive and finite")
    if params["max_distance"] > 2:
        raise ValueError("matching.lsh.max_distance must be at most 2 for unit vectors")
    if type(params.get("num_hash_tables")) is not int or params["num_hash_tables"] < 1:
        raise ValueError("matching.lsh.num_hash_tables must be a positive integer")
    seed = params.get("seed")
    if type(seed) is not int or not -(2**63) <= seed < 2**63:
        raise ValueError("matching.lsh.seed must be a signed 64-bit integer")


def validate_input_snapshots(config):
    snapshots = config.get("inputs", {}).get("snapshots")
    if not isinstance(snapshots, dict):
        raise TypeError("inputs.snapshots must be a mapping")
    for table, snapshot in snapshots.items():
        if table not in config["tables"] or not table.startswith("lake."):
            raise ValueError(f"Unknown lake table in inputs.snapshots: {table}")
        if type(snapshot) is not int or not 1 <= snapshot < 2**63:
            raise ValueError(f"Invalid snapshot ID for {table}")
