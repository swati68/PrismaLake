"""Run the PrismaLake stage CLIs locally or from a Dataproc YARN client."""

import argparse
import os
import subprocess
import time
from pathlib import Path

from common.config import ROOT, load_config
from scripts.pipeline_status import STAGES

UTILITIES = {
    "jdbc": "dataproc_probe.py",
    "python": "dataproc_probe.py",
    "executors": "dataproc_probe.py",
    "inspect-lake": "dataproc_probe.py",
    "scale": "generate_scale.py",
    "verify-ingest": "verify_dataproc_ingest.py",
}


def validate_run_id(value):
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError("Run ID must be nonempty and contain no NUL character")
    return value


def entrypoint(root, stage):
    return root / "stages" / stage / "run.py"


def prepare_run(config_path, run_id, *, stage=None, root=ROOT, utility=False):
    path = (root / config_path).resolve()
    config = load_config(path, lake_only=True)
    validate_run_id(run_id)
    active = STAGES[1:] if config["scale"].get("source_warehouse") else STAGES
    if stage is not None and stage not in active:
        raise ValueError(f"Stage {stage} cannot run with {path.name}")
    selected = [stage] if stage else list(active)
    if utility:
        selected = []
    missing = [name for name in selected if not entrypoint(root, name).is_file()]
    if missing:
        raise ValueError("Missing stage entry points: " + ", ".join(missing))
    return {
        "config": str(path),
        "run_id": run_id,
        "environment": config["environment"],
        "num_executors": int(config["spark"]["num_executors"]),
        "fixed_executors": config["spark"]["fixed_executors"],
        "stages": selected,
    }


def spark_submit_command(plan):
    command = ["spark-submit"]
    if plan["environment"] == "dataproc":
        command.extend(
            [
                "--master",
                "yarn",
                "--deploy-mode",
                "client",
                "--num-executors",
                str(plan["num_executors"]),
            ]
        )
        for key, flag in (
            ("PRISMALAKE_SPARK_FILES", "--files"),
            ("PRISMALAKE_SPARK_ARCHIVES", "--archives"),
        ):
            if value := os.environ.get(key):
                command.extend([flag, value])
        for setting, variable in (
            ("PYTHONPATH", "PRISMALAKE_EXECUTOR_PYTHONPATH"),
            ("PRISMALAKE_MODEL_PATH", "PRISMALAKE_MODEL_PATH"),
            ("HF_HUB_OFFLINE", "HF_HUB_OFFLINE"),
            ("TRANSFORMERS_OFFLINE", "TRANSFORMERS_OFFLINE"),
        ):
            if value := os.environ.get(variable):
                command.extend(["--conf", f"spark.executorEnv.{setting}={value}"])
        if plan.get("fixed_executors"):
            command.extend(["--conf", "spark.dynamicAllocation.enabled=false"])
    return command


def stage_command(plan, stage, *, root=ROOT):
    if stage not in plan["stages"]:
        raise ValueError(f"Stage {stage} is outside this run plan")
    script = entrypoint(root, stage)
    if not script.is_file():
        raise ValueError(f"Missing stage entry point: {script}")
    return [
        *spark_submit_command(plan),
        str(script),
        "--config",
        plan["config"],
        "--run-id",
        plan["run_id"],
    ]


def submit(command, root):
    environment = os.environ.copy()
    python_paths = [str(root)]
    if existing := environment.get("PYTHONPATH"):
        python_paths.append(existing)
    environment["PYTHONPATH"] = os.pathsep.join(python_paths)
    subprocess.run(command, cwd=root, env=environment, check=True)


def run_stage(plan, stage, *, root=ROOT):
    command = stage_command(plan, stage, root=root)
    print(f"Submitting {stage} for {plan['run_id']} with {plan['config']}", flush=True)
    submit(command, root)


def run_pipeline(plan, *, retries=0, retry_delay=30, root=ROOT):
    for stage in plan["stages"]:
        for attempt in range(retries + 1):
            try:
                run_stage(plan, stage, root=root)
                break
            except subprocess.CalledProcessError as error:
                if attempt == retries:
                    raise
                print(f"{stage} exited {error.returncode}; retrying the same run ID", flush=True)
                time.sleep(retry_delay)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--run-id", required=True)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument(
        "--stage", choices=STAGES, help="Run just this stage for diagnostics or recovery"
    )
    selection.add_argument("--utility", choices=UTILITIES, help="Submit an existing Spark utility")
    parser.add_argument("--role", choices=("source", "serving"), default="source")
    parser.add_argument("--phase", choices=("initial", "delta", "retry"))
    parser.add_argument("--retries", type=int, default=0)
    parser.add_argument("--retry-delay", type=int, default=30, metavar="SECONDS")
    args = parser.parse_args()
    if args.retries < 0 or args.retry_delay < 0:
        parser.error("Retry count and delay must be nonnegative")
    try:
        plan = prepare_run(args.config, args.run_id, stage=args.stage, utility=bool(args.utility))
        if args.utility:
            if args.utility == "verify-ingest" and args.phase is None:
                parser.error("--utility verify-ingest requires --phase")
            options = {
                "jdbc": ["--check", "jdbc", "--role", args.role],
                "python": ["--check", "python"],
                "executors": ["--check", "executors"],
                "inspect-lake": ["--check", "lake"],
                "scale": ["--run-id", plan["run_id"]],
                "verify-ingest": ["--run-prefix", plan["run_id"], "--phase", args.phase],
            }
            submit(
                [
                    *spark_submit_command(plan),
                    str(ROOT / "scripts" / UTILITIES[args.utility]),
                    "--config",
                    plan["config"],
                    *options[args.utility],
                ],
                ROOT,
            )
        else:
            run_pipeline(plan, retries=args.retries, retry_delay=args.retry_delay)
    except (ValueError, FileNotFoundError) as error:
        parser.exit(1, f"{error}\n")
    except subprocess.CalledProcessError as error:
        parser.exit(max(1, error.returncode), f"Stage failed with exit status {error.returncode}\n")


if __name__ == "__main__":
    main()
