import subprocess

import pytest

from common.config import ROOT
from scripts import run_pipeline as runner
from scripts.pipeline_status import STAGES

REMOTE_ENV = {
    "DATAPROC_ICEBERG_WAREHOUSE": "hdfs://test.invalid/example",
    "DATAPROC_NUM_EXECUTORS": "2",
    "DATAPROC_ICEBERG_JAR": "/example/iceberg.jar",
    "DATAPROC_POSTGRES_JAR": "/example/postgres.jar",
    "REMOTE_POSTGRES_HOST": "pg.test.invalid",
}


def workspace(tmp_path, base="local"):
    profile = tmp_path / "profile.yaml"
    profile.write_text(f"extends: {ROOT}/conf/{base}.yaml\n")
    return profile


def create_entrypoints(tmp_path, stages=STAGES):
    for name in stages:
        entrypoint = runner.entrypoint(tmp_path, name)
        entrypoint.parent.mkdir(parents=True)
        entrypoint.touch()


def test_missing_real_entrypoints_fail_preflight(tmp_path):
    profile = workspace(tmp_path)
    create_entrypoints(tmp_path, ("ingest",))
    with pytest.raises(ValueError, match="Missing stage entry points: features, match, publish"):
        runner.prepare_run(profile, "r1", root=tmp_path)
    assert runner.prepare_run(profile, "r1", stage="ingest", root=tmp_path)["stages"] == ["ingest"]
    assert runner.prepare_run(profile, "probe", utility=True, root=tmp_path)["stages"] == []


def test_derived_profile_skips_ingestion(tmp_path):
    profile = workspace(tmp_path, "local_scale_10x")
    create_entrypoints(tmp_path, STAGES[1:])
    assert runner.prepare_run(profile, "r1", root=tmp_path)["stages"] == list(STAGES[1:])
    with pytest.raises(ValueError, match="Stage ingest cannot run"):
        runner.prepare_run(profile, "r1", stage="ingest", root=tmp_path)


def test_yarn_and_local_propagate_config_run_id_and_env(tmp_path, monkeypatch):
    create_entrypoints(tmp_path)
    profile = workspace(tmp_path)
    local = runner.prepare_run(profile, "shared-id", root=tmp_path)
    assert runner.stage_command(local, "ingest", root=tmp_path) == [
        "spark-submit",
        str(runner.entrypoint(tmp_path, "ingest")),
        "--config",
        str(profile),
        "--run-id",
        "shared-id",
    ]
    for name, value in REMOTE_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("PRISMALAKE_SPARK_FILES", "/approved/ca.pem")
    monkeypatch.setenv("PRISMALAKE_FIXED_EXECUTORS", "true")
    monkeypatch.setenv("PYTHONPATH", "/existing/python")
    monkeypatch.setenv("PYSPARK_PYTHON", "./python_env/bin/python")
    remote_profile = workspace(tmp_path, "dataproc")
    remote = runner.prepare_run(remote_profile, "shared-id", root=tmp_path)
    calls = []
    monkeypatch.setattr(
        runner.subprocess, "run", lambda *args, **kwargs: calls.append((args, kwargs))
    )
    runner.run_stage(remote, "features", root=tmp_path)
    [(args, kwargs)] = calls
    assert args[0] == [
        "spark-submit",
        "--master",
        "yarn",
        "--deploy-mode",
        "client",
        "--num-executors",
        "2",
        "--files",
        "/approved/ca.pem",
        "--conf",
        "spark.executorEnv.PYSPARK_PYTHON=./python_env/bin/python",
        "--conf",
        "spark.dynamicAllocation.enabled=false",
        str(runner.entrypoint(tmp_path, "features")),
        "--config",
        str(remote_profile),
        "--run-id",
        "shared-id",
    ]
    assert kwargs["check"] is True
    assert kwargs["cwd"] == tmp_path
    assert kwargs["env"]["PYTHONPATH"].split(runner.os.pathsep) == [
        str(tmp_path),
        "/existing/python",
    ]
    assert kwargs["env"]["REMOTE_POSTGRES_HOST"] == REMOTE_ENV["REMOTE_POSTGRES_HOST"]


def test_runner_retries_same_stage_and_stops_after_terminal_failure(tmp_path, monkeypatch):
    profile = workspace(tmp_path)
    create_entrypoints(tmp_path)
    plan = runner.prepare_run(profile, "do-not-change", root=tmp_path)
    calls = []

    def fake_run(current, stage, **_):
        calls.append((stage, current["run_id"]))
        if (stage == "ingest" and len(calls) == 1) or stage == "match":
            raise subprocess.CalledProcessError(9, [stage])

    monkeypatch.setattr(runner, "run_stage", fake_run)
    with pytest.raises(subprocess.CalledProcessError, match="9"):
        runner.run_pipeline(plan, retries=1, retry_delay=0, root=tmp_path)
    assert calls == [
        (stage, "do-not-change") for stage in ("ingest", "ingest", "features", "match", "match")
    ]


def test_yarn_localizes_code_runtime_model_and_ca(monkeypatch):
    archives = "hdfs:///code.tar.gz#prismalake_code,hdfs:///python.tar.gz#python_env,hdfs:///model.tar.gz#minilm_model"
    variables = {
        "PRISMALAKE_SPARK_ARCHIVES": archives,
        "PRISMALAKE_SPARK_FILES": "/deploy/prismalake-postgres-ca.pem",
        "PRISMALAKE_EXECUTOR_PYTHONPATH": "./prismalake_code/prismalake-dataproc",
        "PRISMALAKE_EXECUTOR_MODEL_PATH": "./minilm_model",
        "PYSPARK_PYTHON": "./python_env/bin/python",
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
    }
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    command = runner.spark_submit_command({"environment": "dataproc", "num_executors": 2})
    assert command[command.index("--archives") + 1] == archives
    assert command[command.index("--files") + 1] == variables["PRISMALAKE_SPARK_FILES"]
    assert "spark.executorEnv.PYTHONPATH=./prismalake_code/prismalake-dataproc" in command
    assert "spark.executorEnv.PRISMALAKE_EXECUTOR_MODEL_PATH=./minilm_model" in command
    assert "spark.executorEnv.PYSPARK_PYTHON=./python_env/bin/python" in command
    assert "spark.executorEnv.HF_HUB_OFFLINE=1" in command
    assert "spark.executorEnv.TRANSFORMERS_OFFLINE=1" in command
    assert runner.spark_submit_command({"environment": "local"}) == ["spark-submit"]


@pytest.mark.parametrize("run_id", ["", " ", "x\x00x", None])
def test_invalid_run_ids_rejected(run_id):
    with pytest.raises(ValueError, match="Run ID"):
        runner.validate_run_id(run_id)


def test_runner_separates_serving_from_baseline_matchers(tmp_path):
    create_entrypoints(tmp_path)
    plan = runner.prepare_run(workspace(tmp_path), "one-run", root=tmp_path)
    assert runner.stage_command(plan, "match", root=tmp_path)[-2:] == ["--matcher", "lsh"]
    assert runner.stage_command(plan, "match", root=tmp_path, matcher="keyword")[-2:] == [
        "--matcher",
        "keyword",
    ]
