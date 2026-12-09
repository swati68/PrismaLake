"""Airflow orchestration of the standard PrismaLake stage CLIs."""

import hashlib
import os
from datetime import UTC, datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models.baseoperator import chain
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from common.cli import validate_run_id
from common.config import ROOT
from orchestration.dataproc import submit_dataproc
from scripts.pipeline_status import STAGES
from scripts.run_pipeline import prepare_run, run_stage

DAG_ID = "prismalake_pipeline"
DEFAULT_PROFILE = os.environ.get("PRISMALAKE_AIRFLOW_CONFIG", "conf/local.yaml")


def prepare_task(**context):
    dag_run = context["dag_run"]
    overrides = dag_run.conf or {}
    identity = f"{dag_run.dag_id}:{dag_run.run_id}"
    run_id = overrides.get("pipeline_run_id")
    if run_id is None:
        run_id = "airflow-" + hashlib.sha256(identity.encode()).hexdigest()[:24]

    mode = overrides.get("execution_mode", "local")
    path = overrides.get("config", DEFAULT_PROFILE)
    if mode == "dataproc":
        if path != DEFAULT_PROFILE:
            raise ValueError("Dataproc uses the existing deployment's Supabase sample profile")
        return {"execution_mode": mode, "run_id": validate_run_id(run_id), "stages": list(STAGES)}
    if mode != "local":
        raise ValueError("Airflow execution mode must be local or dataproc")
    if not isinstance(path, str):
        raise TypeError("Airflow config must be a YAML profile under conf/")
    profile = (ROOT / path).resolve()
    if not profile.is_relative_to(ROOT / "conf") or profile.suffix != ".yaml":
        raise ValueError("Airflow config must be a YAML profile under conf/")
    return prepare_run(profile, run_id)


def stage_task(stage, **context):
    plan = context["ti"].xcom_pull(task_ids="prepare")
    if stage == "ingest" and stage not in plan["stages"]:
        raise AirflowSkipException("Derived scale inputs are already in Iceberg")
    if plan.get("execution_mode") == "dataproc":
        submit_dataproc(stage, plan["run_id"])
    else:
        run_stage(plan, stage)


with DAG(
    dag_id=DAG_ID,
    description="Run the PrismaLake ingest, features, match and publish stage CLIs",
    start_date=datetime(2026, 11, 17, tzinfo=UTC),
    schedule=os.environ.get("PRISMALAKE_AIRFLOW_SCHEDULE") or None,
    catchup=False,
    max_active_runs=1,
    params={
        "execution_mode": Param("local", enum=["local", "dataproc"]),
        "config": Param(DEFAULT_PROFILE, type="string"),
        "pipeline_run_id": Param(None, type=["null", "string"]),
    },
    tags=["prismalake"],
) as dag:
    prepare = PythonOperator(task_id="prepare", python_callable=prepare_task, retries=0)
    stages = [
        PythonOperator(
            task_id=stage,
            python_callable=stage_task,
            op_kwargs={"stage": stage},
            trigger_rule=TriggerRule.NONE_FAILED
            if stage == "features"
            else TriggerRule.ALL_SUCCESS,
            retries=1 if stage == "ingest" else 0,
            retry_delay=timedelta(minutes=1),
            do_xcom_push=False,
        )
        for stage in STAGES
    ]
    chain(prepare, *stages)
