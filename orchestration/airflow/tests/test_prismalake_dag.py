"""Airflow scheduling tests with mocked stage submissions."""

import subprocess
import unittest
from datetime import timedelta
from unittest.mock import patch

from airflow.models.dagbag import DagBag
from airflow.utils.state import DagRunState, TaskInstanceState

from common.config import ROOT
from orchestration.airflow import prismalake_pipeline as pipeline
from scripts.pipeline_status import STAGES


class AirflowPipelineTests(unittest.TestCase):
    def test_dag_import_and_serial_execution(self):
        bag = DagBag(dag_folder=str(ROOT / "orchestration/airflow"), include_examples=False)
        self.assertEqual(bag.import_errors, {})
        dag = bag.get_dag(pipeline.DAG_ID)
        self.assertIsNotNone(dag)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.get_task("ingest").retries, 1)
        for parent, child in zip(("prepare", *STAGES[:-1]), STAGES, strict=True):
            self.assertEqual(dag.get_task(child).upstream_task_ids, {parent})

    def run_with_doubles(
        self, active, *, failing_stage=None, generated_id=False, retry_ingest=False
    ):
        profile = "conf/local.yaml" if "ingest" in active else "conf/local_scale_10x.yaml"
        calls = []

        def prepare(path, run_id):
            return {"config": str(path), "run_id": run_id, "stages": list(active)}

        def submit(plan, stage):
            calls.append((stage, plan["run_id"], plan["config"]))
            if stage == failing_stage or (retry_ingest and stage == "ingest" and len(calls) == 1):
                raise subprocess.CalledProcessError(7, [stage])

        conf = {"config": profile}
        if not generated_id:
            conf["pipeline_run_id"] = "mocked-run"
        with (
            patch.object(pipeline, "prepare_run", side_effect=prepare),
            patch.object(pipeline, "run_stage", side_effect=submit),
        ):
            result = pipeline.dag.test(run_conf=conf)
        self.assertEqual({call[2] for call in calls}, {str(ROOT / profile)})
        if generated_id:
            ids = {call[1] for call in calls}
            self.assertEqual(len(ids), 1)
            self.assertRegex(ids.pop(), r"^airflow-[0-9a-f]{24}$")
        else:
            self.assertEqual({call[1] for call in calls}, {"mocked-run"})
        return result, [name for name, _, _ in calls]

    def test_successful_dag_uses_shared_identity_and_stage_order(self):
        result, stages = self.run_with_doubles(STAGES, generated_id=True)
        self.assertEqual(result.state, DagRunState.SUCCESS)
        self.assertEqual(stages, list(STAGES))

    def test_derived_scale_skips_ingest_and_runs_downstream(self):
        result, stages = self.run_with_doubles(STAGES[1:])
        self.assertEqual(result.state, DagRunState.SUCCESS)
        self.assertEqual(result.get_task_instance("ingest").state, TaskInstanceState.SKIPPED)
        self.assertEqual(stages, list(STAGES[1:]))

    def test_failed_match_blocks_publish(self):
        result, stages = self.run_with_doubles(STAGES, failing_stage="match")
        self.assertEqual(result.state, DagRunState.FAILED)
        self.assertEqual(
            result.get_task_instance("publish").state, TaskInstanceState.UPSTREAM_FAILED
        )
        self.assertEqual(stages, list(STAGES[:-1]))

    def test_ingest_retries_under_the_same_logical_id(self):
        with patch.object(pipeline.dag.get_task("ingest"), "retry_delay", timedelta(0)):
            result, stages = self.run_with_doubles(STAGES, retry_ingest=True)
        self.assertEqual(result.state, DagRunState.SUCCESS)
        self.assertEqual(stages, ["ingest", *STAGES])
