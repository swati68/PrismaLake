import json

from scripts.dataproc_preflight import inspect_command, inspect_jar, main
from scripts.pipeline_status import STAGES, missing_stages


def test_missing_pipeline_stages_are_explicit(tmp_path):
    assert missing_stages(tmp_path) == list(STAGES)
    for stage in STAGES:
        folder = tmp_path / "stages" / stage
        folder.mkdir(parents=True)
        (folder / "run.py").write_text("# Test filesystem entry, never executed\n")
    assert missing_stages(tmp_path) == []


def test_missing_read_only_tools_and_jar_paths_fail(monkeypatch):
    monkeypatch.setattr("scripts.dataproc_preflight.shutil.which", lambda _: None)
    assert inspect_command(["hdfs", "version"])["status"] == "FAILED"
    assert inspect_jar(None, "Driver.class")["status"] == "UNVERIFIED"


def test_preflight_uses_only_inspection_commands(monkeypatch, capsys):
    commands = []

    def command(args):
        commands.append(args)
        return {"status": "OK", "detail": "synthetic unit test response"}

    monkeypatch.setattr("scripts.dataproc_preflight.inspect_command", command)
    assert main(["--warehouse", "hdfs://unit.invalid/existing"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["read_only"] is True
    assert report["postgres"]["status"] == "UNVERIFIED"
    assert all(
        not any(word in {"-mkdir", "-put", "-rm", "-chmod"} for word in command)
        for command in commands
    )
    hdfs_tests = [command for command in commands if command[0] == "hdfs" and "-test" in command]
    assert hdfs_tests
    for command in hdfs_tests:
        flags = {arg for arg in command if arg.startswith("-")} - {"-test"}
        assert flags in ({"-r"}, {"-w"})
