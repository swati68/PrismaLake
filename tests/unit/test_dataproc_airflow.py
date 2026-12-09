import sys
from http.server import ThreadingHTTPServer
from threading import Thread
from types import SimpleNamespace

import pytest

from orchestration import dataproc


@pytest.mark.parametrize("exit_code", [0, 17])
def test_bridge_streams_logs_and_propagates_exit(tmp_path, monkeypatch, capsys, exit_code):
    token_file = tmp_path / "auth"
    token = "a" * 64
    token_file.write_text(token)
    monkeypatch.setattr(dataproc, "TOKEN_FILE", token_file)
    monkeypatch.setenv("PRISMALAKE_IAP_HOST", "127.0.0.1")
    command = [sys.executable, "-c", f"print('remote stage output'); raise SystemExit({exit_code})"]
    monkeypatch.setattr(dataproc, "ssh_command", lambda args, operation: command)
    handler = dataproc.handler_for(SimpleNamespace(allow_run_id=None), token.encode())
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        monkeypatch.setattr(dataproc, "PORT", server.server_port)
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            with pytest.raises(RuntimeError, match="404"):
                dataproc.submit_dataproc("ingest", "airflow-test")
            if exit_code:
                with pytest.raises(RuntimeError, match="exited with status 17"):
                    dataproc.submit_dataproc("probe")
            else:
                dataproc.submit_dataproc("probe")
            assert capsys.readouterr().out == "remote stage output\n"
        finally:
            server.shutdown()
            thread.join()


def test_bridge_allows_only_the_armed_serving_run():
    assert dataproc.allowed_operation("/probe", None) == ("probe",)
    assert dataproc.allowed_operation("/airflow-test/match", "airflow-test") == (
        "match",
        "airflow-test",
    )
    assert dataproc.allowed_operation("/airflow-other/match", "airflow-test") is None
    assert dataproc.allowed_operation("/airflow-test/analyze", "airflow-test") is None
    assert dataproc.allowed_operation("/airflow-test/match?matcher=exact", "airflow-test") is None
