"""Send allowlisted Airflow operations through a host-owned gcloud IAP session."""

import argparse
import hmac
import http.client
import json
import os
import shlex
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock

from common.cli import validate_run_id
from scripts.pipeline_status import STAGES

PORT = 8765
TOKEN_FILE = Path(__file__).resolve().parents[1] / "artifacts/airflow-iap.token"
REMOTE_SCRIPT = Path(__file__).with_name("dataproc-remote.sh")


def request_path(stage, run_id=None):
    if stage == "probe" and run_id is None:
        return "/probe"
    if stage not in STAGES:
        raise ValueError("Only serving stages can be submitted to Dataproc")
    return f"/{validate_run_id(run_id)}/{stage}"


def submit_dataproc(stage, run_id=None):
    """Stream task output and require a successful remote exit."""
    path = request_path(stage, run_id)
    host = os.environ.get("PRISMALAKE_IAP_HOST", "host.docker.internal")
    connection = http.client.HTTPConnection(host, PORT, timeout=3600)
    try:
        connection.request("POST", path, headers={"Authorization": TOKEN_FILE.read_text().strip()})
        with connection.getresponse() as response:
            if response.status != 200:
                raise RuntimeError(f"IAP bridge rejected {path}: HTTP {response.status}")
            for line in response:
                record = json.loads(line)
                if "exit" in record:
                    if record["exit"]:
                        raise RuntimeError(f"Dataproc {stage} exited with status {record['exit']}")
                    return
                print(record["output"], end="", flush=True)
        raise RuntimeError(f"Dataproc {stage} disconnected before reporting its exit status")
    finally:
        connection.close()


def allowed_operation(path, run_id):
    if path == "/probe":
        return ("probe",)
    if run_id is not None:
        stage = path.rsplit("/", 1)[-1]
        if stage in STAGES and path == request_path(stage, run_id):
            return (stage, run_id)
    return None


def ssh_command(args, operation):
    remote = shlex.join(("bash", "-s", "--", args.deployment, *operation))
    return [
        args.gcloud,
        "compute",
        "ssh",
        args.target,
        f"--project={args.project}",
        f"--zone={args.zone}",
        "--quiet",
        "--tunnel-through-iap",
        "--ssh-flag=-o BatchMode=yes",
        "--ssh-flag=-o StrictHostKeyChecking=yes",
        f"--command={remote}",
    ]


def handler_for(args, token):
    submission = Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802 - BaseHTTPRequestHandler dispatches by HTTP method name
            supplied = self.headers.get("Authorization", "").encode()
            if not hmac.compare_digest(supplied, token):
                self.send_error(403)
                return
            operation = allowed_operation(self.path, args.allow_run_id)
            if operation is None:
                self.send_error(404)
                return
            if not submission.acquire(blocking=False):
                self.send_error(409)
                return
            try:
                self.stream_ssh(operation)
            finally:
                submission.release()

        def send_record(self, record):
            self.wfile.write((json.dumps(record) + "\n").encode())
            self.wfile.flush()

        def stream_ssh(self, operation):
            with (
                REMOTE_SCRIPT.open("rb") as script,
                subprocess.Popen(
                    ssh_command(args, operation),
                    stdin=script,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    errors="replace",
                ) as process,
            ):
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/x-ndjson")
                    self.end_headers()
                    for line in process.stdout:
                        self.send_record({"output": line})
                    self.send_record({"exit": process.wait()})
                except (BrokenPipeError, ConnectionResetError):
                    process.terminate()

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("probe")
    host = commands.add_parser("serve")
    for name in ("gcloud", "target", "project", "zone", "deployment"):
        host.add_argument(f"--{name}", required=True)
    host.add_argument("--allow-run-id", type=validate_run_id)
    args = parser.parse_args()
    if args.command == "probe":
        submit_dataproc("probe")
        return
    if args.allow_run_id is not None and not args.allow_run_id.startswith("airflow-"):
        parser.error("Arm the bridge with a fresh airflow-prefixed run ID")
    token = TOKEN_FILE.read_bytes().strip()
    if len(token) < 32 or TOKEN_FILE.stat().st_mode & 0o077:
        parser.error("The IAP token must be at least 32 bytes and private (mode 600)")
    with ThreadingHTTPServer(("127.0.0.1", PORT), handler_for(args, token)) as server:
        print(f"IAP bridge on 127.0.0.1:{PORT}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
