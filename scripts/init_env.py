"""Create private, random local-only credentials without overwriting a teammate's file."""

from __future__ import annotations

import base64
import os
import secrets
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[1]
    target = root / ".env"
    template = (root / ".env.example").read_text()
    keys = [
        "LOCAL_POSTGRES_PASSWORD",
        "LOCAL_SOURCE_PASSWORD",
        "LOCAL_SERVING_PASSWORD",
        "LOCAL_AIRFLOW_DB_PASSWORD",
        "AIRFLOW_ADMIN_PASSWORD",
        "AIRFLOW_SECRET_KEY",
    ]
    for key in keys:
        template = template.replace(f"{key}=\n", f"{key}={secrets.token_hex(24)}\n")
    template = template.replace(
        "AIRFLOW_FERNET_KEY=\n",
        "AIRFLOW_FERNET_KEY=" + base64.urlsafe_b64encode(secrets.token_bytes(32)).decode() + "\n",
    )
    try:
        descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise SystemExit(
            ".env already exists; preserved it. Review .env.example for any new settings."
        ) from None
    with os.fdopen(descriptor, "w") as stream:
        stream.write(template)
    print("Created private .env with random local credentials. Values are not displayed.")


if __name__ == "__main__":
    main()
