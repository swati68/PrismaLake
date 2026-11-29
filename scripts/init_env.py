"""Create private, random local-only credentials without overwriting an existing file."""

from __future__ import annotations

import base64
import os
import secrets
from pathlib import Path

PASSWORD_KEYS = (
    "LOCAL_POSTGRES_PASSWORD",
    "LOCAL_SOURCE_PASSWORD",
    "LOCAL_SERVING_PASSWORD",
    "LOCAL_AIRFLOW_DB_PASSWORD",
    "AIRFLOW_ADMIN_PASSWORD",
    "AIRFLOW_SECRET_KEY",
)
FERNET_KEY = "AIRFLOW_FERNET_KEY"


def populate_template(template: str) -> str:
    """Replace each expected credential assignment exactly once before writing."""
    values = {key: secrets.token_hex(24) for key in PASSWORD_KEYS}
    values[FERNET_KEY] = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
    found = set()
    output = []
    for line in template.splitlines(keepends=True):
        name, separator, _ = line.partition("=")
        name = name.strip()
        if separator and name in values:
            if name in found:
                raise ValueError(f"Duplicate credential assignment in .env.example: {name}")
            found.add(name)
            line = f"{name}={values[name]}\n"
        output.append(line)
    missing = sorted(values.keys() - found)
    if missing:
        raise ValueError(f"Missing credential assignments in .env.example: {', '.join(missing)}")
    return "".join(output)


def main():
    root = Path(__file__).resolve().parents[1]
    target = root / ".env"
    try:
        populated = populate_template((root / ".env.example").read_text())
        descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise SystemExit(
            ".env already exists; preserved it. Review .env.example for any new settings."
        ) from None
    except ValueError as error:
        raise SystemExit(str(error)) from error
    with os.fdopen(descriptor, "w") as stream:
        stream.write(populated)
    print("Created private .env with random local credentials. Values are not displayed.")


if __name__ == "__main__":
    main()
