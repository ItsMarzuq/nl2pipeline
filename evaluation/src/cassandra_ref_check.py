from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

# Ports backend/validation/harness.py's _stage3_cassandra as a standalone
# CLI for evaluation/config.py's NL2PIPELINE_CASSANDRA_CHECK_COMMAND hook.
# Opens its own connection per invocation (unlike the backend, which shares
# one session across a process's lifetime) since each call is a separate
# subprocess.


def extract_refs(code: str) -> tuple[list[str], list[str]]:
    keyspaces = re.findall(
        r'\.option\s*\(\s*["\']keyspace["\']\s*,\s*["\']([^"\']+)["\']\s*\)', code
    )
    tables = re.findall(
        r'\.option\s*\(\s*["\']table["\']\s*,\s*["\']([^"\']+)["\']\s*\)', code
    )
    return keyspaces, tables


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Check that Cassandra keyspace/table references in a generated "
            "file exist in the live cluster."
        )
    )
    parser.add_argument("--file", required=True, help="Path to the generated .py file.")
    args = parser.parse_args()

    code_path = Path(args.file)

    if not code_path.exists():
        print(f"File not found: {code_path}", file=sys.stderr)
        sys.exit(1)

    code = code_path.read_text(encoding="utf-8")
    keyspaces, tables = extract_refs(code)

    if not tables:
        print("PASS (no Cassandra table references)")
        sys.exit(0)

    host = os.getenv("CASSANDRA_HOST", "cassandra")
    port = int(os.getenv("CASSANDRA_PORT", "9042"))
    default_keyspace = os.getenv("CASSANDRA_KEYSPACE", "nl2pipeline")

    from cassandra import OperationTimedOut
    from cassandra.cluster import Cluster, NoHostAvailable

    try:
        cluster = Cluster([host], port=port)
        session = cluster.connect()
    except (NoHostAvailable, OperationTimedOut) as exc:
        print(f"Could not connect to Cassandra: {exc}", file=sys.stderr)
        sys.exit(1)

    try:
        existing = {
            (row.keyspace_name, row.table_name)
            for row in session.execute(
                "SELECT keyspace_name, table_name FROM system_schema.tables"
            )
        }

        keyspace = keyspaces[0] if keyspaces else default_keyspace

        missing = [
            f"{keyspace}.{table}"
            for table in tables
            if (keyspace, table) not in existing
        ]

        if missing:
            print(
                f"Cassandra table(s) not found in cluster: {', '.join(missing)}",
                file=sys.stderr,
            )
            sys.exit(1)

        print("PASS")
        sys.exit(0)

    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
