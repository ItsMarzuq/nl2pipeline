from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import threading
from pathlib import Path

# Ports backend/validation/harness.py's _stage2_spark_submit as a standalone
# CLI so evaluation/config.py's NL2PIPELINE_EXEC_COMMAND hook can run it
# against any generated file. Same packages, same two-phase timeout logic.
# POSIX-only (process-group signalling) — intended to run inside the
# `evaluation` docker-compose service, not on a Windows host.

_SPARK_PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "com.datastax.spark:spark-cassandra-connector_2.12:3.4.1",
])

_STARTUP_TIMEOUT = 15
_STABILITY_TIMEOUT = 15
_SPARK_JAR_CACHE = "/opt/spark-jars"


def _extract_spark_errors(stdout: str, stderr: str) -> str:
    error_lines = [
        line for line in (stdout + "\n" + stderr).splitlines()
        if any(kw in line for kw in ("ERROR", "Exception", "Traceback", "Error:", "raise "))
    ]
    if error_lines:
        return "\n".join(error_lines[:50])
    return stderr[:3000] or stdout[:3000]


def _kill_process_group(proc: subprocess.Popen) -> None:
    try:
        pgid = os.getpgid(proc.pid)
    except ProcessLookupError:
        return

    try:
        os.killpg(pgid, signal.SIGTERM)
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
    except ProcessLookupError:
        pass


def run_spark_submit(job_path: Path) -> tuple[bool, str]:
    cmd = [
        "spark-submit",
        "--master", "local[*]",
        "--packages", _SPARK_PACKAGES,
        "--conf", "spark.ui.enabled=false",
        "--conf", "spark.sql.streaming.stopTimeout=5000",
        "--conf", f"spark.jars.ivy={_SPARK_JAR_CACHE}",
        str(job_path),
    ]

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    result_holder: dict[str, str] = {}
    done_event = threading.Event()

    def _wait() -> None:
        result_holder["stdout"], result_holder["stderr"] = proc.communicate()
        done_event.set()

    try:
        thread = threading.Thread(target=_wait, daemon=True)
        thread.start()

        if done_event.wait(timeout=_STARTUP_TIMEOUT):
            if proc.returncode != 0:
                return False, (
                    "spark-submit failed at startup:\n"
                    + _extract_spark_errors(result_holder["stdout"], result_holder["stderr"])
                )
            return True, ""

        if done_event.wait(timeout=_STABILITY_TIMEOUT):
            if proc.returncode != 0:
                return False, (
                    "spark-submit crashed after Kafka connect:\n"
                    + _extract_spark_errors(result_holder["stdout"], result_holder["stderr"])
                )
            return True, ""

        # Still running after both phases: a streaming job awaiting
        # termination counts as a pass — we only need proof it didn't crash.
        return True, ""

    finally:
        if proc.poll() is None:
            _kill_process_group(proc)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run a generated pipeline file via spark-submit as a smoke test."
    )
    parser.add_argument("--file", required=True, help="Path to the generated .py file.")
    args = parser.parse_args()

    job_path = Path(args.file)

    if not job_path.exists():
        print(f"File not found: {job_path}", file=sys.stderr)
        sys.exit(1)

    passed, error = run_spark_submit(job_path)

    if passed:
        print("PASS")
        sys.exit(0)

    print(error, file=sys.stderr)
    sys.exit(1)


if __name__ == "__main__":
    main()
