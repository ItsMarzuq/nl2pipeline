from __future__ import annotations

import ast
import json
import re
import subprocess
from pathlib import Path
from typing import Any

from config import (
    CASSANDRA_CHECK_COMMAND_TEMPLATE,
    METADATA_DIR,
    PIPELINE_EXEC_COMMAND_TEMPLATE,
    VALIDATION_TIMEOUT_SECONDS,
)


def validate_python_syntax(code_path: Path) -> dict[str, Any]:
    try:
        source = code_path.read_text(encoding="utf-8")
        ast.parse(source, filename=str(code_path))
        return {
            "syntax_status": "pass",
            "syntax_pass": True,
            "syntax_error": None,
        }

    except (SyntaxError, UnicodeDecodeError) as exc:
        return {
            "syntax_status": "fail",
            "syntax_pass": False,
            "syntax_error": str(exc),
        }

    except OSError as exc:
        return {
            "syntax_status": "error",
            "syntax_pass": None,
            "syntax_error": str(exc),
        }


def validate_ruff(code_path: Path) -> dict[str, Any]:
    command = [
        "ruff",
        "check",
        str(code_path),
        "--output-format",
        "json",
    ]

    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=VALIDATION_TIMEOUT_SECONDS,
            check=False,
        )

    except FileNotFoundError:
        return {
            "ruff_status": "not_available",
            "ruff_pass": None,
            "ruff_error_count": None,
            "ruff_output": "Ruff is not installed or not on PATH.",
        }

    except subprocess.TimeoutExpired as exc:
        return {
            "ruff_status": "error",
            "ruff_pass": None,
            "ruff_error_count": None,
            "ruff_output": f"Ruff timed out: {exc}",
        }

    stdout = result.stdout.strip()
    stderr = result.stderr.strip()

    issues: list[Any] = []

    if stdout:
        try:
            parsed = json.loads(stdout)
            if isinstance(parsed, list):
                issues = parsed
        except json.JSONDecodeError:
            pass

    if result.returncode == 0:
        return {
            "ruff_status": "pass",
            "ruff_pass": True,
            "ruff_error_count": 0,
            "ruff_output": stdout or stderr,
        }

    return {
        "ruff_status": "fail",
        "ruff_pass": False,
        "ruff_error_count": len(issues) if issues else None,
        "ruff_output": stdout or stderr,
    }


def _extract_resource_references(code: str) -> dict[str, list[str]]:
    """
    Extract common Spark Kafka/Cassandra resource references from generated code.
    This is intentionally conservative: only explicit string values are checked.
    """

    patterns = {
        "kafka_topics": [
            r"\.option\s*\(\s*[\"']subscribe[\"']\s*,\s*[\"']([^\"']+)[\"']",
            r"\.option\s*\(\s*[\"']topic[\"']\s*,\s*[\"']([^\"']+)[\"']",
        ],
        "cassandra_tables": [
            r"\.option\s*\(\s*[\"']table[\"']\s*,\s*[\"']([^\"']+)[\"']",
        ],
        "cassandra_keyspaces": [
            r"\.option\s*\(\s*[\"']keyspace[\"']\s*,\s*[\"']([^\"']+)[\"']",
        ],
    }

    extracted: dict[str, list[str]] = {}

    for key, regexes in patterns.items():
        values: list[str] = []

        for regex in regexes:
            values.extend(
                re.findall(regex, code, flags=re.IGNORECASE | re.DOTALL)
            )

        extracted[key] = sorted(set(values))

    return extracted


def validate_metadata_references(
    code_path: Path,
    source_dataset: str,
) -> dict[str, Any]:
    metadata_path = METADATA_DIR / f"{source_dataset}_metadata.yaml"

    if not metadata_path.exists():
        return {
            "metadata_status": "not_available",
            "metadata_pass": None,
            "metadata_invalid_references": [],
            "metadata_checked_references": [],
        }

    code = code_path.read_text(encoding="utf-8")
    metadata_text = metadata_path.read_text(encoding="utf-8").lower()

    refs = _extract_resource_references(code)

    checked: list[str] = []
    invalid: list[str] = []

    for resource_type, values in refs.items():
        for value in values:
            label = f"{resource_type}:{value}"
            checked.append(label)

            if value.lower() not in metadata_text:
                invalid.append(label)

    if not checked:
        return {
            "metadata_status": "not_applicable",
            "metadata_pass": None,
            "metadata_invalid_references": [],
            "metadata_checked_references": [],
        }

    return {
        "metadata_status": "pass" if not invalid else "fail",
        "metadata_pass": not invalid,
        "metadata_invalid_references": invalid,
        "metadata_checked_references": checked,
    }


def run_command_template(
    *,
    command_template: str | None,
    code_path: Path,
    prompt_id: str,
    model_type: str,
    prefix: str,
) -> dict[str, Any]:
    if not command_template:
        return {
            f"{prefix}_status": "not_configured",
            f"{prefix}_pass": None,
            f"{prefix}_returncode": None,
            f"{prefix}_stdout": "",
            f"{prefix}_stderr": "",
        }

    command = command_template.format(
        file=str(code_path.resolve()),
        filename=code_path.name,
        prompt_id=prompt_id,
        model_type=model_type,
    )

    try:
        result = subprocess.run(
            command,
            shell=True,
            capture_output=True,
            text=True,
            timeout=VALIDATION_TIMEOUT_SECONDS,
            check=False,
        )

    except subprocess.TimeoutExpired as exc:
        return {
            f"{prefix}_status": "timeout",
            f"{prefix}_pass": False,
            f"{prefix}_returncode": None,
            f"{prefix}_stdout": exc.stdout or "",
            f"{prefix}_stderr": exc.stderr or str(exc),
        }

    passed = result.returncode == 0

    return {
        f"{prefix}_status": "pass" if passed else "fail",
        f"{prefix}_pass": passed,
        f"{prefix}_returncode": result.returncode,
        f"{prefix}_stdout": result.stdout[-10000:],
        f"{prefix}_stderr": result.stderr[-10000:],
    }


def validate_generated_file(
    *,
    code_path: Path,
    source_dataset: str,
    prompt_id: str,
    model_type: str,
) -> dict[str, Any]:
    result: dict[str, Any] = {}

    syntax = validate_python_syntax(code_path)
    result.update(syntax)

    if syntax["syntax_pass"] is True:
        result.update(validate_ruff(code_path))
    else:
        result.update(
            {
                "ruff_status": "skipped",
                "ruff_pass": False,
                "ruff_error_count": None,
                "ruff_output": "Skipped because Python syntax failed.",
            }
        )

    result.update(
        validate_metadata_references(
            code_path,
            source_dataset,
        )
    )

    # External Docker/Spark execution hook.
    execution = run_command_template(
        command_template=PIPELINE_EXEC_COMMAND_TEMPLATE,
        code_path=code_path,
        prompt_id=prompt_id,
        model_type=model_type,
        prefix="execution",
    )
    result.update(execution)

    # Only perform the Cassandra check after successful execution.
    if execution["execution_pass"] is True:
        cassandra = run_command_template(
            command_template=CASSANDRA_CHECK_COMMAND_TEMPLATE,
            code_path=code_path,
            prompt_id=prompt_id,
            model_type=model_type,
            prefix="cassandra",
        )
    else:
        cassandra = {
            "cassandra_status": (
                "skipped"
                if execution["execution_status"] != "not_configured"
                else "not_configured"
            ),
            "cassandra_pass": None,
            "cassandra_returncode": None,
            "cassandra_stdout": "",
            "cassandra_stderr": "",
        }

    result.update(cassandra)

    return result
