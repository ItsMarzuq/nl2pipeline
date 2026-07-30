from __future__ import annotations

import csv
import sys
from pathlib import Path
from typing import Any

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import MODEL_CONFIG, VALIDATED_RESULTS_DIR  # noqa: E402
from src.continuity import score_code_continuity  # noqa: E402
from src.utils import load_jsonl, safe_filename, write_jsonl  # noqa: E402
from src.validators import validate_generated_file  # noqa: E402


COMPARISON_CSV = VALIDATED_RESULTS_DIR / "comparison_results.csv"
COMPARISON_JSONL = VALIDATED_RESULTS_DIR / "comparison_results.jsonl"

# Order matches the stages validate_generated_file() runs; the first one
# that actually failed (False, not None/not-applicable) names the category.
_FAILURE_STAGES = [
    ("syntax_pass", "SYNTAX"),
    ("ruff_pass", "RUFF"),
    ("metadata_pass", "METADATA"),
    ("execution_pass", "EXECUTION"),
    ("cassandra_pass", "CASSANDRA"),
]

_VALIDATION_NA_FIELDS: dict[str, Any] = {
    "syntax_status": None, "syntax_pass": None, "syntax_error": None,
    "ruff_status": None, "ruff_pass": None, "ruff_error_count": None, "ruff_output": None,
    "metadata_status": None, "metadata_pass": None,
    "metadata_invalid_references": [], "metadata_checked_references": [],
    "execution_status": None, "execution_pass": None, "execution_returncode": None,
    "execution_stdout": "", "execution_stderr": "",
    "cassandra_status": None, "cassandra_pass": None, "cassandra_returncode": None,
    "cassandra_stdout": "", "cassandra_stderr": "",
}

_CONTINUITY_NA_FIELDS: dict[str, Any] = {
    "continuity_score": None, "continuity_passed_components": None,
    "continuity_total_components": None,
    "spark_setup": None, "source_setup": None, "transformation": None,
    "destination": None, "pipeline_complete": None,
}


def derive_failure_category(row: dict[str, Any]) -> str:
    if not row.get("generation_success"):
        return "GENERATION_FAILED"

    for field, label in _FAILURE_STAGES:
        if row.get(field) is False:
            return label

    return "NONE"


def validate_row(row: dict[str, Any], output_dir: Path) -> dict[str, Any]:
    result = dict(row)

    # Recompute the path from the configured output dir rather than trusting
    # generated_file's stored absolute path, which may come from a different
    # machine/checkout than the one running validation now.
    code_path = output_dir / f"{safe_filename(str(row['prompt_id']))}.py"

    if not row.get("generation_success") or not code_path.exists():
        result.update(_VALIDATION_NA_FIELDS)
        result.update(_CONTINUITY_NA_FIELDS)
        result["failure_category"] = "GENERATION_FAILED"
        return result

    result["generated_file"] = str(code_path.resolve())

    validation = validate_generated_file(
        code_path=code_path,
        source_dataset=str(row["source_dataset"]),
        prompt_id=str(row["prompt_id"]),
        model_type=str(row["model_type"]),
    )
    result.update(validation)

    code = code_path.read_text(encoding="utf-8")
    continuity = score_code_continuity(code=code, prompt=str(row["prompt"]))
    result.update(continuity)

    result["failure_category"] = derive_failure_category(result)
    return result


def main() -> None:
    all_rows: list[dict[str, Any]] = []

    for model_type, cfg in MODEL_CONFIG.items():
        raw_file: Path = cfg["raw_results_file"]

        if not raw_file.exists():
            print(f"SKIP {model_type}: no raw results at {raw_file}")
            continue

        rows = load_jsonl(raw_file)
        print(f"\n{'=' * 72}")
        print(f"Validating {model_type}: {len(rows)} rows")
        print(f"{'=' * 72}")

        output_dir: Path = cfg["output_dir"]

        for number, row in enumerate(rows, start=1):
            print(f"[{number}/{len(rows)}] {row['prompt_id']}")
            all_rows.append(validate_row(row, output_dir))

    if not all_rows:
        raise FileNotFoundError(
            "No raw results found. Run `python -m src.run_evaluation` first."
        )

    VALIDATED_RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    fieldnames = list(all_rows[0].keys())

    with COMPARISON_CSV.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in all_rows:
            writer.writerow(row)

    write_jsonl(COMPARISON_JSONL, all_rows)

    print(f"\nValidated rows: {len(all_rows)}")
    print(f"CSV:   {COMPARISON_CSV}")
    print(f"JSONL: {COMPARISON_JSONL}")


if __name__ == "__main__":
    main()
