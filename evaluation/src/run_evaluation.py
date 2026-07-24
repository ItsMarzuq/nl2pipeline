from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

# Allow both:
#   python -m src.run_evaluation
# and:
#   python src/run_evaluation.py
if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import (  # noqa: E402
    FIGURES_DIR,
    INCLUDE_METADATA,
    METADATA_DIR,
    MODEL_CONFIG,
    PROMPTS_FILE,
    RAW_RESULTS_DIR,
    REPORTS_DIR,
    SYSTEM_PROMPT_FILE,
    VALIDATED_RESULTS_DIR,
)
from src.ollama_client import generate_code  # noqa: E402
from src.utils import (  # noqa: E402
    append_jsonl,
    clean_generated_code,
    ensure_directories,
    load_jsonl,
    load_text,
    safe_filename,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run NL2Pipeline prompts against base and/or fine-tuned models."
    )

    parser.add_argument(
        "--model",
        choices=["base", "finetuned", "all"],
        default="all",
        help="Which model(s) to evaluate.",
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional number of prompts to run for a quick smoke test.",
    )

    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Regenerate prompts even when results already exist.",
    )

    return parser.parse_args()


def validate_prompt_rows(rows: list[dict[str, Any]]) -> None:
    required = {"id", "source_dataset", "category", "difficulty", "prompt"}

    seen_ids: set[str] = set()

    for index, row in enumerate(rows, start=1):
        missing = required.difference(row)
        if missing:
            raise ValueError(
                f"Prompt row {index} is missing fields: {sorted(missing)}"
            )

        prompt_id = str(row["id"])

        if prompt_id in seen_ids:
            raise ValueError(f"Duplicate prompt ID: {prompt_id}")

        seen_ids.add(prompt_id)


def load_completed_ids(path: Path) -> set[str]:
    if not path.exists():
        return set()

    completed: set[str] = set()

    for row in load_jsonl(path):
        prompt_id = row.get("prompt_id")
        if prompt_id is not None:
            completed.add(str(prompt_id))

    return completed


def load_metadata(source_dataset: str) -> str:
    if not INCLUDE_METADATA:
        return ""

    path = METADATA_DIR / f"{safe_filename(source_dataset)}_metadata.yaml"

    if not path.exists():
        return ""

    return path.read_text(encoding="utf-8").strip()


def build_prompt(row: dict[str, Any]) -> str:
    request = str(row["prompt"]).strip()
    metadata = load_metadata(str(row["source_dataset"]))

    if not metadata:
        return request

    return (
        "AVAILABLE ENVIRONMENT METADATA:\n"
        "--------------------------------\n"
        f"{metadata}\n\n"
        "USER REQUEST:\n"
        "-------------\n"
        f"{request}"
    )


def run_model(
    model_type: str,
    prompts: list[dict[str, Any]],
    system_prompt: str,
    *,
    overwrite: bool,
) -> None:
    cfg = MODEL_CONFIG[model_type]

    model_name: str = cfg["name"]
    output_dir: Path = cfg["output_dir"]
    raw_results_file: Path = cfg["raw_results_file"]

    output_dir.mkdir(parents=True, exist_ok=True)

    if overwrite and raw_results_file.exists():
        raw_results_file.unlink()

    completed_ids = set() if overwrite else load_completed_ids(raw_results_file)

    print(f"\n{'=' * 72}")
    print(f"Model type : {model_type}")
    print(f"Model name : {model_name}")
    print(f"Prompts    : {len(prompts)}")
    print(f"{'=' * 72}")

    for number, row in enumerate(prompts, start=1):
        prompt_id = str(row["id"])

        if prompt_id in completed_ids:
            print(f"[{number}/{len(prompts)}] SKIP {prompt_id}")
            continue

        print(f"[{number}/{len(prompts)}] RUN  {prompt_id}")

        full_prompt = build_prompt(row)

        generation = generate_code(
            model=model_name,
            prompt=full_prompt,
            system_prompt=system_prompt,
        )

        code = clean_generated_code(generation.get("response", ""))

        code_path = output_dir / f"{safe_filename(prompt_id)}.py"

        if generation["success"]:
            code_path.write_text(code, encoding="utf-8")

        result = {
            "prompt_id": prompt_id,
            "model_type": model_type,
            "model_name": model_name,
            "source_dataset": row["source_dataset"],
            "category": row["category"],
            "difficulty": row["difficulty"],
            "prompt": row["prompt"],
            "generation_success": generation["success"],
            "generated_file": (
                str(code_path.resolve())
                if generation["success"]
                else None
            ),
            "error": generation.get("error"),
            "done_reason": generation.get("done_reason"),
            "wall_time_seconds": generation.get("wall_time_seconds"),
            "total_duration_ns": generation.get("total_duration_ns"),
            "load_duration_ns": generation.get("load_duration_ns"),
            "prompt_tokens": generation.get("prompt_tokens"),
            "prompt_eval_duration_ns": generation.get(
                "prompt_eval_duration_ns"
            ),
            "generated_tokens": generation.get("generated_tokens"),
            "eval_duration_ns": generation.get("eval_duration_ns"),
            "tokens_per_second": generation.get("tokens_per_second"),
        }

        append_jsonl(raw_results_file, result)

        if generation["success"]:
            print(
                f"    saved={code_path.name} "
                f"latency={generation.get('wall_time_seconds')}s"
            )
        else:
            print(f"    ERROR: {generation.get('error')}")

    print(f"\nRaw results: {raw_results_file}")


def main() -> None:
    args = parse_args()

    ensure_directories(
        [
            RAW_RESULTS_DIR,
            VALIDATED_RESULTS_DIR,
            REPORTS_DIR,
            FIGURES_DIR,
        ]
    )

    prompts = load_jsonl(PROMPTS_FILE)
    validate_prompt_rows(prompts)

    if args.limit is not None:
        if args.limit <= 0:
            raise ValueError("--limit must be greater than zero.")
        prompts = prompts[: args.limit]

    system_prompt = load_text(SYSTEM_PROMPT_FILE).strip()

    if not system_prompt:
        raise FileNotFoundError(
            f"System prompt is empty or missing: {SYSTEM_PROMPT_FILE}"
        )

    selected_models = (
        ["base", "finetuned"]
        if args.model == "all"
        else [args.model]
    )

    for model_type in selected_models:
        run_model(
            model_type,
            prompts,
            system_prompt,
            overwrite=args.overwrite,
        )


if __name__ == "__main__":
    main()
