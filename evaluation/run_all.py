from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parent

BASE_RAW_RESULTS = ROOT / "results" / "raw" / "base_results.jsonl"
FINETUNED_RAW_RESULTS = ROOT / "results" / "raw" / "finetuned_results.jsonl"
GPT4O_RAW_RESULTS = ROOT / "results" / "raw" / "gpt4o_results.jsonl"

COMPARISON_RESULTS = (
    ROOT / "results" / "validated" / "comparison_results.csv"
)

SUMMARY_FILE = (
    ROOT / "results" / "reports" / "summary.json"
)

REPORT_FILE = (
    ROOT / "results" / "reports" / "comparison_report.md"
)


def run(command: list[str]) -> None:
    print("\n>", " ".join(command))

    result = subprocess.run(
        command,
        cwd=ROOT,
        check=False,
    )

    if result.returncode != 0:
        raise SystemExit(result.returncode)


def generations_complete() -> bool:
    """
    Basic check that raw results for both models exist and are non-empty.
    run_evaluation.py itself performs per-prompt skipping, so even if these
    files are incomplete, running it again is safe.
    """
    return all(
        path.exists() and path.stat().st_size > 0
        for path in (BASE_RAW_RESULTS, FINETUNED_RAW_RESULTS, GPT4O_RAW_RESULTS)
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the NL2Pipeline base vs fine-tuned evaluation."
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional number of prompts for a smoke test.",
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Force rerunning validation and analysis.",
    )

    parser.add_argument(
        "--regenerate",
        action="store_true",
        help="Regenerate model outputs instead of skipping existing ones.",
    )

    args = parser.parse_args()

    print("\n=== STEP 1: MODEL GENERATION ===")

    generation_command = [
        sys.executable,
        "-m",
        "src.run_evaluation",
        "--model",
        "all",
    ]

    if args.limit is not None:
        generation_command.extend(
            ["--limit", str(args.limit)]
        )

    if args.regenerate:
        generation_command.append("--overwrite")

    if generations_complete() and not args.regenerate:
        print(
            "Raw generation results already exist."
        )
        print(
            "Running resume check — completed prompts "
            "will automatically be skipped."
        )

    # Always call this because run_evaluation.py safely skips
    # individual prompt IDs that already exist.
    run(generation_command)


    print("\n=== STEP 2: STATIC VALIDATION ===")

    if COMPARISON_RESULTS.exists() and not args.force:
        print(
            f"SKIP: Validation results already exist:\n"
            f"      {COMPARISON_RESULTS}"
        )
    else:
        run(
            [
                sys.executable,
                "-m",
                "src.run_validation",
            ]
        )

    print("\n=== STEP 3: ANALYSIS ===")

    reports_exist = (
        SUMMARY_FILE.exists()
        and REPORT_FILE.exists()
    )

    if reports_exist and not args.force:
        print(
            "SKIP: Analysis results already exist:"
        )
        print(f"      {SUMMARY_FILE}")
        print(f"      {REPORT_FILE}")

    else:
        run(
            [
                sys.executable,
                "-m",
                "src.analyze_results",
            ]
        )

    print("\n======================================")
    print("Evaluation workflow complete.")
    print("======================================")

    print("\nResults:")
    print(f"  Raw base:       {BASE_RAW_RESULTS}")
    print(f"  Raw fine-tuned: {FINETUNED_RAW_RESULTS}")
    print(f"  Raw gpt4o:      {GPT4O_RAW_RESULTS}")
    print(f"  Comparison:     {COMPARISON_RESULTS}")
    print(f"  Summary:        {SUMMARY_FILE}")
    print(f"  Report:         {REPORT_FILE}")


if __name__ == "__main__":
    main()