from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

import requests

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import PROMPTS_FILE, REPORTS_DIR  # noqa: E402


# Measures the actual value of backend/inference/engine.py's self-correction
# retry loop (build_messages -> harness -> re-prompt with the error, up to
# MAX_ATTEMPTS) -- something evaluation/src/run_evaluation.py never exercises,
# since it calls Ollama directly and skips the backend entirely. This hits
# the real /generate SSE endpoint instead, so the reported attempt_log
# reflects the same retry loop production traffic goes through.

BACKEND_URL = os.getenv("NL2PIPELINE_BACKEND_URL", "http://localhost:8000")
GENERATE_URL = f"{BACKEND_URL.rstrip('/')}/generate"
REQUEST_TIMEOUT_SECONDS = int(os.getenv("NL2PIPELINE_BACKEND_TIMEOUT", "300"))

OUTPUT_JSONL = REPORTS_DIR / "correction_loop_raw.jsonl"
OUTPUT_SUMMARY = REPORTS_DIR / "correction_loop_summary.json"


def load_prompts(limit: int | None) -> list[dict[str, Any]]:
    prompts = []
    with PROMPTS_FILE.open(encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                prompts.append(json.loads(line))
    if limit is not None:
        prompts = prompts[:limit]
    return prompts


def run_one(prompt_row: dict[str, Any]) -> dict[str, Any]:
    """POST to /generate, consume the SSE stream, return the final 'done' event's data
    plus the prompt's own metadata. Raises on transport failure; caller decides
    whether to record that as a hard failure or skip."""
    payload = {"prompt": prompt_row["prompt"]}

    with requests.post(
        GENERATE_URL,
        json=payload,
        stream=True,
        timeout=REQUEST_TIMEOUT_SECONDS,
    ) as resp:
        resp.raise_for_status()

        event_name: str | None = None
        done_data: dict[str, Any] | None = None

        for raw_line in resp.iter_lines(decode_unicode=True):
            if raw_line is None:
                continue
            line = raw_line.strip()
            if not line:
                event_name = None
                continue
            if line.startswith("event:"):
                event_name = line[len("event:"):].strip()
            elif line.startswith("data:"):
                data_str = line[len("data:"):].strip()
                if event_name == "done":
                    done_data = json.loads(data_str)

        if done_data is None:
            raise RuntimeError("Stream ended without a 'done' event")

        return done_data


def summarise(rows: list[dict[str, Any]]) -> dict[str, Any]:
    total = len(rows)
    if total == 0:
        return {"n": 0}

    first_attempt_pass = 0
    final_pass = 0
    multi_attempt_count = 0
    attempts_hist: dict[int, int] = {}

    for row in rows:
        attempt_log = row.get("attempt_log") or []
        n_attempts = len(attempt_log)
        attempts_hist[n_attempts] = attempts_hist.get(n_attempts, 0) + 1

        if n_attempts > 1:
            multi_attempt_count += 1

        if attempt_log and attempt_log[0].get("status") == "pass":
            first_attempt_pass += 1

        if row.get("status") == "pass":
            final_pass += 1

    first_pass_rate = round(100 * first_attempt_pass / total, 2)
    final_pass_rate = round(100 * final_pass / total, 2)

    return {
        "n": total,
        "first_attempt_pass_rate_pct": first_pass_rate,
        "final_pass_rate_pct": final_pass_rate,
        "improvement_pct_points": round(final_pass_rate - first_pass_rate, 2),
        "prompts_that_needed_retry": multi_attempt_count,
        "attempts_distribution": {str(k): v for k, v in sorted(attempts_hist.items())},
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Measure the real self-correction retry loop's impact on pass rate "
            "by hitting the backend's /generate endpoint directly (not Ollama)."
        )
    )
    parser.add_argument("--limit", type=int, default=25, help="Number of held-out prompts to use.")
    args = parser.parse_args()

    prompts = load_prompts(args.limit)
    print(f"Running {len(prompts)} held-out prompts through {GENERATE_URL} ...")

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, Any]] = []

    with OUTPUT_JSONL.open("w", encoding="utf-8") as out_fh:
        for i, prompt_row in enumerate(prompts, start=1):
            prompt_id = prompt_row["id"]
            print(f"[{i}/{len(prompts)}] {prompt_id} ...", end=" ", flush=True)
            try:
                done_data = run_one(prompt_row)
            except Exception as exc:  # noqa: BLE001
                print(f"ERROR: {exc}")
                row = {
                    "prompt_id": prompt_id,
                    "source_dataset": prompt_row.get("source_dataset"),
                    "status": "error",
                    "attempt_log": [],
                    "error": str(exc),
                }
                rows.append(row)
                out_fh.write(json.dumps(row) + "\n")
                continue

            row = {
                "prompt_id": prompt_id,
                "source_dataset": prompt_row.get("source_dataset"),
                "status": done_data.get("status"),
                "attempts": done_data.get("attempts"),
                "attempt_log": done_data.get("attempt_log", []),
                "latency_ms": done_data.get("latency_ms"),
            }
            rows.append(row)
            out_fh.write(json.dumps(row) + "\n")
            print(f"{row['status']} ({row['attempts']} attempt(s))")

    summary = summarise(rows)
    OUTPUT_SUMMARY.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print("\n" + "=" * 60)
    print("Error-correction loop summary")
    print("=" * 60)
    for key, value in summary.items():
        print(f"{key}: {value}")
    print(f"\nRaw per-prompt log: {OUTPUT_JSONL}")
    print(f"Summary:            {OUTPUT_SUMMARY}")


if __name__ == "__main__":
    main()
