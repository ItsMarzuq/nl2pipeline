from __future__ import annotations

import time
from typing import Any

import requests

from config import (
    KEEP_ALIVE,
    NUM_CTX,
    NUM_PREDICT,
    OLLAMA_GENERATE_URL,
    REQUEST_TIMEOUT_SECONDS,
    SEED,
    TEMPERATURE,
)


class OllamaGenerationError(RuntimeError):
    """Raised when Ollama cannot generate a response."""


def generate_code(
    *,
    model: str,
    prompt: str,
    system_prompt: str,
) -> dict[str, Any]:
    """
    Generate one response through Ollama's /api/generate endpoint.

    Returns both the text and performance metrics so the same call can be used
    for accuracy and latency comparisons.
    """

    payload = {
        "model": model,
        "prompt": prompt,
        "system": system_prompt,
        "stream": False,
        "think": False,
        "keep_alive": KEEP_ALIVE,
        "options": {
            "temperature": TEMPERATURE,
            "seed": SEED,
            "num_predict": NUM_PREDICT,
            "num_ctx": NUM_CTX,
        },
    }

    started = time.perf_counter()

    try:
        response = requests.post(
            OLLAMA_GENERATE_URL,
            json=payload,
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        data = response.json()

    except requests.RequestException as exc:
        return {
            "success": False,
            "response": "",
            "thinking": "",
            "error": f"Ollama request failed: {exc}",
            "wall_time_seconds": round(time.perf_counter() - started, 6),
        }

    except ValueError as exc:
        return {
            "success": False,
            "response": "",
            "thinking": "",
            "error": f"Ollama returned invalid JSON: {exc}",
            "wall_time_seconds": round(time.perf_counter() - started, 6),
        }

    wall_time = time.perf_counter() - started

    eval_count = data.get("eval_count") or 0
    eval_duration_ns = data.get("eval_duration") or 0

    tokens_per_second = None
    if eval_count > 0 and eval_duration_ns > 0:
        tokens_per_second = eval_count / (eval_duration_ns / 1_000_000_000)

    return {
        "success": True,
        "response": data.get("response", ""),
        "thinking": data.get("thinking", ""),
        "error": None,
        "done_reason": data.get("done_reason"),
        "wall_time_seconds": round(wall_time, 6),
        "total_duration_ns": data.get("total_duration"),
        "load_duration_ns": data.get("load_duration"),
        "prompt_tokens": data.get("prompt_eval_count"),
        "prompt_eval_duration_ns": data.get("prompt_eval_duration"),
        "generated_tokens": data.get("eval_count"),
        "eval_duration_ns": data.get("eval_duration"),
        "tokens_per_second": (
            round(tokens_per_second, 4)
            if tokens_per_second is not None
            else None
        ),
    }
