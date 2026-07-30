from __future__ import annotations

import time
from typing import Any

from config import (
    OPENAI_MAX_TOKENS,
    OPENAI_TEMPERATURE,
    REQUEST_TIMEOUT_SECONDS,
)


def generate_code(
    *,
    model: str,
    prompt: str,
    system_prompt: str,
) -> dict[str, Any]:
    """
    Generate one response through the OpenAI Chat Completions API.

    Mirrors ollama_client.generate_code()'s return contract so
    run_evaluation.py can treat both clients interchangeably.
    """

    started = time.perf_counter()

    try:
        from openai import OpenAI, OpenAIError
    except ImportError as exc:
        return {
            "success": False,
            "response": "",
            "thinking": "",
            "error": f"openai package not installed: {exc}",
            "wall_time_seconds": round(time.perf_counter() - started, 6),
        }

    try:
        client = OpenAI()

        response = client.chat.completions.create(
            model=model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": prompt},
            ],
            temperature=OPENAI_TEMPERATURE,
            max_tokens=OPENAI_MAX_TOKENS,
            timeout=REQUEST_TIMEOUT_SECONDS,
        )

    except OpenAIError as exc:
        return {
            "success": False,
            "response": "",
            "thinking": "",
            "error": f"OpenAI request failed: {exc}",
            "wall_time_seconds": round(time.perf_counter() - started, 6),
        }

    wall_time = time.perf_counter() - started

    choice = response.choices[0]
    usage = response.usage

    generated_tokens = usage.completion_tokens if usage else None

    tokens_per_second = None
    if generated_tokens and wall_time > 0:
        tokens_per_second = generated_tokens / wall_time

    return {
        "success": True,
        "response": choice.message.content or "",
        "thinking": "",
        "error": None,
        "done_reason": choice.finish_reason,
        "wall_time_seconds": round(wall_time, 6),
        "total_duration_ns": int(wall_time * 1_000_000_000),
        "load_duration_ns": None,
        "prompt_tokens": usage.prompt_tokens if usage else None,
        "prompt_eval_duration_ns": None,
        "generated_tokens": generated_tokens,
        "eval_duration_ns": None,
        "tokens_per_second": (
            round(tokens_per_second, 4)
            if tokens_per_second is not None
            else None
        ),
    }
