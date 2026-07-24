from __future__ import annotations

import re
from typing import Any


def _contains_any(text: str, patterns: list[str]) -> bool:
    return any(
        re.search(pattern, text, flags=re.IGNORECASE | re.DOTALL)
        for pattern in patterns
    )


def _expected_operation(prompt: str) -> tuple[bool, str]:
    prompt_lower = prompt.lower()

    if any(
        word in prompt_lower
        for word in ["aggregate", "group", "count", "average", "sum", "total"]
    ):
        return True, "aggregation"

    if any(
        word in prompt_lower
        for word in ["filter", "only", "where", "exclude", "remove invalid"]
    ):
        return True, "filter"

    if any(
        word in prompt_lower
        for word in ["deduplicate", "duplicate", "clean", "null", "invalid"]
    ):
        return True, "data_quality"

    if any(
        word in prompt_lower
        for word in ["window", "hourly", "daily", "trend", "over time"]
    ):
        return True, "window"

    return False, "generic"


def _transformation_present(code: str, operation: str) -> bool:
    pattern_map = {
        "aggregation": [
            r"\.groupBy\s*\(",
            r"\.agg\s*\(",
            r"\bcount\s*\(",
            r"\bavg\s*\(",
            r"\bmean\s*\(",
            r"\bsum\s*\(",
        ],
        "filter": [
            r"\.filter\s*\(",
            r"\.where\s*\(",
        ],
        "data_quality": [
            r"\.dropDuplicates\s*\(",
            r"\.dropna\s*\(",
            r"\.na\.",
            r"\.filter\s*\(",
            r"\.where\s*\(",
        ],
        "window": [
            r"\bwindow\s*\(",
            r"Window\.",
            r"withWatermark\s*\(",
            r"groupBy\s*\(.*window",
        ],
        "generic": [
            r"\.select\s*\(",
            r"\.withColumn\s*\(",
            r"\.filter\s*\(",
            r"\.groupBy\s*\(",
            r"\.agg\s*\(",
        ],
    }

    return _contains_any(code, pattern_map[operation])


def score_code_continuity(
    *,
    code: str,
    prompt: str,
) -> dict[str, Any]:
    """
    Heuristic structural continuity score.

    The score adapts to what the prompt asks for, so a prompt that does not
    request Cassandra is not penalised for not containing Cassandra code.
    """

    code_lower = code.lower()
    prompt_lower = prompt.lower()

    components: dict[str, bool | None] = {}

    # 1. Spark setup is expected for this project.
    components["spark_setup"] = _contains_any(
        code,
        [
            r"\bSparkSession\b",
            r"\breadStream\b",
            r"\bwriteStream\b",
            r"\bspark\.",
        ],
    )

    # 2. Source setup adapts to the prompt.
    expects_kafka = "kafka" in prompt_lower

    if expects_kafka:
        components["source_setup"] = (
            "kafka" in code_lower
            and _contains_any(
                code,
                [
                    r"\.format\s*\(\s*[\"']kafka[\"']",
                    r"\breadStream\b",
                ],
            )
        )
    else:
        components["source_setup"] = _contains_any(
            code,
            [
                r"\breadStream\b",
                r"\.read\.",
                r"\.read\s*\.",
                r"\bspark\.read\b",
            ],
        )

    # 3. Requested transformation.
    _, operation = _expected_operation(prompt)
    components["transformation"] = _transformation_present(code, operation)

    # 4. Destination only when the prompt requests one.
    expects_cassandra = "cassandra" in prompt_lower
    expects_parquet = "parquet" in prompt_lower
    expects_write = any(
        token in prompt_lower
        for token in ["write", "save", "store", "persist"]
    )

    if expects_cassandra:
        components["destination"] = (
            "cassandra" in code_lower
            and _contains_any(
                code,
                [
                    r"\.write",
                    r"\.writeStream",
                    r"foreachBatch",
                ],
            )
        )
    elif expects_parquet:
        components["destination"] = (
            "parquet" in code_lower
            and _contains_any(
                code,
                [
                    r"\.write",
                    r"\.writeStream",
                    r"\.format\s*\(\s*[\"']parquet[\"']",
                ],
            )
        )
    elif expects_write:
        components["destination"] = _contains_any(
            code,
            [r"\.write", r"\.writeStream", r"foreachBatch"],
        )
    else:
        components["destination"] = None

    # 5. Basic completeness: no obvious truncation/placeholder and has actual code.
    non_empty_lines = [
        line
        for line in code.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]

    placeholder = _contains_any(
        code,
        [
            r"\bTODO\b",
            r"\bpass\s*$",
            r"your[_ -]?code[_ -]?here",
            r"\.\.\.",
        ],
    )

    components["pipeline_complete"] = (
        len(non_empty_lines) >= 5
        and not placeholder
        and components["spark_setup"] is True
        and components["transformation"] is True
    )

    applicable = [
        value
        for value in components.values()
        if value is not None
    ]

    passed = sum(bool(value) for value in applicable)
    total = len(applicable)

    score = passed / total if total else 0.0

    return {
        "continuity_score": round(score, 4),
        "continuity_passed_components": passed,
        "continuity_total_components": total,
        **components,
    }
