from __future__ import annotations

import re

_STRING_LITERAL = r'(?:"[^"]*"|\'[^\']*\')'
_SCALAR_LITERAL = rf"(?:{_STRING_LITERAL}|-?\d+(?:\.\d+)?|True|False)"
_COL_EXPR = r'col\(\s*["\'][^"\']+["\']\s*\)'
_COMPARISON_EXPR = rf"{_COL_EXPR}\s*(?:==|!=|>=|<=|>|<)\s*{_SCALAR_LITERAL}"

_BOOLEAN_PRECEDENCE_RE = re.compile(
    rf"(?P<left>{_COMPARISON_EXPR})\s*(?P<op>[|&])\s*(?P<right>{_COMPARISON_EXPR})"
)
_WINDOW_COL_RE = re.compile(r'\bwindow\.col\(\s*["\'](?P<part>start|end)["\']\s*\)')
_UPDATE_OUTPUT_MODE_RE = re.compile(r'\.outputMode\(\s*["\']update["\']\s*\)')
_TS_WATERMARK_RE = re.compile(r'\.withWatermark\(\s*["\']ts["\']')
_TS_WINDOW_RE = re.compile(r'window\(\s*col\(\s*["\']ts["\']\s*\)')
_PROCESSED_EVENTS_TABLE_RE = re.compile(
    r'\.option\(\s*["\']table["\']\s*,\s*["\']processed_events["\']\s*\)'
)
_REVIEW_DATE_ALIAS_RE = re.compile(r'\.alias\(\s*["\']review_date["\']\s*\)')
_REVIEW_ID_ALIAS_RE = re.compile(r'\.alias\(\s*["\']review_id["\']\s*\)')
_REVIEW_DATE_COL_AS_EVENT_DATE_RE = re.compile(
    r'col\(\s*["\']data\.review_date["\']\s*\)\.alias\(\s*["\']event_date["\']\s*\)'
)
_AMAZON_BOOLEAN_STRING_FIELD_RE = re.compile(
    r'(StructField\(\s*["\'](?:vine|verified_purchase)["\']\s*,\s*)BooleanType\(\)'
)


def _ensure_from_import(code: str, module: str, symbol: str) -> str:
    lines = code.splitlines()
    import_prefix = f"from {module} import "
    for index, line in enumerate(lines):
        if not line.startswith(import_prefix):
            continue
        imported = [part.strip() for part in line[len(import_prefix):].split(",")]
        if symbol not in imported:
            lines[index] = f"{line}, {symbol}"
        return "\n".join(lines)
    return f"{import_prefix}{symbol}\n{code}"


def _ensure_function_import(code: str, symbol: str) -> str:
    return _ensure_from_import(code, "pyspark.sql.functions", symbol)


def _ensure_type_import(code: str, symbol: str) -> str:
    return _ensure_from_import(code, "pyspark.sql.types", symbol)


def repair_generated_code(code: str) -> str:
    """
    Repair a few frequent, deterministic PySpark slips made by small local LLMs.

    These are syntax-valid Python expressions that Ruff cannot catch, but Spark
    rejects at runtime. Keep this narrow: the model still owns the pipeline
    structure, while this pass fixes known API/precedence footguns.
    """
    code = _BOOLEAN_PRECEDENCE_RE.sub(
        lambda match: (
            f"({match.group('left')}) {match.group('op')} ({match.group('right')})"
        ),
        code,
    )
    code = _WINDOW_COL_RE.sub(
        lambda match: f'col("window.{match.group("part")}")',
        code,
    )
    if "org.apache.spark.sql.cassandra" in code:
        code = _UPDATE_OUTPUT_MODE_RE.sub('.outputMode("append")', code)
    if "amazon-reviews-raw" in code:
        code, replacements = _AMAZON_BOOLEAN_STRING_FIELD_RE.subn(r"\1StringType()", code)
        if replacements:
            code = _ensure_type_import(code, "StringType")
        if _PROCESSED_EVENTS_TABLE_RE.search(code):
            code = _REVIEW_DATE_ALIAS_RE.sub('.alias("event_date")', code)
            code = _REVIEW_ID_ALIAS_RE.sub('.alias("event_id")', code)
            code, replacements = _REVIEW_DATE_COL_AS_EVENT_DATE_RE.subn(
                'to_date("data.review_date").alias("event_date")',
                code,
            )
            if replacements:
                code = _ensure_function_import(code, "to_date")
    if 'withColumn("event_ts"' in code or "withColumn('event_ts'" in code:
        code = _TS_WATERMARK_RE.sub('.withWatermark("event_ts"', code)
        code = _TS_WINDOW_RE.sub('window(col("event_ts")', code)
    return code
