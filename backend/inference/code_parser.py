from __future__ import annotations

import ast
import re

_CODE_FENCE_RE = re.compile(r"```python\s*\n(.*?)```", re.DOTALL)


class ParseError(ValueError):
    """Raised when model output contains no ```python fence and doesn't
    parse as bare Python either."""


def extract_python(text: str) -> str:
    """
    Return the body of the first ```python ... ``` fence in *text*.

    Falls back to treating the whole (stripped) response as code if it has
    no fence but parses as valid standalone Python — the training data's
    assistant turns are unfenced raw code (see dataset_generation/), so a
    fine-tuned model reliably imitating that surface form is expected, even
    though the system prompt asks it to wrap the answer. Rejecting code
    that is otherwise fine just because it lacks the fence would fail every
    such attempt for no functional reason; downstream harness stages still
    independently validate the code for real errors.

    Raises ParseError only if neither a fence nor bare-Python parsing works,
    so the correction loop can feed the failure back to the model.
    """
    match = _CODE_FENCE_RE.search(text)
    if match:
        return match.group(1).rstrip()

    stripped = text.strip()
    try:
        ast.parse(stripped)
        return stripped
    except SyntaxError:
        pass

    raise ParseError(
        "Model output did not contain a ```python code block.\n"
        f"Raw output (first 400 chars):\n{text[:400]}"
    )
