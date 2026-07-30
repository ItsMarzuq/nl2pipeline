from __future__ import annotations

import re
from typing import Literal

Dataset = Literal["gdelt", "amazon"]

DEFAULT_DATASET: Dataset = "gdelt"

# Keyword sets used to guess which dataset a natural-language prompt refers
# to. Deliberately simple (word-boundary substring match, not an LLM call)
# so routing is instant and free — see backend/inference/dataset_router.py
# callers for how ties/no-matches fall back to DEFAULT_DATASET.
_AMAZON_KEYWORDS = [
    "amazon",
    "review",
    "reviews",
    "reviewer",
    "product",
    "products",
    "star rating",
    "star_rating",
    "helpful vote",
    "helpful_votes",
    "verified purchase",
    "verified_purchase",
    "marketplace",
    "vine",
    "customer",
    "review_body",
    "review_headline",
]

_GDELT_KEYWORDS = [
    "gdelt",
    "event",
    "events",
    "actor",
    "actor1",
    "actor2",
    "country",
    "tone",
    "mention",
    "mentions",
    "goldstein",
    "cameo",
    "global event",
    "is_root_event",
    "root event",
]


def _score(prompt: str, keywords: list[str]) -> int:
    return sum(1 for keyword in keywords if re.search(rf"\b{re.escape(keyword)}\b", prompt))


def select_dataset(prompt: str) -> Dataset:
    """
    Guess which dataset's environment metadata a prompt should be built
    against, from keyword overlap alone. Ties (including 0-0, the common
    case for generic prompts like "read the stream and print it") default
    to DEFAULT_DATASET to preserve today's GDELT-only behaviour.
    """
    text = prompt.lower()

    amazon_score = _score(text, _AMAZON_KEYWORDS)
    gdelt_score = _score(text, _GDELT_KEYWORDS)

    if amazon_score > gdelt_score:
        return "amazon"
    if gdelt_score > amazon_score:
        return "gdelt"
    return DEFAULT_DATASET
