from __future__ import annotations

import os
from pathlib import Path


EVALUATION_DIR = Path(__file__).resolve().parent

PROMPTS_FILE = EVALUATION_DIR / "eval_prompts.jsonl"
SYSTEM_PROMPT_FILE = EVALUATION_DIR / "system_prompt.txt"

METADATA_DIR = EVALUATION_DIR / "metadata"

GENERATED_CODE_DIR = EVALUATION_DIR / "generated_code"
BASE_CODE_DIR = GENERATED_CODE_DIR / "base"
FINETUNED_CODE_DIR = GENERATED_CODE_DIR / "finetuned"
GPT4O_CODE_DIR = GENERATED_CODE_DIR / "gpt4o"

RESULTS_DIR = EVALUATION_DIR / "results"
RAW_RESULTS_DIR = RESULTS_DIR / "raw"
VALIDATED_RESULTS_DIR = RESULTS_DIR / "validated"
REPORTS_DIR = RESULTS_DIR / "reports"
FIGURES_DIR = RESULTS_DIR / "figures"

BASE_MODEL = os.getenv("NL2PIPELINE_BASE_MODEL", "qwen3.5:4b")

FINETUNED_MODEL = os.getenv(
    "NL2PIPELINE_FINETUNED_MODEL",
    os.getenv("OLLAMA_MODEL", "nl2pipeline-ft"),
)

MODEL_CONFIG = {
    "base": {
        "name": BASE_MODEL,
        "output_dir": BASE_CODE_DIR,
        "raw_results_file": RAW_RESULTS_DIR / "base_results.jsonl",
    },
    "finetuned": {
        "name": FINETUNED_MODEL,
        "output_dir": FINETUNED_CODE_DIR,
        "raw_results_file": RAW_RESULTS_DIR / "finetuned_results.jsonl",
    },
    "gpt4o": {
        "name": os.getenv("NL2PIPELINE_OPENAI_MODEL", "gpt-4o"),
        "output_dir": GPT4O_CODE_DIR,
        "raw_results_file": RAW_RESULTS_DIR / "gpt4o_results.jsonl",
    },
}


OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
OLLAMA_GENERATE_URL = f"{OLLAMA_BASE_URL.rstrip('/')}/api/generate"

REQUEST_TIMEOUT_SECONDS = int(os.getenv("OLLAMA_REQUEST_TIMEOUT", "600"))

# Keep these identical across all three models for a fair comparison.
TEMPERATURE = float(os.getenv("NL2PIPELINE_TEMPERATURE", "0.0"))
SEED = int(os.getenv("NL2PIPELINE_SEED", "42"))
NUM_PREDICT = int(os.getenv("NL2PIPELINE_NUM_PREDICT", "2048"))

# Matches backend/config.py's OLLAMA_NUM_CTX. The real SYSTEM_PROMPT +
# one dataset's environment YAML (see evaluation/system_prompt.txt and
# evaluation/metadata/) run ~3,700-4,000 tokens combined before the
# request or response are even counted — the previous 4096 default left
# almost no room for NUM_PREDICT and would silently truncate.
NUM_CTX = int(os.getenv("NL2PIPELINE_NUM_CTX", "6144"))
KEEP_ALIVE = os.getenv("NL2PIPELINE_KEEP_ALIVE", "10m")

OPENAI_TEMPERATURE = float(os.getenv("NL2PIPELINE_OPENAI_TEMPERATURE", str(TEMPERATURE)))
OPENAI_MAX_TOKENS = int(os.getenv("NL2PIPELINE_OPENAI_MAX_TOKENS", str(NUM_PREDICT)))


INCLUDE_METADATA = True



VALIDATION_TIMEOUT_SECONDS = int(
    os.getenv("NL2PIPELINE_VALIDATION_TIMEOUT", "300")
)


PIPELINE_EXEC_COMMAND_TEMPLATE = os.getenv(
    "NL2PIPELINE_EXEC_COMMAND",
    "",
).strip() or None

CASSANDRA_CHECK_COMMAND_TEMPLATE = os.getenv(
    "NL2PIPELINE_CASSANDRA_CHECK_COMMAND",
    "",
).strip() or None
