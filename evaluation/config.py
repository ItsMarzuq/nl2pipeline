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

RESULTS_DIR = EVALUATION_DIR / "results"
RAW_RESULTS_DIR = RESULTS_DIR / "raw"
VALIDATED_RESULTS_DIR = RESULTS_DIR / "validated"
REPORTS_DIR = RESULTS_DIR / "reports"
FIGURES_DIR = RESULTS_DIR / "figures"

BASE_MODEL = os.getenv("NL2PIPELINE_BASE_MODEL", "qwen3.5:4b")

FINETUNED_MODEL = os.getenv(
    "NL2PIPELINE_FINETUNED_MODEL",
    "nl2pipeline-qwen35:4b",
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
}


OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
OLLAMA_GENERATE_URL = f"{OLLAMA_BASE_URL.rstrip('/')}/api/generate"

REQUEST_TIMEOUT_SECONDS = int(os.getenv("OLLAMA_REQUEST_TIMEOUT", "600"))

# Keep these identical for both models.
TEMPERATURE = float(os.getenv("NL2PIPELINE_TEMPERATURE", "0.0"))
SEED = int(os.getenv("NL2PIPELINE_SEED", "42"))
NUM_PREDICT = int(os.getenv("NL2PIPELINE_NUM_PREDICT", "2048"))
NUM_CTX = int(os.getenv("NL2PIPELINE_NUM_CTX", "4096"))
KEEP_ALIVE = os.getenv("NL2PIPELINE_KEEP_ALIVE", "10m")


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
