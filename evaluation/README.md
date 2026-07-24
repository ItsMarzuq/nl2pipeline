# NL2Pipeline Evaluation

This folder compares the original/base model against the fine-tuned NL2Pipeline model using the same held-out prompts and inference settings.

## Models

Configured in `config.py`:

- Base: `qwen3.5:4b` by default — change this only to the exact original checkpoint you fine-tuned.
- Fine-tuned: `nl2pipeline-qwen35:4b`

## Setup

From the `evaluation` folder:

```powershell
python -m pip install -r requirements.txt
```

Place metadata files, when available, at:

```text
metadata/amazon_metadata.yaml
metadata/gdelt_metadata.yaml
```

## Smoke test

Run only 2 prompts against both models:

```powershell
python run_all.py --limit 2
```

## Full generation

```powershell
python -m src.run_evaluation --model all
```

Generated code is stored under:

```text
generated_code/base/
generated_code/finetuned/
```

Raw generation results go to:

```text
results/raw/
```

## Validation

```powershell
python -m src.run_validation
```

Built-in validation includes:

- Python syntax
- Ruff
- Metadata resource-reference checks when metadata YAML is present
- Structural Code Continuity

### Connect your existing Docker/Spark validation harness

Set an environment variable containing a command template.

Example:

```powershell
$env:NL2PIPELINE_EXEC_COMMAND='python ..\backend\validator.py --file "{file}"'
```

The command must exit with code `0` for a successful pipeline.

Optional Cassandra verification:

```powershell
$env:NL2PIPELINE_CASSANDRA_CHECK_COMMAND='python ..\backend\check_cassandra.py --prompt-id "{prompt_id}"'
```

Then rerun:

```powershell
python -m src.run_validation
```

## Analysis

```powershell
python -m src.analyze_results
```

Outputs:

```text
results/validated/comparison_results.csv
results/validated/comparison_results.jsonl
results/reports/summary.json
results/reports/comparison_report.md
results/figures/
```

## Full workflow

```powershell
python run_all.py
```
