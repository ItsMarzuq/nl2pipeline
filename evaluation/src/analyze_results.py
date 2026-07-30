from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from scipy.stats import binomtest, wilcoxon  # noqa: E402

from config import FIGURES_DIR, REPORTS_DIR, VALIDATED_RESULTS_DIR  # noqa: E402


INPUT_CSV = VALIDATED_RESULTS_DIR / "comparison_results.csv"
SUMMARY_JSON = REPORTS_DIR / "summary.json"
REPORT_MD = REPORTS_DIR / "comparison_report.md"

_MODEL_ORDER = ["base", "finetuned", "gpt4o"]
_MODEL_LABELS = {"base": "Base", "finetuned": "Fine-tuned", "gpt4o": "GPT-4o"}


def normalise_bool(series: pd.Series) -> pd.Series:
    mapping = {
        True: 1.0,
        False: 0.0,
        "True": 1.0,
        "False": 0.0,
        "true": 1.0,
        "false": 0.0,
        "1": 1.0,
        "0": 0.0,
        1: 1.0,
        0: 0.0,
    }
    return series.map(mapping)


def rate_percent(df: pd.DataFrame, column: str) -> float | None:
    if column not in df.columns:
        return None

    values = normalise_bool(df[column]).dropna()

    if values.empty:
        return None

    return round(float(values.mean() * 100), 2)


def numeric_mean(df: pd.DataFrame, column: str) -> float | None:
    if column not in df.columns:
        return None

    values = pd.to_numeric(df[column], errors="coerce").dropna()

    if values.empty:
        return None

    return round(float(values.mean()), 4)


def numeric_median(df: pd.DataFrame, column: str) -> float | None:
    if column not in df.columns:
        return None

    values = pd.to_numeric(df[column], errors="coerce").dropna()

    if values.empty:
        return None

    return round(float(values.median()), 4)


def summarize_model(df: pd.DataFrame) -> dict[str, Any]:
    continuity = numeric_mean(df, "continuity_score")

    return {
        "n": int(len(df)),
        "generation_success_pct": rate_percent(df, "generation_success"),
        "syntax_accuracy_pct": rate_percent(df, "syntax_pass"),
        "ruff_pass_rate_pct": rate_percent(df, "ruff_pass"),
        "metadata_accuracy_pct": rate_percent(df, "metadata_pass"),
        "mean_code_continuity_pct": (
            round(continuity * 100, 2)
            if continuity is not None
            else None
        ),
        "execution_accuracy_pct": rate_percent(df, "execution_pass"),
        "cassandra_pass_rate_pct": rate_percent(df, "cassandra_pass"),
        "median_wall_latency_seconds": numeric_median(
            df,
            "wall_time_seconds",
        ),
        "mean_tokens_per_second": numeric_mean(
            df,
            "tokens_per_second",
        ),
    }


def metric_table(summary: dict[str, dict[str, Any]]) -> pd.DataFrame:
    metrics = [
        ("Generation success", "generation_success_pct"),
        ("Syntax accuracy", "syntax_accuracy_pct"),
        ("Ruff pass rate", "ruff_pass_rate_pct"),
        ("Metadata accuracy", "metadata_accuracy_pct"),
        ("Code Continuity", "mean_code_continuity_pct"),
        ("Execution Accuracy", "execution_accuracy_pct"),
        ("Cassandra pass rate", "cassandra_pass_rate_pct"),
        ("Median latency (s)", "median_wall_latency_seconds"),
        ("Mean tokens/s", "mean_tokens_per_second"),
    ]

    present_models = [model for model in _MODEL_ORDER if model in summary]

    rows = []

    for label, key in metrics:
        row: dict[str, Any] = {"Metric": label}

        for model_type in present_models:
            row[_MODEL_LABELS[model_type]] = summary.get(model_type, {}).get(key)

        base_val = summary.get("base", {}).get(key)
        tuned_val = summary.get("finetuned", {}).get(key)
        if base_val is not None and tuned_val is not None:
            row["Change (finetuned - base)"] = round(tuned_val - base_val, 2)

        gpt4o_val = summary.get("gpt4o", {}).get(key)
        if tuned_val is not None and gpt4o_val is not None:
            row["Change (finetuned - gpt4o)"] = round(tuned_val - gpt4o_val, 2)

        rows.append(row)

    return pd.DataFrame(rows)


def save_overall_accuracy_chart(table: pd.DataFrame) -> None:
    percent_metrics = table[
        table["Metric"].isin(
            [
                "Generation success",
                "Syntax accuracy",
                "Ruff pass rate",
                "Metadata accuracy",
                "Code Continuity",
                "Execution Accuracy",
                "Cassandra pass rate",
            ]
        )
    ].copy()

    if percent_metrics.empty:
        return

    model_columns = [
        label for label in _MODEL_LABELS.values() if label in percent_metrics.columns
    ]
    chart = percent_metrics.set_index("Metric")[model_columns]
    chart = chart.dropna(how="all")

    if chart.empty:
        return

    ax = chart.plot(kind="bar", figsize=(10, 6))
    ax.set_ylabel("Score (%)")
    ax.set_xlabel("")
    ax.set_title("Model Comparison")
    ax.set_ylim(0, 100)
    plt.xticks(rotation=35, ha="right")
    plt.tight_layout()
    plt.savefig(FIGURES_DIR / "overall_accuracy.png", dpi=200)
    plt.close()


def save_latency_chart(table: pd.DataFrame) -> None:
    row = table[table["Metric"] == "Median latency (s)"]

    if row.empty:
        return

    model_columns = [label for label in _MODEL_LABELS.values() if label in row.columns]
    values = row.iloc[0][model_columns].dropna()

    if values.empty:
        return

    ax = values.plot(kind="bar", figsize=(7, 5))
    ax.set_ylabel("Seconds")
    ax.set_title("Median Generation Latency")
    plt.xticks(rotation=0)
    plt.tight_layout()
    plt.savefig(FIGURES_DIR / "latency.png", dpi=200)
    plt.close()


def save_group_chart(
    df: pd.DataFrame,
    group_column: str,
    metric_column: str,
    output_name: str,
    title: str,
) -> None:
    if group_column not in df.columns or metric_column not in df.columns:
        return

    temp = df[[group_column, "model_type", metric_column]].copy()
    temp["_metric"] = normalise_bool(temp[metric_column])
    temp = temp.dropna(subset=["_metric"])

    if temp.empty:
        return

    grouped = (
        temp.groupby([group_column, "model_type"])["_metric"]
        .mean()
        .mul(100)
        .unstack("model_type")
    )

    if grouped.empty:
        return

    ax = grouped.plot(kind="bar", figsize=(10, 6))
    ax.set_ylabel("Pass rate (%)")
    ax.set_xlabel(group_column.replace("_", " ").title())
    ax.set_title(title)
    ax.set_ylim(0, 100)
    plt.xticks(rotation=30, ha="right")
    plt.tight_layout()
    plt.savefig(FIGURES_DIR / output_name, dpi=200)
    plt.close()


def save_failure_chart(df: pd.DataFrame) -> None:
    if "failure_category" not in df.columns:
        return

    temp = df[df["failure_category"].fillna("NONE") != "NONE"]

    if temp.empty:
        return

    counts = (
        temp.groupby(["failure_category", "model_type"])
        .size()
        .unstack("model_type", fill_value=0)
    )

    ax = counts.plot(kind="bar", figsize=(10, 6))
    ax.set_ylabel("Number of generations")
    ax.set_xlabel("Failure category")
    ax.set_title("Failure Categories")
    plt.xticks(rotation=30, ha="right")
    plt.tight_layout()
    plt.savefig(FIGURES_DIR / "failure_categories.png", dpi=200)
    plt.close()


def _mcnemar_exact_p(only_a: int, only_b: int) -> float | None:
    n = only_a + only_b
    if n == 0:
        return None
    pvalue = binomtest(min(only_a, only_b), n, 0.5, alternative="two-sided").pvalue
    return round(float(pvalue), 6)


def _paired_pass_comparison(
    df: pd.DataFrame,
    model_a: str,
    model_b: str,
    metric_column: str,
) -> dict[str, Any]:
    """Paired McNemar's exact test on a binary pass/fail column, matched by prompt_id."""

    subset = df[df["model_type"].isin([model_a, model_b])]

    if metric_column not in subset.columns:
        return {"n_paired": 0, "p_value": None, "significant_at_0.05": False}

    pivot = subset.pivot(index="prompt_id", columns="model_type", values=metric_column)

    if model_a not in pivot.columns or model_b not in pivot.columns:
        return {"n_paired": 0, "p_value": None, "significant_at_0.05": False}

    paired = pd.DataFrame(
        {"a": normalise_bool(pivot[model_a]), "b": normalise_bool(pivot[model_b])}
    ).dropna()

    a_only = int(((paired["a"] == 1) & (paired["b"] == 0)).sum())
    b_only = int(((paired["a"] == 0) & (paired["b"] == 1)).sum())
    both_pass = int(((paired["a"] == 1) & (paired["b"] == 1)).sum())
    neither_pass = int(((paired["a"] == 0) & (paired["b"] == 0)).sum())

    p_value = _mcnemar_exact_p(a_only, b_only)

    return {
        "n_paired": int(len(paired)),
        f"{model_a}_only_pass": a_only,
        f"{model_b}_only_pass": b_only,
        "both_pass": both_pass,
        "neither_pass": neither_pass,
        "p_value": p_value,
        "significant_at_0.05": bool(p_value is not None and p_value < 0.05),
    }


def _paired_latency_comparison(df: pd.DataFrame, model_a: str, model_b: str) -> dict[str, Any]:
    """Wilcoxon signed-rank test on matched wall_time_seconds, matched by prompt_id."""

    subset = df[df["model_type"].isin([model_a, model_b])]
    pivot = subset.pivot(index="prompt_id", columns="model_type", values="wall_time_seconds")

    if model_a not in pivot.columns or model_b not in pivot.columns:
        return {"n_paired": 0, "p_value": None, "significant_at_0.05": False}

    pivot = pivot[[model_a, model_b]].apply(pd.to_numeric, errors="coerce").dropna()

    if len(pivot) < 2 or (pivot[model_a] == pivot[model_b]).all():
        return {"n_paired": int(len(pivot)), "p_value": None, "significant_at_0.05": False}

    try:
        statistic, p_value = wilcoxon(pivot[model_a], pivot[model_b])
    except ValueError:
        return {"n_paired": int(len(pivot)), "p_value": None, "significant_at_0.05": False}

    return {
        "n_paired": int(len(pivot)),
        "statistic": round(float(statistic), 4),
        "p_value": round(float(p_value), 6),
        "significant_at_0.05": bool(p_value < 0.05),
    }


def significance_tests(df: pd.DataFrame) -> dict[str, Any]:
    present_models = set(df["model_type"].unique())
    candidate_pairs = [("base", "finetuned"), ("finetuned", "gpt4o")]

    results: dict[str, Any] = {}

    for model_a, model_b in candidate_pairs:
        if model_a not in present_models or model_b not in present_models:
            continue

        results[f"{model_a}_vs_{model_b}"] = {
            "syntax_pass": _paired_pass_comparison(df, model_a, model_b, "syntax_pass"),
            "execution_pass": _paired_pass_comparison(df, model_a, model_b, "execution_pass"),
            "latency_wilcoxon": _paired_latency_comparison(df, model_a, model_b),
        }

    return results


def render_significance_section(significance: dict[str, Any]) -> list[str]:
    if not significance:
        return []

    lines = ["## Statistical significance", ""]

    metric_labels = [
        ("syntax_pass", "Syntax accuracy", "McNemar's exact test"),
        ("execution_pass", "Execution Accuracy", "McNemar's exact test"),
    ]

    for pair_key, tests in significance.items():
        model_a, model_b = pair_key.split("_vs_")
        lines.append(f"### {_MODEL_LABELS[model_a]} vs {_MODEL_LABELS[model_b]}")
        lines.append("")

        for metric_key, metric_label, test_name in metric_labels:
            result = tests.get(metric_key, {})
            p_value = result.get("p_value")

            if p_value is None:
                lines.append(f"- **{metric_label}** ({test_name}): not enough paired data.")
                continue

            verdict = "significant" if result["significant_at_0.05"] else "not significant"
            lines.append(
                f"- **{metric_label}** ({test_name}, n={result['n_paired']}): "
                f"p={p_value} ({verdict} at α=0.05). "
                f"{_MODEL_LABELS[model_a]}-only pass: {result[f'{model_a}_only_pass']}, "
                f"{_MODEL_LABELS[model_b]}-only pass: {result[f'{model_b}_only_pass']}."
            )

        latency = tests.get("latency_wilcoxon", {})
        p_value = latency.get("p_value")

        if p_value is None:
            lines.append("- **Latency** (Wilcoxon signed-rank test): not enough paired data.")
        else:
            verdict = "significant" if latency["significant_at_0.05"] else "not significant"
            lines.append(
                f"- **Latency** (Wilcoxon signed-rank test, n={latency['n_paired']}): "
                f"p={p_value} ({verdict} at α=0.05)."
            )

        lines.append("")

    return lines


def main() -> None:
    if not INPUT_CSV.exists():
        raise FileNotFoundError(
            f"Missing {INPUT_CSV}. Run validation first."
        )

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    FIGURES_DIR.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(INPUT_CSV)

    if "model_type" not in df.columns:
        raise ValueError("comparison_results.csv has no model_type column.")

    summary: dict[str, Any] = {}

    for model_type, model_df in df.groupby("model_type"):
        summary[str(model_type)] = summarize_model(model_df)

    significance = significance_tests(df)
    summary["significance"] = significance

    SUMMARY_JSON.write_text(
        json.dumps(summary, indent=2),
        encoding="utf-8",
    )

    table = metric_table(summary)

    report_lines = [
        "# NL2Pipeline Model Evaluation",
        "",
        "## Overall comparison",
        "",
        table.to_markdown(index=False),
        "",
        "## Notes",
        "",
        "- `Execution Accuracy` is only reported when an execution command is configured.",
        "- `Cassandra pass rate` is only reported when a Cassandra check command is configured.",
        "- Code Continuity is a structural heuristic and should be interpreted alongside actual execution.",
        "",
        "## Known issue: Code Continuity regression on the fine-tuned model",
        "",
        (
            "The fine-tuned model's Code Continuity score is *lower* than the base "
            "model's despite better syntax and Ruff pass rates. This is a real "
            "defect, not a heuristic blind spot: roughly half of its generations "
            "(more on `amazon` prompts than `gdelt`) are bare transformation "
            "fragments that reference an undefined `df` variable, with no "
            "`SparkSession`, `spark.read`, or `readStream` call — e.g. "
            "`filtered_df = df.filter(col('star_rating') == 5)` with nothing "
            "defining `df`. These are not standalone, runnable pipelines."
        ),
        "",
        (
            "Root cause: the fine-tuning dataset itself is inconsistent. GDELT "
            "training pairs (`dataset_generation/validation_output/gdelt_valid_pairs.jsonl`) "
            "always construct a `SparkSession` and read the source data explicitly. "
            "Amazon training pairs (`dataset_generation/validation_output/amazon_valid_pairs.jsonl`) "
            "assume `df` is already defined and only show the transformation step. "
            "The model learned both styles and reproduces the Amazon-style fragment "
            "pattern even on some GDELT prompts."
        ),
        "",
        (
            "Expect this to depress Execution Accuracy sharply, since a script "
            "referencing an undefined `df` fails immediately under spark-submit "
            "with `NameError`. Fixing it requires regenerating the Amazon half of "
            "the fine-tuning dataset as complete pipelines and re-fine-tuning — "
            "out of scope for this evaluation pass, but the single highest-impact "
            "fix identified here."
        ),
        "",
    ]

    report_lines.extend(render_significance_section(significance))

    # Dataset breakdown
    if "source_dataset" in df.columns:
        report_lines.extend(
            [
                "## Results by dataset",
                "",
            ]
        )

        for dataset, dataset_df in df.groupby("source_dataset"):
            report_lines.append(f"### {dataset}")
            report_lines.append("")

            rows = []
            for model_type, model_df in dataset_df.groupby("model_type"):
                rows.append(
                    {
                        "Model": model_type,
                        "N": len(model_df),
                        "Syntax %": rate_percent(
                            model_df,
                            "syntax_pass",
                        ),
                        "Ruff %": rate_percent(
                            model_df,
                            "ruff_pass",
                        ),
                        "Execution %": rate_percent(
                            model_df,
                            "execution_pass",
                        ),
                        "Continuity %": (
                            round(
                                (
                                    numeric_mean(
                                        model_df,
                                        "continuity_score",
                                    )
                                    or 0
                                )
                                * 100,
                                2,
                            )
                        ),
                    }
                )

            report_lines.append(
                pd.DataFrame(rows).to_markdown(index=False)
            )
            report_lines.append("")

    REPORT_MD.write_text(
        "\n".join(report_lines),
        encoding="utf-8",
    )

    save_overall_accuracy_chart(table)
    save_latency_chart(table)

    save_group_chart(
        df,
        "difficulty",
        "syntax_pass",
        "syntax_by_difficulty.png",
        "Syntax Accuracy by Difficulty",
    )

    # Prefer actual execution when available.
    if normalise_bool(df.get("execution_pass", pd.Series(dtype=object))).dropna().any():
        save_group_chart(
            df,
            "difficulty",
            "execution_pass",
            "execution_by_difficulty.png",
            "Execution Accuracy by Difficulty",
        )

        save_group_chart(
            df,
            "source_dataset",
            "execution_pass",
            "execution_by_dataset.png",
            "Execution Accuracy by Dataset",
        )

    save_failure_chart(df)

    print("\nEvaluation complete.")
    print(f"Summary: {SUMMARY_JSON}")
    print(f"Report:  {REPORT_MD}")
    print(f"Figures: {FIGURES_DIR}")


if __name__ == "__main__":
    main()
