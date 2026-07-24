from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from config import FIGURES_DIR, REPORTS_DIR, VALIDATED_RESULTS_DIR  # noqa: E402


INPUT_CSV = VALIDATED_RESULTS_DIR / "comparison_results.csv"
SUMMARY_JSON = REPORTS_DIR / "summary.json"
REPORT_MD = REPORTS_DIR / "comparison_report.md"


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

    rows = []

    for label, key in metrics:
        base = summary.get("base", {}).get(key)
        tuned = summary.get("finetuned", {}).get(key)

        change = None
        if base is not None and tuned is not None:
            change = round(tuned - base, 2)

        rows.append(
            {
                "Metric": label,
                "Base": base,
                "Fine-tuned": tuned,
                "Change": change,
            }
        )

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

    chart = percent_metrics.set_index("Metric")[["Base", "Fine-tuned"]]
    chart = chart.dropna(how="all")

    if chart.empty:
        return

    ax = chart.plot(kind="bar", figsize=(10, 6))
    ax.set_ylabel("Score (%)")
    ax.set_xlabel("")
    ax.set_title("Base vs Fine-tuned Model")
    ax.set_ylim(0, 100)
    plt.xticks(rotation=35, ha="right")
    plt.tight_layout()
    plt.savefig(FIGURES_DIR / "overall_accuracy.png", dpi=200)
    plt.close()


def save_latency_chart(table: pd.DataFrame) -> None:
    row = table[table["Metric"] == "Median latency (s)"]

    if row.empty:
        return

    values = row.iloc[0][["Base", "Fine-tuned"]].dropna()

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

    summary: dict[str, dict[str, Any]] = {}

    for model_type, model_df in df.groupby("model_type"):
        summary[str(model_type)] = summarize_model(model_df)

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
    ]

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
