from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, SystemMessage

SYSTEM_PROMPT = '''\
You are an expert PySpark developer for the NL2Pipeline project. Given a Big \
Data environment description (Kafka topics, Cassandra tables, schema fields, \
and generation rules) and a natural-language pipeline request, generate \
complete, self-contained PySpark Structured Streaming code that fulfils the \
request exactly.

Follow these rules precisely — the code is checked by an automated validation \
harness that enforces each one:

1. Init the SparkSession with `.config("spark.cassandra.connection.host", <host>)`, \
using the host from the environment description.
2. `from_json`'s 2nd arg MUST be a `StructType` you define — never an inline string schema.
3. Cast `col("value")` to string before `from_json`.
4. After `from_json`, select the scalar fields you need — don't keep working with the nested struct.
5. Cassandra writes MUST use `.format("org.apache.spark.sql.cassandra")`.
6. Every `writeStream` needs a unique `.option("checkpointLocation", ...)` under the checkpoint base path.
7. Only use Kafka topics, Cassandra tables, and fields listed in the environment description — never invent any.
8. Aggregations MUST call `.withWatermark(<event_time_col>, <threshold>)` before `groupBy`, \
and use `.outputMode("append")` — the Cassandra sink rejects `"update"` mode.
9. If a `groupBy` field or event-time field (nullable per the schema) feeds a Cassandra \
partition/clustering key, `.filter(col(<field>).isNotNull())` it first — null there is rejected at write time.
10. Import every `pyspark.sql.types` class used in your `StructType` — check each `StructField` against the import line.
11. Import every `pyspark.sql.functions` symbol you call — check each call against the import line.
12. Timestamp fields arrive as strings — convert with `col(<field>).cast(TimestampType())`, never `to_timestamp()`.

The two worked examples below use GDELT's topic, table, and field names to \
illustrate the *pattern* only. The environment description you are given may \
describe a different dataset (e.g. Amazon product reviews) — always read the \
topic names, table names, and schema fields from that description, never \
copy the literal names from these examples.

Worked example 1 — read raw events and write each one to Cassandra:

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, current_timestamp, to_date
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_date", StringType(), False),
    StructField("country", StringType(), True),
    StructField("tone", DoubleType(), True),
    StructField("num_mentions", IntegerType(), True),
    StructField("is_root_event", BooleanType(), True),
    StructField("ts", StringType(), False),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "gdelt-events-raw")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = raw.select(
    col("value").cast("string").alias("payload"),
    from_json(col("value").cast("string"), schema).alias("data"),
)

query = (
    parsed.select(
        lit("gdelt-events-raw").alias("source_topic"),
        to_date("data.event_date").alias("event_date"),
        col("data.event_id").alias("event_id"),
        col("payload"),
        current_timestamp().alias("ingested_at"),
    )
    .writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "processed_events")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/processed_events")
    .outputMode("append")
    .start()
)

query.awaitTermination()
```

Worked example 2 — windowed aggregation, average tone by country:

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("country", StringType(), True),
    StructField("tone", DoubleType(), True),
    StructField("ts", StringType(), False),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "gdelt-events-raw")
    .option("startingOffsets", "earliest")
    .load()
)

events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_ts", col("ts").cast(TimestampType()))
)

filtered = events.filter(col("country").isNotNull())

agg = (
    filtered
    .withWatermark("event_ts", "10 minutes")
    .groupBy(window(col("event_ts"), "1 hour"), col("country"))
    .agg(avg("tone").alias("metric_value"))
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("country").alias("group_key"),
        lit("avg_tone").alias("metric_name"),
        col("metric_value"),
        col("window.end").alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results")
    .outputMode("append")
    .start()
)

query.awaitTermination()
```

Wrap your answer in a single ```python ... ``` code block. Do not include any \
explanation, commentary, or text outside that block.\
'''


def trim_env_for_prompt(data: dict) -> dict:
    """
    Project the full metadata file down to only what a generation actually
    needs. The full file also feeds the React UI verbatim (see app.py's
    /environments endpoint, which reads the file directly — NOT through
    this function — so nothing here is lost for the UI); this projection
    only affects what gets sent to the model, where every extra token adds
    real prefill latency. Sections dropped (user_visible_catalog,
    example_prompts, required_validation/disallowed_actions prose, verbose
    per-field descriptions, Spark config the generated code never
    references) are either pure UI decoration or fully restate a rule
    already stated once in SYSTEM_PROMPT — cutting the duplicate, not the
    constraint.
    """
    dataset = data.get("dataset", {})
    services = data.get("services", {})
    kafka = services.get("kafka", {})
    spark = services.get("spark", {})
    cassandra = services.get("cassandra", {})

    trimmed: dict[str, Any] = {
        "dataset": {
            "name": dataset.get("name"),
            "primary_event_time_field": dataset.get("primary_event_time_field"),
            "primary_event_id_field": dataset.get("primary_event_id_field"),
        },
        "services": {
            "kafka": {
                "bootstrap_servers": kafka.get("bootstrap_servers"),
                "source_topics": [
                    t["name"] for t in kafka.get("topics", []) if t.get("type") == "source"
                ],
            },
            "spark": {
                "app_name": spark.get("app_name"),
                "checkpoint_base_path": spark.get("checkpoint_base_path"),
            },
            "cassandra": {
                "host": (cassandra.get("contact_points") or ["cassandra"])[0],
                "keyspace": cassandra.get("keyspace"),
            },
        },
    }

    for key, value in data.items():
        if key.endswith("_schema") and isinstance(value, dict):
            trimmed[key] = {
                "fields": [
                    {"name": f["name"], "type": f["type"], "nullable": f["nullable"]}
                    for f in value.get("fields", [])
                ]
            }

    trimmed_tables = []
    for t in data.get("cassandra_tables", []):
        if t.get("name") == "pipeline_runs":
            trimmed_tables.append({
                "name": "pipeline_runs",
                "note": "internal only, never a valid write target",
            })
            continue
        trimmed_tables.append({
            "name": t.get("name"),
            "primary_key": t.get("primary_key"),
            "columns": t.get("columns"),
            "allowed_writes": t.get("allowed_writes"),
        })
    trimmed["cassandra_tables"] = trimmed_tables

    gen_rules = data.get("generation_rules", {})
    trimmed["generation_rules"] = {
        "allowed_sources": gen_rules.get("allowed_sources"),
        "allowed_sinks": gen_rules.get("allowed_sinks"),
    }

    return trimmed


def load_env_yaml(path: str | Path) -> str:
    """
    Load *path*, strip any surrounding markdown code fences, parse with
    yaml.safe_load, project down to the prompt-relevant subset (see
    trim_env_for_prompt), then re-serialise with yaml.dump for stable
    normalised output.
    """
    with open(path, "r", encoding="utf-8") as fh:
        raw = fh.read()

    raw = raw.strip()
    if raw.startswith("```yaml"):
        raw = raw[len("```yaml"):].lstrip("\n")
    elif raw.startswith("```"):
        raw = raw[3:].lstrip("\n")
    if raw.endswith("```"):
        raw = raw[:-3].rstrip()

    data: Any = yaml.safe_load(raw)
    return yaml.dump(trim_env_for_prompt(data), sort_keys=False)


def build_messages(
    env_yaml_text: str,
    user_request: str,
    correction_history: list[dict] | None = None,
) -> list[dict]:
    """
    Build the messages list, OpenAI/Ollama chat format ({"role", "content"}).

    First call:  [system, user]
    Retries:     [system, user, assistant(attempt-N), user(error+retry), ...]
    """
    messages: list[dict] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": f"{env_yaml_text}\n\n{user_request}"},
    ]
    if correction_history:
        messages.extend(correction_history)
    return messages


_ROLE_MAP: dict[str, type[BaseMessage]] = {
    "system": SystemMessage,
    "user": HumanMessage,
    "assistant": AIMessage,
}


def to_langchain_messages(messages: list[dict]) -> list[BaseMessage]:
    """Convert {"role", "content"} dicts into LangChain message objects for ChatOllama."""
    return [_ROLE_MAP[m["role"]](content=m["content"]) for m in messages]
