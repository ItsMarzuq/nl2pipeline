"""
Deterministic (no-LLM) generator for the GDELT training pairs that were
completely missing from the existing dataset: Kafka Structured Streaming
ingestion and windowed aggregation into Cassandra.

Why deterministic instead of calling GPT-4o like generate_gdelt_pairs.py:
this pattern is governed by strict, mechanical rules (see
backend/inference/prompt_builder.py's SYSTEM_PROMPT and
gdelt_environment.yaml's generation_rules) — checkpoint locations, watermark-
before-groupBy, exact column names, etc. Templating directly against those
rules guarantees every pair is correct by construction instead of hoping an
LLM reproduces them, and costs nothing to run.

Output schema matches generate_gdelt_pairs.py / validate_gdelt_pairs.py exactly:
{id, category, difficulty, source_dataset, user, assistant, metadata}
"""

import hashlib
import json
import random
import subprocess
import tempfile
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
EXISTING_PAIRS_FILE = SCRIPT_DIR / "gdelt_pairs.jsonl"
OUTPUT_FILE = SCRIPT_DIR / "gdelt_streaming_pairs_new.jsonl"


def unique_suffix(pair_id: str) -> str:
    """
    A short hash, not the pair_id itself. Checkpoint paths must be unique
    per job, but early versions used "<table_name>_<pair_id>" — with 344
    near-identical examples all shaped that way, the model learned "a
    trailing ID follows this name" as a general pattern and started
    bleeding it into the *table name* on unfamiliar prompts (observed:
    .option("table", "processed_events_000354") — that table doesn't
    exist). A hash that looks nothing like a real table/topic name removes
    the confusable pattern entirely while still giving each job a unique
    checkpoint directory.
    """
    return hashlib.sha256(pair_id.encode("utf-8")).hexdigest()[:10]


def ruff_fix(code: str) -> str:
    """
    Run `ruff check --fix` (import sorting/formatting, unused-import
    removal) over generated code before it's stored as training data.

    Verified empirically: backend/validation/harness.py's lint stage runs
    `ruff check --output-format=concise --ignore=F401 <file>` with no
    --select restriction, i.e. ruff's full default rule set (which
    includes I001, import-block sorting) — not the narrower
    `E4,E7,E9,F,W605` this project's own validate_gdelt_pairs.py checks.
    Every previously-generated example failed I001 under the real backend
    invocation despite passing this project's own (too-narrow) validator.
    Auto-fixing at generation time is more reliable than hand-sorting every
    template's import line and guarantees the two stay in sync.
    """
    with tempfile.NamedTemporaryFile(
        suffix=".py", mode="w", delete=False, encoding="utf-8"
    ) as fh:
        fh.write(code)
        tmp = fh.name

    try:
        subprocess.run(
            ["ruff", "check", "--fix", "--ignore=F401", "--quiet", "--no-cache", "--isolated", tmp],
            capture_output=True,
            text=True,
            timeout=30,
        )
        return Path(tmp).read_text(encoding="utf-8")
    finally:
        Path(tmp).unlink(missing_ok=True)

SEED = 20260725
random.seed(SEED)

SCHEMA_BLOCK = """schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_date", StringType(), False),
    StructField("actor1", StringType(), True),
    StructField("actor2", StringType(), True),
    StructField("event_code", StringType(), True),
    StructField("country", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("tone", DoubleType(), True),
    StructField("num_mentions", IntegerType(), True),
    StructField("num_sources", IntegerType(), True),
    StructField("num_articles", IntegerType(), True),
    StructField("is_root_event", BooleanType(), True),
    StructField("ts", StringType(), False),
])"""

READ_STREAM_BLOCK = """raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "gdelt-events-raw")
    .option("startingOffsets", "earliest")
    .load()
)"""

COUNTRIES = {
    "IRL": "Ireland", "USA": "the United States", "GBR": "the United Kingdom",
    "FRA": "France", "DEU": "Germany", "CHN": "China", "RUS": "Russia",
    "IND": "India", "BRA": "Brazil", "JPN": "Japan", "CAN": "Canada",
    "AUS": "Australia", "ITA": "Italy", "ESP": "Spain", "MEX": "Mexico",
    "ZAF": "South Africa", "EGY": "Egypt", "TUR": "Turkey", "KOR": "South Korea",
    "NGA": "Nigeria",
}


# ---------------------------------------------------------------------------
# Filter condition generators.
# Each returns (pyspark_condition: str, human_phrase: str).
# field_ref is the fully-qualified column reference to use, e.g. '"data.country"'
# for the nested-struct context (streaming_ingestion) or '"country"' for the
# already-flattened context (streaming_aggregation).
# ---------------------------------------------------------------------------

def filter_country(field_ref: str) -> tuple[str, str]:
    code = random.choice(list(COUNTRIES))
    condition = f'col({field_ref}) == "{code}"'
    phrase = f"happening in {COUNTRIES[code]} (country code {code})"
    return condition, phrase


def filter_tone_negative(field_ref: str) -> tuple[str, str]:
    threshold = round(random.uniform(-10, -3), 1)
    condition = f"col({field_ref}) < {threshold}"
    phrase = f"with a tone below {threshold} (strongly negative coverage)"
    return condition, phrase


def filter_tone_positive(field_ref: str) -> tuple[str, str]:
    threshold = round(random.uniform(3, 10), 1)
    condition = f"col({field_ref}) > {threshold}"
    phrase = f"with a tone above {threshold} (strongly positive coverage)"
    return condition, phrase


def filter_root_event_true(field_ref: str) -> tuple[str, str]:
    condition = f"col({field_ref})"
    phrase = "that are marked as root events"
    return condition, phrase


def filter_root_event_false(field_ref: str) -> tuple[str, str]:
    condition = f"~col({field_ref})"
    phrase = "that are not root events (follow-up mentions only)"
    return condition, phrase


def _filter_count_threshold(field_ref: str, label: str) -> tuple[str, str]:
    threshold = random.choice([3, 5, 10, 15, 20, 25])
    condition = f"col({field_ref}) > {threshold}"
    phrase = f"{label} more than {threshold}"
    return condition, phrase


def filter_mentions(field_ref: str) -> tuple[str, str]:
    return _filter_count_threshold(field_ref, "mentioned")


def filter_sources(field_ref: str) -> tuple[str, str]:
    return _filter_count_threshold(field_ref, "reported by")


def filter_articles(field_ref: str) -> tuple[str, str]:
    return _filter_count_threshold(field_ref, "covered by")


def filter_actor1_present(field_ref: str) -> tuple[str, str]:
    condition = f"col({field_ref}).isNotNull()"
    phrase = "where the first actor is identified"
    return condition, phrase


def filter_actor1_missing(field_ref: str) -> tuple[str, str]:
    condition = f"col({field_ref}).isNull()"
    phrase = "where the first actor is missing (data-quality review)"
    return condition, phrase


INGESTION_FILTERS = [
    ("data.country", filter_country),
    ("data.tone", filter_tone_negative),
    ("data.tone", filter_tone_positive),
    ("data.is_root_event", filter_root_event_true),
    ("data.is_root_event", filter_root_event_false),
    ("data.num_mentions", filter_mentions),
    ("data.num_sources", filter_sources),
    ("data.num_articles", filter_articles),
    ("data.actor1", filter_actor1_present),
    ("data.actor1", filter_actor1_missing),
]

AGGREGATION_FILTERS = [
    ("country", filter_country),
    ("tone", filter_tone_negative),
    ("tone", filter_tone_positive),
    ("is_root_event", filter_root_event_true),
    ("is_root_event", filter_root_event_false),
    ("num_mentions", filter_mentions),
    ("num_sources", filter_sources),
    ("num_articles", filter_articles),
]


def pick_filters(pool: list, n: int) -> list[tuple[str, str]]:
    chosen = random.sample(pool, k=n)
    return [fn(f'"{field}"') for field, fn in chosen]


def join_conditions(conditions: list[str]) -> str:
    if len(conditions) == 1:
        return conditions[0]
    return " &\n    ".join(f"({c})" for c in conditions)


def join_phrases(phrases: list[str]) -> str:
    return " and ".join(phrases)


# ---------------------------------------------------------------------------
# streaming_ingestion: read -> parse -> [filter] -> write raw events to
# processed_events (append mode).
# ---------------------------------------------------------------------------

INGESTION_TEMPLATES = [
    "Stream GDELT events from Kafka and save events {phrase} to Cassandra.",
    "Build a real-time pipeline that captures events {phrase} from the GDELT stream and stores them in Cassandra.",
    "Continuously ingest GDELT events from Kafka, keep only those {phrase}, and write them to Cassandra.",
    "I want a live pipeline that listens to the GDELT Kafka topic and persists events {phrase} to Cassandra.",
    "Set up streaming ingestion that pulls GDELT events from Kafka, filters for events {phrase}, and saves the results to Cassandra in real time.",
    "Watch the GDELT event stream and record events {phrase} into Cassandra as they arrive.",
    "Create a Spark Structured Streaming job that reads GDELT events from Kafka and stores events {phrase} into Cassandra.",
    "As new GDELT events {phrase} arrive on the stream, save each one to Cassandra.",
]

INGESTION_NO_FILTER_TEMPLATES = [
    "Stream every GDELT event from Kafka and store it in Cassandra as it arrives.",
    "Build a real-time pipeline that captures the full GDELT event stream and persists each event to Cassandra.",
    "Continuously ingest all GDELT events from Kafka and write each one to Cassandra without filtering.",
]


def build_ingestion_pair(pair_id: str, difficulty: str) -> dict:
    if difficulty == "easy" and random.random() < 0.35:
        n_filters = 0
    elif difficulty == "hard":
        n_filters = 2
    else:
        n_filters = 1

    if n_filters == 0:
        user_prompt = random.choice(INGESTION_NO_FILTER_TEMPLATES)
        filter_block = ""
        source_var = "parsed"
    else:
        pairs = pick_filters(INGESTION_FILTERS, n_filters)
        conditions = [c for c, _ in pairs]
        phrases = [p for _, p in pairs]
        template = random.choice(INGESTION_TEMPLATES)
        user_prompt = template.format(phrase=join_phrases(phrases))
        filter_expr = join_conditions(conditions)
        filter_block = f"\nfiltered = parsed.filter(\n    {filter_expr}\n)\n"
        source_var = "filtered"

    checkpoint = f"/tmp/spark-checkpoints/nl2pipeline/job_{unique_suffix(pair_id)}"

    code = f'''from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, current_timestamp, to_date
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

{SCHEMA_BLOCK}

{READ_STREAM_BLOCK}

parsed = raw.select(
    col("value").cast("string").alias("payload"),
    from_json(col("value").cast("string"), schema).alias("data"),
)
{filter_block}
query = (
    {source_var}.select(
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
    .option("checkpointLocation", "{checkpoint}")
    .outputMode("append")
    .start()
)

query.awaitTermination()
'''

    return {
        "id": pair_id,
        "category": "streaming_ingestion",
        "difficulty": difficulty,
        "source_dataset": "gdelt",
        "user": user_prompt,
        "assistant": ruff_fix(code),
        "metadata": {
            "input_path": "kafka:gdelt-events-raw",
            "processing_engine": "spark",
            "output_type": "cassandra",
            "main_operation": "streaming_ingestion",
        },
    }


# ---------------------------------------------------------------------------
# streaming_aggregation: read -> parse -> flatten -> [filter/not-null guard] ->
# watermark + windowed groupBy -> write to aggregated_results.
#
# outputMode("append") — NOT "update": verified against the live Cassandra
# connector (3.4.1), which raises "aggregated_results does not support
# Update mode." for the streaming Cassandra sink. append mode is still
# correct for a watermarked windowed aggregation (Spark emits a window's
# final result once the watermark passes its end), it just requires the
# connector to only ever see already-finalized rows.
# ---------------------------------------------------------------------------

GROUP_FIELDS = {
    # name -> (phrase, is_bool, nullable)
    # country/event_code are nullable in the schema, and group_key is a
    # clustering-key column in aggregated_results, so Cassandra rejects a
    # null there — verified against the live stack, see build_aggregation_pair.
    "country": ("per country", False, True),
    "event_code": ("per event code", False, True),
    "is_root_event": ("by whether the event is a root event", True, False),
}

METRICS = [
    ("count", None, "event_count", "a live count of events"),
    ("avg", "tone", "avg_tone", "the average tone"),
    ("avg", "num_articles", "avg_num_articles", "the average number of articles"),
    ("sum", "num_mentions", "total_mentions", "the total number of mentions"),
    ("sum", "num_sources", "total_sources", "the total number of reporting sources"),
]

WINDOW_WATERMARK_PAIRS = [
    ("5 minutes", "2 minutes"),
    ("10 minutes", "5 minutes"),
    ("15 minutes", "5 minutes"),
    ("30 minutes", "10 minutes"),
    ("1 hour", "15 minutes"),
    ("1 day", "1 hour"),
]

AGGREGATION_TEMPLATES = [
    "Continuously compute {metric_phrase} {group_phrase}, using {window} tumbling windows, and store the results in Cassandra.",
    "Build a live pipeline that tracks {metric_phrase} {group_phrase} over rolling {window} windows and saves it to Cassandra.",
    "I want a real-time aggregation that reports {metric_phrase} {group_phrase} every {window} and writes the results to Cassandra.",
    "Maintain an up-to-date {window} windowed aggregation of {metric_phrase} {group_phrase}, streamed into Cassandra.",
    "Set up streaming aggregation that groups GDELT events {group_phrase} in {window} windows and stores {metric_phrase} in Cassandra.",
    "Track {metric_phrase} {group_phrase} in near real time using {window} windows, saving results to Cassandra as they update.",
]

FILTER_ADDENDUM = " Only consider events {phrase}."


def build_aggregation_pair(pair_id: str, difficulty: str) -> dict:
    group_field, (group_phrase, is_bool, group_nullable) = random.choice(
        list(GROUP_FIELDS.items())
    )
    agg_func, agg_field, metric_name, metric_phrase = random.choice(METRICS)
    window_dur, watermark_dur = random.choice(WINDOW_WATERMARK_PAIRS)

    use_filter = difficulty in ("medium", "hard") and random.random() < 0.6
    if difficulty == "hard":
        use_filter = True

    template = random.choice(AGGREGATION_TEMPLATES)
    user_prompt = template.format(
        metric_phrase=metric_phrase, group_phrase=group_phrase, window=window_dur
    )

    # group_key is a Cassandra clustering-key column and can never be null,
    # so a nullable grouping field always needs a not-null guard — this is
    # silent (not mentioned in the prompt) since it's an implementation
    # necessity, not something a user would think to ask for.
    conditions = []
    if group_nullable:
        conditions.append(f'col("{group_field}").isNotNull()')

    if use_filter:
        field, fn = random.choice(AGGREGATION_FILTERS)
        condition, phrase = fn(f'"{field}"')
        user_prompt += FILTER_ADDENDUM.format(phrase=phrase)
        conditions.append(condition)

    if conditions:
        filter_expr = join_conditions(conditions)
        filter_block = f"\nfiltered = events.filter(\n    {filter_expr}\n)\n"
        source_var = "filtered"
    else:
        filter_block = ""
        source_var = "events"

    if agg_func == "count":
        agg_import = "count"
        agg_call = 'count(col("event_id")).alias("metric_value")'
    else:
        agg_import = agg_func
        agg_call = f'{agg_func}(col("{agg_field}")).alias("metric_value")'

    if is_bool:
        group_key_select = f'col("{group_field}").cast("string").alias("group_key")'
    else:
        group_key_select = f'col("{group_field}").alias("group_key")'

    checkpoint = f"/tmp/spark-checkpoints/nl2pipeline/job_{unique_suffix(pair_id)}"

    code = f'''from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, lit, {agg_import}
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType, TimestampType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

{SCHEMA_BLOCK}

{READ_STREAM_BLOCK}

events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_ts", col("ts").cast(TimestampType()))
)
{filter_block}
agg = (
    {source_var}
    .withWatermark("event_ts", "{watermark_dur}")
    .groupBy(window(col("event_ts"), "{window_dur}"), col("{group_field}"))
    .agg({agg_call})
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        {group_key_select},
        lit("{metric_name}").alias("metric_name"),
        col("metric_value"),
        col("window.end").alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "{checkpoint}")
    .outputMode("append")
    .start()
)

query.awaitTermination()
'''

    return {
        "id": pair_id,
        "category": "streaming_aggregation",
        "difficulty": difficulty,
        "source_dataset": "gdelt",
        "user": user_prompt,
        "assistant": ruff_fix(code),
        "metadata": {
            "input_path": "kafka:gdelt-events-raw",
            "processing_engine": "spark",
            "output_type": "cassandra",
            "main_operation": "streaming_aggregation",
        },
    }


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------

def load_existing_prompts() -> set[str]:
    seen = set()
    if not EXISTING_PAIRS_FILE.exists():
        return seen

    with EXISTING_PAIRS_FILE.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            seen.add(" ".join(record["user"].strip().lower().split()))

    return seen


def load_existing_max_id() -> int:
    max_id = 0
    if not EXISTING_PAIRS_FILE.exists():
        return max_id

    with EXISTING_PAIRS_FILE.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            max_id = max(max_id, int(record["id"].split("_")[1]))

    return max_id


def main() -> None:
    target_per_category = 250
    difficulties = ["easy"] * 3 + ["medium"] * 4 + ["hard"] * 3  # ~30/40/30 split

    seen_prompts = load_existing_prompts()
    next_id = load_existing_max_id() + 1

    new_records = []
    attempts = 0
    max_attempts = target_per_category * 2 * 20

    builders = [build_ingestion_pair, build_aggregation_pair]
    counts = {b.__name__: 0 for b in builders}

    while any(counts[b.__name__] < target_per_category for b in builders) and attempts < max_attempts:
        attempts += 1
        builder = random.choice(builders)

        if counts[builder.__name__] >= target_per_category:
            continue

        difficulty = random.choice(difficulties)
        pair_id = f"gdelt_{next_id:06d}"

        record = builder(pair_id, difficulty)
        normalized = " ".join(record["user"].strip().lower().split())

        if normalized in seen_prompts:
            continue

        seen_prompts.add(normalized)
        new_records.append(record)
        counts[builder.__name__] += 1
        next_id += 1

    with OUTPUT_FILE.open("w", encoding="utf-8") as f:
        for record in new_records:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

    print(f"Generated {len(new_records)} new pairs -> {OUTPUT_FILE}")
    for name, count in counts.items():
        print(f"  {name}: {count}")


if __name__ == "__main__":
    main()
