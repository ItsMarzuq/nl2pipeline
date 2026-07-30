"""
Deterministic (no-LLM) generator for the Amazon training pairs that were
completely missing from the existing dataset: Kafka Structured Streaming
ingestion and windowed aggregation into Cassandra.

Mirrors generate_gdelt_streaming_pairs.py exactly — see that file's
docstring for why this is templated rather than LLM-generated. Only the
field names, topic, and category vocabulary differ (Amazon reviews instead
of GDELT events).

Output schema matches generate_amazon_pairs.py / validate_amazon_pairs.py:
{id, category, difficulty, source_dataset, user, assistant, metadata}
"""

import hashlib
import json
import random
import subprocess
import tempfile
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
EXISTING_PAIRS_FILE = SCRIPT_DIR / "amazon_pairs.jsonl"
OUTPUT_FILE = SCRIPT_DIR / "amazon_streaming_pairs_new.jsonl"


def unique_suffix(pair_id: str) -> str:
    """
    A short hash, not the pair_id itself — see generate_gdelt_streaming_pairs.py's
    unique_suffix for why (avoids the model bleeding a checkpoint-path ID
    suffix into the table name on unfamiliar prompts).
    """
    return hashlib.sha256(pair_id.encode("utf-8")).hexdigest()[:10]


def ruff_fix(code: str) -> str:
    """
    Run `ruff check --fix` over generated code before storing it as
    training data — see generate_gdelt_streaming_pairs.py's ruff_fix for
    why (backend/validation/harness.py's real lint invocation includes
    I001 import-sorting, which this project's own narrower validator
    select list didn't check).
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
    StructField("review_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), False),
    StructField("product_parent", StringType(), True),
    StructField("product_title", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("star_rating", IntegerType(), True),
    StructField("helpful_votes", IntegerType(), True),
    StructField("total_votes", IntegerType(), True),
    StructField("vine", StringType(), True),
    StructField("verified_purchase", StringType(), True),
    StructField("review_headline", StringType(), True),
    StructField("review_body", StringType(), True),
    StructField("marketplace", StringType(), True),
    StructField("review_date", StringType(), True),
    StructField("ts", StringType(), False),
])"""

READ_STREAM_BLOCK = """raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "amazon-reviews-raw")
    .option("startingOffsets", "earliest")
    .load()
)"""

PRODUCT_CATEGORIES = [
    "Electronics", "Books", "Toys", "Beauty", "Software", "Music",
    "Video Games", "Home", "Sports", "Automotive", "Grocery",
    "Pet Supplies", "Office Products", "Wireless", "Kitchen", "Shoes",
]


# ---------------------------------------------------------------------------
# Filter condition generators.
# Each returns (pyspark_condition: str, human_phrase: str).
# field_ref is the fully-qualified column reference to use, e.g. '"data.product_category"'
# for the nested-struct context (streaming_ingestion) or '"product_category"' for the
# already-flattened context (streaming_aggregation).
# ---------------------------------------------------------------------------

def filter_category(field_ref: str) -> tuple[str, str]:
    category = random.choice(PRODUCT_CATEGORIES)
    condition = f'col({field_ref}) == "{category}"'
    phrase = f'in the "{category}" category'
    return condition, phrase


def filter_low_rating(field_ref: str) -> tuple[str, str]:
    threshold = random.choice([1, 2])
    condition = f"col({field_ref}) <= {threshold}"
    phrase = f"with a star rating of {threshold} or lower"
    return condition, phrase


def filter_high_rating(field_ref: str) -> tuple[str, str]:
    threshold = random.choice([4, 5])
    condition = f"col({field_ref}) >= {threshold}"
    phrase = f"with a star rating of {threshold} or higher"
    return condition, phrase


def filter_verified_purchase(field_ref: str) -> tuple[str, str]:
    condition = f'col({field_ref}) == "Y"'
    phrase = "that are verified purchases"
    return condition, phrase


def filter_not_vine(field_ref: str) -> tuple[str, str]:
    condition = f'col({field_ref}) == "N"'
    phrase = "that are not part of the Vine program"
    return condition, phrase


def _filter_count_threshold(field_ref: str, label: str) -> tuple[str, str]:
    threshold = random.choice([5, 10, 20, 50, 100])
    condition = f"col({field_ref}) > {threshold}"
    phrase = f"{label} more than {threshold}"
    return condition, phrase


def filter_helpful_votes(field_ref: str) -> tuple[str, str]:
    return _filter_count_threshold(field_ref, "marked helpful by")


def filter_total_votes(field_ref: str) -> tuple[str, str]:
    return _filter_count_threshold(field_ref, "voted on by")


def filter_review_body_present(field_ref: str) -> tuple[str, str]:
    condition = f"col({field_ref}).isNotNull()"
    phrase = "that include review text"
    return condition, phrase


def filter_review_body_missing(field_ref: str) -> tuple[str, str]:
    condition = f"col({field_ref}).isNull()"
    phrase = "that are missing review text (data-quality review)"
    return condition, phrase


def filter_product_title_present(field_ref: str) -> tuple[str, str]:
    condition = f"col({field_ref}).isNotNull()"
    phrase = "where the product title is known"
    return condition, phrase


INGESTION_FILTERS = [
    ("data.product_category", filter_category),
    ("data.star_rating", filter_low_rating),
    ("data.star_rating", filter_high_rating),
    ("data.verified_purchase", filter_verified_purchase),
    ("data.vine", filter_not_vine),
    ("data.helpful_votes", filter_helpful_votes),
    ("data.total_votes", filter_total_votes),
    ("data.review_body", filter_review_body_present),
    ("data.review_body", filter_review_body_missing),
    ("data.product_title", filter_product_title_present),
]

AGGREGATION_FILTERS = [
    ("product_category", filter_category),
    ("star_rating", filter_low_rating),
    ("star_rating", filter_high_rating),
    ("verified_purchase", filter_verified_purchase),
    ("vine", filter_not_vine),
    ("helpful_votes", filter_helpful_votes),
    ("total_votes", filter_total_votes),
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
# streaming_ingestion: read -> parse -> [filter] -> write raw reviews to
# processed_events (append mode).
# ---------------------------------------------------------------------------

INGESTION_TEMPLATES = [
    "Stream Amazon reviews from Kafka and save reviews {phrase} to Cassandra.",
    "Build a real-time pipeline that captures reviews {phrase} from the Amazon stream and stores them in Cassandra.",
    "Continuously ingest Amazon reviews from Kafka, keep only those {phrase}, and write them to Cassandra.",
    "I want a live pipeline that listens to the Amazon Kafka topic and persists reviews {phrase} to Cassandra.",
    "Set up streaming ingestion that pulls Amazon reviews from Kafka, filters for reviews {phrase}, and saves the results to Cassandra in real time.",
    "Watch the Amazon review stream and record reviews {phrase} into Cassandra as they arrive.",
    "Create a Spark Structured Streaming job that reads Amazon reviews from Kafka and stores reviews {phrase} into Cassandra.",
    "As new Amazon reviews {phrase} arrive on the stream, save each one to Cassandra.",
]

INGESTION_NO_FILTER_TEMPLATES = [
    "Stream every Amazon review from Kafka and store it in Cassandra as it arrives.",
    "Build a real-time pipeline that captures the full Amazon review stream and persists each review to Cassandra.",
    "Continuously ingest all Amazon reviews from Kafka and write each one to Cassandra without filtering.",
]


def build_ingestion_pair(pair_id: str, difficulty: str) -> dict:
    if difficulty == "easy" and random.random() < 0.35:
        n_filters = 0
    elif difficulty == "hard":
        n_filters = 2
    else:
        n_filters = 1

    # review_date is nullable in the schema but feeds event_date, a
    # Cassandra *partition-key* column in processed_events — a null there
    # is rejected at write time (verified against the live stack). This
    # guard is silent (not mentioned in the prompt) since it's an
    # implementation necessity, not something a user would think to ask for.
    date_guard = 'col("data.review_date").isNotNull()'

    if n_filters == 0:
        user_prompt = random.choice(INGESTION_NO_FILTER_TEMPLATES)
        filter_block = f"\nfiltered = parsed.filter(\n    {date_guard}\n)\n"
        source_var = "filtered"
    else:
        pairs = pick_filters(INGESTION_FILTERS, n_filters)
        conditions = [date_guard] + [c for c, _ in pairs]
        phrases = [p for _, p in pairs]
        template = random.choice(INGESTION_TEMPLATES)
        user_prompt = template.format(phrase=join_phrases(phrases))
        filter_expr = join_conditions(conditions)
        filter_block = f"\nfiltered = parsed.filter(\n    {filter_expr}\n)\n"
        source_var = "filtered"

    checkpoint = f"/tmp/spark-checkpoints/nl2pipeline/job_{unique_suffix(pair_id)}"

    code = f'''from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, current_timestamp, to_date
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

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
        lit("amazon-reviews-raw").alias("source_topic"),
        to_date(col("data.review_date"), "M d, yyyy").alias("event_date"),
        col("data.review_id").alias("event_id"),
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
        "source_dataset": "amazon",
        "user": user_prompt,
        "assistant": ruff_fix(code),
        "metadata": {
            "input_path": "kafka:amazon-reviews-raw",
            "processing_engine": "spark",
            "output_type": "cassandra",
            "main_operation": "streaming_ingestion",
        },
    }


# ---------------------------------------------------------------------------
# streaming_aggregation: read -> parse -> flatten -> [filter/not-null guard]
# -> watermark + windowed groupBy -> write to aggregated_results.
#
# outputMode("append") — NOT "update": verified against the live Cassandra
# connector (3.4.1), which raises "aggregated_results does not support
# Update mode." for the streaming Cassandra sink. append mode is still
# correct for a watermarked windowed aggregation (Spark emits a window's
# final result once the watermark passes its end), it just requires the
# connector to only ever see already-finalized rows.
# ---------------------------------------------------------------------------

GROUP_FIELDS = {
    # name -> (phrase, is_numeric, nullable)
    # product_category/star_rating/verified_purchase are nullable in the
    # schema, and group_key is a clustering-key column in
    # aggregated_results, so Cassandra rejects a null there — verified
    # against the live stack, see build_aggregation_pair.
    "product_category": ("per product category", False, True),
    "star_rating": ("by star rating", True, True),
    "verified_purchase": ("by whether the purchase was verified", False, True),
}

METRICS = [
    ("count", None, "review_count", "a live count of reviews"),
    ("avg", "star_rating", "avg_star_rating", "the average star rating"),
    ("avg", "helpful_votes", "avg_helpful_votes", "the average number of helpful votes"),
    ("sum", "helpful_votes", "total_helpful_votes", "the total number of helpful votes"),
    ("sum", "total_votes", "total_votes_sum", "the total number of votes"),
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
    "Set up streaming aggregation that groups Amazon reviews {group_phrase} in {window} windows and stores {metric_phrase} in Cassandra.",
    "Track {metric_phrase} {group_phrase} in near real time using {window} windows, saving results to Cassandra as they update.",
]

FILTER_ADDENDUM = " Only consider reviews {phrase}."


def build_aggregation_pair(pair_id: str, difficulty: str) -> dict:
    group_field, (group_phrase, is_numeric, group_nullable) = random.choice(
        list(GROUP_FIELDS.items())
    )
    agg_func, agg_field, metric_name, metric_phrase = random.choice(METRICS)
    window_dur, watermark_dur = random.choice(WINDOW_WATERMARK_PAIRS)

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

    use_filter = difficulty in ("medium", "hard") and random.random() < 0.6
    if difficulty == "hard":
        use_filter = True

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
        agg_call = 'count(col("review_id")).alias("metric_value")'
    else:
        agg_import = agg_func
        agg_call = f'{agg_func}(col("{agg_field}")).alias("metric_value")'

    if is_numeric:
        group_key_select = f'col("{group_field}").cast("string").alias("group_key")'
    else:
        group_key_select = f'col("{group_field}").alias("group_key")'

    checkpoint = f"/tmp/spark-checkpoints/nl2pipeline/job_{unique_suffix(pair_id)}"

    code = f'''from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, lit, {agg_import}
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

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
        lit("amazon-reviews-raw").alias("source_topic"),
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
        "source_dataset": "amazon",
        "user": user_prompt,
        "assistant": ruff_fix(code),
        "metadata": {
            "input_path": "kafka:amazon-reviews-raw",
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

    with EXISTING_PAIRS_FILE.open("r", encoding="utf-8-sig") as f:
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

    with EXISTING_PAIRS_FILE.open("r", encoding="utf-8-sig") as f:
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
        pair_id = f"amazon_{next_id:06d}"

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
