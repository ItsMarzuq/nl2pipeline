import os
import json
import time
import random
from pathlib import Path

import yaml
from tqdm import tqdm
from dotenv import load_dotenv
from openai import OpenAI

load_dotenv()

client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))

OUTPUT_FILE = Path("amazon_pairs.jsonl")
ENV_FILE = Path("amazon_environment.yaml")

CATEGORIES = [
    "filtering",
    "aggregation",
    "sentiment_analysis",
    "data_quality",
    "spark_to_parquet",
    "spark_to_cassandra",
    "streaming_ingestion",
    "streaming_aggregation",
]

DIFFICULTIES = ["easy", "medium", "hard"]

SEED_IDEAS = {
    "filtering": [
        "Filter Amazon reviews by specific product_id",
        "Filter reviews with high number of helpful_votes",
        "Filter reviews that are verified purchases only",
        "Filter reviews by 5-star ratings or 1-star ratings"
    ],
    "aggregation": [
        "Count reviews per product_category",
        "Calculate the average star_rating per product",
        "Find the total number of helpful_votes per category",
        "Find the top 5 most reviewed products based on review volume"
    ],
    "sentiment_analysis": [
        "Identify review text containing positive keywords like great or love using lower functions",
        "Flag review text containing negative keywords like broken or disappointed",
        "Calculate average star rating for reviews containing specific words",
        "Filter reviews where review_headline indicates high satisfaction"
    ],
    "data_quality": [
        "Remove rows with missing review_body text",
        "Filter out invalid review_date format structures using cast or to_date",
        "Drop records with zero total_votes",
        "Clean and standardise product_title strings"
    ],
    "spark_to_parquet": [
        "Read Amazon reviews sample and write filtered output to Parquet",
        "Aggregate review metrics and save results as Parquet partitioned by category",
        "Generate product-level summaries and save to local Parquet storage"
    ],
    "spark_to_cassandra": [
        "Write category review counts to Cassandra storage environment",
        "Write high helpful vote summaries directly to Cassandra targets",
        "Write verified purchase records straight to Cassandra clusters"
    ],
    "streaming_ingestion": [
        "Continuously capture live reviews for a specific product category and store each one in Cassandra as it arrives",
        "Stream in reviews with a low star rating and persist them in real time for quality monitoring",
        "Watch the live feed for verified-purchase reviews and save them as they happen",
        "Ingest the live review stream and keep only well-corroborated reviews (many helpful votes)",
        "Set up real-time capture of reviews that are missing product metadata, for data-quality monitoring"
    ],
    "streaming_aggregation": [
        "Continuously compute the average star rating per product category over rolling time windows",
        "Track a live rolling count of reviews per product category and update the totals in real time",
        "Maintain an up-to-date rolling average of helpful votes per category as new reviews stream in",
        "Compute a live count of verified-purchase reviews per category updated every few minutes",
        "Track how many low-rating reviews are streaming in per category, updated continuously"
    ]
}


def load_environment_text() -> str:
    if not ENV_FILE.exists():
        raise FileNotFoundError(
            f"Missing {ENV_FILE} — this must describe the real Kafka-streaming "
            "environment (see amazon_environment.yaml's header comment). There is "
            "no batch CSV fallback: Amazon reviews only exist as Kafka messages."
        )

    with open(ENV_FILE, "r", encoding="utf-8") as f:
        env = yaml.safe_load(f)

    return yaml.dump(env, sort_keys=False)


def build_teacher_prompt(pair_id: int, category: str, difficulty: str, environment_text: str) -> str:
    seed_task = random.choice(SEED_IDEAS[category])

    return f"""
You are generating a synthetic training example for an NL2Pipeline system.

The goal is to create one natural-language prompt and one corresponding executable PySpark code answer.

The project uses the following environment metadata:

{environment_text}

### ARCHITECTURE
The Amazon source is a live Kafka topic (amazon-reviews-raw), not a batch file — every
"assistant" answer must be a PySpark Structured Streaming job: spark.readStream.format("kafka"),
parse the JSON value with from_json against a StructType built from the columns listed in the
environment metadata, then filter/aggregate/write.

STREAMING RULES:
- Every writeStream needs a unique .option("checkpointLocation", ...) under
  /tmp/spark-checkpoints/nl2pipeline.
- Windowed aggregations must call .withWatermark(...) before .groupBy(window(...), ...) and use
  .outputMode("append") — the Cassandra connector's streaming sink does not support "update" mode
  (verified against the live stack). append is still correct with a watermark: Spark emits each
  window's final result once the watermark passes its end.
- If the groupBy field is nullable (e.g. product_category, star_rating), filter out nulls before
  aggregating — group_key is a Cassandra clustering-key column and rejects null at write time.
- Any Cassandra write must use .format("org.apache.spark.sql.cassandra") and only target the
  processed_events or aggregated_results tables listed in the environment metadata.

Generation constraints:
- Dataset must be Amazon reviews only.
- Use only columns listed in the environment metadata.
- Use only the Kafka topic and Cassandra tables listed in the environment metadata — never a
  local file path, since no batch CSV source exists for Amazon in this project.
- Generate Python PySpark Structured Streaming code.
- Use PySpark functions (from pyspark.sql.functions) elegantly where needed.
- The assistant code should be complete and self-contained.
- Do not include markdown in the assistant code.
- Do not invent unavailable datasets.
- Do not invent unavailable columns.
- Do not include explanations inside the assistant field.
- Return valid JSON only.

Pair details:
- id: amazon_{pair_id:06d}
- category: {category}
- difficulty: {difficulty}
- seed task: {seed_task}

Return JSON in exactly this structure:

{{
  "id": "amazon_{pair_id:06d}",
  "category": "{category}",
  "difficulty": "{difficulty}",
  "source_dataset": "amazon",
  "user": "natural language pipeline request here",
  "assistant": "complete PySpark Structured Streaming code here, reading from the amazon-reviews-raw Kafka topic",
  "metadata": {{
    "input_path": "kafka:amazon-reviews-raw",
    "processing_engine": "spark",
    "output_type": "cassandra",
    "main_operation": "{category}"
  }}
}}
"""


def clean_json_response(text: str) -> dict:
    text = text.strip()

    if text.startswith("```json"):
        text = text.replace("```json", "", 1).strip()

    if text.startswith("```"):
        text = text.replace("```", "", 1).strip()

    if text.endswith("```"):
        text = text[:-3].strip()

    return json.loads(text)


def generate_pair(pair_id: int, environment_text: str) -> dict:
    category = random.choice(CATEGORIES)
    difficulty = random.choice(DIFFICULTIES)

    prompt = build_teacher_prompt(
        pair_id=pair_id,
        category=category,
        difficulty=difficulty,
        environment_text=environment_text
    )

    response = client.responses.create(
        model="gpt-4o",
        instructions="You are a strict JSON generator for synthetic NL2Pipeline training data.",
        input=prompt,
        temperature=0.7
    )

    pair = clean_json_response(response.output_text)

    return pair


def append_jsonl(record: dict, path: Path) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def main():
    target_pairs = 400

    environment_text = load_environment_text()

    existing_count = 0
    if OUTPUT_FILE.exists():
        with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
            existing_count = sum(1 for _ in f)

    print(f"Existing pairs: {existing_count}")
    print(f"Generating until total pairs = {target_pairs}")

    for pair_id in tqdm(range(existing_count + 1, target_pairs + 1)):
        try:
            pair = generate_pair(pair_id, environment_text)
            append_jsonl(pair, OUTPUT_FILE)
            time.sleep(0.5)

        except Exception as e:
            print(f"Failed to generate pair {pair_id}: {e}")
            time.sleep(2)

    print(f"Done. Saved pairs to {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
