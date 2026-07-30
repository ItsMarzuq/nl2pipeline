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

OUTPUT_FILE = Path("gdelt_pairs.jsonl")
ENV_FILE = Path("gdelt_environment.yaml")


CATEGORIES = [
    "filtering",
    "aggregation",
    "trend_analysis",
    "data_quality",
    "spark_to_parquet",
    "spark_to_cassandra",
    "streaming_ingestion",
    "streaming_aggregation",
]

DIFFICULTIES = ["easy", "medium", "hard"]


SEED_IDEAS = {
    "filtering": [
        "Filter for sporting events, athletic competitions, or Olympic coverage",
        "Extract reports concerning terrorist activity, rebel conflicts, or militia insurgencies",
        "Isolate media and entertainment coverage, movie releases, film festivals, or celebrity news",
        "Find news involving medical outbreaks, public health campaigns, or hospital updates",
        "Filter for corporate announcements, business mergers, or financial market movements",
        "Extract reports involving religious leaders, local clergy, or faith-based movements",
        "Isolate academic research, university studies, or scientific discoveries"
    ],
    "aggregation": [
        "Find which societal sectors (Sports, Business, Medical) get the most media attention",
        "Calculate the total volume of violent versus non-violent rebel events",
        "Compare average sentiment tone between medical coverage and commercial corporate news",
        "Count how many times entertainers or media personnel are mentioned by region",
        "Determine which industry sectors have the highest total count of recorded events"
    ],
    "trend_analysis": [
        "Track the daily frequency of sports-related coverage over the course of the year",
        "Monitor sudden spikes in reports concerning rebel activity or insurgent attacks",
        "Analyze whether coverage of movie, theater, and entertainment events rises on weekends",
        "Track weekly public sentiment shifts in articles covering scientific or medical updates",
        "Identify anomalous spikes in financial and corporate business news"
    ],
    "data_quality": [
        "Cleanse the dataset by removing empty or null entries in the Actor Type classifications",
        "Drop records where the actor identifier represents an invalid or corrupt category",
        "Clean and standardize the Actor Type roles to uniform uppercase values",
        "Filter out events where the recorded date falls outside the valid tracking parameters"
    ],
    "spark_to_parquet": [
        "Save our processed athletic and sports event database as a clean Parquet table",
        "Export compiled reports on scientific innovations and educational programs to Parquet",
        "Archive filtered rebel and conflict records to partitioned security directories in Parquet"
    ],
    "spark_to_cassandra": [
        "Export the aggregated business sentiment statistics directly to Cassandra",
        "Store the daily volume of global entertainment and media updates into Cassandra",
        "Load daily calculated health and medical alerts into our Cassandra pipeline"
    ],
    "streaming_ingestion": [
        "Continuously capture live events from a specific country and store each one in Cassandra as it arrives",
        "Stream in events with a strongly negative tone and persist them in real time",
        "Watch the live feed for root (primary) events and save them as they happen",
        "Ingest the live event stream and keep only well-corroborated events (reported by many sources)",
        "Set up real-time capture of events that are missing key actor information, for data-quality monitoring"
    ],
    "streaming_aggregation": [
        "Continuously compute the average sentiment tone per country over rolling time windows",
        "Track a live rolling count of events per country and update the totals in real time",
        "Maintain an up-to-date rolling average of article coverage per event type as new events stream in",
        "Compute a live count of root events per country updated every few minutes",
        "Track how many events with strongly negative tone are streaming in per country, updated continuously"
    ]
}


def load_environment_text() -> str:
    with open(ENV_FILE, "r", encoding="utf-8") as f:
        env = yaml.safe_load(f)

    return yaml.dump(env, sort_keys=False)


def build_teacher_prompt(pair_id: int, category: str, difficulty: str, environment_text: str) -> str:
    seed_task = random.choice(SEED_IDEAS[category])

    return f"""
You are generating a highly diverse synthetic training pair (User Request -> PySpark Code) for an NL2Pipeline platform targeting GDELT.

The project environment schema details are as follows:
{environment_text}

---

### 🚨 CONCEPTUAL ARCHITECTURAL RULE (THE TRANSLATION LAYER)
The GDELT source is a live Kafka topic (gdelt-events-raw), not a batch file — every "assistant"
answer must be a PySpark Structured Streaming job: spark.readStream.format("kafka"), parse the
JSON value with from_json against a StructType built from the columns listed in the environment
metadata, then filter/aggregate/write.

1. THE "user" FIELD MUST ONLY CONTAIN HUMAN-CENTRIC LANGUAGE:
- Do not mention technical column names, PySpark syntax, or code.
- Describe a normal analyst request in plain English (e.g., "Keep track of events happening in
  Ireland with a strongly negative tone" or "Show me a live count of root events per country").

2. FIELD USAGE:
- Only use the exact column names listed in the environment metadata's input_data.columns
  (event_id, event_date, actor1, actor2, event_code, country, lat, lon, tone, num_mentions,
  num_sources, num_articles, is_root_event, ts). Do not invent or reuse legacy field names such
  as actor1_type1, avg_tone, global_event_id, quad_class, or goldstein_scale — those do not exist
  in the real data.
- actor1/actor2 are raw actor name strings (not CAMEO type codes), so filter on them with
  isNotNull()/isNull() or simple equality — do not invent a category-code mapping for them.

3. STREAMING RULES:
- Every writeStream needs a unique .option("checkpointLocation", ...) under
  /tmp/spark-checkpoints/nl2pipeline.
- Windowed aggregations must call .withWatermark(...) before .groupBy(window(...), ...) and use
  .outputMode("append") — the Cassandra connector's streaming sink does not support "update" mode
  (verified against the live stack). append is still correct with a watermark: Spark emits each
  window's final result once the watermark passes its end.
- If the groupBy field is nullable (e.g. country, event_code), filter out nulls before
  aggregating — group_key is a Cassandra clustering-key column and rejects null at write time.
- Any Cassandra write must use .format("org.apache.spark.sql.cassandra") and only target the
  processed_events or aggregated_results tables listed in the environment metadata.

---

### GENERATION CONSTRAINTS:
- Dataset must be GDELT only.
- Use only columns listed in the environment metadata.
- Use only the Kafka topic and Cassandra tables listed in the environment metadata — never a
  local file path, since no batch CSV source exists for GDELT in this project.
- Generate Python PySpark Structured Streaming code.
- The assistant code should be complete and self-contained.
- Do not include markdown in the assistant code.
- Do not invent unavailable datasets.
- Do not invent unavailable columns.
- Do not include explanations inside the assistant field.
- Return valid JSON only.

Pair details:
- id: gdelt_{pair_id:06d}
- category: {category}
- difficulty: {difficulty}
- seed task: {seed_task}

Return JSON in exactly this structure:

{{
  "id": "gdelt_{pair_id:06d}",
  "category": "{category}",
  "difficulty": "{difficulty}",
  "source_dataset": "gdelt",
  "user": "A completely natural, realistic, domain-level query.",
  "assistant": "complete PySpark Structured Streaming code here, reading from the gdelt-events-raw Kafka topic",
  "metadata": {{
    "input_path": "kafka:gdelt-events-raw",
    "processing_engine": "spark",
    "output_type": "cassandra",
    "main_operation": "{category}"
  }}
}}
"""


def clean_json_response(text: str) -> dict:
    """
    Converts the model response into a Python dictionary.
    Handles cases where the model accidentally wraps JSON in markdown fences.
    """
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
        instructions="You are a strict JSON generator for synthetic NL2Pipeline training data. You never let human user queries leak raw database column names or numerical code details.",
        input=prompt,
        temperature=0.7
    )

    pair = clean_json_response(response.output_text)

    return pair


def append_jsonl(record: dict, path: Path) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def main():
    target_pairs = 400  # change this to 200, 500, etc.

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