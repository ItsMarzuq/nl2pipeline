from datetime import datetime, timezone


EXPECTED_FIELDS = [
    "review_id",
    "customer_id",
    "product_id",
    "product_parent",
    "product_title",
    "product_category",
    "star_rating",
    "helpful_votes",
    "total_votes",
    "vine",
    "verified_purchase",
    "review_headline",
    "review_body",
    "marketplace",
    "review_date",
    "ts",
]

REQUIRED_COLUMNS = ["review_id", "product_id"]


def parse_int(value: str):
    value = (value or "").strip()

    if value == "":
        return None

    try:
        return int(float(value))
    except ValueError:
        return None


def clean_str(value: str):
    value = (value or "").strip()
    return value or None


def ingest_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def map_amazon_row_to_message(row: dict) -> dict:
    for column in REQUIRED_COLUMNS:
        if not (row.get(column) or "").strip():
            raise ValueError(f"Malformed Amazon review row: missing required column '{column}'")

    message = {
        "review_id": row["review_id"].strip(),
        "customer_id": clean_str(row.get("customer_id")),
        "product_id": row["product_id"].strip(),
        "product_parent": clean_str(row.get("product_parent")),
        "product_title": clean_str(row.get("product_title")),
        "product_category": clean_str(row.get("product_category")),
        "star_rating": parse_int(row.get("star_rating")),
        "helpful_votes": parse_int(row.get("helpful_votes")),
        "total_votes": parse_int(row.get("total_votes")),
        "vine": clean_str(row.get("vine")),
        "verified_purchase": clean_str(row.get("verified_purchase")),
        "review_headline": clean_str(row.get("review_headline")),
        "review_body": clean_str(row.get("review_body")),
        "marketplace": clean_str(row.get("marketplace")),
        "review_date": clean_str(row.get("review_date")),
        "ts": ingest_timestamp(),
    }

    validate_message_schema(message)

    return message


def validate_message_schema(message: dict) -> None:
    actual_fields = list(message.keys())

    if actual_fields != EXPECTED_FIELDS:
        raise ValueError(
            f"Invalid message fields. Expected {EXPECTED_FIELDS}, got {actual_fields}"
        )
