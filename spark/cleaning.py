"""
Cleans the raw Kafka messages. Everything after this file uses clean data.

    raw messages -> clean_posts()        -> valid posts,        invalid rows
    raw messages -> clean_interactions() -> valid interactions, invalid rows

Steps: 1. parse the JSON   2. check each row   3. split   4. remove duplicates

Not an error here (it is filtered later, if needed): a post with no text,
no language, not in English, or that is a comment.
"""

import sys

sys.path.append("/app/schemas")   # where schema.py is, inside Docker

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json, trim, when

from schema import interactions_schema, posts_schema

# How long Spark remembers the IDs it has seen, to find duplicates.
# Events that arrive later than this are dropped.
WATERMARK = "10 minutes"


def parse(raw: DataFrame, schema) -> DataFrame:
    """Turn the JSON text of each message into columns. Keep the original text."""
    return (
        raw.select(col("value").cast("string").alias("raw_value"))
        .withColumn("data", from_json(col("raw_value"), schema))
        .select("raw_value", "data.*")
    )


def is_empty(name: str):
    """True if a text column is null or blank."""
    return col(name).isNull() | (trim(col(name)) == "")


def split(checked: DataFrame, id_col: str):
    """Separate good and bad rows, and remove duplicates from the good ones."""
    # A reason means the row is invalid
    invalid = checked.filter(col("reason").isNotNull()).select("raw_value", "reason")

    valid = (
        checked.filter(col("reason").isNull())
        .drop("raw_value", "reason")
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark([id_col])
    )
    return valid, invalid


def clean_posts(raw: DataFrame):
    """Return (valid, invalid) for the "posts" topic."""
    # Spark puts null when a value has the wrong type, so checking for null
    # finds both missing and badly written values.
    checked = parse(raw, posts_schema).withColumn(
        "reason",
        when(
            col("post_uri").isNull() & col("author_did").isNull() & col("event_time").isNull(),
            "malformed_json",
        )
        .when(is_empty("post_uri"), "missing_post_uri")
        .when(is_empty("author_did"), "missing_author")
        .when(col("event_time").isNull(), "missing_or_bad_event_time")
        .when(col("seq").isNull(), "missing_or_bad_seq"),
        # TODO: also check image_count once the producer sends it
    )
    return split(checked, "post_uri")


def clean_interactions(raw: DataFrame):
    """Return (valid, invalid) for the "interactions" topic (likes and reposts)."""
    checked = parse(raw, interactions_schema).withColumn(
        "reason",
        when(
            col("interaction_uri").isNull() & col("subject_uri").isNull() & col("event_time").isNull(),
            "malformed_json",
        )
        .when(is_empty("interaction_uri"), "missing_interaction_uri")
        .when(is_empty("type"), "missing_type")
        .when(~col("type").isin("like", "repost"), "unknown_type")
        .when(is_empty("actor_did"), "missing_actor")
        .when(is_empty("subject_uri"), "missing_subject_uri")
        .when(col("event_time").isNull(), "missing_or_bad_event_time")
        .when(col("seq").isNull(), "missing_or_bad_seq"),
    )
    return split(checked, "interaction_uri")
