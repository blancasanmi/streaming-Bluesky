"""
Schemas of the two Kafka topics (one schema per topic).

Link between them: interactions.subject_uri = posts.post_uri

The last value of each field says if it can be empty (True) or not (False).
Careful: Spark does NOT enforce it when reading JSON with from_json, so the
required fields must be checked in the cleaning step.
"""

from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Topic "posts": one row per post
posts_schema = StructType([
    StructField("post_uri", StringType(), False),             # unique ID of the post
    StructField("author_did", StringType(), False),           # account that wrote it
    StructField("text", StringType(), True),
    StructField("langs", ArrayType(StringType()), True),      # e.g. ["en"]
    StructField("event_time", TimestampType(), False),        # Jetstream time, used for windows
    StructField("created_at", TimestampType(), True),         # user's app time, can be wrong
    StructField("reply_parent_uri", StringType(), True),      # post being replied to
    StructField("quoted_uri", StringType(), True),            # post being quoted
    StructField("embed_type", StringType(), True),            # images, video, link...
    StructField("image_count", IntegerType(), False),         # 0 if none
    StructField("hashtags", ArrayType(StringType()), True),
    StructField("links", ArrayType(StringType()), True),
    StructField("mentions", ArrayType(StringType()), True),   # accounts mentioned
    StructField("seq", LongType(), False),                    # Jetstream order number
])

# Topic "interactions": one row per like or repost
interactions_schema = StructType([
    StructField("interaction_uri", StringType(), False),      # unique ID, to remove duplicates
    StructField("type", StringType(), False),                 # "like" or "repost"
    StructField("actor_did", StringType(), False),            # account that liked or reposted
    StructField("subject_uri", StringType(), False),          # post that was liked or reposted
    StructField("event_time", TimestampType(), False),        # Jetstream time, used for windows
    StructField("created_at", TimestampType(), True),         # user's app time, can be wrong
    StructField("seq", LongType(), False),                    # Jetstream order number
])
