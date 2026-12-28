"""
Main streaming pipeline: Kafka -> Spark -> files + Postgres.

    1. READ      posts and interactions from Kafka
    2. CLEAN     cleaning.py: valid rows / invalid rows, no duplicates
    3. INVALID   bad rows go to the Kafka topic "invalid"
    4. SAVE      clean data to files, used later to train the popularity model
    5. SPLIT     original posts only, in English (comments are only counted)
    6. TOPIC     topic_inference.py: sports, politics...
    7. WINDOWS   number of posts per topic, 5 minutes, updated every minute
    8. RESULTS   write to Postgres for the dashboard

Popularity is NOT here: it is a separate program that reads the files of step 4.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import array_contains, col

from cleaning import clean_posts   # TODO: also import clean_interactions
from topic_inference import add_topic

KAFKA_SERVERS = "kafka:29092"          # Kafka's address from inside Docker
DATA_DIR = "/app/data"                 # clean data (step 4)
CHECKPOINT_DIR = "/app/checkpoints"    # Spark's bookmarks, ONE FOLDER PER QUERY


def read_topic(spark, topic):
    """Read one Kafka topic as a stream."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )


def main():
    spark = SparkSession.builder.appName("bluesky").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. READ
    raw_posts = read_topic(spark, "posts")
    # TODO: read "interactions" (once the producer sends it, or Spark will crash)

    # 2. CLEAN
    posts, bad_posts = clean_posts(raw_posts)
    # TODO: same with clean_interactions

    # 3. INVALID
    # TODO: write bad_posts to the Kafka topic "invalid"
    #       hint: Kafka wants one column called "value" -> to_json(struct(...))

    # 4. SAVE
    # TODO: write posts and interactions as parquet files in DATA_DIR
    #       careful: save ALL clean posts, comments and other languages included

    # 5. SPLIT
    originals = posts.filter(
        col("reply_parent_uri").isNull() & array_contains(col("langs"), "en")
    )

    # 6. TOPIC
    with_topic = add_topic(originals)

    # 7. WINDOWS
    # TODO: count the posts per topic with window("event_time", "5 minutes", "1 minute")
    #       the watermark is already set in cleaning.py, do not add another one

    # 8. RESULTS
    # TODO: write the counts to Postgres with foreachBatch

    # For now: show the posts and their topic in the terminal
    (
        with_topic.select("event_time", "topic", "text")
        .writeStream.format("console")
        .outputMode("append")
        .start()
    )

    # Keep running until one of the queries stops
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
