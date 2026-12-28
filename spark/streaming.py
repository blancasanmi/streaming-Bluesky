"""
Main streaming pipeline: Kafka -> Spark -> Postgres.

    1. READ      posts and interactions from Kafka
    2. CLEAN     cleaning.py: valid rows / invalid rows, no duplicates
    3. INVALID   bad rows go to the Kafka topic "invalid", with the reason
    4. SPLIT     original posts only, in English
    5. TOPIC     topic_inference.py: sports, politics...
    6. WINDOWS   count posts per topic, and interactions per type
    7. RESULTS   write the counts to Postgres for the dashboard

The popularity model is not here: monitoring.py reads Kafka by itself.

Run it with (one line):
    spark-submit --driver-memory 3g --conf spark.jars.ivy=/tmp/.ivy2 --packages
    org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.postgresql:postgresql:42.7.4
    /app/spark/streaming.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import array_contains, col, count, struct, to_json, window

from cleaning import clean_interactions, clean_posts
from topic_inference import add_topic

KAFKA_SERVERS = "kafka:29092"             # Kafka's address from inside Docker
POSTGRES_URL = "jdbc:postgresql://postgres:5432/bluesky"
POSTGRES_LOGIN = {"user": "bluesky", "password": "bluesky", "driver": "org.postgresql.Driver"}
CHECKPOINT_DIR = "/app/checkpoints"       # Spark's bookmarks, one folder per query


def read_topic(spark, topic):
    """Read one Kafka topic as a stream."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 20000)     # small bites, if there is a lot to catch up
        .load()
    )


def count_by_window(df, key):
    """Count rows per key, in windows of 5 minutes that move every minute."""
    return (
        df.groupBy(window("event_time", "5 minutes", "1 minute"), key)
        .agg(count("*").alias("total"))
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            key,
            "total",
        )
    )


def write_to_kafka(df, topic):
    """Send rows to a Kafka topic, as JSON."""
    return (
        df.select(to_json(struct("*")).alias("value"))
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("topic", topic)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{topic}")
        .start()
    )


def write_to_postgres(df, table):
    """Add rows to a Postgres table. The table is created the first time."""

    def write_batch(batch, batch_id):
        batch.write.jdbc(POSTGRES_URL, table, mode="append", properties=POSTGRES_LOGIN)
        print(f"{table}: batch {batch_id} written")

    return (
        df.writeStream.foreachBatch(write_batch)
        .outputMode("append")          # write a window once, when it is finished
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{table}")
        .start()
    )


def main():
    spark = (
        SparkSession.builder.appName("bluesky")
        .config("spark.sql.shuffle.partitions", 8)     # default is 200, too many for a laptop
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # 1. READ and 2. CLEAN
    posts, bad_posts = clean_posts(read_topic(spark, "posts"))
    interactions, bad_interactions = clean_interactions(read_topic(spark, "interactions"))

    # 3. INVALID
    write_to_kafka(bad_posts.union(bad_interactions), "invalid")

    # 4. SPLIT: comments are valid data, but they do not get a topic
    originals = posts.filter(
        col("reply_parent_uri").isNull() & array_contains(col("langs"), "en")
    )

    # 5. TOPIC
    with_topic = add_topic(originals)

    # 6. WINDOWS and 7. RESULTS
    write_to_postgres(count_by_window(with_topic, "topic"), "topic_counts")
    write_to_postgres(count_by_window(interactions, "type"), "interaction_counts")

    # Keep running until one of the queries stops
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
