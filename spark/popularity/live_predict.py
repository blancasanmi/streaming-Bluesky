"""
Predicts new posts from Kafka, again and again, and adds them to the Postgres
table "predictions". The dashboard reads that table.

A post is predicted once, when it is 30 minutes old. Every few minutes:
    1. LOAD      the last hour of Kafka
    2. INPUTS    the first 30 minutes of each post
    3. NEW       only the posts that are not in the table yet
    4. PREDICT   likes and reposts, with the saved models
    5. SAVE      append = keep the old predictions

Train the models with train_predictions.py before using this.
Stop it with Ctrl+C.
"""

import sys
import time

sys.path.append("/app/spark")      # where streaming.py and topic_inference.py are

from pyspark.sql import SparkSession
from pyspark.sql.functions import array_contains, col, lit, pmod, xxhash64
from pyspark.sql.functions import round as round_

from data_loader import KafkaConsumerLoader
from features import FeatureBuilder
from popularity_model import PopularityModel, top_10_limit
from streaming import POSTGRES_LOGIN, POSTGRES_URL
from topic_inference import add_topic

MODEL_DIR = "/app/models"
TABLE = "predictions"
HOURS = 1              # how much of Kafka we read: posts of 30 to 60 minutes old are ready
WAIT_MINUTES = 3       # pause between two rounds


def last_saved_time(spark):
    """Time of the newest post in the table. None if the table does not exist yet."""
    query = f"(SELECT max(event_time) AS last FROM {TABLE}) AS t"
    try:
        return spark.read.jdbc(POSTGRES_URL, query, properties=POSTGRES_LOGIN).first()["last"]
    except Exception:
        return None


def predict_new_posts(spark, loader, builder, models):
    # 1. LOAD. Keep 1 in 5 English posts, like the training data (export_data.py).
    # Otherwise the comment counts would be much bigger than what the model learned
    posts, interactions = loader.load()
    posts = posts.filter(
        array_contains(col("langs"), "en") & (pmod(xxhash64("post_uri"), lit(5)) == 0)
    )

    # 2. INPUTS: build() only keeps the posts that are already 30 minutes old
    table = builder.build(posts, interactions)

    # 3. NEW
    last = last_saved_time(spark)
    if last is not None:
        table = table.filter(col("event_time") > lit(last))
    table = table.coalesce(8).cache()
    total = table.count()
    if total == 0:
        print("no new post is 30 minutes old yet")
        return

    # 4. PREDICT. Popular = top 10% of this round
    for model in models:
        table = model.predict(table)
    limit = top_10_limit(table, "likes_predicted")
    table = table.withColumn("is_popular", col("likes_predicted") >= limit)

    # 5. SAVE
    predictions = add_topic(table).select(
        "post_uri", "event_time", "text", "topic",
        "likes_30min", round_("likes_predicted", 1).alias("likes_predicted"),
        "reposts_30min", round_("reposts_predicted", 1).alias("reposts_predicted"),
        "is_popular",
    )
    predictions.write.jdbc(POSTGRES_URL, TABLE, mode="append", properties=POSTGRES_LOGIN)
    print(f"{total} new predictions saved")


def main():
    spark = (
        SparkSession.builder.appName("live_predict")
        .config("spark.sql.shuffle.partitions", 8)     # default is 200, too many for a laptop
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    loader = KafkaConsumerLoader(spark, HOURS)
    builder = FeatureBuilder(horizon_hours=0.5)        # we only need the first 30 minutes
    models = [
        PopularityModel(target, builder.early_column(target), builder.curve_columns)
        .load(f"{MODEL_DIR}/popularity_{target}")
        for target in ("likes", "reposts")
    ]

    while True:
        try:
            predict_new_posts(spark, loader, builder, models)
        except Exception as error:       # e.g. Kafka is still empty: do not stop, try again
            print("round failed:", str(error)[:300])
        spark.catalog.clearCache()       # free the memory
        time.sleep(WAIT_MINUTES * 60)


if __name__ == "__main__":
    main()