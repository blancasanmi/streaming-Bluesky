"""
Predicts the likes and reposts that posts will have 6 hours after publishing,
and saves the predictions in the Postgres table "predictions".

It takes the newest posts that are already 30 minutes old.
"""

import sys

sys.path.append("/app/spark")      # where streaming.py and topic_inference.py are

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr
from pyspark.sql.functions import max as max_
from pyspark.sql.functions import round as round_

from data_loader import FileLoader
from features import FeatureBuilder
from popularity_model import PopularityModel, top_10_limit
from streaming import POSTGRES_LOGIN, POSTGRES_URL
from topic_inference import add_topic

DATA_DIR = "/app/data/training_data"
MODEL_DIR = "/app/models"


def main():
    spark = SparkSession.builder.appName("predict").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. LOAD the data
    posts, interactions = FileLoader(
        spark, f"{DATA_DIR}/posts.json.gz", f"{DATA_DIR}/interactions_part_*.json.gz"
    ).load()

    # 2. INPUTS: 0.5 hours = we only need the first 30 minutes of each post
    builder = FeatureBuilder(horizon_hours=0.5)
    table = builder.build(posts, interactions).coalesce(8).cache()

    # 3. NEWEST: the last 30 minutes of posts
    last = table.agg(max_("event_time")).first()[0]
    table = table.filter(col("event_time") > expr(f"timestamp'{last}' - interval 30 minutes"))

    # 4. PREDICT with the two saved models
    for target in ("likes", "reposts"):
        model = PopularityModel(target, builder.early_column(target), builder.curve_columns)
        model.load(f"{MODEL_DIR}/popularity_{target}")
        table = model.predict(table)

    # Popular = top 10% of the likes predictions
    limit = top_10_limit(table, "likes_predicted")
    table = table.withColumn("is_popular", col("likes_predicted") >= limit)

    # 5. SAVE. overwrite = start the table again each time
    predictions = add_topic(table).select(
        "post_uri", "event_time", "text", "topic",
        "likes_30min", round_("likes_predicted", 1).alias("likes_predicted"),
        "reposts_30min", round_("reposts_predicted", 1).alias("reposts_predicted"),
        "is_popular",
    )
    predictions.write.jdbc(
        POSTGRES_URL, "predictions", mode="overwrite", properties=POSTGRES_LOGIN
    )
    print("predictions saved")


if __name__ == "__main__":
    main()
