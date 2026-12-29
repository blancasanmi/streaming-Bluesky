"""
Trains the popularity model. This file only connects the pieces:

    DataLoader -> FeatureBuilder -> PopularityModel
    (the data)    (the inputs)      (the learning)

Every setting comes from the command line, for example:
    spark-submit /app/spark/popularity/train_predictions.py \
        --posts /app/data/posts.json.gz --interactions /app/data/interactions.json.gz
"""

import argparse
import sys

sys.path.append("/app/spark")      # where topic_inference.py is

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

from data_loader import FileLoader
from features import TARGETS, FeatureBuilder
from popularity_model import PopularityModel
from topic_inference import TOPIC_EXAMPLES, add_topic


def split_by_time(df: DataFrame, train_share=0.8):
    """Older posts to train, newer posts to test. Never at random: no peeking at the future."""
    seconds = col("event_time").cast("double")
    limit = df.select(seconds.alias("s")).approxQuantile("s", [train_share], 0.001)[0]
    return df.filter(seconds <= limit), df.filter(seconds > limit)


def read_settings():
    parser = argparse.ArgumentParser()
    parser.add_argument("--posts", required=True, help="file or folder with the posts")
    parser.add_argument("--interactions", required=True, help="file or folder with likes and reposts")
    parser.add_argument("--format", default="json", help="json or parquet")
    parser.add_argument("--horizon", type=float, default=6, help="hours until the final result")
    parser.add_argument("--targets", nargs="+", default=["likes"], choices=TARGETS)
    parser.add_argument("--model-dir", default="/app/models")
    return parser.parse_args()


def main():
    settings = read_settings()
    spark = SparkSession.builder.appName("popularity").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Load the data. Another source? Only this line changes
    loader = FileLoader(spark, settings.posts, settings.interactions, settings.format)
    posts, interactions = loader.load()

    # 2. Build one row per post
    builder = FeatureBuilder(horizon_hours=settings.horizon)
    # coalesce = fewer, bigger pieces (faster on one laptop). cache = keep in memory
    table = builder.build(posts, interactions).coalesce(8)
    table = add_topic(table.sample(0.2, seed=42))        # 1 post in 5
    topics = [t for t in TOPIC_EXAMPLES if t != "other"]
    for t in topics:
        table = table.withColumn(f"is_{t}", col("topic") == t)     # yes/no
    table = table.cache()
    if table.isEmpty():
        raise SystemExit(f"No post is {settings.horizon} hours old yet: collect more data")
    train_df, test_df = split_by_time(table)

    # 3. One model per target
    for target in settings.targets:
        for extra in ([], [f"is_{t}" for t in topics]):      # without, then with the topic
            print("extra inputs:", extra)
            model = PopularityModel(target, builder.early_column(target), builder.curve_columns + extra)
            model.train(train_df)
            print(f"{target}: popular means {model.popular_limit:.0f} or more")
            results = model.evaluate(test_df)
            for name, scores in results.items():
                print(f"  {name}: {scores}")
            model.f1 = results["model"]["f1"]      # remembered, to notice later if it drops
            model.save(f"{settings.model_dir}/popularity_{target}")


if __name__ == "__main__":
    main()
