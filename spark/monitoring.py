"""
Watches the popularity model while the pipeline runs, and re-trains it if it gets worse.

Every hour:
    1. CHECK     F1 of the current model on the newest posts with a known result
    2. DECIDE    F1 did not drop -> do nothing
    3. RETRAIN   F1 dropped -> train a new model on the last hours of Kafka
    4. COMPARE   old and new model on the same posts, keep the best one

Train a first model with train_predictions.py before using this.
For a demo, add --force: it re-trains at the first check, even if F1 did not drop.
"""

import argparse
import sys
import time

sys.path.append("/app/spark/popularity")

from pyspark.sql import SparkSession

from data_loader import KafkaConsumerLoader
from features import FeatureBuilder
from popularity_model import PopularityModel
from train_predictions import split_by_time


class Monitor:

    def __init__(self, spark, target, settings):
        self.spark = spark
        self.target = target
        self.settings = settings
        self.builder = FeatureBuilder(horizon_hours=settings.horizon)
        self.path = f"{settings.model_dir}/popularity_{target}"

    def check(self, force=False):
        """One round: check the current model, and re-train if needed."""
        current = self._new_model().load(self.path)

        # Posts whose final result became known since the last check
        newest_posts = self._read_posts(self.settings.horizon + self.settings.every)
        f1 = current.evaluate(newest_posts)["model"]["f1"]
        print(f"{self.target}: F1 now {f1}, F1 expected {current.f1}")

        dropped = f1 < current.f1 - self.settings.max_drop
        if dropped or force:
            self._retrain(current)

    def _retrain(self, current):
        """Train a new model and keep the best of the two."""
        train_df, test_df = split_by_time(self._read_posts(self.settings.hours))
        new = self._new_model().train(train_df)

        # "Popular" must mean the same for both, or the comparison is not fair
        current.popular_limit = new.popular_limit
        for model in (current, new):
            model.f1 = model.evaluate(test_df)["model"]["f1"]

        best = new if new.f1 > current.f1 else current
        best.save(self.path)       # its F1 becomes the one we expect from now on
        name = "new" if best is new else "old"
        print(f"{self.target}: old model {current.f1}, new model {new.f1} -> keep the {name} one")

    def _new_model(self):
        return PopularityModel(
            self.target, self.builder.early_column(self.target), self.builder.curve_columns
        )

    def _read_posts(self, hours):
        """One row per post, from the last hours of Kafka."""
        posts, interactions = KafkaConsumerLoader(self.spark, hours).load()
        return self.builder.build(posts, interactions).coalesce(8).cache()


def read_settings():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", default="likes")
    parser.add_argument("--model-dir", default="/app/models")
    parser.add_argument("--every", type=float, default=1, help="hours between two checks")
    parser.add_argument("--hours", type=float, default=30, help="hours of data to re-train")
    parser.add_argument("--horizon", type=float, default=6, help="hours until the final result")
    parser.add_argument("--max-drop", type=float, default=0.05, help="F1 drop we accept")
    parser.add_argument("--force", action="store_true", help="re-train at the first check")
    return parser.parse_args()


def main():
    settings = read_settings()
    spark = SparkSession.builder.appName("monitoring").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    monitor = Monitor(spark, settings.target, settings)
    force = settings.force
    while True:
        try:
            monitor.check(force)
            force = False
        except Exception as error:       # e.g. no new message: do not stop, try again later
            print("check failed:", error)
        spark.catalog.clearCache()       # free the memory
        time.sleep(settings.every * 3600)


if __name__ == "__main__":
    main()
