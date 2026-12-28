"""
Turns posts and interactions into the table the model learns from:
ONE ROW PER POST, with its growth curve and its final result.

    likes_5min, likes_10min ...    total so far, at each minute of the curve
    likes_final                    total at the end (the answer)
    the same for reposts and comments
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import array_contains, col, concat, count, lit, when
from pyspark.sql.functions import max as max_

TARGETS = ["likes", "reposts", "comments"]


class FeatureBuilder:

    def __init__(self, horizon_hours=6, minutes=(5, 10, 15, 20, 25, 30)):
        self.horizon = horizon_hours * 3600     # in seconds
        self.minutes = sorted(minutes)

    @property
    def curve_columns(self):
        """Names of the growth curve columns: the inputs of the model."""
        return [self.curve_column(t, m) for t in TARGETS for m in self.minutes]

    @staticmethod
    def curve_column(target, minute):
        return f"{target}_{minute}min"

    def early_column(self, target):
        """Last point of the curve: what we know when we predict."""
        return self.curve_column(target, self.minutes[-1])

    def build(self, posts: DataFrame, interactions: DataFrame) -> DataFrame:
        """Training table: only posts old enough to know their final result."""
        last_time = interactions.agg(max_(col("event_time").cast("double"))).first()[0]
        originals = self._originals(posts).filter(
            col("event_time").cast("double") + self.horizon <= last_time
        )
        counted = self._count(originals, self._received(posts, interactions))

        # Posts that received nothing are not in "counted": keep them, with zeros
        zeros = [c for c in counted.columns if c != "post_uri"]
        return originals.join(counted, "post_uri", "left").fillna(0, subset=zeros)

    def _originals(self, posts):
        """English posts that are not comments."""
        return posts.filter(
            col("reply_parent_uri").isNull() & array_contains(col("langs"), "en")
        )

    @staticmethod
    def _received(posts, interactions):
        """One list with everything a post can receive: (post, what, when)."""
        likes_reposts = interactions.select(
            col("subject_uri").alias("post_uri"),
            concat(col("type"), lit("s")).alias("what"),          # "like" -> "likes"
            col("event_time").alias("received_at"),
        )
        # A comment is a post that replies to another post
        comments = posts.filter(col("reply_parent_uri").isNotNull()).select(
            col("reply_parent_uri").alias("post_uri"),
            lit("comments").alias("what"),
            col("event_time").alias("received_at"),
        )
        return likes_reposts.unionByName(comments)

    def _count(self, originals, received):
        """Count likes, reposts and comments at each minute, and at the end."""
        age = col("received_at").cast("double") - col("event_time").cast("double")
        received = (
            received.join(originals.select("post_uri", "event_time"), "post_uri")
            .withColumn("age", age)               # seconds since the post was published
            .filter((col("age") >= 0) & (col("age") < self.horizon))
        )
        counts = []
        for target in TARGETS:
            is_target = col("what") == target
            for m in self.minutes:
                counts.append(
                    count(when(is_target & (col("age") < m * 60), 1)).alias(self.curve_column(target, m))
                )
            counts.append(count(when(is_target, 1)).alias(f"{target}_final"))
        return received.groupBy("post_uri").agg(*counts)
