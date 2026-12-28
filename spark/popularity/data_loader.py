"""
Loads posts and interactions, wherever they come from.

The rest of the code only needs two tables, with the columns of schemas/schema.py.
New kind of source? Write a new class that inherits from DataLoader and
implements read(). Nothing else has to change.
"""

import sys
from abc import ABC, abstractmethod

sys.path.append("/app/schemas")   # where schema.py is, inside Docker

from pyspark.sql import DataFrame
from pyspark.sql.functions import col

from schema import interactions_schema, posts_schema


class DataLoader(ABC):
    """What every loader must do: give back (posts, interactions)."""

    # The columns we cannot work without
    REQUIRED_POSTS = ["post_uri", "event_time"]
    REQUIRED_INTERACTIONS = ["interaction_uri", "type", "subject_uri", "event_time"]

    @abstractmethod
    def read(self):
        """Return the raw tables (posts, interactions). Each loader writes its own."""

    def load(self):
        """Read, then remove bad rows and duplicates. The same for every loader."""
        posts, interactions = self.read()
        return (
            self._clean(posts, self.REQUIRED_POSTS, "post_uri", "posts"),
            self._clean(interactions, self.REQUIRED_INTERACTIONS, "interaction_uri", "interactions"),
        )

    @staticmethod
    def _clean(df: DataFrame, required, id_col, name) -> DataFrame:
        missing = [c for c in required if c not in df.columns]
        if missing:
            raise ValueError(f"{name}: missing columns {missing}")
        for c in required:
            df = df.filter(col(c).isNotNull())
        if df.isEmpty():
            raise ValueError(f"{name}: no valid row, check the file and its column names")
        return df.dropDuplicates([id_col])


class FileLoader(DataLoader):
    """Reads files: "json" (also .gz) or "parquet". A path can be a file or a folder."""

    def __init__(self, spark, posts_path, interactions_path, file_format="json"):
        self.spark = spark
        self.posts_path = posts_path
        self.interactions_path = interactions_path
        self.file_format = file_format

    def read(self):
        reader = self.spark.read.format(self.file_format)
        return (
            reader.schema(posts_schema).load(self.posts_path),
            reader.schema(interactions_schema).load(self.interactions_path),
        )
