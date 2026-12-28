"""
The model that predicts ONE final number: likes, reposts or comments.
It only knows column names. It does not know where the data comes from.
"""

import json

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame
from pyspark.sql.functions import abs as abs_
from pyspark.sql.functions import avg, col, count, expm1, greatest, lit, log1p, when
from pyspark.sql.functions import sum as sum_


class PopularityModel:

    def __init__(self, target, early_column, inputs):
        self.target = target                # "likes", "reposts" or "comments"
        self.early_column = early_column    # its count when we predict, e.g. "likes_30min"
        self.inputs = inputs                # names of the input columns
        self.model = None                   # filled by train() or load()
        self.growth = None                  # used by the simple rule in evaluate()
        self.popular_limit = None           # from this number on, a post is "popular"
        self.f1 = None                      # F1 after training, used by the monitoring

    def train(self, df: DataFrame):
        """Learn from posts whose final result is already known."""
        # log(1 + x), so that a few viral posts do not dominate
        train_df = df.withColumn("label", log1p(col(f"{self.target}_final")))
        # Spark wants all the inputs in one single column
        assembler = VectorAssembler(inputCols=self.inputs, outputCol="features")
        # Many small decision trees, each one corrects the errors of the previous ones
        trees = GBTRegressor(
            labelCol="label", predictionCol="log_prediction", maxIter=30, seed=42
        )
        self.model = Pipeline(stages=[assembler, trees]).fit(train_df)

        # Simple rule to beat: final = early count x average growth
        total = df.agg(
            sum_(f"{self.target}_final").alias("final"),
            sum_(self.early_column).alias("early"),
        ).first()
        self.growth = total["final"] / max(total["early"], 1)

        # Popular = top 10% of the training posts (and at least 1)
        top_10 = df.approxQuantile(f"{self.target}_final", [0.9], 0.001)[0]
        self.popular_limit = max(top_10, 1)
        return self

    def predict(self, df: DataFrame) -> DataFrame:
        """Add the column "<target>_predicted"."""
        # expm1 is the opposite of log1p. A count can never go below 0
        predicted = greatest(expm1(col("log_prediction")), lit(0.0))
        return (
            self.model.transform(df)
            .withColumn(f"{self.target}_predicted", predicted)
            .drop("features", "log_prediction")
        )

    def evaluate(self, df: DataFrame) -> dict:
        """Compare the model with the simple rule."""
        df = self.predict(df).withColumn("rule", col(self.early_column) * self.growth)
        return {
            "model": self._score(df, f"{self.target}_predicted"),
            "simple_rule": self._score(df, "rule"),
        }

    def _score(self, df, guess_column):
        """error: average distance to the real number (smaller is better).
        precision: of the posts we called popular, how many really were.
        recall: of the really popular posts, how many we found.
        f1: precision and recall in one number (closer to 1 is better)."""
        final, guess = col(f"{self.target}_final"), col(guess_column)
        said_popular = guess >= self.popular_limit
        is_popular = final >= self.popular_limit

        row = df.agg(
            avg(abs_(final - guess)).alias("error"),
            count(when(said_popular, 1)).alias("said"),
            count(when(is_popular, 1)).alias("real"),
            count(when(said_popular & is_popular, 1)).alias("correct"),
        ).first()

        precision = row["correct"] / max(row["said"], 1)
        recall = row["correct"] / max(row["real"], 1)
        f1 = 2 * precision * recall / max(precision + recall, 1e-9)   # never divide by 0
        return {
            "error": round(row["error"], 3),
            "precision": round(precision, 3),
            "recall": round(recall, 3),
            "f1": round(f1, 3),
        }

    def save(self, path):
        """Save the model, and next to it the numbers we need to evaluate it later."""
        self.model.write().overwrite().save(path)
        numbers = {"growth": self.growth, "popular_limit": self.popular_limit, "f1": self.f1}
        with open(f"{path}/numbers.json", "w") as file:
            json.dump(numbers, file)

    def load(self, path):
        """Use a model that is already trained."""
        self.model = PipelineModel.load(path)
        with open(f"{path}/numbers.json") as file:
            numbers = json.load(file)
        self.growth = numbers["growth"]
        self.popular_limit = numbers["popular_limit"]
        self.f1 = numbers["f1"]
        return self
