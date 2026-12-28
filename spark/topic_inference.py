"""
Finds the main topic of a post by comparing its MEANING with example sentences
(semantic similarity). Nothing is trained: the model already exists.

How it works:
1. The model turns each example sentence into a list of 384 numbers (embedding).
2. It does the same with the post, after removing the links.
3. We measure how close the post is to the examples of each topic.
4. The closest topic wins. "other" is a topic like the rest, with its own examples.

The model only knows English, so keep only English posts before using this.
It needs the "fastembed" library in the Spark container.

Use it in a Spark job:
    df = add_topic(df)      # df needs a "text" column, this adds "topic"
"""

import re

import numpy as np
from fastembed import TextEmbedding
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, udf
from pyspark.sql.types import StringType

MODEL_NAME = "BAAI/bge-small-en-v1.5"

TOPIC_EXAMPLES = {
    "politics": [
        "The president and the government announced a new law",
        "Congress and senators vote on the bill",
        "Election results and political parties",
        "War, military strikes and international conflict",
        "Protest against the administration's policy",
    ],
    "sports": [
        "Our team won the football match last night",
        "The player scored a goal in the second half",
        "NBA, NFL and Premier League results",
        "A tennis champion wins the final",
        "The coach talks about the season and the transfer",
    ],
    "pop_culture": [
        "I watched a great movie last night",
        "A new album and song from my favourite singer",
        "The actor stars in a new TV series",
        "Celebrity news and gossip",
        "Listening to music at a concert",
    ],
    "tech": [
        "New artificial intelligence model released",
        "Software developers writing code",
        "My computer and phone have a bug after the update",
        "Cybersecurity breach and hackers",
        "Tech companies launch a new gadget",
    ],
    "other": [
        "Good morning everyone, have a nice day",
        "I am so tired today",
        "My cat is sleeping on the sofa",
        "Look at this beautiful sunset photo",
        "I made soup for dinner",
        "Check out my drawing, commissions are open",
        "Buy now, discount on this product",
        "Haha that is so funny",
        "Adult content, subscribe to my page",
        "Happy birthday my friend",
    ],
}

# Links like "https://..." or "bsky.app/profile/..." say nothing about the topic
LINK_REGEX = re.compile(r"https?://\S+|www\.\S+|\S+\.[a-z]{2,}/\S*", re.IGNORECASE)

# Filled once per Spark worker, because loading the model is slow
_model = None
_example_vectors = None


def embed(model, texts):
    """Turn texts into vectors of length 1, so that a dot product = cosine similarity."""
    vectors = np.array(list(model.embed(texts)))
    return vectors / np.linalg.norm(vectors, axis=1, keepdims=True)


def load_model():
    """Load the model and embed the example sentences, only the first time."""
    global _model, _example_vectors
    if _model is None:
        model = TextEmbedding(MODEL_NAME, threads=1)
        _example_vectors = {
            topic: embed(model, sentences) for topic, sentences in TOPIC_EXAMPLES.items()
        }
        _model = model


def find_topic(text):
    """Return the topic of one post."""
    text = " ".join(LINK_REGEX.sub(" ", text or "").split())
    if not text:                       # no text, or only a link
        return "other"

    load_model()
    post_vector = embed(_model, [text])[0]

    # Score of a topic = average similarity with its 2 closest examples
    scores = {}
    for topic, vectors in _example_vectors.items():
        similarities = np.sort(vectors @ post_vector)
        scores[topic] = similarities[-2:].mean()

    return max(scores, key=scores.get)


def add_topic(df: DataFrame, text_col: str = "text") -> DataFrame:
    """Return df with a new column "topic"."""
    # Download the model once here, before the Spark workers all need it
    TextEmbedding(MODEL_NAME, threads=1)

    # Send this file to the Spark workers, or they cannot find find_topic
    df.sparkSession.sparkContext.addPyFile(__file__)

    # udf = lets Spark run a normal Python function on each row
    topic_udf = udf(find_topic, StringType())
    return df.withColumn("topic", topic_udf(col(text_col)))


if __name__ == "__main__":
    # Small demo with a few sentences
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master("local[2]").appName("topic_demo").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    examples = [
        "What a night of football, best league in the world!",
        "Messi scored twice tonight",             # no sports keyword in it
        "The senate will vote before the election",
        "is angelina in the oscars?",
        "New AI software from Microsoft",
        "my laptop keeps crashing",
        "uliana is the best programmer i know, she could even appear on a documentary",
        "uliana is the best programmer i know, she could even appear on a documentary about AI",
        "It will rain again tomorrow",
        "Good morning everyone",
        "Look at this bsky.app/profile/tech/ai",  # the link is ignored
        "I vote for pizza",                       # tricky: "vote" is not politics here
        None,
    ]
    df = spark.createDataFrame([(e,) for e in examples], "text string")
    add_topic(df).show(truncate=False)
