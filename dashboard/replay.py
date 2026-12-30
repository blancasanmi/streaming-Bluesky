"""
Stands in for the live pipeline: sends the saved predictions to Postgres, at real speed.
It writes in its own table, "predictions_live", so your partner's table is not touched.

Run:  python replay.py      (predictions.sql must be in the same folder. Ctrl+C to stop)
"""

import time

import pandas as pd
from sqlalchemy import create_engine

from settings import DATABASE

COLUMNS = ["post_uri", "event_time", "text", "topic", "likes_30min", "likes_predicted",
           "reposts_30min", "reposts_predicted", "is_popular"]


def read_dump():
    """Read the posts from the Postgres dump, oldest first."""
    rows = []
    with open("predictions.sql", encoding="utf-8") as file:
        for line in file:
            if line.startswith("COPY public.predictions"):    # the data starts after this line
                break
        for line in file:
            if line.startswith("\\."):                        # and ends with \.
                break
            rows.append(line.rstrip("\n").split("\t"))
    df = pd.DataFrame(rows, columns=COLUMNS)
    df["event_time"] = pd.to_datetime(df["event_time"])
    df[COLUMNS[4:8]] = df[COLUMNS[4:8]].apply(pd.to_numeric)
    df["is_popular"] = df["is_popular"] == "t"
    df["text"] = df["text"].str.replace("\\n", " ")
    return df.sort_values("event_time")


def utc_now():
    return pd.Timestamp.now("UTC").tz_localize(None)


engine = create_engine(DATABASE)
posts = read_dump()

# Move the old dates to now. The first 10 minutes are already "past", so we do not start empty
posts["event_time"] += utc_now() - pd.Timedelta("10min") - posts["event_time"].min()

mode = "replace"                                  # first round: start with a new table
while not posts.empty:
    ready = posts["event_time"] <= utc_now()      # posts whose time has come
    posts[ready].to_sql("predictions_live", engine, if_exists=mode, index=False)
    print(f"sent {ready.sum()} posts, {(~ready).sum()} left")
    posts = posts[~ready]
    mode = "append"                               # next rounds: add to the table
    time.sleep(2)