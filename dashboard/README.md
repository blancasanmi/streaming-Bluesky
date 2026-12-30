# Bluesky trends dashboard

Shows Bluesky posts by topic, with the post predicted to get the most likes in each
topic and time window. It reads the predictions from Postgres and refreshes every 15 seconds.

There are two ways to run it:

| Mode | Data | Needs |
|---|---|---|
| **Replay** | Saved predictions, sent as if they were live | Postgres only |
| **Live** | New posts from Bluesky | The full pipeline, and a computer with enough memory |

## Install (once)

You need Docker Desktop and Python 3.9 or newer. From the main folder of the project:

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install streamlit pandas sqlalchemy psycopg2-binary kafka-python websockets
```

In each new terminal, run `source .venv/bin/activate` again.

## Option 1: replay

1. In `dashboard/settings.py`, set `TABLE = "predictions_live"`.
2. From the main folder, start Postgres and the replay:

   ```bash
   docker compose up -d postgres
   cd dashboard
   python3 replay.py
   ```

3. In a second terminal, start the dashboard:

   ```bash
   cd dashboard
   python3 -m streamlit run dashboard.py
   ```

The dashboard opens at http://localhost:8501. The replay lasts about 20 minutes. Run it again to restart.

## Option 2: live

1. In `dashboard/settings.py`, set `TABLE = "predictions"`.
2. From the main folder, start the containers. The first time takes several minutes:

   ```bash
   docker compose up -d --build
   ```

3. Train the models (only once, they are not on GitHub):

   ```bash
   docker exec -it bluesky-spark spark-submit --driver-memory 3g /app/spark/popularity/train_predictions.py --posts /app/data/training_data/posts.json.gz --interactions "/app/data/training_data/interactions_part_*.json.gz" --targets likes reposts
   ```

4. Terminal 1, collect posts. This starts 1 hour in the past and stops after 12 hours:

   ```bash
   python3 kafka/producer.py 1 -12
   ```

5. Terminal 2, predict. Wait until it prints `new predictions saved`:

   ```bash
   docker exec -it bluesky-spark spark-submit --driver-memory 3g --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.postgresql:postgresql:42.7.4 /app/spark/popularity/live_predict.py
   ```

6. Terminal 3, start the dashboard:

   ```bash
   cd dashboard
   python3 -m streamlit run dashboard.py
   ```

A post appears about 30 minutes after it was published, because the model needs its first
30 minutes of likes. Do not run `predict.py` at the same time: it erases the live predictions.

To stop, press Ctrl+C in each terminal, then run `docker compose stop` from the main folder.

## Files

| File | What it does |
|---|---|
| `dashboard.py` | The page |
| `settings.py` | Postgres address, and which table to read |
| `replay.py` | Sends the saved predictions to Postgres at real speed |
| `predictions.sql` | The saved predictions |
| `style.css`, `.streamlit/config.toml` | Colors and font |
| `../spark/popularity/live_predict.py` | Predicts new posts from Kafka |

## Problems

| Message | Solution |
|---|---|
| `relation ... does not exist` | Nothing has been saved in that table yet. Start the replay or `live_predict.py`, and check `TABLE` |
| `No posts yet` | Set "Show the last" to 6 h or 24 h |
| `port is already allocated` | Another Postgres uses port 5432. Find it with `docker ps`, then stop it |
| `No module named ...` | Activate the venv, then repeat the install step |