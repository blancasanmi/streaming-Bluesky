"""The Postgres address, used by dashboard.py and replay.py."""

# postgresql+psycopg2://USER:PASSWORD@localhost:PORT/DATABASE  (same values as in docker-compose.yml)
DATABASE = "postgresql+psycopg2://bluesky:bluesky@localhost:5432/bluesky"

# "predictions" = live data, from live_predict.py
# "predictions_live" = saved data, from replay.py
TABLE = "predictions"