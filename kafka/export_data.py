import gzip, json, os, random
from kafka import KafkaConsumer

def read_topic(topic):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        consumer_timeout_ms=10000,       # stop after 10 s without new messages
    )
    for msg in consumer:
        yield json.loads(msg.value)

os.makedirs("data/training_data", exist_ok=True)

# 1. English posts, without duplicates
post_uris = set()
with gzip.open("data/training_data/posts.json.gz", "wt") as f:
    for post in read_topic("posts"):
        if random.random() > 0.2:        # keep about 1 in 5 posts
            continue
        if "en" in (post["langs"] or []) and post["post_uri"] not in post_uris:
            post_uris.add(post["post_uri"])
            f.write(json.dumps(post) + "\n")
print("posts:", len(post_uris))

# 2. Only likes and reposts on those posts, without duplicates
seen = set()
with gzip.open("data/training_data/interactions.json.gz", "wt") as f:
    for item in read_topic("interactions"):
        if item["subject_uri"] in post_uris and item["interaction_uri"] not in seen:
            seen.add(item["interaction_uri"])
            f.write(json.dumps(item) + "\n")
print("interactions:", len(seen))