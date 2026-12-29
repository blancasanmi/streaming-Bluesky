import asyncio, json, sys, time
from datetime import datetime, timezone
import websockets
from kafka import KafkaProducer

URL = (
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
    "?kinds=commit"
    "&collections=app.bsky.feed.post"
    "&collections=app.bsky.feed.like"
    "&collections=app.bsky.feed.repost"
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def get_uri(event):
    return f"at://{event['did']}/{event['collection']}/{event['rkey']}"

def parse_post(event):
    record = event["record"]
    reply = record.get("reply")              # None if the post isn't a reply
    embed = record.get("embed") or {}        # attached content, {} if none

    # Quoted post, alone or together with images/video/link
    quoted_uri = None
    if embed.get("$type") == "app.bsky.embed.record":
        quoted_uri = embed["record"]["uri"]
    elif embed.get("$type") == "app.bsky.embed.recordWithMedia":
        quoted_uri = embed["record"]["record"]["uri"]
        embed = embed["media"]               # continue with the attached media

    # Hashtags, links and mentions are stored in "facets"
    hashtags, links, mentions = [], [], []
    for facet in record.get("facets") or []:
        for feature in facet["features"]:
            kind = feature["$type"]
            if kind == "app.bsky.richtext.facet#tag":
                hashtags.append(feature["tag"])
            elif kind == "app.bsky.richtext.facet#link":
                links.append(feature["uri"])
            elif kind == "app.bsky.richtext.facet#mention":
                mentions.append(feature["did"])

    return {
        "post_uri": get_uri(event),
        "author_did": event["did"],
        "text": record.get("text"),
        "langs": record.get("langs"),
        "event_time": event["time"],
        "created_at": record.get("createdAt"),
        "reply_parent_uri": reply["parent"]["uri"] if reply else None,
        "quoted_uri": quoted_uri,
        "embed_type": embed["$type"].split(".")[-1] if embed else None,
        "image_count": len(embed.get("images", [])),
        "hashtags": hashtags,
        "links": links,
        "mentions": mentions,
        "seq": event["seq"],
    }

def parse_interaction(event):
    record = event["record"]
    return {
        "interaction_uri": get_uri(event),
        "type": event["collection"].split(".")[-1],    # "like" or "repost"
        "actor_did": event["did"],
        "subject_uri": record["subject"]["uri"],
        "event_time": event["time"],
        "created_at": record.get("createdAt"),
        "seq": event["seq"],
    }

async def main():
    last_seq, stop_time = None, None         # no numbers given = live
    if len(sys.argv) == 3:                   # e.g. 24 18 = from 24 to 18 hours ago
        start, stop = float(sys.argv[1]), float(sys.argv[2])
        last_seq = int((time.time() - start * 3600) * 1_000_000)
        stop_time = datetime.fromtimestamp(time.time() - stop * 3600 + 60, timezone.utc).isoformat()
    sent = 0
    while True:                              # reconnect if the connection drops                       # reconnect if the connection drops
        url = f"{URL}&cursor={last_seq}" if last_seq else URL
        try:
            async with websockets.connect(url, subprotocols=["xrpc.v1.json"]) as ws:
                async for message in ws:
                    event = json.loads(message)["payload"]
                    if stop_time and event["time"] >= stop_time:
                        print("finished")
                        return
                    if event.get("operation") != "create":
                        continue
                    try:
                        if event["collection"] == "app.bsky.feed.post":
                            producer.send("posts", parse_post(event))
                        else:
                            producer.send("interactions", parse_interaction(event))
                    except (KeyError, TypeError, AttributeError) as e:
                        print("skipped bad event:", repr(e))
                        continue
                    last_seq = event["seq"]
                    sent += 1
                    if sent % 1000 == 0:
                        print("sent", sent, event["time"])
        except (websockets.WebSocketException, OSError) as e:
            print("connection lost:", e)
        await asyncio.sleep(3)               # wait, then resume from last_seq

try:
    asyncio.run(main())
except KeyboardInterrupt:
    print("stopped")
finally:
    producer.flush()                         # send anything still waiting