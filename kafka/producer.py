import asyncio, json
import websockets
from kafka import KafkaProducer

URL = (
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
    "?kinds=commit&collections=app.bsky.feed.post"
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def parse_post(event):
    record = event["record"]
    reply = record.get("reply")          
    return {
        "post_uri": f"at://{event['did']}/{event['collection']}/{event['rkey']}",
        "author_did": event["did"],
        "text": record.get("text"),
        "langs": record.get("langs"),
        "event_time": event["time"],
        "created_at": record.get("createdAt"),
        "reply_parent_uri": reply["parent"]["uri"] if reply else None,
        "seq": event["seq"],
    }

async def main():
    async with websockets.connect(URL, subprotocols=["xrpc.v1.json"]) as ws:
        async for message in ws:        
            event = json.loads(message)["payload"]
            if event.get("operation") == "create":
                post = parse_post(event)
                producer.send("posts", post)
                print("sent", post["post_uri"])

try:
    asyncio.run(main())
except KeyboardInterrupt:
    print("stopped")
finally:
    producer.flush()                     