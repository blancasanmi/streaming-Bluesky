import asyncio, json
import websockets

# Posts, likes and reposts
URL = (
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
    "?kinds=commit"
    "&collections=app.bsky.feed.post"
    "&collections=app.bsky.feed.like"
    "&collections=app.bsky.feed.repost"
)

async def main():
    seen = set()
    async with websockets.connect(URL, subprotocols=["xrpc.v1.json"]) as ws:
        while len(seen) < 3:                         # stop after one of each type
            event = json.loads(await ws.recv())["payload"]
            if event.get("operation") == "create" and event["collection"] not in seen:
                seen.add(event["collection"])
                print(json.dumps(event, indent=2))

asyncio.run(main())