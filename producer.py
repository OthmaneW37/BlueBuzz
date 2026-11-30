"""Jetstream (Bluesky) -> Kafka.
pip install websockets confluent-kafka
python producer.py
"""
import asyncio, json, time
import websockets
from confluent_kafka import Producer

JETSTREAM = (
    "wss://jetstream2.us-east.bsky.network/subscribe"
    "?wantedCollections=app.bsky.feed.post"
    "&wantedCollections=app.bsky.feed.like"
    "&wantedCollections=app.bsky.feed.repost"
    "&wantedCollections=app.bsky.graph.follow"
)
TOPICS = {
    "app.bsky.feed.post": "bsky.posts",
    "app.bsky.feed.like": "bsky.likes",
    "app.bsky.feed.repost": "bsky.reposts",
    "app.bsky.graph.follow": "bsky.follows",
}

producer = Producer({"bootstrap.servers": "localhost:9092", "linger.ms": 50,
                     "compression.type": "zstd"})
counts, t0 = {}, time.time()


def route(evt: dict):
    commit = evt.get("commit")
    if evt.get("kind") != "commit" or not commit:
        return None
    if commit.get("operation") == "delete":
        return "bsky.deletes"
    return TOPICS.get(commit.get("collection"))


async def main():
    global t0
    while True:  # reconnexion automatique
        try:
            async with websockets.connect(JETSTREAM, max_size=2**22) as ws:
                async for raw in ws:
                    evt = json.loads(raw)
                    topic = route(evt)
                    if not topic:
                        continue
                    evt["_ingest_ts"] = time.time()
                    evt["_source"] = "jetstream2.us-east"
                    producer.produce(topic, key=evt["did"], value=json.dumps(evt))
                    producer.poll(0)
                    counts[topic] = counts.get(topic, 0) + 1
                    if time.time() - t0 >= 10:  # debit toutes les 10 s
                        rate = {k: round(v / (time.time() - t0)) for k, v in counts.items()}
                        print(f"evt/s : {rate} | total {sum(rate.values())}")
                        counts.clear(); t0 = time.time()
        except Exception as e:
            print("Deconnecte :", e, "- reconnexion dans 5 s")
            producer.flush()
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
