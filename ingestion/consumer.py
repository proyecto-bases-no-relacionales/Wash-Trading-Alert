import asyncio
import json
import os
from datetime import datetime, timezone

import websockets
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()  # reads the .env file in the repo root

# --- Settings ---
COINS = ["btcusdt", "ethusdt", "bnbusdt", "solusdt", "xrpusdt"]
STREAMS = "/".join(f"{c}@aggTrade/{c}@bookTicker" for c in COINS)
URL = f"wss://stream.binance.com:9443/stream?streams={STREAMS}"
# Log in as the insert-only "ingestor" user through the mongos router.
# Passwords come from the .env file (see env.example).
INGEST_USER = os.environ.get("INGEST_USER", "ingestor")
INGEST_PASS = os.environ["INGEST_PASS"]
MONGO_URI = f"mongodb://{INGEST_USER}:{INGEST_PASS}@localhost:27017/?authSource=admin"

# --- Connect to MongoDB ---
# w="majority": an insert only counts as saved once most replicas of the shard have it
client = MongoClient(MONGO_URI, w="majority")
db = client["binance"]
trades = db["trades"]   # aggTrade events
book = db["book"]       # bookTicker events


async def main():
    saved = 0
    retry_delay = 5

    while True:
        try:
            print("Connecting to Binance...")

            async with websockets.connect(
                URL,
                ping_interval=20,
                ping_timeout=20
            ) as ws:

                print("Connected to Binance. Saving to MongoDB...")
                retry_delay = 5

                while True:
                    msg = json.loads(await ws.recv())
                    stream = msg["stream"]
                    doc = msg["data"]
                    doc["ingested_at"] = datetime.now(timezone.utc)

                    if stream.endswith("@aggTrade"):
                        trades.insert_one(doc)
                    elif stream.endswith("@bookTicker"):
                        book.insert_one(doc)
                    else:
                        continue

                    saved += 1

                    if saved % 500 == 0:
                        print(f"{saved} events saved")

        except (
            websockets.exceptions.ConnectionClosed,
            OSError,
            TimeoutError
        ) as e:
            print(f"WebSocket disconnected: {e}")
            print(f"Reconnecting in {retry_delay} seconds...")

            await asyncio.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 60)

        except asyncio.CancelledError:
            print("Consumer cancelled.")
            raise


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")
    finally:
        client.close()


asyncio.run(main())
