import asyncio
import json
from datetime import datetime, timezone

import websockets
from pymongo import MongoClient

# --- Settings ---
COINS = ["btcusdt", "ethusdt", "bnbusdt", "solusdt", "xrpusdt"]
STREAMS = "/".join(f"{c}@aggTrade/{c}@bookTicker" for c in COINS)
URL = f"wss://stream.binance.com:9443/stream?streams={STREAMS}"
MONGO_URI = "mongodb://localhost:27017"  # this is the mongos router

# --- Connect to MongoDB ---
# w="majority": an insert only counts as saved once most replicas of the shard have it
client = MongoClient(MONGO_URI, w="majority")
db = client["binance"]
trades = db["trades"]   # aggTrade events
book = db["book"]       # bookTicker events


async def main():
    saved = 0
    async with websockets.connect(URL) as ws:
        print("Connected to Binance. Saving to MongoDB... (Ctrl+C to stop)")
        while True:
            msg = json.loads(await ws.recv())
            stream = msg["stream"]          # e.g. "btcusdt@aggTrade"
            doc = msg["data"]               # the actual event
            doc["ingested_at"] = datetime.now(timezone.utc)

            if stream.endswith("@aggTrade"):
                trades.insert_one(doc)
            elif stream.endswith("@bookTicker"):
                book.insert_one(doc)

            saved += 1
            if saved % 500 == 0:
                print(f"{saved} events saved")


asyncio.run(main())
