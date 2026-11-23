
import asyncio
import json
import os
import time
from datetime import datetime, timezone

import websockets
from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import BulkWriteError, PyMongoError

load_dotenv()

# --- Settings ---
COINS = ["btcusdt", "ethusdt", "bnbusdt", "solusdt", "xrpusdt"]
STREAMS = "/".join(f"{c}@aggTrade/{c}@bookTicker" for c in COINS)
URL = f"wss://stream.binance.com:9443/stream?streams={STREAMS}"

INGEST_USER = os.environ.get("INGEST_USER", "ingestor")
INGEST_PASS = os.environ["INGEST_PASS"]

MONGO_URI = (
    f"mongodb://{INGEST_USER}:{INGEST_PASS}"
    "@localhost:27017/?authSource=admin"
)

BATCH_SIZE = 100
FLUSH_INTERVAL = 1.0

# --- MongoDB ---
client = MongoClient(MONGO_URI, w="majority")
db = client["binance"]

trades = db["trades"]
book = db["book"]


def save_batch(collection, documents):
    if not documents:
        return 0, 0

    try:
        result = collection.insert_many(
            documents,
            ordered=False
        )

        return len(result.inserted_ids), 0

    except BulkWriteError as e:
        details = e.details or {}
        errors = details.get("writeErrors", [])
        write_concern_errors = details.get("writeConcernErrors", [])

        if (
            write_concern_errors
            or not errors
            or any(error.get("code") != 11000 for error in errors)
        ):
            raise

        inserted = details.get("nInserted", 0)
        duplicates = len(errors)

        return inserted, duplicates


async def main():
    saved = 0
    received = 0
    duplicates = 0
    retry_delay = 5

    buffers = {
        "trades": [],
        "book": []
    }

    last_flush = time.monotonic()

    async def flush_buffers():
        nonlocal saved, duplicates, last_flush

        for name, collection in [
            ("trades", trades),
            ("book", book)
        ]:
            batch = buffers[name]

            if not batch:
                continue

            try:
                count, duplicate_count = await asyncio.to_thread(
                    save_batch,
                    collection,
                    batch
                )

            except PyMongoError as e:
                print(f"MongoDB error in {name}: {e}")
                print("Stopping to avoid silently losing pending data.")
                raise

            else:
                saved += count
                duplicates += duplicate_count
                buffers[name] = []

                print(
                    f"Batch: {count} saved, "
                    f"{duplicate_count} duplicates | "
                    f"Total saved: {saved}"
                )

        last_flush = time.monotonic()

    while True:
        try:
            print("Connecting to Binance...")

            async with websockets.connect(
                URL,
                ping_interval=20,
                ping_timeout=20
            ) as ws:

                print("Connected to Binance. Saving batches...")
                retry_delay = 5

                while True:
                    elapsed = time.monotonic() - last_flush

                    timeout = max(
                        0.01,
                        FLUSH_INTERVAL - elapsed
                    )

                    try:
                        message = await asyncio.wait_for(
                            ws.recv(),
                            timeout=timeout
                        )

                        msg = json.loads(message)
                        stream = msg["stream"]
                        doc = msg["data"]

                        doc["ingested_at"] = datetime.now(
                            timezone.utc
                        )

                        if stream.endswith("@aggTrade"):
                            buffers["trades"].append(doc)

                        elif stream.endswith("@bookTicker"):
                            buffers["book"].append(doc)

                        else:
                            continue

                        received += 1

                    except asyncio.TimeoutError:
                        pass

                    should_flush = (
                        len(buffers["trades"]) >= BATCH_SIZE
                        or len(buffers["book"]) >= BATCH_SIZE
                        or time.monotonic() - last_flush
                        >= FLUSH_INTERVAL
                    )

                    if should_flush:
                        await flush_buffers()

        except (
            websockets.exceptions.ConnectionClosed,
            OSError,
            TimeoutError
        ) as e:

            print(f"WebSocket disconnected: {e}")

            if buffers["trades"] or buffers["book"]:
                await flush_buffers()

            print(
                f"Reconnecting in {retry_delay} seconds..."
            )

            await asyncio.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 60)

        except asyncio.CancelledError:
            print("Consumer cancelled.")
            raise

        finally:
            print(
                f"Received: {received} | "
                f"Saved: {saved} | "
                f"Duplicates: {duplicates}"
            )


if __name__ == "__main__":
    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")

    finally:
        client.close()
