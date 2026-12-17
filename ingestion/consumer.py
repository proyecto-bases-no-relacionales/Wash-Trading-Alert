
import asyncio
import signal
import csv
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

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
METRICS_INTERVAL = 10.0

# --- Metrics file ---
METRICS_DIR = Path(__file__).resolve().parent / "metrics"
METRICS_DIR.mkdir(parents=True, exist_ok=True)

RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
METRICS_FILE = METRICS_DIR / f"ingestion_metrics_{RUN_ID}.csv"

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
    received = 0
    saved = 0
    duplicates = 0
    disconnects = 0
    retry_delay = 5

    buffers = {
        "trades": [],
        "book": []
    }

    start_time = time.monotonic()
    last_flush = start_time
    last_metrics = start_time

    with open(
        METRICS_FILE,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:
        writer = csv.writer(file)
        writer.writerow([
            "timestamp_utc",
            "elapsed_seconds",
            "received",
            "saved",
            "duplicates",
            "pending",
            "disconnects"
        ])

    def write_metrics():
        pending = sum(len(batch) for batch in buffers.values())

        with open(
            METRICS_FILE,
            "a",
            newline="",
            encoding="utf-8"
        ) as file:
            writer = csv.writer(file)
            writer.writerow([
                datetime.now(timezone.utc).isoformat(),
                round(time.monotonic() - start_time, 2),
                received,
                saved,
                duplicates,
                pending,
                disconnects
            ])

        print(
            f"METRICS | Received: {received} | "
            f"Saved: {saved} | "
            f"Duplicates: {duplicates} | "
            f"Pending: {pending} | "
            f"Disconnects: {disconnects}"
        )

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
                print("Pending batch was not cleared.")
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

    print(f"Metrics file: {METRICS_FILE}")

    try:
        while True:
            try:
                print("Connecting to Binance...")

                async with websockets.connect(
                    URL,
                    ping_interval=20,
                    ping_timeout=20,
                    # Al detener (Ctrl+C), no esperar los 10 s por defecto a que Binance
                    # confirme el cierre: así el guardado final de buffers corre enseguida.
                    close_timeout=2
                ) as ws:

                    print("Connected to Binance. Saving batches...")
                    retry_delay = 5

                    while True:
                        now = time.monotonic()

                        next_flush = max(
                            0.01,
                            FLUSH_INTERVAL - (now - last_flush)
                        )

                        next_metrics = max(
                            0.01,
                            METRICS_INTERVAL - (now - last_metrics)
                        )

                        timeout = min(next_flush, next_metrics)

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

                        if (
                            time.monotonic() - last_metrics
                            >= METRICS_INTERVAL
                        ):
                            write_metrics()
                            last_metrics = time.monotonic()

            except (
                websockets.exceptions.ConnectionClosed,
                OSError,
                TimeoutError
            ) as e:

                disconnects += 1
                print(f"WebSocket disconnected: {e}")

                if buffers["trades"] or buffers["book"]:
                    await flush_buffers()

                write_metrics()
                last_metrics = time.monotonic()

                print(
                    f"Reconnecting in {retry_delay} seconds..."
                )

                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 60)

    finally:
        # Attempt to save pending data on normal interruption
        try:
            await flush_buffers()
        except PyMongoError as e:
            print(f"Final flush failed: {e}")

        write_metrics()

        print(f"\nFinal metrics saved to: {METRICS_FILE}")


if __name__ == "__main__":
    # Garantiza que Ctrl+C (SIGINT) detenga el consumidor guardando los buffers, aunque
    # el proceso padre lo haya lanzado con SIGINT ignorado (p. ej. en segundo plano).
    signal.signal(signal.SIGINT, signal.default_int_handler)

    # En Windows el dashboard detiene el consumidor con CTRL_BREAK_EVENT (no puede
    # enviar SIGINT a otro proceso); se trata igual que Ctrl+C para guardar los buffers.
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, signal.default_int_handler)

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")

    finally:
        client.close()