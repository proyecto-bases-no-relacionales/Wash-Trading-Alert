import asyncio, json, time
import websockets

COINS = ["btcusdt", "ethusdt", "bnbusdt", "solusdt", "xrpusdt"]
STREAMS = "/".join(f"{c}@aggTrade/{c}@bookTicker" for c in COINS)
URL = f"wss://stream.binance.com:9443/stream?streams={STREAMS}"
SECONDS = 60

async def main():
    count = 0
    start = time.time()
    async with websockets.connect(URL) as ws:
        while time.time() - start < SECONDS:
            msg = json.loads(await ws.recv())
            count += 1
            print(msg["stream"], msg["data"])
    print(f"\n{count} events in {SECONDS}s = {count / SECONDS:.1f} events/sec")

asyncio.run(main())
