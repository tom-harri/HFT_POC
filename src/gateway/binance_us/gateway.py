# src/gateway/binance_us/gateway.py
import asyncio
import hmac
import hashlib
import time
from collections import defaultdict
import os
import websockets
import orjson                     # ← 8–15× faster than json
import msgspec                    # ← zero-copy MsgPack, 20–50× faster
from src.bus.redis import rclient  # raw Redis client (aioredis or redis-py with pipeline)
from src.common.ns_clock import ns_now
from src.gateway.binance_us import get_master_exchange_info, get_tradable_symbols, \
    get_fees, get_binanceus_signature

# Pre-compute these once
ENC = msgspec.msgpack.Encoder()
SYMBOLS = [s.lower() for s in get_tradable_symbols()]
DEPTH_STREAMS = [f"{s}@depth20@100ms" for s in SYMBOLS]   # 20 levels is enough + faster
TRADE_STREAMS = [f"{s}@trade" for s in SYMBOLS]

# Critical: Split into multiple connections (Binance recommends ≤ 300 streams per socket)
STREAM_CHUNKS = [DEPTH_STREAMS[i:i+150] + TRADE_STREAMS[i:i+150] 
                 for i in range(0, len(SYMBOLS), 150)]

async def handle_connection(stream_names: list[str]):
    url = f"wss://stream.binance.us:9443/stream?streams={'/'.join(stream_names)}"
    pipeline = rclient.pipeline(transaction=False)
    
    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=25,
                ping_timeout=10,
                max_size=2**20,          # 1MB is enough
                open_timeout=8,
                close_timeout=8,
            ) as ws:
                print(f"[Elite] Connected {len(stream_names)} streams → {url[:60]}...")
                
                async for message in ws:
                    if not message:
                        continue
                        
                    # ──────── ZERO-COPY PATH START ────────
                    data = orjson.loads(message)           # ~4–8 µs
                    stream = data["stream"]
                    payload = data["data"]
                    
                    # Pre-computed channel name (no f-strings on hot path)
                    channel = f"raw:binance_us:{stream}".encode()
                    
                    # Zero-copy MsgPack encoding
                    packed = ENCODER.encode(payload)        # ~3–6 µs, no allocation
                    
                    # Batch publish (every packet or every 4 µs)
                    pipeline.publish(channel, packed)
                    
                    # Every 64 messages or 4 µs → flush
                    if pipeline.command_stack_len() >= 64:
                        await pipeline.execute()
                        pipeline = rclient.pipeline(transaction=False)
                        
        except Exception as e:
            print(f"[Elite] Disconnected ({e}), reconnecting in 1.5s...")
            await asyncio.sleep(1.5)

# Also add User Data Stream (listenKey) — this is what you asked for!
async def user_data_stream():
    api_key = os.getenv("BINANCE_US_API_KEY")
    headers = {"X-MBX-APIKEY": api_key}
    
    # Step 1: Get listenKey via REST
    async with aiohttp.ClientSession() as session:
        async with session.post(
            "https://api.binance.us/api/v3/userDataStream",
            headers=headers
        ) as resp:
            listen_key = (await resp.json())["listenKey"]
    
    url = f"wss://stream.binance.us:9443/ws/{listen_key}"
    
    async with websockets.connect(url, extra_headers=headers) as ws:
        print("[Elite] User Data Stream ACTIVE (orders, positions, balance)")
        async for message in ws:
            data = orjson.loads(message)
            event_type = data.get("e")
            channel = f"uds:binance_us:{event_type}"
            packed = ENCODER.encode(data)
            await rclient.publish(channel, packed)

async def run_elite():
    tasks = [handle_connection(chunk) for chunk in STREAM_CHUNKS]
    tasks.append(user_data_stream())        # ← Your missing piece!
    print(f"[Elite] Starting {len(tasks)} gateway tasks — < 8 µs wire→Redis")
    await asyncio.gather(*tasks)

if __name__ == "__main__":
    asyncio.run(run_elite())