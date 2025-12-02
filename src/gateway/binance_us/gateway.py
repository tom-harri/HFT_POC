import sys; from pathlib import Path; sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))
# src/gateway/binance_us/gateway.py
import sys
from pathlib import Path

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€ FIX ALL IMPORTS ONCE AND FOR ALL â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
# This makes `src.` importable from anywhere (python -m, python script.py, VS Code, etc.)
sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

import asyncio
import os
import websockets
import orjson
import msgspec
import aiohttp
from src.bus.redis import rclient
from src.common.ns_clock import ns_now
from src.common.pin_core import pin_to_core

# Core pinning â€” market data ingestion locked to core 6
pin_to_core(6)

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€ CONFIG & SYMBOL RESOLUTION â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
from src.config.symbols import WHITELIST, BLACKLIST, ALL_USDT
from src.config.symbols import binance_to_slash, slash_to_binance

ENCODER = msgspec.msgpack.Encoder()

async def resolve_symbols() -> list[str]:
    if WHITELIST is ALL_USDT:
        async with aiohttp.ClientSession() as session:
            try:
                async with session.get("https://api.binance.us/api/v3/exchangeInfo") as resp:
                    data = await resp.json()
                    raw = [s["symbol"] for s in data["symbols"]
                           if s["status"] == "TRADING" and s["quoteAsset"] in ("USDT", "USD")]
            except Exception as e:
                print(f"[Gateway] exchangeInfo failed ({e}), using fallback")
                raw = ["BTCUSDT", "ETHUSDT"]
    else:
        raw = [slash_to_binance(s) for s in WHITELIST]

    filtered = [s for s in raw if s not in BLACKLIST]
    pretty = [binance_to_slash(s) for s in filtered]
    print(f"[Gateway] Resolved {len(pretty)} symbols: {pretty[:10]}{'...' if len(pretty)>10 else ''}")
    return pretty

async def handle_connection(stream_names: list[str]):
    binance_streams = [s.lower().replace("/", "") for s in stream_names]
    url = f"wss://stream.binance.us:9443/stream?streams={'/'.join(binance_streams)}"

    while True:
        try:
            async with websockets.connect(url, ping_interval=25, ping_timeout=10,
                                                 max_size=2**20, open_timeout=8, close_timeout=8) as ws:
                print(f"[WS] Connected â†’ {len(stream_names)} symbols")
                pipeline = rclient.pipeline(transaction=False)

                async for message in ws:
                    data = orjson.loads(message)
                    stream = data["stream"]
                    payload = data["data"]

                    symbol_raw = stream.split("@", 1)[0].upper()
                    pretty_symbol = binance_to_slash(symbol_raw)
                    channel_name = stream.split("@", 1)[1] if "@" in stream else "trade"
                    channel = f"raw:binance_us:{pretty_symbol}:{channel_name}".encode()

                    pipeline.publish(channel, ENCODER.encode(payload))

                    if pipeline.command_stack_len() >= 64:
                        await pipeline.execute()
                        pipeline = rclient.pipeline(transaction=False)

        except Exception as e:
            print(f"[WS] Error {e}, reconnecting in 1.5s...")
            await asyncio.sleep(1.5)

async def user_data_stream():
    api_key = os.getenv("BINANCE_US_API_KEY")
    if not api_key:
        print("[UDS] No API key â†’ skipping user data stream")
        return

    headers = {"X-MBX-APIKEY": api_key}
    async with aiohttp.ClientSession() as session:
        try:
            async with session.post("https://api.binance.us/api/v3/userDataStream", headers=headers) as resp:
                listen_key = (await resp.json())["listenKey"]
        except Exception as e:
            print(f"[UDS] Failed to get listenKey: {e}")
            return

    url = f"wss://stream.binance.us:9443/ws/{listen_key}"
    try:
        async with websockets.connect(url, extra_headers=headers) as ws:
            print("[UDS] User Data Stream ACTIVE")
            async for message in ws:
                data = orjson.loads(message)
                channel = f"uds:binance_us:{data.get('e', 'unknown')}"
                await rclient.publish(channel, ENCODER.encode(data))
    except Exception as e:
        print(f"[UDS] Disconnected: {e}")

async def run_elite():
    symbols = await resolve_symbols()
    streams = []
    for s in symbols:
        streams.append(f"{s}@depth20@100ms")
        streams.append(f"{s}@trade")

    chunk_size = 150
    chunks = [streams[i:i + chunk_size] for i in range(0, len(streams), chunk_size)]
    tasks = [handle_connection(chunk) for chunk in chunks]
    tasks.append(user_data_stream())
    print(f"[Elite] Starting {len(tasks)} tasks â†’ {len(symbols)} symbols")
    await asyncio.gather(*tasks)

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€ REQUIRED FOR __init__.py â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
class BinanceUsGateway:
    @staticmethod
    async def start():
        await run_elite()

if __name__ == "__main__":
    asyncio.run(BinanceUsGateway.start())
