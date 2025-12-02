import sys; from pathlib import Path; sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

# src/book_builder/main.py
import asyncio
import msgspec
import redis.asyncio as redis
from collections import defaultdict
from src.common.pin_core import pin_to_core
from src.common.ns_clock import ns_now

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
# Core pinning â€” locks this process to core 8 (pure CPU, zero jitter)
pin_to_core(8)

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
# Config
SYMBOLS = ["BTCUSDT", "ETHUSDT"]          # Add more as needed
DEPTH_LEVELS = 20
BID = 0
ASK = 1

# In-memory L2 books: symbol â†’ (bids_list, asks_list)
# Each level is a tuple: (price: float, size: float)
books = {
    sym: (
        [(0.0, 0.0)] * DEPTH_LEVELS,   # bids
        [(0.0, 0.0)] * DEPTH_LEVELS    # asks
    )
    for sym in SYMBOLS
}

# Fast price â†’ index lookup: "BTC/USDT:bid" â†’ {price: index}
price_to_idx = defaultdict(dict)  # key = f"{symbol}:{side_str}"

# Redis connection + pubsub
r = redis.Redis(host="localhost", port=6379, db=0, decode_responses=False)
pub = r.pubsub()
ENCODER = msgspec.msgpack.Encoder()
DECODER = msgspec.msgpack.Decoder()

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
async def apply_update(symbol: str, side: int, price: float, size: float):
    """Apply a single price level update â€” O(1) with fixed depth"""
    levels = books[symbol][side]
    map_key = f"{symbol}:{'bid' if side == BID else 'ask'}"
    idx_map = price_to_idx[map_key]

    if size == 0.0:
        # Remove level
        if price in idx_map:
            idx = idx_map.pop(price)
            # Shift everything above down
            for i in range(idx, DEPTH_LEVELS - 1):
                next_price, next_size = levels[i + 1]
                levels[i] = (next_price, next_size)
                if next_size > 0:
                    idx_map[next_price] = i
            levels[-1] = (0.0, 0.0)
    else:
        # Update or insert
        if price in idx_map:
            idx = idx_map[price]
            levels[idx] = (price, size)
        else:
            # Find correct sorted position
            inserted = False
            for i in range(DEPTH_LEVELS):
                p, s = levels[i]
                if s == 0.0 or (side == BID and price > p) or (side == ASK and price < p):
                    # Shift tail down
                    for j in range(DEPTH_LEVELS - 1, i, -1):
                        prev_p, prev_s = levels[j - 1]
                        levels[j] = (prev_p, prev_s)
                        if prev_s > 0:
                            idx_map[prev_p] = j
                    levels[i] = (price, size)
                    idx_map[price] = i
                    inserted = True
                    break
            # If book not full, append to first zero slot
            if not inserted:
                for i in range(DEPTH_LEVELS):
                    if levels[i][1] == 0.0:
                        levels[i] = (price, size)
                        idx_map[price] = i
                        break

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
async def handle_depth_update(channel: str, data: bytes):
    payload = DECODER.decode(data)
    symbol = channel.split(":")[2]          # e.g. BTC/USDT
    if symbol not in SYMBOLS:
        return

    # Apply all bid updates
    for price_str, size_str in payload.get("b", []):
        await apply_update(symbol, BID, float(price_str), float(size_str))
    # Apply all ask updates
    for price_str, size_str in payload.get("a", []):
        await apply_update(symbol, ASK, float(price_str), float(size_str))

    # Publish full book snapshot
    bid_levels = [list(lvl) for lvl in books[symbol][BID] if lvl[1] > 0]
    ask_levels = [list(lvl) for lvl in books[symbol][ASK] if lvl[1] > 0]

    mid = 0.0
    if bid_levels and ask_levels:
        mid = (bid_levels[0][0] + ask_levels[0][0]) / 2.0

    book_msg = {
        "ts": ns_now(),
        "symbol": symbol,
        "bids": bid_levels,
        "asks": ask_levels,
        "mid": mid
    }
    await r.publish(f"l2_book:{symbol}", ENCODER.encode(book_msg))

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
async def book_builder():
    print(f"Book Builder online â†’ core 8 â†’ {len(SYMBOLS)} symbols")

    # Subscribe to exact channels your gateway publishes
    patterns = []
    for sym in SYMBOLS:
        patterns.append(f"raw:binance_us:{sym}:depth20@100ms")
        patterns.append(f"raw:binance_us:{sym}:depth")   # fallback

    await pub.psubscribe(*patterns)
    print(f"Subscribed to â†’ {patterns}")

    async for message in pub.listen():
        msg_type = message.get("type")
        if msg_type not in ("pmessage", "message"):
            continue

        channel_bytes = message.get("channel")
        if isinstance(channel_bytes, bytes):
            channel = channel_bytes.decode()
        else:
            channel = channel_bytes

        if "depth" in channel and any(sym in channel for sym in SYMBOLS):
            await handle_depth_update(channel, message["data"])

# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
if __name__ == "__main__":
    asyncio.run(book_builder())
