# src/book/metrics.py
import asyncio
import msgpack
import redis
from decimal import Decimal
from collections import defaultdict
import time

r = redis.Redis(host='localhost', port=6379, db=0, decode_responses=False)
pubsub = r.pubsub()
pubsub.psubscribe("raw:binance_us:btcusdt@depth@100ms")   # ← exact channel

books = defaultdict(lambda: {"bids": {}, "asks": {}})

def apply(data: dict):
    for side, updates in [('b', data.get('b', [])), ('a', data.get('a', []))]:
        target = books["BTCUSDT"]["bids"] if side == 'b' else books["BTCUSDT"]["asks"]
        for p_str, q_str in updates:
            p, q = Decimal(p_str), Decimal(q_str)
            if q == 0:
                target.pop(p, None)
            else:
                target[p] = q

async def run():
    print("BINANCE.US BTCUSDT METRICS — LIVE AND PRINTING")
    last_print = 0

    for msg in pubsub.listen():
        if msg['type'] != 'message':
            continue
        try:
            # THIS IS THE ONLY CHANGE — direct payload, no .get('data')
            data = msgpack.unpackb(msg['data'], raw=False)

            if data.get('e') != 'depthUpdate' or data.get('s') != 'BTCUSDT':
                continue

            apply(data)

            best_bid = max(books["BTCUSDT"]["bids"].keys(), default=Decimal('0'))
            best_ask = min(books["BTCUSDT"]["asks"].keys(), default=Decimal('999999'))
            mid = (best_bid + best_ask) / 2

            # Micro-price
            total_qty = sum(books["BTCUSDT"]["bids"].values()) + sum(books["BTCUSDT"]["asks"].values())
            if total_qty == 0:
                continue
            mp = (sum(p*q for p,q in books["BTCUSDT"]["bids"].items()) +
                  sum(p*q for p,q in books["BTCUSDT"]["asks"].items())) / total_qty

            mpd_bps = float((mp - mid) / mid * 10000)

            now = time.time()
            if now - last_print > 0.4:   # print ~2-3 times/sec
                print(f"BTC │ {float(best_bid):,.2f} × {float(best_ask):,.2f} │ "
                      f"MP {float(mp):.2f} │ MPD {mpd_bps:+6.2f}bps │ "
                      f"Spread {(best_ask - best_bid):.2f}")
                last_print = now

        except Exception as e:
            pass  # silent on bad message

if __name__ == "__main__":
    asyncio.run(run())