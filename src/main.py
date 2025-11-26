# main.py
import asyncio
from src.gateway.binance_us.gateway import BinanceUsBroker

broker = BinanceUsBroker()

@broker.on("book_update")
async def on_book(data):
    symbol = data["symbol"]
    best_bid = data["bids"][0][0] if data["bids"] else None
    best_ask = data["asks"][0][0] if data["asks"] else None
    print(f"{symbol} | {best_bid} ↔ {best_ask}")

@broker.on("order_update")
async def on_fill(order):
    if order["X"] == "FILLED":
        print(f"FILLED {order['s']} {order['S']} {order['l']} @ {order['L']}")

async def main():
    broker.start()
    await asyncio.sleep(3600)  # run forever

if __name__ == "__main__":
    asyncio.run(main())