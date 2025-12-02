# src/bus/redis.py
import redis.asyncio as redis

# Global Redis client — used by gateway, book_builder, strategies, etc.
rclient = redis.Redis(
    host="localhost",
    port=6379,
    db=0,
    decode_responses=False,   # we use msgspec/msgpack → keep as bytes
)

__all__ = ["rclient"]