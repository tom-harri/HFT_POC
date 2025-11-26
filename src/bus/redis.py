# src/bus/redis.py
import redis
import msgpack

# Connect to your Docker Redis (running on 127.0.0.1:6379)
r = redis.Redis(host='localhost', port=6379, db=0, decode_responses=False)

def publish(channel: str, data: dict | list | bytes):
    """
    Publish data to Redis.
    Automatically msgpack-serializes dicts/lists.
    """
    if not isinstance(data, bytes):
        data = msgpack.packb(data, use_bin_type=True)
    r.publish(channel, data)

# Optional: for debugging
def ping():
    try:
        r.ping()
        print("[Redis] Connected and ready")
    except:
        print("[Redis] NOT CONNECTED — is Docker Redis running?")