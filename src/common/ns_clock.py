import time
from typing import Callable

if hasattr(time, "perf_counter_ns"):
    ns_now: Callable[[], int] = time.perf_counter_ns
elif hasattr(time, "time_ns"):
    ns_now = time.time_ns
else:
    ns_now = lambda: int(time.perf_counter() * 1_000_000_000)

__all__ = ["ns_now"]
