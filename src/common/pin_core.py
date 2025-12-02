import os, psutil
def pin_to_core(n):
    psutil.Process(os.getpid()).cpu_affinity([n])
    print(f"Pinned PID {os.getpid()} → core {n}")
