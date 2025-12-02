import sys; from pathlib import Path; sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

# src/gateway/base.py
from abc import ABC
import asyncio

class BaseGateway(ABC):
    def __init__(self, name: str):
        self.name = name
        self.api_key = ""      # set from config later
        self.api_secret = ""

    async def run(self):
        raise NotImplementedError
