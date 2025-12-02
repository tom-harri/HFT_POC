import sys; from pathlib import Path; sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

# src/gateway/binance_us/info.py
import sys
from pathlib import Path
project_root = Path(__file__).resolve().parent.parent.parent.parent
sys.path.insert(0, str(project_root))

import urllib.parse
import hashlib
import hmac
import requests
import time
from typing import Dict, Any
from functools import lru_cache
from dotenv import load_dotenv
import os

load_dotenv()

# Replace the dead ApiKeyManager with env vars
API_KEY = os.getenv("BINANCE_US_API_KEY", "dummy")
API_SECRET = os.getenv("BINANCE_US_SECRET_KEY", "dummy")

class FakeApi:
    @property
    def creds(self):
        class Creds:
            api_key = API_KEY
            secret_key = API_SECRET
        return Creds()

api = FakeApi()  # This keeps all your existing code working

_MASTER_INFO = None
_LAST_UPDATED = 0
CACHE_TTL = 3600

def _refresh_master_info() -> Dict[str, Dict[str, Any]]:
    global _MASTER_INFO, _LAST_UPDATED
    raw = requests.get('https://api.binance.us/api/v3/exchangeInfo', timeout=10).json()
    flattened = flatten_exchange_info(raw)
    
    fees = get_fees() or {}
    for symbol, info in flattened.items():
        fee_info = fees.get(symbol, {})
        info['maker_fee'] = fee_info.get('maker')
        info['taker_fee'] = fee_info.get('taker')
    
    _MASTER_INFO = dict(sorted(flattened.items()))
    _LAST_UPDATED = time.time()
    return _MASTER_INFO

@lru_cache(maxsize=1)
def get_master_exchange_info(force_refresh: bool = False) -> Dict[str, Dict[str, Any]]:
    global _LAST_UPDATED
    if force_refresh or _MASTER_INFO is None or (time.time() - _LAST_UPDATED) > CACHE_TTL:
        return _refresh_master_info()
    return _MASTER_INFO

def get_binanceus_signature(data):
    secret = api.creds.secret_key
    message = urllib.parse.urlencode(data).encode()
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()

def get_fees():
    timestamp = int(time.time() * 1000)
    params = {'timestamp': timestamp}
    params['signature'] = get_binanceus_signature(params)
    
    headers = {'X-MBX-APIKEY': api.creds.api_key}
    try:
        resp = requests.get(
            'https://api.binance.us/sapi/v1/asset/query/trading-fee',
            params=params, headers=headers, timeout=10
        )
        resp.raise_for_status()
        data = resp.json()
        return {item['symbol']: {
            'maker': float(item['makerCommission']),
            'taker': float(item['takerCommission'])
        } for item in data}
    except Exception as e:
        print(f"[Binance.US] Fee fetch failed: {e}")
        return {}

def flatten_exchange_info(raw_info: dict = None) -> Dict[str, Dict[str, Any]]:
    if raw_info is None:
        raw_info = requests.get('https://api.binance.us/api/v3/exchangeInfo', timeout=10).json()

    flattened = {}
    for s in raw_info.get('symbols', []):
        if s.get('status') != 'TRADING':
            continue
        symbol = s['symbol']
        filters = {f['filterType']: f for f in s['filters']}
        info = {
            'symbol': symbol,
            'baseAsset': s['baseAsset'],
            'quoteAsset': s['quoteAsset'],
            'basePrecision': s['baseAssetPrecision'],
            'quotePrecision': s['quotePrecision'],
            'status': s['status'],
            'tickSize': filters.get('PRICE_FILTER', {}).get('tickSize', '0').rstrip('0').rstrip('.') or '0',
            'minQty': filters.get('LOT_SIZE', {}).get('minQty', '0').rstrip('0').rstrip('.') or '0',
            'stepSize': filters.get('LOT_SIZE', {}).get('stepSize', '0').rstrip('0').rstrip('.') or '0',
            'minNotional': filters.get('MIN_NOTIONAL', {}).get('minNotional', '0'),
        }
        flattened[symbol] = info
    return flattened

def get_tradable_symbols() -> list[str]:
    return [s for s, info in get_master_exchange_info().items() if info['status'] == 'TRADING']

__all__ = [
    "get_master_exchange_info",
    "get_tradable_symbols",
    "get_fees",
    "get_binanceus_signature",
]
