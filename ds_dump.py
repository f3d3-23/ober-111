import json
import sys
import time
from typing import Dict, Any
import requests

DEXSCREENER_API_PAIRS = "https://api.dexscreener.com/latest/dex/pairs"
DEXSCREENER_API_SEARCH = "https://api.dexscreener.com/latest/dex/search"
DEXSCREENER_API_LISTINGS = "https://api.dexscreener.com/latest/dex/listings"
HEADERS = {"Accept": "application/json", "User-Agent": "Mozilla/5.0"}

def fetch(url: str, params: Dict[str, Any] | None = None) -> None:
    print(f"\n[GET] {url} params={params or {}}")
    t0 = time.perf_counter()
    r = requests.get(url, headers=HEADERS, params=params, timeout=30)
    dt = (time.perf_counter() - t0) * 1000
    print(f"[HTTP] {r.status_code} in {dt:.1f}ms")
    try:
        data = r.json()
        print(json.dumps(data, indent=2))
    except Exception:
        print(r.text[:2000])

def main():
    limit = "100"
    # 1) Pairs pumpswap
    fetch(f"{DEXSCREENER_API_PAIRS}/solana", {"dexId": "pumpswap", "limit": limit})
    # 2) Pairs pump
    fetch(f"{DEXSCREENER_API_PAIRS}/solana", {"dexId": "pump", "limit": limit})
    # 3) Listings pumpswap
    fetch(DEXSCREENER_API_LISTINGS, {"chainId": "solana", "dexId": "pumpswap", "limit": limit})
    # 4) Search "pumpswap solana"
    fetch(DEXSCREENER_API_SEARCH, {"q": "pumpswap solana", "limit": limit})

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)