import os
import asyncio
import json
import time
import base64
from pathlib import Path
from typing import List, Dict, Any, Tuple

import aiohttp
from telegram import Bot
from solders.keypair import Keypair
from solders.transaction import VersionedTransaction
from solders.system_program import TransferParams, transfer  # noqa
from solders.pubkey import Pubkey as PublicKey  # noqa
from solana.rpc.types import TxOpts  # noqa

# ------------------- CONFIG -------------------
DEXSCREENER_API_PAIRS = "https://api.dexscreener.com/latest/dex/pairs"
DEXSCREENER_API_SEARCH = "https://api.dexscreener.com/latest/dex/search"
DEXSCREENER_API_LISTINGS = "https://api.dexscreener.com/latest/dex/listings"
DEX_HTTP_HEADERS = {"Accept": "application/json", "User-Agent": "Mozilla/5.0"}

SOURCES: List[Tuple[str, str]] = [
    ("solana", "pump"),  # Pump.fun
]
WSOL_ADDRESS = "So11111111111111111111111111111111111111112"

MIN_VOLUME_USD = float(os.getenv("MIN_VOLUME_USD", "100"))
MAX_MARKETCAP_USD = float(os.getenv("MAX_MARKETCAP_USD", "1"))
MIN_LIQUIDITY_USD = float(os.getenv("MIN_LIQUIDITY_USD", "0"))
SCAN_INTERVAL = 60
SEEN_DB = Path("seen_tokens.json")
MAX_PAIR_AGE_MINUTES = int(os.getenv("MAX_PAIR_AGE_MINUTES", "240"))
DISCOVERY_MAX_AGE_MINUTES = float(os.getenv("DISCOVERY_MAX_AGE_MINUTES", "0"))  # 0 = disabilitato (usa solo MAX_PAIR_AGE)

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
SOLANA_KEYPAIR_PATH = os.getenv("SOLANA_KEYPAIR_PATH")
SOLANA_RPC = os.getenv("SOLANA_RPC") or "https://api.mainnet-beta.solana.com"

# Jupiter
JUPITER_BASE_URL = os.getenv("JUPITER_BASE_URL", "https://quote-api.jup.ag")
JUPITER_SLIPPAGE_BPS = int(os.getenv("JUPITER_SLIPPAGE_BPS", "100"))  # 1%
JUPITER_MAX_RETRIES = int(os.getenv("JUPITER_MAX_RETRIES", "3"))
JUPITER_PRIORITY_FEE_MICROLAMPORTS = int(os.getenv("JUPITER_PRIORITY_FEE_MICROLAMPORTS", "0"))
TELEGRAM_TIMEOUT_SECONDS = int(os.getenv("TELEGRAM_TIMEOUT_SECONDS", "15"))
AUTO_BUY_SOL_AMOUNT = float(os.getenv("AUTO_BUY_SOL_AMOUNT", "0"))
ENABLE_TELEGRAM = os.getenv("ENABLE_TELEGRAM", "1").strip().lower() in ("1", "true", "yes", "on")
ENABLE_AUTOBUY = os.getenv("ENABLE_AUTOBUY", "0").strip().lower() in ("1", "true", "yes", "on")
ENABLE_HTTP_LOG = os.getenv("ENABLE_HTTP_LOG", "0").strip().lower() in ("1", "true", "yes", "on")
HTTP_LOG_BODY = os.getenv("HTTP_LOG_BODY", "0").strip().lower() in ("1", "true", "yes", "on")
HTTP_LOG_MAX = int(os.getenv("HTTP_LOG_MAX", "800"))
ENABLE_DISCOVERY_DEBUG = os.getenv("ENABLE_DISCOVERY_DEBUG", "0").strip().lower() in ("1", "true", "yes", "on")
ENABLE_BITQUERY = os.getenv("ENABLE_BITQUERY", "0").strip().lower() in ("1", "true", "yes", "on")
BITQUERY_API_URL = os.getenv("BITQUERY_API_URL", "https://graphql.bitquery.io")
BITQUERY_API_KEY = os.getenv("BITQUERY_API_KEY", "").strip().strip("'\"")
BITQUERY_BEARER = os.getenv("BITQUERY_BEARER", "").strip().strip("'\"")  # token Bearer senza apici
BITQUERY_AUTH_MODE = os.getenv("BITQUERY_AUTH_MODE", "auto").strip().lower()  # auto | api_key | bearer
BITQUERY_MAX_AGE_MINUTES = int(os.getenv("BITQUERY_MAX_AGE_MINUTES", "10"))
BITQUERY_EXCHANGES = [s.strip() for s in os.getenv("BITQUERY_EXCHANGES", "pumpswap,pump").split(",") if s.strip()]
BITQUERY_DEBUG = os.getenv("BITQUERY_DEBUG", "0").strip().lower() in ("1", "true", "yes", "on")

# Se usi solo Bearer e non hai specificato un URL, passa allo streaming di default
if BITQUERY_AUTH_MODE == "bearer" and not os.getenv("BITQUERY_API_URL"):
    BITQUERY_API_URL = "https://streaming.bitquery.io/graphql"

# Portfolio & AutoSell
PORTFOLIO_DB = Path("portfolio.json")
ENABLE_AUTOSALE = os.getenv("ENABLE_AUTOSALE", "0").strip().lower() in ("1", "true", "yes", "on")
AUTO_SELL_CHECK_INTERVAL = int(os.getenv("AUTO_SELL_CHECK_INTERVAL", "60"))
# ---- Early / Age tuning ----
EARLY_MAX_AGE_MINUTES = float(os.getenv("EARLY_MAX_AGE_MINUTES", "15"))          # età considerata "nuova"
EARLY_MIN_VOLUME_USD = float(os.getenv("EARLY_MIN_VOLUME_USD", "0"))
EARLY_MIN_LIQUIDITY_USD = float(os.getenv("EARLY_MIN_LIQUIDITY_USD", "0"))
EARLY_BUY_SOL_AMOUNT = float(os.getenv("EARLY_BUY_SOL_AMOUNT", "0"))             # se >0 usa questo importo per token early
MAX_BUY_AGE_MINUTES = float(os.getenv("MAX_BUY_AGE_MINUTES", "180"))            # non compra oltre questa età

# PumpSwap (Pump Portal)
PUMP_TRADE_API = os.getenv("PUMP_TRADE_API", "https://pumpportal.fun/api/trade")
ENABLE_PUMPSWAP_DIRECT = os.getenv("ENABLE_PUMPSWAP_DIRECT", "0").strip().lower() in ("1", "true", "yes", "on")
PUMP_SLIPPAGE_BPS = int(os.getenv("PUMP_SLIPPAGE_BPS", "1500"))  # 15%
PUMP_PRIORITY_FEE_MICROLAMPORTS = int(os.getenv("PUMP_PRIORITY_FEE_MICROLAMPORTS", "0"))

PUMP_EQUIV_DEXIDS = {"pump", "pumpswap"}  # set ampliabile
SKIP_SEEN = os.getenv("SKIP_SEEN", "0").strip().lower() in ("1", "true", "yes", "on")
ACCEPT_ZERO_LIQ = os.getenv("ACCEPT_ZERO_LIQUIDITY", "0").strip().lower() in ("1", "true", "yes", "on")
LOG_RAW_PAIRS = os.getenv("LOG_RAW_PAIRS", "0").strip().lower() in ("1", "true", "yes", "on")

# ------------------- UTIL -------------------
def load_seen() -> set:
    if not SEEN_DB.exists():
        return set()
    try:
        return set(json.loads(SEEN_DB.read_text()))
    except Exception:
        return set()

def save_seen(seen: set):
    SEEN_DB.write_text(json.dumps(list(seen)))

def load_portfolio() -> Dict[str, Any]:
    if not PORTFOLIO_DB.exists():
        data = {"positions": {}}
        try:
            PORTFOLIO_DB.write_text(json.dumps(data, indent=2))
        except Exception:
            pass
        return data
    try:
        return json.loads(PORTFOLIO_DB.read_text())
    except Exception:
        return {"positions": {}}

def save_portfolio(p: Dict[str, Any]) -> None:
    PORTFOLIO_DB.write_text(json.dumps(p, indent=2))

def print_runtime_config() -> None:
    sources = ", ".join(f"{c}/{d}" for c, d in SOURCES)
    cap_str = "DISABLED" if MAX_MARKETCAP_USD <= 0 else f"${MAX_MARKETCAP_USD:,.0f}"
    print("[Sources]", sources)
    print(
        "[Filters] "
        f"MIN_VOLUME_USD=${MIN_VOLUME_USD:,.0f} | "
        f"MIN_LIQUIDITY_USD=${MIN_LIQUIDITY_USD:,.0f} | "
        f"MAX_MARKETCAP_USD={cap_str} | "
        f"MAX_PAIR_AGE_MINUTES={MAX_PAIR_AGE_MINUTES}"
    )
    http_body = " +body" if ENABLE_HTTP_LOG and HTTP_LOG_BODY else ""
    print(
        "[Flags] "
        f"DiscoveryDebug={'ON' if ENABLE_DISCOVERY_DEBUG else 'OFF'} | "
        f"HTTPLog={'ON' if ENABLE_HTTP_LOG else 'OFF'}{http_body}"
    )
    print(
        "[Auto] "
        f"AutoBuy={'ON' if ENABLE_AUTOBUY else 'OFF'} (SOL={AUTO_BUY_SOL_AMOUNT}) | "
        f"AutoSale={'ON' if ENABLE_AUTOSALE else 'OFF'} (interval={AUTO_SELL_CHECK_INTERVAL}s)"
    )
    print(
        "[Early] "
        f"EARLY_MAX_AGE_MIN={EARLY_MAX_AGE_MINUTES} | "
        f"EARLY_BUY_SOL_AMOUNT={EARLY_BUY_SOL_AMOUNT} | "
        f"MAX_BUY_AGE_MINUTES={MAX_BUY_AGE_MINUTES}"
    )
    if DISCOVERY_MAX_AGE_MINUTES > 0:
        print(f"[DiscoveryAge] DISCOVERY_MAX_AGE_MINUTES={DISCOVERY_MAX_AGE_MINUTES}")
    print(f"[Timing] SCAN_INTERVAL={SCAN_INTERVAL}s")

def compute_token_price_usd_from_pair(pair: Dict[str, Any], token_mint: str) -> float:
    try:
        base = (pair.get("baseToken") or {})
        quote = (pair.get("quoteToken") or {})
        price_usd_base = float(pair.get("priceUsd") or 0)
        price_native = float(pair.get("priceNative") or 0)
        if (base.get("address") or "").lower() == (token_mint or "").lower():
            return price_usd_base
        if (quote.get("address") or "").lower() == (token_mint or "").lower():
            if price_usd_base > 0 and price_native > 0:
                return price_usd_base / price_native
        return 0.0
    except Exception:
        return 0.0

def _truncate(s: str, limit: int) -> str:
    return s if len(s) <= limit else s[:limit] + "...(truncated)"

def _log_api_request(method: str, url: str, params: Dict[str, Any] | None = None, json_body: Any | None = None):
    if not ENABLE_HTTP_LOG:
        return
    line = f"[HTTP] -> {method} {url}"
    if params:
        line += f" params={params}"
    print(line)
    if HTTP_LOG_BODY and json_body is not None:
        try:
            print(_truncate(json.dumps(json_body) if not isinstance(json_body, str) else json_body, HTTP_LOG_MAX))
        except Exception:
            print("<body logging error>")

def _log_api_response(method: str, url: str, status: int, ms: float, body: str | None = None):
    if not ENABLE_HTTP_LOG:
        return
    print(f"[HTTP] <- {method} {url} [{status}] in {ms:.1f}ms")
    if HTTP_LOG_BODY and body is not None:
        print(_truncate(body, HTTP_LOG_MAX))

bot = Bot(token=TELEGRAM_TOKEN) if TELEGRAM_TOKEN else None

async def send_telegram_message(text: str):
    if not ENABLE_TELEGRAM:
        print("[Telegram] Disabilitato. Messaggio non inviato:\n", text)
        return
    if not bot or not TELEGRAM_CHAT_ID:
        print("Telegram non configurato. Messaggio:\n", text)
        return
    try:
        print("[Telegram] Invio messaggio...")
        await asyncio.wait_for(
            bot.send_message(chat_id=TELEGRAM_CHAT_ID, text=text, disable_web_page_preview=True),
            timeout=TELEGRAM_TIMEOUT_SECONDS,
        )
        print("[Telegram] Messaggio inviato.")
    except asyncio.TimeoutError:
        print(f"[Telegram] Timeout dopo {TELEGRAM_TIMEOUT_SECONDS}s. Messaggio:\n{text}")
    except Exception as e:
        print(f"Errore invio Telegram: {e}\nMessaggio:\n{text}")

# ------------------- DEXSCREENER FETCH -------------------
async def _fetch_pairs_via_search_only(session: aiohttp.ClientSession, chain: str, dex: str) -> List[Dict[str, Any]]:
    async def do_search(q: str) -> List[Dict[str, Any]]:
        s_url = DEXSCREENER_API_SEARCH
        s_params = {"q": q, "limit": "100"}
        _log_api_request("GET", s_url, params=s_params)
        t1 = time.perf_counter()
        async with session.get(s_url, params=s_params, headers=DEX_HTTP_HEADERS, timeout=30) as s_resp:
            txt = await s_resp.text()
            _log_api_response("GET", s_url, s_resp.status, (time.perf_counter() - t1) * 1000, body=txt)
            if s_resp.status != 200:
                return []
            try:
                s_data = json.loads(txt)
            except Exception:
                return []
            s_pairs = s_data.get("pairs") if isinstance(s_data, dict) else []
            return s_pairs if isinstance(s_pairs, list) else []
    queries = [f"{dex} solana", f"{dex} SOL", "pump solana", "pump SOL", "solana"]
    seen_ids = set()
    merged: List[Dict[str, Any]] = []
    for q in queries:
        res = await do_search(q)
        if LOG_RAW_PAIRS and res:
            print(f"[RAW] query='{q}' got={len(res)} firstNames={[ (p.get('baseToken') or {}).get('symbol') for p in res[:3] ]}")
        for p in res:
            pid = p.get("pairAddress") or p.get("id") or p.get("url")
            if not pid or pid in seen_ids:
                continue
            seen_ids.add(pid)
            merged.append(p)
    if LOG_RAW_PAIRS:
        dexids = sorted({(p.get("dexId") or '').lower() for p in merged})
        print(f"[RAW] merged={len(merged)} dexIds={dexids}")
    # accetta dex equivalenti per pump
    target_dex_lower = dex.lower()
    filtered = [
        p for p in merged
        if (p.get("chainId") or "").lower() == chain.lower()
        and (
            (p.get("dexId") or "").lower() == target_dex_lower
            or ((p.get("dexId") or "").lower() in PUMP_EQUIV_DEXIDS and target_dex_lower in PUMP_EQUIV_DEXIDS)
        )
        and is_sol_pair(p)
    ]
    if ENABLE_DISCOVERY_DEBUG:
        print(f"[Discovery/SearchOnly] {chain}/{dex}: merged={len(merged)} filtered={len(filtered)}")
    filtered.sort(key=lambda p: p.get("pairCreatedAt") or 0, reverse=True)
    return filtered

async def fetch_pairs(session: aiohttp.ClientSession, chain: str, dex: str) -> List[Dict[str, Any]]:
    if dex.lower() == "pump":
        return await _fetch_pairs_via_search_only(session, chain, dex)

    # listings
    url = DEXSCREENER_API_LISTINGS
    params = {"chainId": chain, "dexId": dex, "limit": "100"}
    _log_api_request("GET", url, params=params)
    t0 = time.perf_counter()
    try:
        async with session.get(url, params=params, headers=DEX_HTTP_HEADERS, timeout=30) as resp:
            txt = await resp.text()
            _log_api_response("GET", url, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
            if resp.status == 200:
                try:
                    data = json.loads(txt)
                except Exception:
                    data = {}
                pairs = data.get("pairs") if isinstance(data, dict) else []
                if isinstance(pairs, list) and pairs:
                    filtered = [p for p in pairs if (p.get("chainId") or "").lower() == chain.lower() and is_sol_pair(p)]
                    filtered.sort(key=lambda p: p.get("pairCreatedAt") or 0, reverse=True)
                    if filtered:
                        if ENABLE_DISCOVERY_DEBUG:
                            print(f"[Discovery/Listings] {chain}/{dex}: {len(filtered)} coppie")
                        return filtered
            else:
                print(f"[FetchPairs] listings errore {resp.status} per {chain}/{dex}")
    except Exception as e:
        print(f"Exception fetch_pairs {chain}/{dex} (listings): {e}")

    # pairs
    url = f"{DEXSCREENER_API_PAIRS}/{chain}"
    params = {"dexId": dex, "limit": "100"}
    _log_api_request("GET", url, params=params)
    t0 = time.perf_counter()
    try:
        async with session.get(url, params=params, headers=DEX_HTTP_HEADERS, timeout=30) as resp:
            txt = await resp.text()
            _log_api_response("GET", url, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
            if resp.status == 200:
                try:
                    data = json.loads(txt)
                except Exception:
                    data = {}
                pairs = data.get("pairs") if isinstance(data, dict) else []
                if isinstance(pairs, list) and pairs:
                    filtered = [p for p in pairs if (p.get("chainId") or "").lower() == chain.lower() and is_sol_pair(p)]
                    filtered.sort(key=lambda p: p.get("pairCreatedAt") or 0, reverse=True)
                    if filtered:
                        if ENABLE_DISCOVERY_DEBUG:
                            print(f"[Discovery/Pairs] {chain}/{dex}: {len(filtered)} coppie")
                        return filtered
            else:
                print(f"[FetchPairs] pairs errore {resp.status} per {chain}/{dex}")
    except Exception as e:
        print(f"Exception fetch_pairs {chain}/{dex} (pairs): {e}")

    # fallback search
    return await _fetch_pairs_via_search_only(session, chain, dex)

def is_sol_token(token: Dict[str, Any]) -> bool:
    addr = (token.get("address") or "").lower()
    sym = (token.get("symbol") or "").upper()
    return addr == WSOL_ADDRESS.lower() or sym == "SOL"

def is_sol_pair(pair: Dict[str, Any]) -> bool:
    base = pair.get("baseToken") or {}
    quote = pair.get("quoteToken") or {}
    return is_sol_token(base) or is_sol_token(quote)

def is_token_interesting(pair: Dict[str, Any]) -> bool:
    try:
        if (pair.get("chainId") or "").lower() != "solana":
            if ENABLE_DISCOVERY_DEBUG:
                print("[Skip] chainId != solana")
            return False
        if not is_sol_pair(pair):
            if ENABLE_DISCOVERY_DEBUG:
                print("[Skip] non è coppia con SOL")
            return False
        created_ms = int(pair.get("pairCreatedAt") or 0)
        if created_ms <= 0:
            created_ms = int(time.time() * 1000)
        age_min = max(0, (time.time() * 1000 - created_ms) / 60000.0)
        # Filtro discovery più stretto (se impostato)
        if DISCOVERY_MAX_AGE_MINUTES > 0 and age_min > DISCOVERY_MAX_AGE_MINUTES:
            if ENABLE_DISCOVERY_DEBUG:
                print(f"[Skip] age {age_min:.2f}m > DISCOVERY_MAX_AGE_MINUTES={DISCOVERY_MAX_AGE_MINUTES}")
            return False
        if MAX_PAIR_AGE_MINUTES > 0 and age_min > MAX_PAIR_AGE_MINUTES:
            if ENABLE_DISCOVERY_DEBUG:
                print(f"[Skip] troppo vecchia: {age_min:.1f} min > {MAX_PAIR_AGE_MINUTES}")
            return False
        volume_usd = float((pair.get("volume") or {}).get("h24") or 0)
        market_cap = float(pair.get("marketCap") or pair.get("fdv") or 0)
        liquidity = float((pair.get("liquidity") or {}).get("usd") or 0)
        # Modalità "early": rilassa i filtri volume/liquidity
        if age_min <= EARLY_MAX_AGE_MINUTES:
            return True
        if volume_usd < MIN_VOLUME_USD:
            if ENABLE_DISCOVERY_DEBUG:
                print(f"[Skip] volume basso: {volume_usd} < {MIN_VOLUME_USD}")
            return False
        if MAX_MARKETCAP_USD > 0 and market_cap > MAX_MARKETCAP_USD:
            if ENABLE_DISCOVERY_DEBUG:
                print(f"[Skip] marketcap alta: {market_cap} > {MAX_MARKETCAP_USD}")
            return False
        if liquidity < MIN_LIQUIDITY_USD and not (ACCEPT_ZERO_LIQ and liquidity == 0):
            if ENABLE_DISCOVERY_DEBUG:
                print(f"[Skip] liquidità bassa: {liquidity} < {MIN_LIQUIDITY_USD}")
            return False
        return True
    except Exception as e:
        print(f"is_token_interesting error: {e}")
        return False

def format_token_message(pair: Dict[str, Any]) -> str:
    base = pair.get("baseToken", {}) or {}
    quote = pair.get("quoteToken", {}) or {}
    name = base.get("name") or base.get("symbol")
    symbol = base.get("symbol")
    url = pair.get("url")
    price_usd = pair.get("priceUsd")
    liquidity = (pair.get("liquidity") or {}).get("usd")
    volume = (pair.get("volume") or {}).get("h24")
    dex_id = pair.get("dexId")
    pair_side = f"{base.get('symbol')} / {quote.get('symbol')}"
    return (
        "🚀 Nuovo token interessante su Solana\n\n"
        f"🔹 Coppia: {pair_side} | DEX: {dex_id}\n"
        f"🔹 Token: {name} ({symbol})\n"
        f"📊 Prezzo USD: {price_usd}\n"
        f"💧 Liquidità: ${liquidity}\n"
        f"📈 Volume 24h: ${volume}\n"
        f"🔗 DexScreener: {url}"
    )

# ------------------- WALLET BASE -------------------
async def load_keypair_from_file(path: str) -> Keypair:
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError("Keypair file non trovato: " + path)
    arr = json.loads(p.read_text())
    return Keypair.from_bytes(bytes(arr))

# ------------------- JUPITER -------------------
class JupiterError(Exception):
    pass

async def get_token_decimals_map(session: aiohttp.ClientSession) -> Dict[str, int]:
    url = "https://token.jup.ag/all"
    _log_api_request("GET", url)
    t0 = time.perf_counter()
    async with session.get(url, timeout=30) as resp:
        txt = await resp.text()
        _log_api_response("GET", url, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
        if resp.status != 200:
            raise JupiterError(f"Token list status {resp.status}")
        try:
            data = json.loads(txt)
        except Exception:
            return {}
        return {t["address"]: t.get("decimals", 0) for t in data if isinstance(t, dict) and "address" in t}

async def fetch_jupiter_quote(session: aiohttp.ClientSession, input_mint: str, output_mint: str, amount_in: int, slippage_bps: int, retries: int = 0) -> Dict[str, Any]:
    params = {
        "inputMint": input_mint,
        "outputMint": output_mint,
        "amount": str(amount_in),
        "slippageBps": str(slippage_bps),
        "swapMode": "ExactIn",
        "onlyDirectRoutes": "false",
        "asLegacyTransaction": "false",
    }
    url = f"{JUPITER_BASE_URL}/v6/quote"
    try:
        _log_api_request("GET", url, params=params)
        t0 = time.perf_counter()
        async with session.get(url, params=params, timeout=30) as resp:
            txt = await resp.text()
            _log_api_response("GET", url, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
            if resp.status != 200:
                raise JupiterError(f"Quote status {resp.status}: {txt}")
            data = json.loads(txt)
            if "routePlan" not in data:
                raise JupiterError(f"Quote senza routePlan: {data}")
            return data
    except Exception:
        if retries < JUPITER_MAX_RETRIES:
            await asyncio.sleep(0.5 * (retries + 1))
            return await fetch_jupiter_quote(session, input_mint, output_mint, amount_in, slippage_bps, retries + 1)
        raise

async def build_jupiter_swap_tx(session: aiohttp.ClientSession, quote: Dict[str, Any], user_pubkey: str, wrap_and_unwrap_sol: bool = True, priority_fee: int = 0) -> str:
    url = f"{JUPITER_BASE_URL}/v6/swap"
    payload = {
        "userPublicKey": user_pubkey,
        "quoteResponse": quote,
        "wrapAndUnwrapSol": wrap_and_unwrap_sol,
        "useSharedAccounts": False,
        "useTokenLedger": False,
        "asLegacyTransaction": False,
        "computeUnitPriceMicroLamports": priority_fee if priority_fee > 0 else None,
    }
    payload = {k: v for k, v in payload.items() if v is not None}
    _log_api_request("POST", url, json_body=payload)
    t0 = time.perf_counter()
    async with session.post(url, json=payload, timeout=60) as resp:
        txt = await resp.text()
        _log_api_response("POST", url, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
        if resp.status != 200:
            raise JupiterError(f"Swap build status {resp.status}: {txt}")
        data = json.loads(txt)
        if "swapTransaction" not in data:
            raise JupiterError(f"Risposta swap senza swapTransaction: {data}")
        return data["swapTransaction"]

async def sign_and_send_versioned_tx_over_http(session: aiohttp.ClientSession, rpc_url: str, kp: Keypair, b64_tx: str, max_retries: int = 3, confirm_timeout_s: int = 30) -> str:
    raw = base64.b64decode(b64_tx)
    tx = VersionedTransaction.from_bytes(raw)
    msg = tx.message
    signed_tx = VersionedTransaction(msg, [kp])
    wire_b64 = base64.b64encode(bytes(signed_tx)).decode()
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "sendTransaction",
        "params": [
            wire_b64,
            {
                "encoding": "base64",
                "skipPreflight": False,
                "maxRetries": max_retries,
                "preflightCommitment": "confirmed",
            },
        ],
    }
    _log_api_request("POST", rpc_url, json_body=payload)
    t0 = time.perf_counter()
    async with session.post(rpc_url, json=payload, timeout=60) as resp:
        txt = await resp.text()
        _log_api_response("POST", rpc_url, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
        data = json.loads(txt)
        if "error" in data:
            raise JupiterError(f"sendTransaction error: {data['error']}")
        signature = data.get("result")
        if not signature:
            raise JupiterError(f"sendTransaction risposta inattesa: {data}")
    start = time.time()
    while time.time() - start < confirm_timeout_s:
        chk = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignatureStatuses",
            "params": [[signature], {"searchTransactionHistory": True}],
        }
        _log_api_request("POST", rpc_url, json_body=chk)
        t1 = time.perf_counter()
        async with session.post(rpc_url, json=chk, timeout=30) as r2:
            txt2 = await r2.text()
            _log_api_response("POST", rpc_url, r2.status, (time.perf_counter() - t1) * 1000, body=txt2)
            d2 = json.loads(txt2)
            v = (d2.get("result") or {}).get("value") or []
            st = v[0] if v else None
            if st and st.get("confirmationStatus") in ("confirmed", "finalized") and not st.get("err"):
                return signature
        await asyncio.sleep(1)
    return signature

async def buy_token_jupiter(pair: Dict[str, Any], amount_sol: float, decimals_map: Dict[str, int], session: aiohttp.ClientSession) -> Tuple[str, str, float, int]:
    if not SOLANA_KEYPAIR_PATH:
        raise RuntimeError("SOLANA_KEYPAIR_PATH non impostato.")
    kp = await load_keypair_from_file(SOLANA_KEYPAIR_PATH)
    base = pair.get("baseToken") or {}
    quote = pair.get("quoteToken") or {}
    def token_is_sol(t: Dict[str, Any]) -> bool:
        return is_sol_token(t)
    if token_is_sol(base) and token_is_sol(quote):
        raise JupiterError("Pair SOL/SOL anomalo.")
    if token_is_sol(quote):
        output_token = base
    elif token_is_sol(base):
        output_token = quote
    else:
        raise JupiterError("Coppia senza SOL.")
    output_mint = output_token.get("address")
    if not output_mint:
        raise JupiterError("Mint output mancante.")
    input_mint = WSOL_ADDRESS
    amount_in = int(amount_sol * 1_000_000_000)
    if output_mint not in decimals_map:
        print(f"[WARN] Decimals non trovati per {output_mint}, presumo 9")
        decimals_map[output_mint] = 9
    quote_json = await fetch_jupiter_quote(session, input_mint, output_mint, amount_in, JUPITER_SLIPPAGE_BPS)
    out_amount = quote_json.get("outAmount")
    other_amount = quote_json.get("otherAmountThreshold")
    print(f"[Jupiter] Quote ottenuta: outAmount={out_amount} minOut={other_amount}")
    swap_b64 = await build_jupiter_swap_tx(session, quote_json, str(kp.pubkey()), True, JUPITER_PRIORITY_FEE_MICROLAMPORTS)
    sig = await sign_and_send_versioned_tx_over_http(session, SOLANA_RPC, kp, swap_b64)
    print(f"[Jupiter] Swap inviato. Signature: {sig}")
    out_decimals = int(decimals_map.get(output_mint, 9))
    out_amount_units = int(quote_json.get("outAmount") or 0)
    out_amount_token = out_amount_units / (10 ** out_decimals) if out_decimals >= 0 else 0.0
    return sig, output_mint, out_amount_token, out_decimals

async def sell_token_jupiter(session: aiohttp.ClientSession, token_mint: str, amount_token: float, decimals_map: Dict[str, int]) -> str:
    if not SOLANA_KEYPAIR_PATH:
        raise RuntimeError("SOLANA_KEYPAIR_PATH non impostato.")
    kp = await load_keypair_from_file(SOLANA_KEYPAIR_PATH)
    dec = int(decimals_map.get(token_mint, 9))
    amount_in = int(amount_token * (10 ** dec))
    quote_json = await fetch_jupiter_quote(session, token_mint, WSOL_ADDRESS, amount_in, JUPITER_SLIPPAGE_BPS)
    swap_b64 = await build_jupiter_swap_tx(session, quote_json, str(kp.pubkey()), True, JUPITER_PRIORITY_FEE_MICROLAMPORTS)
    sig = await sign_and_send_versioned_tx_over_http(session, SOLANA_RPC, kp, swap_b64)
    print(f"[Jupiter] Sell inviato. Signature: {sig}")
    return sig

# ------------------- PumpSwap -------------------
async def build_pumpswap_trade_tx(
    session: aiohttp.ClientSession,
    action: str,
    mint: str,
    user_pubkey: str,
    amount_sol: float | None = None,
    amount_token: float | None = None,
    slippage_bps: int = 1500,
    priority_fee_micro_lamports: int = 0,
) -> str:
    if action not in ("buy", "sell"):
        raise ValueError("action deve essere 'buy' o 'sell'")
    if action == "buy" and not (amount_sol and amount_sol > 0):
        raise ValueError("amount_sol richiesto per buy")
    if action == "sell" and not (amount_token and amount_token > 0):
        raise ValueError("amount_token richiesto per sell")
    slip_percent = max(0.1, slippage_bps / 100.0)
    payload = {
        "publicKey": user_pubkey,
        "action": action,
        "mint": mint,
        "pool": "pump",
        "slippage": slip_percent,
        "priorityFee": priority_fee_micro_lamports,
    }
    if action == "buy":
        payload["denominatedInSol"] = True
        payload["amount"] = str(amount_sol)
    else:
        payload["denominatedInSol"] = False
        payload["amount"] = str(amount_token)
    _log_api_request("POST", PUMP_TRADE_API, json_body=payload)
    t0 = time.perf_counter()
    async with session.post(PUMP_TRADE_API, json=payload, timeout=45) as resp:
        txt = await resp.text()
        _log_api_response("POST", PUMP_TRADE_API, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
        if resp.status != 200:
            raise JupiterError(f"Pump trade status {resp.status}: {txt}")
        data = json.loads(txt)
        tx_b64 = data.get("transaction") or data.get("swapTransaction")
        if not tx_b64:
            raise JupiterError(f"Risposta Pump priva di transazione: {data}")
        return tx_b64

async def buy_token_pumpswap(session: aiohttp.ClientSession, pair: Dict[str, Any], amount_sol: float) -> Tuple[str, str, float, int]:
    if not SOLANA_KEYPAIR_PATH:
        raise RuntimeError("SOLANA_KEYPAIR_PATH non impostato.")
    kp = await load_keypair_from_file(SOLANA_KEYPAIR_PATH)
    base = pair.get("baseToken") or {}
    quote = pair.get("quoteToken") or {}
    if is_sol_token(base) and is_sol_token(quote):
        raise JupiterError("Pair SOL/SOL anomalo.")
    output = base if not is_sol_token(base) else quote if not is_sol_token(quote) else None
    if not output:
        raise JupiterError("Coppia senza token non-SOL.")
    mint = output.get("address")
    if not mint:
        raise JupiterError("Mint output mancante.")
    tx_b64 = await build_pumpswap_trade_tx(
        session=session,
        action="buy",
        mint=mint,
        user_pubkey=str(kp.pubkey()),
        amount_sol=amount_sol,
        slippage_bps=PUMP_SLIPPAGE_BPS,
        priority_fee_micro_lamports=PUMP_PRIORITY_FEE_MICROLAMPORTS,
    )
    sig = await sign_and_send_versioned_tx_over_http(session, SOLANA_RPC, kp, tx_b64)
    print(f"[PumpSwap] Buy inviato. Signature: {sig}")
    price_native = float(pair.get("priceNative") or 0)
    est_out = 0.0
    if price_native > 0:
        if (pair.get("baseToken") or {}).get("address") == mint and is_sol_token(pair.get("quoteToken") or {}):
            est_out = amount_sol / price_native
        elif (pair.get("quoteToken") or {}).get("address") == mint and is_sol_token(pair.get("baseToken") or {}):
            est_out = amount_sol * price_native
    return sig, mint, est_out, int(output.get("decimals") or 9)

async def sell_token_pumpswap(session: aiohttp.ClientSession, mint: str, amount_token: float) -> str:
    if not SOLANA_KEYPAIR_PATH:
        raise RuntimeError("SOLANA_KEYPAIR_PATH non impostato.")
    kp = await load_keypair_from_file(SOLANA_KEYPAIR_PATH)
    tx_b64 = await build_pumpswap_trade_tx(
        session=session,
        action="sell",
        mint=mint,
        user_pubkey=str(kp.pubkey()),
        amount_token=amount_token,
        slippage_bps=PUMP_SLIPPAGE_BPS,
        priority_fee_micro_lamports=PUMP_PRIORITY_FEE_MICROLAMPORTS,
    )
    sig = await sign_and_send_versioned_tx_over_http(session, SOLANA_RPC, kp, tx_b64)
    print(f"[PumpSwap] Sell inviato. Signature: {sig}")
    return sig

# ------------------- Support per autosell -------------------
async def get_pair_latest(session: aiohttp.ClientSession, chain: str, pair_address: str) -> Dict[str, Any] | None:
    url = f"{DEXSCREENER_API_PAIRS}/{chain}/{pair_address}"
    _log_api_request("GET", url)
    t0 = time.perf_counter()
    async with session.get(url, headers=DEX_HTTP_HEADERS, timeout=30) as resp:
        txt = await resp.text()
        _log_api_response("GET", url, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
        if resp.status != 200:
            return None
        try:
            data = json.loads(txt)
        except Exception:
            return None
        pairs = data.get("pairs") if isinstance(data, dict) else []
        if isinstance(pairs, list) and pairs:
            return pairs[0]
        return None

def record_position(portfolio: Dict[str, Any], pair: Dict[str, Any], token_mint: str, amount_token: float, entry_price_usd: float, decimals: int) -> None:
    base = pair.get("baseToken") or {}
    quote = pair.get("quoteToken") or {}
    pos = {
        "pairAddress": pair.get("pairAddress"),
        "dexId": pair.get("dexId"),
        "symbol": (base if (base.get("address") or "").lower() == token_mint.lower() else quote).get("symbol"),
        "name": (base if (base.get("address") or "").lower() == token_mint.lower() else quote).get("name"),
        "entryPriceUsd": float(entry_price_usd or 0),
        "amountToken": float(amount_token or 0),
        "decimals": int(decimals),
        "t1_done": False,  # 10x -> sell 50%
        "t2_done": False,  # 20x -> sell remaining
        "createdAt": int(time.time()),
        "lastPriceUsd": float(entry_price_usd or 0),
    }
    portfolio.setdefault("positions", {})
    portfolio["positions"][token_mint] = pos

async def autosell_check(session: aiohttp.ClientSession, portfolio: Dict[str, Any], decimals_map: Dict[str, int]) -> None:
    changed = False
    positions = dict(portfolio.get("positions") or {})
    for mint, pos in positions.items():
        if pos.get("t1_done") and pos.get("t2_done"):
            continue
        pair_addr = pos.get("pairAddress")
        if not pair_addr:
            continue
        pair = await get_pair_latest(session, "solana", pair_addr)
        if not pair:
            continue
        price_now = compute_token_price_usd_from_pair(pair, mint)
        if price_now <= 0:
            continue
        pos["lastPriceUsd"] = price_now
        entry = float(pos.get("entryPriceUsd") or 0)
        if entry <= 0:
            continue
        multiple = price_now / entry
        amt = float(pos.get("amountToken") or 0)
        if not pos.get("t1_done") and multiple >= 10.0 and amt > 0:
            sell_amt = amt * 0.5
            try:
                if ENABLE_PUMPSWAP_DIRECT:
                    sig = await sell_token_pumpswap(session, mint, sell_amt)
                else:
                    sig = await sell_token_jupiter(session, mint, sell_amt, decimals_map={})
                pos["amountToken"] = amt - sell_amt
                pos["t1_done"] = True
                pos["t1_sig"] = sig
                changed = True
                await send_telegram_message(f"✅ Venduto 50% @10x. Tx: https://solscan.io/tx/{sig}")
            except Exception as e:
                print(f"[AutoSell] 10x fallito: {e}")
        elif pos.get("t1_done") and not pos.get("t2_done") and multiple >= 20.0 and amt > 0:
            sell_amt = amt
            try:
                if ENABLE_PUMPSWAP_DIRECT:
                    sig = await sell_token_pumpswap(session, mint, sell_amt)
                else:
                    sig = await sell_token_jupiter(session, mint, sell_amt, decimals_map={})
                pos["amountToken"] = 0.0
                pos["t2_done"] = True
                pos["t2_sig"] = sig
                changed = True
                await send_telegram_message(f"✅ Venduto restante 50% @20x. Tx: https://solscan.io/tx/{sig}")
            except Exception as e:
                print(f"[AutoSell] 20x fallito: {e}")
    if changed:
        save_portfolio(portfolio)



async def _post_bitquery(session: aiohttp.ClientSession, query: str, variables: Dict[str, Any]) -> Dict[str, Any]:
    # Scegli header auth: X-API-KEY o Authorization: Bearer
    use_api_key = BITQUERY_AUTH_MODE in ("auto", "api_key") and bool(BITQUERY_API_KEY)
    use_bearer = BITQUERY_AUTH_MODE in ("auto", "bearer") and bool(BITQUERY_BEARER)
    if not (use_api_key or use_bearer):
        print("[Bitquery] Nessun token configurato. Imposta BITQUERY_API_KEY oppure BITQUERY_BEARER (e, opzionale, BITQUERY_AUTH_MODE).")
        return {}
    payload = {"query": query, "variables": variables}
    headers = {"Content-Type": "application/json"}
    if use_api_key:
        headers["X-API-KEY"] = BITQUERY_API_KEY
    if use_bearer:
        headers["Authorization"] = f"Bearer {BITQUERY_BEARER}"
    if BITQUERY_DEBUG:
        mode = "both" if (use_api_key and use_bearer) else ("api_key" if use_api_key else "bearer")
        print(f"[Bitquery] Auth mode in uso: {mode}")
    _log_api_request("POST", BITQUERY_API_URL, json_body=payload)
    t0 = time.perf_counter()
    async with session.post(BITQUERY_API_URL, json=payload, headers=headers, timeout=20) as resp:
        txt = await resp.text()
        _log_api_response("POST", BITQUERY_API_URL, resp.status, (time.perf_counter() - t0) * 1000, body=txt)
        if resp.status != 200:
            print(f"[Bitquery] HTTP {resp.status}. Body: {_truncate(txt, 400)}")
            if resp.status == 401:
                print("[Bitquery] 401 Unauthorized: prova BITQUERY_AUTH_MODE=bearer con BITQUERY_BEARER=<token> oppure usa una API key valida in BITQUERY_API_KEY.")
            return {}
        try:
            out = json.loads(txt)
        except Exception as e:
            print(f"[Bitquery] JSON parse error: {e}. Body: {_truncate(txt, 400)}")
            return {}
        if "errors" in out:
            print(f"[Bitquery] GraphQL errors: {out['errors']}")
        return out

async def fetch_pairs_bitquery(session: aiohttp.ClientSession, limit: int = 100) -> List[Dict[str, Any]]:
    """
    Ultimi trade DEX su Solana mappati in 'pair'.
    Supporta sia schema Streaming (Solana/DEXTrades) che Legacy (solana/dexTrades),
    con fallback automatico e log.
    """
    if not ENABLE_BITQUERY:
        return []

    since_ts = time.time() - BITQUERY_MAX_AGE_MINUTES * 60
    since_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(since_ts))
    is_streaming = "streaming.bitquery.io" in (BITQUERY_API_URL or "")
    if BITQUERY_DEBUG or ENABLE_DISCOVERY_DEBUG:
        print(f"[Bitquery] URL={BITQUERY_API_URL} is_streaming={is_streaming} since={since_iso} ex={BITQUERY_EXCHANGES} limit={limit}")

    # Schema STREAMING: campi capitalizzati. Per massima compatibilità non filtriamo per exchange lato query
    streaming_query = """
    query ($since: DateTime!, $limit: Int!) {
      Solana {
        DEXTrades(
          date: { since: $since }
          options: { limit: $limit }
        ) {
          BaseCurrency { Address Symbol Name }
          QuoteCurrency { Address Symbol Name }
          Exchange { Name }
          Block { Time }
          Price
          BaseAmount
          QuoteAmount
          Transaction { Hash }
        }
      }
    }
    """

    # Schema LEGACY: campi minuscoli
    legacy_query = """
    query ($since: DateTime!, $limit: Int!) {
      solana {
        dexTrades(
          time: { since: $since }
          options: { limit: $limit }
        ) {
          baseCurrency { address symbol name }
          quoteCurrency { address symbol name }
          exchange { name }
          block { time { time } }
          price
          baseAmount
          quoteAmount
          transaction { txHash }
        }
      }
    }
    """

    def _extract_rows(payload: Dict[str, Any], mode: str) -> List[Dict[str, Any]]:
        if not isinstance(payload, dict):
            return []
        if "errors" in payload and (BITQUERY_DEBUG or ENABLE_DISCOVERY_DEBUG):
            print(f"[Bitquery] GraphQL errors ({mode}): {payload.get('errors')}")
        data = payload.get("data") or {}
        if mode == "streaming":
            return (((data.get("Solana") or {}).get("DEXTrades")) or []) if data else []
        else:
            return (((data.get("solana") or {}).get("dexTrades")) or []) if data else []

    # Ordine tentativi: in base a URL
    attempts = [("streaming", streaming_query), ("legacy", legacy_query)] if is_streaming else [("legacy", legacy_query), ("streaming", streaming_query)]

    rows: List[Dict[str, Any]] = []
    mode_used = None
    variables_streaming = {"since": since_iso, "limit": limit}
    variables_legacy = {"since": since_iso, "limit": limit}

    for mode, query_text in attempts:
        vars_use = variables_streaming if mode == "streaming" else variables_legacy
        payload = await _post_bitquery(session, query_text, vars_use)
        rows = _extract_rows(payload, mode)
        if rows:
            mode_used = mode
            break

    if BITQUERY_DEBUG or ENABLE_DISCOVERY_DEBUG:
        print(f"[Bitquery] Mode used={mode_used or 'none'} | raw rows={len(rows)}")

    if not rows:
        return []

    # Mappatura e filtri locali (exchanges, SOLO coppie con SOL)
    pairs: List[Dict[str, Any]] = []
    sol_seen = 0
    ex_seen: set = set()
    samples: List[str] = []

    ex_whitelist = {e.lower() for e in BITQUERY_EXCHANGES} if BITQUERY_EXCHANGES else set()

    for t in rows:
        base = (t.get("BaseCurrency") or t.get("baseCurrency") or {})  # normalizza
        quote = (t.get("QuoteCurrency") or t.get("quoteCurrency") or {})
        exch_obj = (t.get("Exchange") or t.get("exchange") or {})
        exch_name = (exch_obj.get("Name") or exch_obj.get("name") or "bitquery").lower()

        # Filtro exchange lato client (opzionale)
        if ex_whitelist and exch_name not in ex_whitelist:
            continue

        base_addr = (base.get("Address") or base.get("address") or "") or ""
        quote_addr = (quote.get("Address") or quote.get("address") or "") or ""

        # Solo coppie con SOL
        if base_addr.lower() != WSOL_ADDRESS.lower() and quote_addr.lower() != WSOL_ADDRESS.lower():
            continue

        sol_seen += 1
        ex_seen.add(exch_name)

        # Timestamp
        bt = (t.get("Block") or t.get("block") or {}) or {}
        block_iso = bt.get("Time") or ((bt.get("time") or {}).get("time")) or ""
        try:
            created_ms = int(time.mktime(time.strptime(block_iso.split(".")[0], "%Y-%m-%dT%H:%M:%S"))) * 1000
        except Exception:
            created_ms = int(time.time() * 1000)

        # Prezzi/amount
        price_native = float(t.get("Price") or t.get("price") or 0)
        base_amt = float(t.get("BaseAmount") or t.get("baseAmount") or 0)
        quote_amt = float(t.get("QuoteAmount") or t.get("quoteAmount") or 0)
        price_usd = 0.0  # lo streaming spesso non fornisce USD già calcolato

        pair = {
            "chainId": "solana",
            "dexId": exch_name,
            "baseToken": {
                "address": base_addr,
                "symbol": base.get("Symbol") or base.get("symbol"),
                "name": base.get("Name") or base.get("name"),
            },
            "quoteToken": {
                "address": quote_addr,
                "symbol": quote.get("Symbol") or quote.get("symbol"),
                "name": quote.get("Name") or quote.get("name"),
            },
            "pairAddress": (t.get("Transaction") or {}).get("Hash") or ((t.get("transaction") or {}).get("txHash")) or f"{base_addr}_{quote_addr}",
            "pairCreatedAt": created_ms,
            "priceUsd": price_usd,
            "priceNative": price_native,
            "url": "",
            "volume": {"h24": 0},
            "liquidity": {"usd": 0},
            "marketCap": 0,
            "baseAmount": base_amt,
            "quoteAmount": quote_amt,
        }
        pairs.append(pair)
        if len(samples) < 3:
            samples.append(f"{pair['baseToken'].get('symbol')}/{pair['quoteToken'].get('symbol')}")

    pairs.sort(key=lambda p: p.get("pairCreatedAt") or 0, reverse=True)

    if BITQUERY_DEBUG or ENABLE_DISCOVERY_DEBUG:
        print(f"[Bitquery] With SOL={sol_seen} | mapped={len(pairs)} | exchanges={sorted(ex_seen)} | examples={samples}")

    return pairs
# ------------------- MAIN LOOP -------------------
async def scan_loop():
    seen = load_seen()
    portfolio = load_portfolio()
    decimals_cache: Dict[str, int] = {}
    async with aiohttp.ClientSession() as session:
        print_runtime_config()
        print(f"[Config] Telegram={'ON' if ENABLE_TELEGRAM else 'OFF'} | AutoBuy={'ON' if ENABLE_AUTOBUY else 'OFF'}")
        if ENABLE_AUTOBUY or ENABLE_AUTOSALE:
            try:
                decimals_cache = await get_token_decimals_map(session)
            except Exception as e:
                print(f"[WARN] Impossibile caricare token list Jupiter: {e}")
        last_sell_check = 0.0
        while True:
            tasks = [fetch_pairs(session, chain, dex) for chain, dex in SOURCES]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            if ENABLE_BITQUERY:
                try:
                    bq_pairs = await fetch_pairs_bitquery(session, limit=100)
                    results.append(bq_pairs)
                    if ENABLE_DISCOVERY_DEBUG or BITQUERY_DEBUG:
                        print(f"[Discovery/Bitquery] pairs={len(bq_pairs)} (window={BITQUERY_MAX_AGE_MINUTES}m ex={BITQUERY_EXCHANGES})")
                except Exception as e:
                    print(f"[Bitquery] errore: {e}")
            found: List[Dict[str, Any]] = []
            for res in results:
                if isinstance(res, Exception):
                    print(f"Task eccezione: {res}")
                    continue
                for pair in res:
                    pair_id = pair.get("pairAddress") or pair.get("id") or pair.get("url")
                    if not pair_id:
                        continue
                    if not SKIP_SEEN and pair_id in seen:
                        continue
                    if is_token_interesting(pair):
                        found.append(pair)
            if found:
                print(f"Trovati {len(found)} nuovi token interessanti.")
                for p in found:
                    if ENABLE_DISCOVERY_DEBUG:
                        created_ms = int(p.get("pairCreatedAt") or 0)
                        if created_ms > 0:
                            age_min = (time.time() * 1000 - created_ms) / 60000.0
                            print(f"[Info] Pair {p.get('pairAddress')} age={age_min:.2f}m")
                    msg = format_token_message(p)
                    print(msg)
                    try:
                        await send_telegram_message(msg)
                    except Exception as e:
                        print(f"[WARN] Invio Telegram fallito: {e}")
                    if ENABLE_AUTOBUY and AUTO_BUY_SOL_AMOUNT > 0:
                        # Calcola età per decidere se comprare e quale importo
                        created_ms = int(p.get("pairCreatedAt") or 0)
                        if created_ms <= 0:
                            created_ms = int(time.time() * 1000)
                        age_min = (time.time() * 1000 - created_ms) / 60000.0
                        if MAX_BUY_AGE_MINUTES > 0 and age_min > MAX_BUY_AGE_MINUTES:
                            print(f"[AutoBuy] Skip: età {age_min:.1f} min > MAX_BUY_AGE_MINUTES={MAX_BUY_AGE_MINUTES}")
                        else:
                            buy_amount = AUTO_BUY_SOL_AMOUNT
                            if age_min <= EARLY_MAX_AGE_MINUTES and EARLY_BUY_SOL_AMOUNT > 0:
                                buy_amount = EARLY_BUY_SOL_AMOUNT
                            print(f"[AutoBuy] Avvio acquisto {buy_amount} SOL (età {age_min:.2f} min)")
                            if buy_amount <= 0:
                                print("[AutoBuy] Importo risultante 0, salto.")
                            else:
                                try:
                                    sig = out_mint = None
                                    out_amt_token = 0.0
                                    out_dec = 9
                                    if ENABLE_PUMPSWAP_DIRECT and (p.get("dexId") or "").lower() in ("pump","pumpswap"):
                                        try:
                                            sig, out_mint, out_amt_token, out_dec = await buy_token_pumpswap(
                                                session=session, pair=p, amount_sol=buy_amount
                                            )
                                        except Exception as e:
                                            print(f"[PumpSwap] fallito: {e}")
                                            sig = None
                                    if not sig:
                                        sig, out_mint, out_amt_token, out_dec = await buy_token_jupiter(
                                            pair=p,
                                            amount_sol=buy_amount,
                                            decimals_map=decimals_cache,
                                            session=session,
                                        )
                                    print(f"[AutoBuy] Successo. Signature: {sig}")
                                    entry_price = compute_token_price_usd_from_pair(p, out_mint)
                                    record_position(portfolio, p, out_mint, out_amt_token, entry_price, out_dec)
                                    save_portfolio(portfolio)
                                    await send_telegram_message(
                                        f"✅ Auto-buy.\nMint: {out_mint}\nQty: {out_amt_token:.6f}\nEntry USD: {entry_price:.8f}\nTx: https://solscan.io/tx/{sig}"
                                    )
                                except Exception as e:
                                    print(f"[AutoBuy] Fallito: {e}")
                                    await send_telegram_message(f"❌ Auto-buy fallito: {e}")
                    pid = p.get("pairAddress") or p.get("id") or p.get("url")
                    if pid and not SKIP_SEEN:
                        seen.add(pid)
                if not SKIP_SEEN:
                    save_seen(seen)
            else:
                print(f"Nessun nuovo token interessante. {time.strftime('%Y-%m-%d %H:%M:%S')}")
            if not SKIP_SEEN and int(time.time()) % 300 < SCAN_INTERVAL:
                save_seen(seen)
            now = time.time()
            if ENABLE_AUTOSALE and now - last_sell_check >= AUTO_SELL_CHECK_INTERVAL:
                try:
                    await autosell_check(session, portfolio, decimals_cache)
                finally:
                    last_sell_check = now
            await asyncio.sleep(SCAN_INTERVAL)

if __name__ == "__main__":
    try:
        asyncio.run(scan_loop())
    except KeyboardInterrupt:
        print("Interrotto dall'utente.")