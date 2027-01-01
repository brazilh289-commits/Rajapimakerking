import logging
import asyncio
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional, List, Tuple
import pytz
import re
import aiohttp
import random
import html
import json
import concurrent.futures
from functools import wraps
import time
import requests
import string
import os
import traceback
import aiofiles

from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    BotCommand,
)
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    CallbackQueryHandler,
)

import firebase_admin
from firebase_admin import credentials, db as firebase_db

# ============================================================
# BRANDING & FIREBASE CONFIG
# ============================================================
BOT_NAME = "𝙃𝙐𝙉𝙏𝙀𝙍 𝙎𝙃𝙊𝙋𝙄𝙁𝙄𝙔 𝘾𝙃𝙀𝘾𝙆𝙀𝙍 V2☠"
DEV_NAME = "⏤͟͟͞͞𝙈𝙊𝙊𝙉 𝘾𝘼𝙍𝘿𝙀𝙍⚡🇵🇸🇮🇳⚡"
DEV_LINK = "https://t.me/Hunterxraj4"

FIREBASE_URL = os.getenv(
    "FIREBASE_URL",
    "https://admin-panel-373b2-default-rtdb.firebaseio.com",
).rstrip("/")
FIREBASE_AUTH_SECRET = os.getenv("FIREBASE_DATABASE_SECRET", "").strip()

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)


def _load_service_account_cert() -> Optional[credentials.Certificate]:
    raw_json = os.getenv("FIREBASE_SERVICE_ACCOUNT_JSON", "").strip()
    if raw_json:
        try:
            info = json.loads(raw_json)
            if isinstance(info.get("private_key"), str):
                info["private_key"] = info["private_key"].replace("\\n", "\n")
            return credentials.Certificate(info)
        except Exception as e:
            logger.error(f"Invalid FIREBASE_SERVICE_ACCOUNT_JSON: {e}")

    cred_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
    if cred_path and os.path.exists(cred_path):
        try:
            return credentials.Certificate(cred_path)
        except Exception as e:
            logger.error(f"Invalid GOOGLE_APPLICATION_CREDENTIALS file: {e}")

    env_private_key = os.getenv("FIREBASE_PRIVATE_KEY", "").strip()
    if env_private_key:
        info = {
            "type": "service_account",
            "project_id": os.getenv("FIREBASE_PROJECT_ID", "admin-panel-373b2"),
            "private_key_id": os.getenv("FIREBASE_PRIVATE_KEY_ID", ""),
            "private_key": env_private_key.replace("\\n", "\n"),
            "client_email": os.getenv(
                "FIREBASE_CLIENT_EMAIL",
                "firebase-adminsdk-fbsvc@admin-panel-373b2.iam.gserviceaccount.com",
            ),
            "client_id": os.getenv("FIREBASE_CLIENT_ID", "109699454573364469636"),
            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
            "token_uri": "https://oauth2.googleapis.com/token",
            "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
            "client_x509_cert_url": os.getenv(
                "FIREBASE_CLIENT_X509_CERT_URL",
                "https://www.googleapis.com/robot/v1/metadata/x509/firebase-adminsdk-fbsvc%40admin-panel-373b2.iam.gserviceaccount.com",
            ),
            "universe_domain": "googleapis.com",
        }
        try:
            return credentials.Certificate(info)
        except Exception as e:
            logger.error(f"Invalid FIREBASE_PRIVATE_KEY config: {e}")

    return None


FIREBASE_ADMIN_READY = False

if not firebase_admin._apps:
    cert = _load_service_account_cert()
    if cert is not None:
        try:
            firebase_admin.initialize_app(cert, {"databaseURL": FIREBASE_URL})
            FIREBASE_ADMIN_READY = True
            logger.info("Firebase Admin SDK initialized.")
        except Exception as e:
            logger.error(f"Firebase Admin init failed: {e}")
    else:
        logger.info("Using Firebase RTDB REST mode for live web control.")
else:
    FIREBASE_ADMIN_READY = True


def _is_jwt_auth_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return (
        "invalid_grant" in msg
        or "invalid jwt signature" in msg
        or "refresherror" in type(exc).__name__.lower()
    )


def _rtdb_url(path: str) -> str:
    clean = path if path.endswith(".json") else f"{path.lstrip('/')}.json"
    url = f"{FIREBASE_URL}/{clean}"
    if FIREBASE_AUTH_SECRET:
        sep = "&" if "?" in url else "?"
        url = f"{url}{sep}auth={FIREBASE_AUTH_SECRET}"
    return url


def _rtdb_rest_get(path: str):
    r = requests.get(_rtdb_url(path), timeout=10)
    r.raise_for_status()
    return r.json() if r.content else None


def _rtdb_rest_write(method: str, path: str, data=None):
    r = requests.request(method, _rtdb_url(path), json=data, timeout=10)
    r.raise_for_status()
    return r.json() if r.content else {}


def safe_db_get(path: str):
    global FIREBASE_ADMIN_READY
    if FIREBASE_ADMIN_READY:
        try:
            return firebase_db.reference(path).get()
        except Exception as e:
            if _is_jwt_auth_error(e):
                FIREBASE_ADMIN_READY = False
                logger.warning("Firebase Admin JWT invalid — switching to RTDB REST mode.")
            else:
                raise
    return _rtdb_rest_get(path)


def safe_db_set(path: str, data):
    global FIREBASE_ADMIN_READY
    if FIREBASE_ADMIN_READY:
        try:
            firebase_db.reference(path).set(data)
            return
        except Exception as e:
            if _is_jwt_auth_error(e):
                FIREBASE_ADMIN_READY = False
            else:
                raise
    _rtdb_rest_write("PUT", path, data)


def safe_db_update(path: str, data: dict):
    global FIREBASE_ADMIN_READY
    if FIREBASE_ADMIN_READY:
        try:
            firebase_db.reference(path).update(data)
            return
        except Exception as e:
            if _is_jwt_auth_error(e):
                FIREBASE_ADMIN_READY = False
            else:
                raise
    _rtdb_rest_write("PATCH", path, data)


def safe_db_delete(path: str):
    global FIREBASE_ADMIN_READY
    if FIREBASE_ADMIN_READY:
        try:
            firebase_db.reference(path).delete()
            return
        except Exception as e:
            if _is_jwt_auth_error(e):
                FIREBASE_ADMIN_READY = False
            else:
                raise
    _rtdb_rest_write("DELETE", path)


ERROR_LOG_FILE = "bot_errors.log"
BOT_LOCKED = False
START_TIME = time.time()

if not os.path.exists(ERROR_LOG_FILE):
    with open(ERROR_LOG_FILE, "w", encoding="utf-8") as f:
        f.write("")


async def log_error(e: Exception, context: str = ""):
    try:
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        tb = traceback.format_exc()
        log_entry = (
            f"\n{'='*60}\n"
            f"TIMESTAMP: {timestamp}\n"
            f"ERROR TYPE: {type(e).__name__}\n"
            f"ERROR MSG: {e}\n"
            f"CONTEXT: {context}\n"
            f"TRACEBACK:\n{tb}\n"
            f"{'='*60}\n"
        )
        async with aiofiles.open(ERROR_LOG_FILE, "a", encoding="utf-8") as f:
            await f.write(log_entry)
    except Exception:
        pass


BOT_TOKEN = os.getenv("BOT_TOKEN", "9076191130:AAEr6DNWs-vxZ7MvFIIi_1hTVFrg8bryFUg").strip()

CHANNEL_LINK = "https://t.me/Hunterxshopilogs"
GROUP_LINK = "https://t.me/Hunterxshopilogs"
BULLET_GROUP_LINK = "https://t.me/Hunterxshopilogs"
WELCOME_IMAGE_URL = "https://i.ibb.co/vx92Qc96/1000474425.png"

API_URLS = ["http://144.126.158.37:8200"]
OWNER_IDS = [7203159458]

CPU_COUNT = os.cpu_count() or 8
executor = concurrent.futures.ThreadPoolExecutor(max_workers=min(CPU_COUNT * 16, 32))
API_SEMAPHORE = asyncio.Semaphore(900)

HIT_LOG_GROUP_ID = -1003798029292
MTXT_SESSIONS: Dict[str, dict] = {}
KEYS_DATA: Dict[str, dict] = {}
BANNED_USERS: Dict[int, int] = {}
HARDCODED_PROXIES: List[str] = []
SITES: List[str] = []


def _get_mtxt_http_session() -> aiohttp.ClientSession:
    sess = getattr(_get_mtxt_http_session, "session", None)
    if sess is None or sess.closed:
        connector = aiohttp.TCPConnector(limit=100, ttl_dns_cache=300, ssl=False)
        sess = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=60),
        )
        _get_mtxt_http_session.session = sess
    return sess


RETRY_ERRORS = [
    "r4 token empty", "risky", "r2 id empty", "r3 token empty", "product not found",
    "site error! status: 429", "site error", "api_error", "not shopify", "proxy error",
    "invalid json", "throttled", "captcha required", "hcaptcha_detected",
    "connection error", "connection failed", "timed out", "access denied",
    "cloudflare", "failed", "error", "server error", "504", "na", "n/a", "item",
]


def _normalize_list_from_fb(val) -> List[str]:
    if isinstance(val, list):
        return [str(x).strip() for x in val if str(x).strip()]
    if isinstance(val, dict):
        return [str(v).strip() for v in val.values() if str(v).strip()]
    return []


def load_config_from_firebase():
    global HARDCODED_PROXIES, SITES, API_URLS, BOT_NAME, DEV_NAME, DEV_LINK
    global CHANNEL_LINK, GROUP_LINK, BULLET_GROUP_LINK, BOT_LOCKED, OWNER_IDS
    try:
        proxies_raw = safe_db_get("/config/proxies")
        HARDCODED_PROXIES = _normalize_list_from_fb(proxies_raw)

        sites_raw = safe_db_get("/config/sites")
        SITES = _normalize_list_from_fb(sites_raw)

        api_raw = safe_db_get("/config/api_urls")
        apis = [u.rstrip("/") for u in _normalize_list_from_fb(api_raw)]
        if apis:
            API_URLS = apis

        owners_raw = safe_db_get("/config/owner_ids")
        if isinstance(owners_raw, list):
            parsed = [int(x) for x in owners_raw if str(x).isdigit()]
            if parsed:
                OWNER_IDS = list(dict.fromkeys([7203159458] + parsed))

        branding = safe_db_get("/config/branding")
        if isinstance(branding, dict):
            BOT_NAME = str(branding.get("bot_name") or BOT_NAME)
            DEV_NAME = str(branding.get("dev_name") or DEV_NAME)
            DEV_LINK = str(branding.get("dev_link") or DEV_LINK)
            CHANNEL_LINK = str(branding.get("channel_link") or CHANNEL_LINK)
            GROUP_LINK = str(branding.get("group_link") or GROUP_LINK)
            BULLET_GROUP_LINK = str(branding.get("bullet_link") or GROUP_LINK)

        lock_state = safe_db_get("/bot/locked")
        if isinstance(lock_state, bool):
            BOT_LOCKED = lock_state

        banned_fb = safe_db_get("/banned_users")
        if isinstance(banned_fb, dict):
            BANNED_USERS.clear()
            for uid_str, flag in banned_fb.items():
                if str(uid_str).isdigit() and flag:
                    BANNED_USERS[int(uid_str)] = 0

        keys_fb = safe_db_get("/keys")
        if isinstance(keys_fb, dict):
            for k, v in keys_fb.items():
                if isinstance(v, dict):
                    KEYS_DATA[str(k).upper()] = v

        logger.info(
            f"Firebase synced | proxies={len(HARDCODED_PROXIES)} sites={len(SITES)} "
            f"apis={len(API_URLS)} locked={BOT_LOCKED}"
        )
    except Exception as e:
        logger.error(f"Error loading config from Firebase: {e}")


class FirebaseDatabase:
    def __init__(self):
        self.base_url = FIREBASE_URL
        self.timeout = 10

    def _make_request(self, method, path, data=None):
        try:
            if method == "GET":
                return safe_db_get(path)
            if method == "PUT":
                safe_db_set(path, data)
                return data
            if method == "PATCH":
                safe_db_update(path, data)
                return data
            if method == "DELETE":
                safe_db_delete(path)
                return {}
        except Exception as e:
            logger.error(f"Firebase request error ({path}): {e}")
            return None

    def register_user(self, user_id: int, username: str, first_name: str, last_name: str = ""):
        user_data = {
            "user_id": user_id,
            "username": username or "",
            "first_name": first_name or "User",
            "last_name": last_name or "",
            "registered_at": datetime.now().isoformat(),
            "last_claim": None,
            "credits": 1000,
            "is_verified": False,
            "plan": "free",
            "redeemed_keys": 0,
            "premium_expiry": None,
            "registered": True,
        }
        return self._make_request("PATCH", f"/users/{user_id}", user_data)

    def get_user(self, user_id: int):
        data = self._make_request("GET", f"/users/{user_id}")
        if isinstance(data, dict):
            for field in ("registered_at", "last_claim", "premium_expiry"):
                if isinstance(data.get(field), str):
                    try:
                        data[field] = datetime.fromisoformat(data[field])
                    except Exception:
                        data[field] = None
        return data

    def update_credits(self, user_id: int, credits: int):
        return self._make_request("PATCH", f"/users/{user_id}", {"credits": max(0, int(credits))})

    def update_claim_time(self, user_id: int):
        return self._make_request("PATCH", f"/users/{user_id}", {"last_claim": datetime.now().isoformat()})

    def set_verified(self, user_id: int, verified: bool = True):
        return self._make_request("PATCH", f"/users/{user_id}", {"is_verified": verified})

    def user_exists(self, user_id: int):
        return self.get_user(user_id) is not None

    def set_premium(self, user_id: int, days: int):
        expiry = datetime.now() + timedelta(days=days)
        return self._make_request("PATCH", f"/users/{user_id}", {
            "plan": "Premium",
            "premium_expiry": expiry.isoformat(),
        })

    def remove_premium(self, user_id: int):
        return self._make_request("PATCH", f"/users/{user_id}", {
            "plan": "free",
            "premium_expiry": None,
        })

    def is_premium(self, user_id: int) -> bool:
        user = self.get_user(user_id)
        if not user or user.get("plan") == "free":
            return False
        expiry = user.get("premium_expiry")
        return bool(expiry and isinstance(expiry, datetime) and expiry > datetime.now())

    def increment_redeemed_keys(self, user_id: int):
        user = self.get_user(user_id)
        current = int(user.get("redeemed_keys", 0)) if user else 0
        return self._make_request("PATCH", f"/users/{user_id}", {"redeemed_keys": current + 1})

    def get_all_users(self) -> List[int]:
        data = self._make_request("GET", "/users")
        if isinstance(data, dict):
            return [int(uid) for uid in data.keys() if str(uid).isdigit()]
        return []


db = FirebaseDatabase()


def update_bot_online_status_sync(status: bool = True):
    try:
        safe_db_set("/bot/status", {
            "online": status,
            "bot_name": BOT_NAME,
            "dev_name": DEV_NAME,
            "uptime_sec": int(time.time() - START_TIME),
            "proxies_count": len(HARDCODED_PROXIES),
            "sites_count": len(SITES),
            "lastSeen": datetime.now().isoformat(),
        })
        print(f"✅ {BOT_NAME} status -> {'Online' if status else 'Offline'}")
    except Exception as e:
        print(f"❌ Error updating bot status: {e}")


def get_bullet_link() -> str:
    return f'<a href="{BULLET_GROUP_LINK}">{html.escape(DEV_NAME)}</a>'


def get_india_time():
    return datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%I:%M %p")


def get_full_date():
    return datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%Y-%m-%d")


def format_credits(credits: int) -> str:
    return f"{credits:,}"


def generate_key() -> str:
    return "".join(random.choices(string.ascii_uppercase + string.digits, k=16))


async def is_banned_user(user_id: int) -> bool:
    if user_id in BANNED_USERS:
        return True
    try:
        return bool(safe_db_get(f"/banned_users/{user_id}"))
    except Exception:
        return False


def bot_lock_guard(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        user_id = update.effective_user.id if update.effective_user else 0
        if BOT_LOCKED and user_id not in OWNER_IDS:
            if update.message:
                await update.message.reply_text(
                    f"🔒 <b>{html.escape(BOT_NAME)}</b> is temporarily locked by {html.escape(DEV_NAME)}.",
                    parse_mode="HTML",
                )
            return
        return await func(update, context, *args, **kwargs)
    return wrapper


def maintenance_check(command_name: str):
    def decorator(func):
        @wraps(func)
        async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
            user_id = update.effective_user.id if update.effective_user else 0
            if user_id not in OWNER_IDS:
                try:
                    if safe_db_get(f"/maintenance/{command_name}") or safe_db_get("/maintenance/global"):
                        if update.message:
                            await update.message.reply_text(
                                f"ᯓ➤ <b>{html.escape(BOT_NAME)}</b> /{command_name} is under maintenance.",
                                parse_mode="HTML",
                            )
                        return
                except Exception:
                    pass
            return await func(update, context, *args, **kwargs)
        return wrapper
    return decorator


@bot_lock_guard
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    update_bot_online_status_sync(True)
    try:
        safe_db_update(f"/users/{user.id}", {
            "started": True,
            "online": True,
            "username": user.username or "",
            "first_name": user.first_name or "User",
        })
    except Exception:
        pass
    bullet_link = get_bullet_link()
    text = (
        f"┣━━━ {html.escape(BOT_NAME)} [𝙒𝙚𝙡𝙘𝙤𝙢𝙚] ━━━┫\n"
        f"👋 Hey {html.escape(user.first_name or 'User')}!\n"
        f"➥ /register - Register\n"
        f"➥ /claim - Daily 100 Credits\n"
        f"➥ /credits - Check Balance\n"
        f"➥ /cmds - All Commands\n"
        f"➥ Dev : [{bullet_link}] ☘️"
    )
    await update.message.reply_photo(photo=WELCOME_IMAGE_URL, caption=text, parse_mode="HTML")


@bot_lock_guard
@maintenance_check("register")
async def register(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)
    if user_data and user_data.get("is_verified"):
        await update.message.reply_text(f"✅ Already registered! Credits: {format_credits(user_data.get('credits', 0))}")
        return
    keyboard = [
        [InlineKeyboardButton("📢 Channel", url=CHANNEL_LINK), InlineKeyboardButton("👥 Group", url=GROUP_LINK)],
        [InlineKeyboardButton("✅ Verify Membership", callback_data="verify_join")],
    ]
    await update.message.reply_text(
        f"┣━━━ {html.escape(BOT_NAME)} [𝙑𝙚𝙧𝙞𝙛𝙞𝙘𝙖𝙩𝙞𝙤𝙣] ━━━┫\nVerify below to get 1,000 credits.",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


async def verify_join_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    db.register_user(user.id, user.username or "", user.first_name or "User", user.last_name or "")
    db.set_verified(user.id, True)
    await query.edit_message_text(f"🎉 Registered on {BOT_NAME}! +1,000 bonus credits.\nDev: {DEV_NAME}")


@bot_lock_guard
@maintenance_check("claim")
async def claim(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)
    if not user_data or not user_data.get("is_verified"):
        await update.message.reply_text("⚠️ Use /register first.")
        return
    last_claim = user_data.get("last_claim")
    now = datetime.now()
    if isinstance(last_claim, datetime) and now - last_claim < timedelta(hours=24):
        rem = (last_claim + timedelta(hours=24)) - now
        await update.message.reply_text(f"⏳ Claim again in {rem.seconds // 3600}h {(rem.seconds % 3600) // 60}m")
        return
    new_credits = int(user_data.get("credits", 0)) + 100
    db.update_credits(user.id, new_credits)
    db.update_claim_time(user.id)
    await update.message.reply_text(f"🎉 +100 credits! Total: {format_credits(new_credits)}")


@bot_lock_guard
@maintenance_check("credits")
async def credits(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)
    if not user_data:
        await update.message.reply_text("⚠️ Use /register first.")
        return
    val = "Unlimited" if (user.id in OWNER_IDS or db.is_premium(user.id)) else format_credits(int(user_data.get("credits", 0)))
    await update.message.reply_text(f"💰 Credits: {val} | {get_bullet_link()}", parse_mode="HTML")


@bot_lock_guard
@maintenance_check("cmds")
async def cmds(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"┣━ {html.escape(BOT_NAME)} [/cmds] ━┫\n"
        f"/start /register /claim /credits /info /plans /hf /mtxt /stop /check /redeem\n"
        f"Dev: {get_bullet_link()}",
        parse_mode="HTML",
    )


@bot_lock_guard
@maintenance_check("info")
async def info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)
    if not user_data:
        await update.message.reply_text("⚠️ Use /register first.")
        return
    await update.message.reply_text(
        f"ID: <code>{user.id}</code>\nPlan: {user_data.get('plan', 'free')}\nDate: {get_full_date()} {get_india_time()}",
        parse_mode="HTML",
    )


@bot_lock_guard
@maintenance_check("plans")
async def plans(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"💎 <b>{html.escape(BOT_NAME)} Plans</b>\nContact: <a href='{DEV_LINK}'>{html.escape(DEV_NAME)}</a>",
        parse_mode="HTML",
    )


@bot_lock_guard
@maintenance_check("auth")
async def auth(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        return
    parts = update.message.text.split()
    if len(parts) == 3:
        db.set_premium(int(parts[1]), int(parts[2]))
        await update.message.reply_text("✅ Premium granted.")


@bot_lock_guard
@maintenance_check("unauth")
async def unauth(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        return
    parts = update.message.text.split()
    if len(parts) == 2:
        db.remove_premium(int(parts[1]))
        await update.message.reply_text("✅ Premium removed.")


@bot_lock_guard
@maintenance_check("key")
async def key(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        return
    parts = update.message.text.split()
    if len(parts) == 3:
        amount, days = int(parts[1]), int(parts[2])
        keys = []
        for _ in range(min(max(amount, 1), 50)):
            k = generate_key()
            payload = {"days": days, "used": False, "created_at": datetime.now().isoformat()}
            KEYS_DATA[k] = payload
            safe_db_set(f"/keys/{k}", payload)
            keys.append(k)
        await update.message.reply_text("\n".join(f"<code>{k}</code>" for k in keys), parse_mode="HTML")


@bot_lock_guard
@maintenance_check("redeem")
async def redeem(update: Update, context: ContextTypes.DEFAULT_TYPE):
    parts = update.message.text.split()
    if len(parts) != 2:
        return
    k = parts[1].upper()
    kdata = KEYS_DATA.get(k) or safe_db_get(f"/keys/{k}")
    if isinstance(kdata, dict) and not kdata.get("used"):
        KEYS_DATA[k] = {**kdata, "used": True}
        safe_db_update(f"/keys/{k}", {"used": True, "used_by": update.effective_user.id})
        db.set_premium(update.effective_user.id, int(kdata["days"]))
        db.increment_redeemed_keys(update.effective_user.id)
        await update.message.reply_text("🎉 Redeemed!")
    else:
        await update.message.reply_text("❌ Invalid or used key.")


@bot_lock_guard
@maintenance_check("ban")
async def ban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        return
    parts = update.message.text.split()
    if len(parts) == 2:
        uid = int(parts[1])
        BANNED_USERS[uid] = update.effective_user.id
        safe_db_set(f"/banned_users/{uid}", True)
        await update.message.reply_text("✅ Banned.")


@bot_lock_guard
@maintenance_check("unban")
async def unban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        return
    parts = update.message.text.split()
    if len(parts) == 2:
        uid = int(parts[1])
        BANNED_USERS.pop(uid, None)
        safe_db_delete(f"/banned_users/{uid}")
        await update.message.reply_text("✅ Unbanned.")


async def parse_card_input(text: str) -> tuple:
    m = re.search(r"(\d{13,19})[\|/: ]+(\d{1,2})[\|/: ]+(\d{2,4})[\|/: ]+(\d{3,4})", text)
    if not m:
        return None, None, None, None
    c, mm, yy, cvv = m.groups()
    return c, mm.zfill(2), (yy if len(yy) == 4 else f"20{yy}"), cvv


@bot_lock_guard
@maintenance_check("hf")
async def hf(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if await is_banned_user(update.effective_user.id):
        return
    ccs_text = " ".join(context.args) if context.args else (
        update.message.reply_to_message.text if update.message.reply_to_message else ""
    )
    card, month, year, cvv = await parse_card_input(ccs_text or "")
    if not card:
        await update.message.reply_text("❌ Format: /hf CC|MM|YY|CVV")
        return
    site = random.choice(SITES) if SITES else ""
    proxy = random.choice(HARDCODED_PROXIES) if HARDCODED_PROXIES else ""
    url = f"{random.choice(API_URLS)}/shopii?cc={card}|{month}|{year}|{cvv}&site={site}&proxy={proxy}"
    try:
        session = _get_mtxt_http_session()
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            data = await resp.json(content_type=None)
        await update.message.reply_text(
            f"<b>{html.escape(BOT_NAME)}</b>\nResponse: <code>{html.escape(str(data))}</code>\nDev: {get_bullet_link()}",
            parse_mode="HTML",
        )
    except Exception as e:
        await update.message.reply_text(f"❌ Error: {html.escape(str(e))}", parse_mode="HTML")


@bot_lock_guard
@maintenance_check("check")
async def check_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    urls = re.findall(r"https?://[^\s]+", " ".join(context.args) if context.args else "")
    if not urls:
        await update.message.reply_text("Usage: /check https://site.com")
        return
    await update.message.reply_text(f"Queued {len(urls)} site(s) — {BOT_NAME}")


@bot_lock_guard
@maintenance_check("broadcast")
async def broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        return
    msg = " ".join(context.args) if context.args else ""
    if not msg:
        await update.message.reply_text("Usage: /broadcast <text>")
        return
    user_ids = db.get_all_users()
    sent = 0
    for uid in user_ids:
        try:
            await context.bot.send_message(uid, msg)
            sent += 1
        except Exception:
            pass
    await update.message.reply_text(f"✅ Sent to {sent}/{len(user_ids)} users.")


_processing_keys = set()


async def handle_remote_web_commands(app):
    """Execute commands queued from Firebase Web Panel (/bot/commands)."""
    global BOT_LOCKED
    cmds = safe_db_get("/bot/commands")
    if not isinstance(cmds, dict):
        return
    for cmd_id, payload in cmds.items():
        if not isinstance(payload, dict) or payload.get("status") in ("done", "error"):
            continue
        action = str(payload.get("action", "")).strip().lower()
        try:
            if action == "reload_config":
                load_config_from_firebase()
            elif action == "lock_bot":
                BOT_LOCKED = True
                safe_db_set("/bot/locked", True)
            elif action == "unlock_bot":
                BOT_LOCKED = False
                safe_db_set("/bot/locked", False)
            elif action == "set_maintenance":
                target = str(payload.get("target", "global"))
                enabled = bool(payload.get("enabled", True))
                safe_db_set(f"/maintenance/{target}", enabled)
            elif action == "set_credits":
                uid = int(payload["user_id"])
                db.update_credits(uid, int(payload["credits"]))
            elif action == "set_premium":
                uid = int(payload["user_id"])
                db.set_premium(uid, int(payload.get("days", 30)))
            elif action == "ban_user":
                uid = int(payload["user_id"])
                BANNED_USERS[uid] = 0
                safe_db_set(f"/banned_users/{uid}", True)
            elif action == "unban_user":
                uid = int(payload["user_id"])
                BANNED_USERS.pop(uid, None)
                safe_db_delete(f"/banned_users/{uid}")
            safe_db_update(f"/bot/commands/{cmd_id}", {
                "status": "done",
                "executed_at": datetime.now(timezone.utc).isoformat(),
            })
        except Exception as e:
            safe_db_update(f"/bot/commands/{cmd_id}", {
                "status": "error",
                "error": str(e)[:120],
            })


async def firebase_sync_and_queue_loop(app):
    backoff = 1
    sync_counter = 0
    while True:
        try:
            if sync_counter % 5 == 0:
                load_config_from_firebase()
                await handle_remote_web_commands(app)
                update_bot_online_status_sync(True)

            data = safe_db_get("/broadcasts/queue")
            backoff = 1
            if isinstance(data, dict):
                for k, bdata in data.items():
                    if not isinstance(bdata, dict) or bdata.get("status") != "pending" or k in _processing_keys:
                        continue
                    _processing_keys.add(k)
                    try:
                        safe_db_update(f"/broadcasts/queue/{k}", {"status": "processing"})
                        msg = str(bdata.get("message", "")).strip()
                        sent = failed = 0
                        if msg:
                            for uid in db.get_all_users():
                                try:
                                    await app.bot.send_message(uid, msg)
                                    sent += 1
                                except Exception:
                                    failed += 1
                        safe_db_set("/broadcasts/latest", {
                            "message": msg[:100],
                            "sent": sent,
                            "failed": failed,
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                        })
                        safe_db_delete(f"/broadcasts/queue/{k}")
                    finally:
                        _processing_keys.discard(k)
            sync_counter += 1
        except Exception as e:
            if _is_jwt_auth_error(e):
                backoff = min(backoff * 2, 300)
            else:
                logger.warning(f"Firebase sync loop warning: {e}")
                backoff = min(backoff * 2, 60)
        await asyncio.sleep(backoff)


async def setup_bot_commands(application: Application):
    commands = [
        BotCommand("start", "Start the bot"),
        BotCommand("register", "Register account"),
        BotCommand("claim", "Daily credits"),
        BotCommand("credits", "Check credits"),
        BotCommand("hf", "Check single CC"),
        BotCommand("check", "Check sites"),
        BotCommand("redeem", "Redeem key"),
    ]
    await application.bot.set_my_commands(commands)


async def post_init(application: Application):
    await setup_bot_commands(application)
    asyncio.create_task(firebase_sync_and_queue_loop(application))
    print(f"✅ {BOT_NAME} initialized — Firebase live control active!")


def main():
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN missing in environment.")

    load_config_from_firebase()
    update_bot_online_status_sync(True)

    application = (
        Application.builder()
        .token(BOT_TOKEN)
        .concurrent_updates(True)
        .post_init(post_init)
        .build()
    )

    for cmd, handler in [
        ("start", start), ("register", register), ("claim", claim), ("credits", credits),
        ("cmds", cmds), ("info", info), ("plans", plans), ("auth", auth), ("unauth", unauth),
        ("key", key), ("redeem", redeem), ("ban", ban), ("unban", unban),
        ("hf", hf), ("check", check_command), ("broadcast", broadcast),
    ]:
        application.add_handler(CommandHandler(cmd, handler))

    application.add_handler(CallbackQueryHandler(verify_join_callback, pattern="^verify_join$"))

    started = False
    try:
        started = True
        application.run_polling(allowed_updates=Update.ALL_TYPES)
    finally:
        if started:
            update_bot_online_status_sync(False)


if __name__ == "__main__":
    main()
