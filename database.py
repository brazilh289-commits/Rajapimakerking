import aiosqlite
import random
import string
from datetime import datetime, timedelta
from config import DB_FILE, ADMIN_IDS


async def init_db():
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                name TEXT,
                username TEXT,
                credits INTEGER DEFAULT 5,
                plan TEXT DEFAULT 'Trial',
                expiry TEXT,
                banned INTEGER DEFAULT 0,
                joined_at TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS credit_codes (
                code TEXT PRIMARY KEY,
                credits INTEGER,
                claimed_by INTEGER
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS access_keys (
                key_code TEXT PRIMARY KEY,
                days INTEGER,
                max_uses INTEGER,
                used_count INTEGER DEFAULT 0,
                used_by TEXT DEFAULT ''
            )
        """)
        await db.commit()


async def ensure_user(user_id: int, name: str = "User", username: str = ""):
    async with aiosqlite.connect(DB_FILE) as db:
        cur = await db.execute("SELECT user_id FROM users WHERE user_id = ?", (user_id,))
        row = await cur.fetchone()
        if not row:
            now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
            start_credits = 999999 if user_id in ADMIN_IDS else 5
            plan = "Owner" if user_id in ADMIN_IDS else "Trial"
            await db.execute(
                "INSERT INTO users (user_id, name, username, credits, plan, joined_at) VALUES (?, ?, ?, ?, ?, ?)",
                (user_id, name, username or "", start_credits, plan, now)
            )
        else:
            await db.execute(
                "UPDATE users SET name = ?, username = ? WHERE user_id = ?",
                (name, username or "", user_id)
            )
        await db.commit()


async def get_user(user_id: int):
    await ensure_user(user_id)
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM users WHERE user_id = ?", (user_id,))
        row = await cur.fetchone()
        user = dict(row)
        # Auto-expire check
        if user["expiry"] and user["plan"] == "Premium":
            exp = datetime.strptime(user["expiry"], "%Y-%m-%d %H:%M:%S")
            if datetime.utcnow() > exp:
                await db.execute(
                    "UPDATE users SET plan = 'Trial', expiry = NULL WHERE user_id = ?",
                    (user_id,)
                )
                await db.commit()
                user["plan"] = "Trial"
                user["expiry"] = None
        return user


async def is_premium(user_id: int) -> bool:
    if user_id in ADMIN_IDS:
        return True
    u = await get_user(user_id)
    return u["plan"] == "Premium"


async def set_banned(user_id: int, banned: int):
    await ensure_user(user_id)
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("UPDATE users SET banned = ? WHERE user_id = ?", (banned, user_id))
        await db.commit()


async def add_credits(user_id: int, amount: int):
    await ensure_user(user_id)
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("UPDATE users SET credits = credits + ? WHERE user_id = ?", (amount, user_id))
        await db.commit()


async def deduct_credit(user_id: int, amount: int = 1) -> bool:
    if user_id in ADMIN_IDS:
        return True
    u = await get_user(user_id)
    if u["credits"] < amount:
        return False
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("UPDATE users SET credits = MAX(0, credits - ?) WHERE user_id = ?", (amount, user_id))
        await db.commit()
    return True


async def add_premium(user_id: int, days: int):
    await ensure_user(user_id)
    u = await get_user(user_id)
    now = datetime.utcnow()
    if u["expiry"] and u["plan"] == "Premium":
        base = max(now, datetime.strptime(u["expiry"], "%Y-%m-%d %H:%M:%S"))
    else:
        base = now
    new_exp = (base + timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute(
            "UPDATE users SET plan = 'Premium', expiry = ? WHERE user_id = ?",
            (new_exp, user_id)
        )
        await db.commit()
    return new_exp


async def revoke_premium(user_id: int):
    await ensure_user(user_id)
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute(
            "UPDATE users SET plan = 'Trial', expiry = NULL WHERE user_id = ?",
            (user_id,)
        )
        await db.commit()


async def get_all_users():
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM users ORDER BY joined_at DESC")
        rows = await cur.fetchall()
        return [dict(r) for r in rows]


def _rand_code(prefix: str, length: int = 10) -> str:
    chars = string.ascii_uppercase + string.digits
    return f"{prefix}-{''.join(random.choices(chars, k=length))}"


async def generate_credit_codes(credits: int, count: int):
    codes = []
    async with aiosqlite.connect(DB_FILE) as db:
        for _ in range(count):
            code = _rand_code("VORTEX-CR", 8)
            await db.execute(
                "INSERT INTO credit_codes (code, credits, claimed_by) VALUES (?, ?, NULL)",
                (code, credits)
            )
            codes.append(code)
        await db.commit()
    return codes


async def claim_credit_code(user_id: int, code: str):
    await ensure_user(user_id)
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM credit_codes WHERE code = ?", (code.strip(),))
        row = await cur.fetchone()
        if not row:
            return False, "Invalid code."
        if row["claimed_by"] is not None:
            return False, "This code has already been claimed."
        credits = row["credits"]
        await db.execute("UPDATE credit_codes SET claimed_by = ? WHERE code = ?", (user_id, code.strip()))
        await db.execute("UPDATE users SET credits = credits + ? WHERE user_id = ?", (credits, user_id))
        await db.commit()
        return True, credits


async def generate_access_keys(days: int, max_uses: int, count: int):
    keys = []
    async with aiosqlite.connect(DB_FILE) as db:
        for _ in range(count):
            k = _rand_code("VORTEX-KEY", 10)
            await db.execute(
                "INSERT INTO access_keys (key_code, days, max_uses, used_count, used_by) VALUES (?, ?, ?, 0, '')",
                (k, days, max_uses)
            )
            keys.append(k)
        await db.commit()
    return keys


async def redeem_access_key(user_id: int, key_code: str):
    await ensure_user(user_id)
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM access_keys WHERE key_code = ?", (key_code.strip(),))
        row = await cur.fetchone()
        if not row:
            return False, "Invalid key."
        used_list = [x for x in row["used_by"].split(",") if x]
        if str(user_id) in used_list:
            return False, "You have already redeemed this key."
        if row["used_count"] >= row["max_uses"]:
            return False, "This key has reached its maximum user limit."
        used_list.append(str(user_id))
        await db.execute(
            "UPDATE access_keys SET used_count = used_count + 1, used_by = ? WHERE key_code = ?",
            (",".join(used_list), key_code.strip())
        )
        await db.commit()
    exp = await add_premium(user_id, row["days"])
    return True, (row["days"], exp)