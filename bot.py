import sqlite3
import re
import os

# PostgreSQL (Supabase) uchun moslash qatlami. Child botlar alohida SQLite faylida qoladi.
try:
    import psycopg2
    from psycopg2.extras import DictCursor
except ImportError:
    psycopg2 = None
    DictCursor = None

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

class PGCursor:
    def __init__(self, cur, last_id=None):
        self._cur = cur
        self.lastrowid = last_id
    def fetchone(self): return self._cur.fetchone()
    def fetchall(self): return self._cur.fetchall()
    def __iter__(self): return iter(self._cur)
    @property
    def rowcount(self): return self._cur.rowcount

class PGConnection:
    def __init__(self, url):
        if not psycopg2:
            raise RuntimeError("Render Requirements ga psycopg2-binary qo'shing")
        self._c = psycopg2.connect(url, cursor_factory=DictCursor, connect_timeout=20)
        self._last_id = None
    @property
    def row_factory(self): return None
    @row_factory.setter
    def row_factory(self, value): pass
    def _sql(self, sql):
        q = sql.strip()
        if q.upper() == "SELECT LAST_INSERT_ROWID()":
            return "SELECT %s AS last_insert_rowid", ("last_insert",)
        if q.upper() == "BEGIN IMMEDIATE":
            return "BEGIN", False
        if q.upper().startswith("PRAGMA JOURNAL_MODE") or q.upper().startswith("PRAGMA FOREIGN_KEYS"):
            return "SELECT 1", False
        m = re.match(r"PRAGMA\s+table_info\(([^)]+)\)", q, re.I)
        if m:
            table=m.group(1).strip('"` ')
            return ("SELECT ordinal_position AS cid, column_name AS name, data_type AS type, "
                    "CASE WHEN is_nullable='NO' THEN 1 ELSE 0 END AS notnull, "
                    "column_default AS dflt_value, 0 AS pk FROM information_schema.columns "
                    "WHERE table_schema='public' AND table_name=%s ORDER BY ordinal_position", ("table_info", table))
        q = re.sub(r"INSERT\s+OR\s+IGNORE\s+INTO", "INSERT INTO", q, flags=re.I)
        ignore = bool(re.search(r"INSERT\s+OR\s+IGNORE", sql, re.I))
        replace = bool(re.search(r"INSERT\s+OR\s+REPLACE", sql, re.I))
        q = re.sub(r"INSERT\s+OR\s+REPLACE\s+INTO", "INSERT INTO", q, flags=re.I)
        if re.match(r"(CREATE|ALTER)\s+", q, re.I):
            q = pg_schema(q)
        q = q.replace("?", "%s")
        if ignore and "ON CONFLICT" not in q.upper():
            q += " ON CONFLICT DO NOTHING"
        elif replace and "ON CONFLICT" not in q.upper():
            mcols = re.search(r'INSERT\s+INTO\s+([\w\"]+)\s*\(([^)]+)\)', q, re.I)
            if mcols:
                cols=[x.strip().strip('"') for x in mcols.group(2).split(',')]
                # For replace semantics, update every supplied column except common key columns.
                keys={'id','user_id','game_id','paket_id','key','code','token','bot_id','country_code','invited_user_id','payment_id'}
                upd=[x for x in cols if x.lower() not in keys]
                if upd:
                    q += " ON CONFLICT DO UPDATE SET " + ",".join(f'"{x}"=EXCLUDED."{x}"' for x in upd)
                else:
                    q += " ON CONFLICT DO NOTHING"
        return q, False
    def execute(self, sql, params=()):
        query, metadata = self._sql(sql)
        cur=self._c.cursor()
        if isinstance(metadata, tuple) and metadata and metadata[0] == "last_insert":
            cur.execute(query, (self._last_id,))
            return PGCursor(cur)
        if isinstance(metadata, tuple) and metadata and metadata[0] == "table_info":
            cur.execute(query, (metadata[1],))
            return PGCursor(cur)
        # SQLite INSERT OR REPLACE uchun PostgreSQL'da PK/unique target shart.
        # Avval eski noto'g'ri ON CONFLICT DO UPDATE qismini topib, jadval PK sini aniqlaymiz.
        replace_match = re.search(r"\s+ON\s+CONFLICT\s+DO\s+UPDATE\s+SET\s+(.+)$", query, re.I | re.S)
        if replace_match:
            update_clause = replace_match.group(1).strip()
            base_query = query[:replace_match.start()].rstrip()
            table_match_tmp = re.match(r'\s*INSERT\s+INTO\s+([\w"]+)', base_query, re.I)
            if table_match_tmp:
                table_name = table_match_tmp.group(1).strip('"').split('.')[-1]
                pk_cur = self._c.cursor()
                pk_cur.execute("""
                    SELECT a.attname
                    FROM pg_index i
                    JOIN pg_class t ON t.oid = i.indrelid
                    JOIN pg_namespace n ON n.oid = t.relnamespace
                    JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(i.indkey)
                    WHERE i.indisprimary AND n.nspname = 'public' AND t.relname = %s
                    ORDER BY array_position(i.indkey, a.attnum)
                """, (table_name,))
                pk_cols = [row[0] for row in pk_cur.fetchall()]
                pk_cur.close()
                if pk_cols:
                    target = ", ".join('"' + col.replace('"', '""') + '"' for col in pk_cols)
                    query = base_query + " ON CONFLICT (" + target + ") DO UPDATE SET " + update_clause
                else:
                    query = base_query + " ON CONFLICT DO NOTHING"
            else:
                query = base_query + " ON CONFLICT DO NOTHING"
        # sqlite lastrowid replacement: ask PostgreSQL to return generated id.
        is_insert = bool(re.match(r'\s*INSERT\s+INTO\s+([\w"]+)', query, re.I))
        table_match = re.match(r'\s*INSERT\s+INTO\s+([\w"]+)', query, re.I)
        has_returning = " RETURNING " in query.upper()
        if is_insert and table_match and not has_returning and not re.search(r"ON CONFLICT DO NOTHING\s*$", query, re.I):
            table=table_match.group(1).strip('"')
            # Tables with generated integer ids only; other inserts need no lastrowid.
            if table.lower() in {'payments','orders','withdrawals','balance_history','omonats','external_orders','web_auth_codes','web_orders'}:
                query += " RETURNING id"
        cur.execute(query, params or ())
        last_id=None
        if " RETURNING id" in query.upper():
            row=cur.fetchone()
            if row:
                last_id=row['id']
        if last_id is not None:
            self._last_id = last_id
        return PGCursor(cur, last_id)
    def rollback(self): self._c.rollback()
    def executescript(self, script):
        # init_db schema statements are simple CREATE TABLE/INDEX statements.
        cur=self._c.cursor()
        for stmt in script.split(';'):
            stmt=stmt.strip()
            if stmt: cur.execute(pg_schema(stmt))
        return PGCursor(cur)
    def commit(self): self._c.commit()
    def close(self): self._c.close()


def pg_schema(sql):
    sql=re.sub(r"INTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT", "BIGSERIAL PRIMARY KEY", sql, flags=re.I)
    sql=re.sub(r"\bREAL\b", "DOUBLE PRECISION", sql, flags=re.I)
    sql=re.sub(r"\bINTEGER\b", "BIGINT", sql, flags=re.I)
    return sql

def db_connect(path=None, timeout=30):
    # Asosiy DB Supabase PostgreSQL; child bot DBlari avvalgidek SQLite.
    if path == MAIN_DB or path is None:
        if not DATABASE_URL:
            raise RuntimeError("Render Environment'da DATABASE_URL yo'q")
        return PGConnection(DATABASE_URL)
    c=sqlite3.connect(path, timeout=timeout)
    c.row_factory=sqlite3.Row
    return c
import logging
import uuid
import json
import os
import asyncio
import threading
import contextvars
import hashlib
import hmac
import base64
import html
import re
from pathlib import Path

try:
    from cryptography.fernet import Fernet, InvalidToken
except Exception:
    Fernet = None
    InvalidToken = Exception

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from decimal import Decimal, InvalidOperation
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests

from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
)

from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    MessageHandler,
    ContextTypes,
    filters,
)


# ============================================================
# SOZLAMALAR
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()

ADMIN_ID_RAW = os.getenv("ADMIN_ID", "").strip()

try:
    ADMIN_ID = int(ADMIN_ID_RAW)
except (ValueError, TypeError):
    ADMIN_ID = 0

BAY2GAME_API_KEY = os.getenv("BAY2GAME_API_KEY", "").strip()
PLAYPAY_API_KEY = os.getenv("PLAYPAY_API_KEY", "").strip()
PLAYPAY_BASE = os.getenv("PLAYPAY_BASE", "https://playpay.uz/api/v1").rstrip("/")
ORDER_CHANNEL_ID = os.getenv("ORDER_CHANNEL_ID", "@Donuz_Buyurtmlar").strip() or "@Donuz_Buyurtmlar"
BAY2GAME_BASE = os.getenv("BAY2GAME_BASE", "https://api.bay2game.com/api").rstrip("/")
if "bay2game.xyz" in BAY2GAME_BASE:
    BAY2GAME_BASE = "https://api.bay2game.com/api"
# YuPay faqat Roblox katalogi/buyurtmalari uchun ishlatiladi.
_yupay_base_raw = os.getenv("YUPAY_BASE", "https://api.yupay.uz")
_yupay_base_match = re.search(r"https?://[^\s\"']+", _yupay_base_raw or "")
YUPAY_BASE = (_yupay_base_match.group(0) if _yupay_base_match else "https://api.yupay.uz").rstrip("/")
YUPAY_API_KEY = os.getenv("YUPAY_API_KEY", "").strip()  # ypk_... Bearer kaliti
YUPAY_KEY_ID = os.getenv("YUPAY_KEY_ID", "").strip()    # ypm_... HMAC kalit ID
YUPAY_SECRET = os.getenv("YUPAY_SECRET", "").strip()    # ypms_... HMAC maxfiy kalit
try:
    YUPAY_USD_UZS = Decimal(os.getenv("YUPAY_USD_UZS", os.getenv("BAY2GAME_USD_UZS", "13000")))
except Exception:
    YUPAY_USD_UZS = Decimal("13000")
# Bay2Game narxlari USD da. Kurs Render ENV orqali beriladi; admin ustamasi bot ichida boshqariladi.
try:
    BAY2GAME_USD_UZS = Decimal(os.getenv("BAY2GAME_USD_UZS", "13000"))
except Exception:
    BAY2GAME_USD_UZS = Decimal("13000")

# Eski maxsus IDlar (Grand Mobile narxlari o'zgarmaydi)
PUBG_GAME_ID = 141
PUBG_GLOBAL_GAME_ID = 142  # PUBG Mobile Global, alohida API katalogi bo'lsa
MOBILE_LEGENDS_GAME_ID = 54
MOBILE_LEGENDS_GLOBAL_GAME_ID = 143
GRAND_MOBILE_GAME_ID = 999001
ROBLOX_GAME_ID = 999002
GOOGLE_PLAY_GAME_ID = 999003

# Grand Mobile — faqat manual buyurtma, narxlar o'zgartirilmaydi
GRAND_MOBILE_PRICES = {
    15: 3000,
    30: 5500,
    90: 15500,
    150: 26000,
    200: 34000,
    300: 53000,
    400: 71500,
    500: 85000,
    1000: 169000,
    1500: 258000,
    2000: 345000,
    2500: 422000,
    3000: 519000,
}

# 0 = Bay2Game API narxiga ustama qo'shilmaydi
DEFAULT_MARKUP = Decimal("0")

# Balans to'ldirish kartasi
PAYMENT_CARD = os.getenv("PAYMENT_CARD", "").strip()

# Telegram Stars / Premium ham Bay2Game katalogi va buyurtma API orqali ishlaydi.
TELEGRAM_MARKUP_PERCENT = Decimal("0")

# SIM ustamasi sozlamasi
SIM_MARKUP_PERCENT = Decimal(os.getenv("SIM_MARKUP_PERCENT", "35"))

# SQLite
DB = "bot.db"
MAIN_DB = DB
CURRENT_DB = contextvars.ContextVar("current_db", default=MAIN_DB)
CHILD_APPS = {}
CHILD_TASKS = {}
MAIN_BOT_ID = 0
MAIN_BOT_USERNAME = ""
CHILD_DIR = Path("data/child_bots")
CHILD_DIR.mkdir(parents=True, exist_ok=True)


def active_db():
    return CURRENT_DB.get() or MAIN_DB


def set_active_db_for_bot(bot_id):
    if int(bot_id or 0) == int(MAIN_BOT_ID or 0):
        CURRENT_DB.set(MAIN_DB)
        return MAIN_DB
    c = db_connect(MAIN_DB, timeout=30)
    c.row_factory = sqlite3.Row
    row = c.execute("SELECT db_path FROM child_bots WHERE bot_id=?", (int(bot_id),)).fetchone()
    c.close()
    path = row["db_path"] if row and row["db_path"] else MAIN_DB
    CURRENT_DB.set(path)
    return path


def main_conn():
    c = db_connect(MAIN_DB, timeout=30)
    c.row_factory = sqlite3.Row
    return c

# Render Web Service porti
try:
    PORT = int(os.getenv("PORT", "10000"))
except (ValueError, TypeError):
    PORT = 10000


# ============================================================
# LOG
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger(__name__)


async def notify_order_channel(context, message):
    """Har bir bot buyurtmasini asosiy bot orqali Donuz kanaliga yuboradi."""
    try:
        return await asyncio.to_thread(web_notify_order_channel, message)
    except Exception as exc:
        log.error("Buyurtma kanaliga xabar yuborilmadi (%s): %s", ORDER_CHANNEL_ID, type(exc).__name__)
        return False


def web_notify_order_channel(message):
    """Sayt buyurtmalari uchun kanalga xabar yuborish."""
    if not BOT_TOKEN:
        log.error("Buyurtma kanaliga xabar yuborilmadi: BOT_TOKEN yo'q")
        return False
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": ORDER_CHANNEL_ID, "text": message},
            timeout=20,
        )
        data = response.json() if response.content else {}
        if not response.ok or not data.get("ok"):
            log.error("Kanal xabari Telegram tomonidan rad etildi: %s", data.get("description", response.status_code))
            return False
        return True
    except Exception as exc:
        log.exception("Sayt buyurtmasini kanalga yuborishda xato: %s", type(exc).__name__)
        return False



# ============================================================
# WEB SAYT API
# ============================================================

WEB_SESSION_HOURS = 2
WEB_AUTH_MINUTES = 10

def _json_bytes(data):
    return json.dumps(data, ensure_ascii=False).encode("utf-8")


def _web_send_telegram_message(user_id, text):
    if not BOT_TOKEN:
        return False
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": int(user_id), "text": text},
            timeout=15,
        )
        return bool(r.ok and r.json().get("ok"))
    except Exception:
        log.exception("Web auth Telegram xatosi")
        return False


def _web_cleanup():
    now = datetime.now().isoformat()
    c = main_conn()
    c.execute("DELETE FROM web_auth_codes WHERE expires_at < ? OR used=1", (now,))
    c.execute("DELETE FROM web_sessions WHERE expires_at < ?", (now,))
    c.commit()
    c.close()


def web_request_auth_code(user_id):
    _web_cleanup()
    c = main_conn()
    user = c.execute(
        "SELECT user_id FROM users WHERE user_id=?",
        (int(user_id),)
    ).fetchone()
    if not user:
        c.close()
        return False, "Telegram botda /start bosing, keyin qayta urinib ko'ring."

    code = str(uuid.uuid4().int)[-6:]
    expires = datetime.now() + timedelta(minutes=WEB_AUTH_MINUTES)

    c.execute(
        "INSERT INTO web_auth_codes(user_id,code,expires_at,used,created_at) VALUES(?,?,?,?,?)",
        (int(user_id), code, expires.isoformat(), 0, datetime.now().isoformat())
    )
    c.commit()
    c.close()

    sent = _web_send_telegram_message(
        user_id,
        "🌐 GAME DONAT saytiga kirish kodi:\n\n"
        f"🔐 {code}\n\n"
        f"⏱ Kod {WEB_AUTH_MINUTES} daqiqa amal qiladi.\n"
        "Bu kodni hech kimga bermang."
    )
    if not sent:
        return False, "Telegram xabarini yuborib bo'lmadi."
    return True, "Tasdiqlash kodi Telegram botingizga yuborildi."


def web_verify_auth_code(user_id, code):
    _web_cleanup()
    c = main_conn()
    row = c.execute(
        """
        SELECT id FROM web_auth_codes
        WHERE user_id=? AND code=? AND used=0 AND expires_at>=?
        ORDER BY id DESC LIMIT 1
        """,
        (int(user_id), str(code).strip(), datetime.now().isoformat())
    ).fetchone()
    if not row:
        c.close()
        return None

    c.execute("UPDATE web_auth_codes SET used=1 WHERE id=?", (row["id"],))
    token = uuid.uuid4().hex + uuid.uuid4().hex
    expires = datetime.now() + timedelta(hours=WEB_SESSION_HOURS)
    c.execute(
        "INSERT INTO web_sessions(token,user_id,expires_at,created_at) VALUES(?,?,?,?)",
        (token, int(user_id), expires.isoformat(), datetime.now().isoformat())
    )
    c.commit()
    c.close()
    return token


def web_session_user(token):
    if not token:
        return None
    _web_cleanup()
    c = main_conn()
    row = c.execute(
        "SELECT user_id FROM web_sessions WHERE token=? AND expires_at>=?",
        (str(token), datetime.now().isoformat())
    ).fetchone()
    c.close()
    return int(row["user_id"]) if row else None


def web_catalog():
    c = main_conn()
    games = c.execute(
        "SELECT game_id,name,id_label,requires_server,amount_based "
        "FROM games WHERE active=1 ORDER BY game_id"
    ).fetchall()
    result = []

    for g in games:
        products = c.execute(
            """
            SELECT paket_id,package_name,api_price_uzs,sale_price
            FROM products
            WHERE game_id=? AND active=1
            ORDER BY paket_id
            """,
            (g["game_id"],)
        ).fetchall()

        result.append({
            "game_id": int(g["game_id"]),
            "name": g["name"],
            "id_label": g["id_label"],
            "requires_server": bool(g["requires_server"]),
            "amount_based": bool(g["amount_based"]),
            "packages": [
                {
                    "paket_id": int(p["paket_id"]),
                    "name": p["package_name"],
                    "api_price_uzs": float(p["api_price_uzs"] or 0),
                    "price": float(p["sale_price"] or 0),
                }
                for p in products
            ],
        })

    c.close()

    # Grand Mobile manual katalogi
    result.append({
        "game_id": GRAND_MOBILE_GAME_ID,
        "name": "Grand Mobile",
        "id_label": "Grand Mobile ID",
        "requires_server": False,
        "amount_based": False,
        "manual": True,
        "packages": [
            {
                "paket_id": int(gc),
                "name": f"{gc} GC",
                "api_price_uzs": float(price),
                "price": float(price),
            }
            for gc, price in GRAND_MOBILE_PRICES.items()
        ],
    })
    return result


def web_check_id(payload):
    game_id = int(payload.get("game_id", 0))
    player_id = str(payload.get("player_id", "")).strip()
    server_id = str(payload.get("server_id", "")).strip()
    charname = str(payload.get("charname", "")).strip()

    if not player_id:
        return {"ok": False, "error": "ID kiritilmagan."}

    if game_id == GRAND_MOBILE_GAME_ID:
        return {
            "ok": True,
            "manual": True,
            "player_id": player_id,
            "message": "Grand Mobile buyurtmasi manual tekshiriladi."
        }

    status, data = playpay_check_id(
        game_id, player_id,
        server_id=server_id or None,
        charname=charname or None
    )

    if status and isinstance(data, dict):
        data["http_status"] = status
        return data

    return {"ok": False, "error": "ID tekshirishda xatolik."}


def web_create_order(payload, user_id):
    """Sayt buyurtmasi: buyurtma tarixi DBga yozilmaydi, xabar mijoz va kanalga boradi."""
    try:
        game_id = int(payload.get("game_id", 0))
        paket_id = int(payload.get("paket_id", 0))
    except (TypeError, ValueError):
        return {"ok": False, "error": "O'yin yoki paket noto'g'ri."}

    player_id = str(payload.get("player_id", "")).strip()
    server_id = str(payload.get("server_id", "")).strip()
    if not player_id:
        return {"ok": False, "error": "ID kiritilmagan."}

    c = main_conn()
    p = c.execute(
        "SELECT * FROM products WHERE game_id=? AND paket_id=? AND active=1",
        (game_id, paket_id)
    ).fetchone()
    c.close()

    if game_id == GRAND_MOBILE_GAME_ID:
        if paket_id not in GRAND_MOBILE_PRICES:
            return {"ok": False, "error": "Grand Mobile paketi topilmadi."}
        price = Decimal(str(GRAND_MOBILE_PRICES[paket_id]))
        product_name = f"Grand Mobile - {paket_id} GC"
    else:
        if not p:
            return {"ok": False, "error": "Paket topilmadi."}
        price = Decimal(str(p["sale_price"] or 0))
        product_name = p["package_name"]

    if price <= 0:
        return {"ok": False, "error": "Narx noto'g'ri."}

    balance = Decimal(str(get_balance(user_id)))
    if balance < price:
        return {"ok": False, "error": "Balans yetarli emas.", "balance": float(balance), "required": float(price)}

    if game_id != GRAND_MOBILE_GAME_ID:
        check = web_check_id({"game_id": game_id, "player_id": player_id, "server_id": server_id})
        if not check.get("ok"):
            return {"ok": False, "error": "ID tekshirilmadi.", "details": check}

    # Mablag'ni yechish; order ma'lumotlari alohida jadvalga yozilmaydi.
    add_balance(user_id, -price, "order_hold", f"Sayt buyurtmasi: {product_name}")
    now_text = datetime.now(ZoneInfo("Asia/Tashkent")).strftime("%d.%m.%Y %H:%M:%S")

    if game_id == GRAND_MOBILE_GAME_ID:
        notice = (
            f"🚗 YANGI GRAND MOBILE BUYURTMA\n\n"
            f"📦 {product_name}\n🆔 ID: {player_id}\n"
            f"💰 {price:,.0f} so'm\n👤 Telegram ID: {user_id}\n"
            f"🕒 {now_text}\n📊 Holat: Manual tekshiruvda"
        )
        sent_channel = web_notify_order_channel(notice)
        sent_user = _web_send_telegram_message(
            user_id,
            "✅ Buyurtmangiz qabul qilindi!\n\n" + notice
        )
        if not sent_channel or not sent_user:
            log.error("Grand Mobile web buyurtma xabari to'liq yuborilmadi: channel=%s user=%s", sent_channel, sent_user)
        return {"ok": True, "status": "manual_pending", "message": "Buyurtma qabul qilindi. Telegram xabaringizni tekshiring."}

    body = {"game_id": game_id, "paket_id": paket_id, "player_id": player_id}
    if server_id:
        body["server_id"] = server_id
    status, data = api_post("/order", body)

    if not isinstance(data, dict) or not data.get("ok"):
        add_balance(user_id, price, "order_refund", f"Sayt buyurtmasi bekor qilindi: {str(data)[:200]}")
        return {"ok": False, "error": "Buyurtmani bajarib bo'lmadi. Pul balansingizga qaytarildi."}

    provider_order_id = str(data.get("order_id", ""))
    order_status = str(data.get("status", "processing"))
    buyurtma_yoz(0, user_id, provider_order_id, game_id, paket_id, product_name,
                 player_id, price, order_status, server_id)
    notice = (
        f"🛒 YANGI BUYURTMA\n\n📦 {product_name}\n"
        f"🆔 O'yinchi ID: {player_id}\n"
        + (f"🌐 Server ID: {server_id}\n" if server_id else "")
        + f"💰 Summa: {price:,.0f} so'm\n👤 Telegram ID: {user_id}\n"
        f"🕒 {now_text}\n🔢 Provayder ID: {provider_order_id or '-'}\n📊 Holat: {order_status}"
    )
    sent_channel = web_notify_order_channel(notice)
    sent_user = _web_send_telegram_message(user_id, "✅ Buyurtmangiz qabul qilindi!\n\n" + notice)
    if not sent_channel or not sent_user:
        log.error("Web buyurtma xabari to'liq yuborilmadi: channel=%s user=%s", sent_channel, sent_user)

    return {"ok": True, "status": order_status, "provider_order_id": provider_order_id,
            "message": "Buyurtma qabul qilindi. Telegram xabaringizni tekshiring."}


# ============================================================
# XAVFSIZLIK: SKANER / EKSPLOIT URINISHLARINI BLOKLASH
# ============================================================

SEC_BLOCK_MIN = 10080  # 7 kun
SEC_TRAPS = (
    "/.env", "/.git", "/.aws", "/.ssh", "/.htaccess",
    "/wp-admin", "/wp-login.php", "/wp-content", "/xmlrpc.php",
    "/phpmyadmin", "/config.php", "/cgi-bin", "/actuator",
    "/vendor/phpunit", "/server-status",
)
_sec_blocked = {}  # ip -> blok tugash vaqti (unix)
_sec_lock = threading.Lock()


def _sec_client_ip(handler):
    # Render proksi orqasida: haqiqiy IP X-Forwarded-For ning birinchi qiymati.
    xff = handler.headers.get("X-Forwarded-For", "")
    ip = xff.split(",")[0].strip() if xff else ""
    return ip or handler.client_address[0]


def _sec_notify(ip, path):
    if not BOT_TOKEN or not ADMIN_ID:
        return

    def _send():
        text = (
            "\U0001F6A8 XAVFSIZLIK OGOHLANTIRISHI (IP BLOKLANDI)\n"
            "\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\u2501\n"
            f"\U0001F310 IP: {ip}\n"
            "\u26A0\uFE0F Sabab: Eksploit/skaner urinishi\n"
            f"\U0001F517 Manzil: {path[:200]}\n"
            f"\u23F1 Bloklash muddati: {SEC_BLOCK_MIN} daqiqa"
        )
        try:
            requests.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                json={"chat_id": ADMIN_ID, "text": text},
                timeout=5,
            )
        except Exception:
            log.warning("Xavfsizlik xabari yuborilmadi")

    threading.Thread(target=_send, daemon=True).start()


def sec_init():
    """Jadval yaratadi va muddati tugamagan bloklarni bazadan xotiraga yuklaydi."""
    import time
    try:
        c = db_connect(MAIN_DB)
        try:
            c.execute(
                "CREATE TABLE IF NOT EXISTS blocked_ips("
                "ip TEXT PRIMARY KEY, blocked_until INTEGER NOT NULL, "
                "path TEXT DEFAULT '', created_at TEXT DEFAULT '')"
            )
            now = int(time.time())
            c.execute("DELETE FROM blocked_ips WHERE blocked_until <= ?", (now,))
            rows = c.execute("SELECT ip, blocked_until FROM blocked_ips").fetchall()
            c.commit()
        finally:
            c.close()
        with _sec_lock:
            for r in rows:
                _sec_blocked[r[0]] = float(r[1])
        log.info("Bloklangan IP lar yuklandi: %s ta", len(rows))
    except Exception:
        log.exception("Bloklangan IP larni yuklashda xato")


def _sec_save(ip, until, path):
    def _run():
        try:
            c = db_connect(MAIN_DB)
            try:
                c.execute(
                    "INSERT INTO blocked_ips(ip, blocked_until, path, created_at) "
                    "VALUES(?,?,?,?) ON CONFLICT(ip) DO UPDATE SET "
                    "blocked_until=excluded.blocked_until, path=excluded.path",
                    (ip, int(until), path[:200], datetime.utcnow().isoformat()),
                )
                c.commit()
            finally:
                c.close()
        except Exception:
            log.exception("IP bloki bazaga yozilmadi")

    threading.Thread(target=_run, daemon=True).start()


def _sec_check(handler):
    """True qaytarsa - so'rov bloklanishi kerak."""
    import time
    from urllib.parse import urlparse

    ip = _sec_client_ip(handler)
    path = urlparse(handler.path).path
    now = time.time()

    with _sec_lock:
        if len(_sec_blocked) > 5000:
            for k in [k for k, v in _sec_blocked.items() if v <= now]:
                _sec_blocked.pop(k, None)

        if _sec_blocked.get(ip, 0) > now:
            return True

        if path.lower().startswith(SEC_TRAPS):
            _sec_blocked[ip] = now + SEC_BLOCK_MIN * 60
            log.warning("IP bloklandi: %s | %s", ip, path[:200])
            _sec_save(ip, _sec_blocked[ip], path)
            _sec_notify(ip, path)
            return True

    return False


class WebAPIHandler(BaseHTTPRequestHandler):

    def parse_request(self):
        # Barcha metodlar (GET/POST/HEAD/OPTIONS) uchun bitta tekshiruv nuqtasi.
        if not super().parse_request():
            return False
        if _sec_check(self):
            self.send_response(403)
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()
            return False
        return True

    def _cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")

    def _reply(self, data, status=200):
        raw = _json_bytes(data)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self._cors()
        self.end_headers()
        self.wfile.write(raw)

    def _body(self):
        try:
            n = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(n) if n else b"{}"
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {}

    def _auth_token(self):
        h = self.headers.get("Authorization", "")
        if h.lower().startswith("bearer "):
            return h[7:].strip()
        return ""

    def do_HEAD(self):
        from urllib.parse import urlparse
        if urlparse(self.path).path in ("/", "/health"):
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", "0")
            self._cors()
            self.end_headers()
        else:
            self.send_response(404)
            self.end_headers()

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.end_headers()

    def do_GET(self):
        from urllib.parse import urlparse

        path = urlparse(self.path).path

        try:
            if path == "/" or path == "/health":
                return self._reply({
                    "ok": True,
                    "service": "GAME DONAT",
                    "status": "online",
                })

            if path == "/api/catalog":
                return self._reply({"ok": True, "games": web_catalog()})

            if path == "/api/me":
                uid = web_session_user(self._auth_token())
                if not uid:
                    return self._reply({"ok": False, "error": "Kirish talab qilinadi."}, 401)
                return self._reply({
                    "ok": True,
                    "user_id": uid,
                    "balance": float(get_balance(uid)),
                })

            return self._reply({"ok": False, "error": "Endpoint topilmadi."}, 404)

        except Exception:
            log.exception("Web GET API xatosi")
            return self._reply({"ok": False, "error": "Server xatosi."}, 500)

    def do_POST(self):
        from urllib.parse import urlparse

        path = urlparse(self.path).path
        payload = self._body()

        try:
            if path == "/api/auth/request":
                try:
                    uid = int(payload.get("telegram_id", 0))
                except Exception:
                    uid = 0
                if not uid:
                    return self._reply({"ok": False, "error": "Telegram ID noto'g'ri."}, 400)
                ok, msg = web_request_auth_code(uid)
                return self._reply({"ok": ok, "message": msg}, 200 if ok else 400)

            if path == "/api/auth/verify":
                try:
                    uid = int(payload.get("telegram_id", 0))
                except Exception:
                    uid = 0
                token = web_verify_auth_code(uid, payload.get("code", ""))
                if not token:
                    return self._reply({"ok": False, "error": "Kod noto'g'ri yoki muddati tugagan."}, 401)
                return self._reply({
                    "ok": True,
                    "token": token,
                    "user_id": uid,
                    "balance": float(get_balance(uid)),
                })

            if path == "/api/check-id":
                result = web_check_id(payload)
                return self._reply(result, 200 if result.get("ok") else 400)

            if path == "/api/order":
                uid = web_session_user(self._auth_token())
                if not uid:
                    return self._reply({"ok": False, "error": "Avval Telegram orqali kiring."}, 401)
                result = web_create_order(payload, uid)
                return self._reply(result, 200 if result.get("ok") else 400)

            return self._reply({"ok": False, "error": "Endpoint topilmadi."}, 404)

        except Exception:
            log.exception("Web POST API xatosi")
            return self._reply({"ok": False, "error": "Server xatosi."}, 500)


# ============================================================
# RENDER HEALTH SERVER
# ============================================================

class HealthHandler(WebAPIHandler):
    pass


def start_health_server():

    try:
        server = ThreadingHTTPServer(
            ("0.0.0.0", PORT),
            WebAPIHandler
        )

        log.info(
            "Render Web/API server ishga tushdi: 0.0.0.0:%s",
            PORT
        )

        server.serve_forever()

    except Exception:
        log.exception("HTTP Web/API server xatosi")


# ============================================================
# DATABASE
# ============================================================

def conn():

    c = db_connect(active_db(), timeout=30)

    c.row_factory = sqlite3.Row

    return c


def init_db():

    c = conn()

    c.executescript("""
    CREATE TABLE IF NOT EXISTS users(
        user_id INTEGER PRIMARY KEY,
        username TEXT DEFAULT '',
        first_name TEXT DEFAULT '',
        balance REAL DEFAULT 0,
        created_at TEXT
    );

    CREATE TABLE IF NOT EXISTS payments(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER,
        amount REAL DEFAULT 0,
        requested_amount REAL DEFAULT 0,
        approved_amount REAL DEFAULT 0,
        photo_id TEXT,
        status TEXT DEFAULT 'pending',
        created_at TEXT,
        approved_at TEXT
    );

    CREATE TABLE IF NOT EXISTS games(
        game_id INTEGER PRIMARY KEY,
        name TEXT,
        id_label TEXT DEFAULT 'Player ID',
        requires_server INTEGER DEFAULT 0,
        amount_based INTEGER DEFAULT 0,
        active INTEGER DEFAULT 1,
        updated_at TEXT
    );

    CREATE TABLE IF NOT EXISTS products(
        game_id INTEGER,
        paket_id INTEGER,
        game_name TEXT,
        package_name TEXT,
        price_usd REAL DEFAULT 0,
        api_price_uzs REAL DEFAULT 0,
        sale_price REAL DEFAULT 0,
        active INTEGER DEFAULT 1,
        updated_at TEXT,
        PRIMARY KEY(game_id, paket_id)
    );

    CREATE TABLE IF NOT EXISTS orders(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        bot_id INTEGER NOT NULL DEFAULT 0,
        user_id INTEGER,
        playpay_order_id TEXT,
        game_id INTEGER,
        paket_id INTEGER,
        product_name TEXT,
        player_id TEXT,
        fields_json TEXT,
        cost_usd REAL DEFAULT 0,
        charged_usd REAL DEFAULT 0,
        sale_price REAL DEFAULT 0,
        status TEXT,
        created_at TEXT,
        updated_at TEXT,
        notified TEXT DEFAULT '0'
    );

    CREATE TABLE IF NOT EXISTS promo_codes(
        code TEXT PRIMARY KEY,
        percent REAL,
        max_uses INTEGER DEFAULT 0,
        used INTEGER DEFAULT 0,
        active INTEGER DEFAULT 1
    );

    CREATE TABLE IF NOT EXISTS promo_users(
        user_id INTEGER,
        code TEXT,
        PRIMARY KEY(user_id, code)
    );

    CREATE TABLE IF NOT EXISTS settings(
        key TEXT PRIMARY KEY,
        value TEXT
    );

    CREATE TABLE IF NOT EXISTS main_bot_users(
        user_id INTEGER PRIMARY KEY,
        first_started_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS referrals(
        invited_user_id INTEGER PRIMARY KEY,
        referrer_user_id INTEGER NOT NULL,
        bonus REAL NOT NULL DEFAULT 100,
        created_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS withdrawals(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL,
        amount REAL NOT NULL,
        payment_details TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        created_at TEXT NOT NULL,
        decided_at TEXT DEFAULT ''
    );

    CREATE TABLE IF NOT EXISTS balance_history(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER,
        amount REAL,
        type TEXT,
        note TEXT,
        created_at TEXT
    );

    CREATE TABLE IF NOT EXISTS omonats(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL,
        principal REAL NOT NULL,
        profit REAL NOT NULL,
        status TEXT NOT NULL DEFAULT 'active',
        started_at TEXT NOT NULL,
        matures_at TEXT NOT NULL,
        closed_at TEXT DEFAULT '',
        paid_at TEXT DEFAULT ''
    );
    CREATE INDEX IF NOT EXISTS idx_omonats_due ON omonats(status, matures_at);
    CREATE INDEX IF NOT EXISTS idx_omonats_user ON omonats(user_id, id);

    CREATE TABLE IF NOT EXISTS child_bots(
        bot_id INTEGER PRIMARY KEY,
        bot_username TEXT DEFAULT '',
        bot_name TEXT DEFAULT '',
        owner_user_id INTEGER NOT NULL,
        owner_username TEXT DEFAULT '',
        token_enc TEXT NOT NULL,
        db_path TEXT NOT NULL,
        created_at TEXT NOT NULL,
        trial_until TEXT NOT NULL,
        subscription_until TEXT DEFAULT '',
        grace_until TEXT NOT NULL,
        status TEXT DEFAULT 'trial',
        markup_uzs REAL DEFAULT 0
    );
    """)

    # Eski bazalarda payments jadvali turlicha bo'lishi mumkin.
    # Kerakli ustunlarni qo'shamiz; eski majburiy amount ustunini saqlab qolamiz.
    payment_columns = {
        r["name"]
        for r in c.execute("PRAGMA table_info(payments)").fetchall()
    }
    payment_migrations = {
        # Eski bazalarda amount ustuni NOT NULL bo'lishi mumkin.
        # Yangi va eski sxemalarni bir xil ishlashi uchun ikkala summa ustuni saqlanadi.
        "amount": "REAL DEFAULT 0",
        "requested_amount": "REAL DEFAULT 0",
        "approved_amount": "REAL DEFAULT 0",
        "photo_id": "TEXT DEFAULT ''",
        "status": "TEXT DEFAULT 'pending'",
        "created_at": "TEXT DEFAULT ''",
        "approved_at": "TEXT DEFAULT ''",
    }
    for column, definition in payment_migrations.items():
        if column not in payment_columns:
            c.execute(
                f"ALTER TABLE payments ADD COLUMN {column} {definition}"
            )
    c.commit()
    c.close()

    set_default(
        "payment_card",
        PAYMENT_CARD
    )
    set_default("donat_markup_percent", DEFAULT_MARKUP)
    set_default("roblox_markup_percent", DEFAULT_MARKUP)
    set_default("google_play_markup_percent", DEFAULT_MARKUP)
    set_default("bay2game_usd_uzs", os.getenv("BAY2GAME_USD_UZS", "13000"))
    set_default("stars_markup_percent", TELEGRAM_MARKUP_PERCENT)
    set_default("stars_unit_price_uzs", "0")
    set_default("premium_markup_percent", TELEGRAM_MARKUP_PERCENT)
    set_default("sim_markup_percent", SIM_MARKUP_PERCENT)
    set_default("referral_bonus_uzs", "100")

    if active_db() == MAIN_DB:
        c = conn()
        c.execute("""
            CREATE TABLE IF NOT EXISTS custom_prices(
                country_code TEXT PRIMARY KEY,
                custom_price REAL NOT NULL
            )
        """)
        c.commit()
        c.close()


def set_default(key, value):

    c = conn()

    c.execute(
        """
        INSERT OR IGNORE INTO settings
        (key,value)
        VALUES (?,?)
        """,
        (
            key,
            str(value)
        )
    )

    c.commit()
    c.close()


def get_setting(key, default=""):

    c = conn()

    r = c.execute(
        """
        SELECT value
        FROM settings
        WHERE key=?
        """,
        (key,)
    ).fetchone()

    c.close()

    return r["value"] if r else default


def set_setting(key, value):

    c = conn()

    c.execute(
        """
        INSERT OR REPLACE INTO settings
        (key,value)
        VALUES (?,?)
        """,
        (
            key,
            str(value)
        )
    )

    c.commit()
    c.close()


# ============================================================
# QO'SHIMCHA PROVIDERLAR UCHUN DB USTUNLARI
# ============================================================
def ensure_external_schema():
    c = conn()
    try:
        existing = {
            r["name"]
            for r in c.execute("PRAGMA table_info(orders)").fetchall()
        }
        additions = {
            # Older PostgreSQL databases may have an orders table created by a previous version.
            # Add every column used by current order flows before handlers start.
            "bot_id": "BIGINT NOT NULL DEFAULT 0",
            "user_id": "BIGINT",
            "playpay_order_id": "TEXT DEFAULT ''",
            "game_id": "BIGINT DEFAULT 0",
            "paket_id": "BIGINT DEFAULT 0",
            "product_name": "TEXT DEFAULT ''",
            "player_id": "TEXT DEFAULT ''",
            "fields_json": "TEXT DEFAULT '{}'",
            "cost_usd": "DOUBLE PRECISION DEFAULT 0",
            "charged_usd": "DOUBLE PRECISION DEFAULT 0",
            "sale_price": "DOUBLE PRECISION DEFAULT 0",
            "status": "TEXT DEFAULT 'pending'",
            "created_at": "TEXT DEFAULT ''",
            "updated_at": "TEXT DEFAULT ''",
            "notified": "TEXT DEFAULT '0'",
            "provider": "TEXT DEFAULT 'bay2game'",
            "service_type": "TEXT DEFAULT ''",
            "target": "TEXT DEFAULT ''",
            "quantity": "DOUBLE PRECISION DEFAULT 0",
            "months": "BIGINT DEFAULT 0",
            "provider_order_id": "TEXT DEFAULT ''",
        }
        for name, typ in additions.items():
            if name not in existing:
                c.execute(f"ALTER TABLE orders ADD COLUMN {name} {typ}")

        # Bay2Game uses string game_code/product_code; map them to internal numeric IDs.
        for table, cols in {
            "games": {
                "provider_game_code": "TEXT DEFAULT ''",
                "game_fields_json": "TEXT DEFAULT '[]'",
                "provider": "TEXT DEFAULT 'bay2game'",
            },
            "products": {
                "provider_product_code": "TEXT DEFAULT ''",
                "provider": "TEXT DEFAULT 'bay2game'",
                "provider_group": "TEXT DEFAULT ''",
                "provider_required_fields_json": "TEXT DEFAULT '[]'",
                "provider_sku_kind": "TEXT DEFAULT 'fixed'",
                "provider_price_usd": "TEXT DEFAULT ''",
            },
        }.items():
            present = {r["name"] for r in c.execute(f"PRAGMA table_info({table})").fetchall()}
            for col, typ in cols.items():
                if col not in present:
                    c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typ}")

        c.execute("""
            CREATE TABLE IF NOT EXISTS provider_refunds(
                provider_order_id TEXT PRIMARY KEY,
                user_id BIGINT NOT NULL,
                amount DOUBLE PRECISION NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS external_orders(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                provider TEXT,
                service_type TEXT,
                provider_order_id TEXT,
                target TEXT,
                quantity REAL DEFAULT 0,
                months INTEGER DEFAULT 0,
                price REAL DEFAULT 0,
                status TEXT DEFAULT 'pending',
                created_at TEXT
            )
        """)

        # Web sayt uchun xavfsiz Telegram tasdiqlash
        c.execute("""
            CREATE TABLE IF NOT EXISTS web_auth_codes(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                code TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                used INTEGER DEFAULT 0,
                created_at TEXT NOT NULL
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS web_sessions(
                token TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                expires_at TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS web_orders(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                token TEXT UNIQUE NOT NULL,
                user_id INTEGER,
                game_id INTEGER,
                paket_id INTEGER,
                product_name TEXT,
                player_id TEXT,
                server_id TEXT DEFAULT '',
                price REAL DEFAULT 0,
                status TEXT DEFAULT 'pending',
                playpay_order_id TEXT DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        c.commit()
    finally:
        c.close()


# ============================================================
# BOT PLATFORM
# ============================================================

def token_cipher():
    if Fernet is None:
        raise RuntimeError("cryptography o'rnatilmagan. requirements.txt ga cryptography qo'shing.")
    # Eski Render sozlamalarida ENCRYPTION_KEY nomi ishlatilgan.
    # Yangi nom ham qo'llab-quvvatlanadi; mavjud kalitni almashtirmang.
    raw = (
        os.getenv("BOT_TOKEN_ENCRYPTION_KEY", "").strip()
        or os.getenv("ENCRYPTION_KEY", "").strip()
    )
    if not raw:
        # Faqat ilgari ham shu fallback bilan shifrlangan eski o'rnatmalar uchun.
        raw = base64.urlsafe_b64encode(hashlib.sha256(BOT_TOKEN.encode()).digest()).decode()
    try:
        return Fernet(raw.encode())
    except Exception as e:
        raise RuntimeError(
            "Fernet kaliti noto'g'ri. Render Environment'da "
            "ENCRYPTION_KEY yoki BOT_TOKEN_ENCRYPTION_KEY qiymatini tekshiring."
        ) from e


def encrypt_token(token):
    return token_cipher().encrypt(token.encode()).decode()


def decrypt_token(value):
    try:
        return token_cipher().decrypt(value.encode()).decode()
    except InvalidToken as e:
        raise RuntimeError(
            "Child bot tokenini ochib bo'lmadi: ENCRYPTION_KEY avvalgi kalit bilan "
            "bir xil emas yoki token_enc buzilgan. Eski kalitni Render'da tiklang."
        ) from e


def child_bot_row(bot_id):
    c = main_conn()
    r = c.execute("SELECT * FROM child_bots WHERE bot_id=?", (int(bot_id),)).fetchone()
    c.close()
    return r


def child_owner_id(bot_id):
    r = child_bot_row(bot_id)
    return int(r["owner_user_id"]) if r else ADMIN_ID


def is_child_bot(context):
    return int(getattr(context.bot, "id", 0) or 0) != int(MAIN_BOT_ID or 0)


def bot_admin_id(context):
    return child_owner_id(context.bot.id) if is_child_bot(context) else ADMIN_ID


async def notify_bot_owner_technical(context, user_id=None, details=None):
    """Bot egasiga texnik xabar yuboradi; mijozga maxfiy API tafsilotlari ko'rsatilmaydi."""
    try:
        owner_id = int(bot_admin_id(context) or 0)
        if not owner_id or (user_id is not None and int(owner_id) == int(user_id)):
            return
        detail_text = str(details or "").strip()
        if len(detail_text) > 700:
            detail_text = detail_text[:700] + "..."
        await context.bot.send_message(
            chat_id=owner_id,
            text=(
                "⚠️ Avtomatik buyurtma bajarilmadi.\n\n"
                "Ulangan botda buyurtma API tomonidan qabul qilinmadi.\n"
                "Balans, API kaliti, katalogdagi mahsulot kodi va Render loglarini tekshiring."
                + (f"\n\n🔎 Xato tafsiloti: {detail_text}" if detail_text else "")
            )
        )
    except Exception:
        log.exception("Bot egasiga texnik xabar yuborishda xato")


def set_request_db(context):
    return set_active_db_for_bot(context.bot.id)


def child_active(row):
    # Child botlar doim faol.
    return bool(row)


def child_grace_expired(row):
    # Muddat bo'yicha o'chirish yo'q.
    return False


def child_status(row):
    if not row:
        return "deleted"
    return "active"


def refresh_child_status(bot_id):
    r = child_bot_row(bot_id)
    if not r:
        return None
    status = child_status(r)
    c = main_conn()
    c.execute("UPDATE child_bots SET status=? WHERE bot_id=?", (status, int(bot_id)))
    c.commit(); c.close()
    return status


def child_price(base_price, markup=0):
    # Barcha child botlar ham asosiy katalog narxini ustamasiz ko'rsatadi.
    return max(Decimal("0"), Decimal(str(base_price or 0))).quantize(Decimal("1"))


def get_child_markup(context):
    # Ustama butunlay o'chirilgan.
    return Decimal("0")


def child_turnover(bot_id):
    r = child_bot_row(bot_id)
    if not r:
        return 0, 0
    db = r["db_path"]
    c = sqlite3.connect(db, timeout=30)
    try:
        cols = {row[1] for row in c.execute("PRAGMA table_info(orders)").fetchall()}
        if "sale_price" in cols:
            row = c.execute(
                "SELECT COUNT(*), COALESCE(SUM(sale_price),0) FROM orders "
                "WHERE status NOT IN ('failed','cancelled','rejected')"
            ).fetchone()
        else:
            row = c.execute(
                "SELECT COUNT(*), 0 FROM orders "
                "WHERE status NOT IN ('failed','cancelled','rejected')"
            ).fetchone()
    finally:
        c.close()
    return int(row[0] or 0), float(row[1] or 0)




def format_dt(value):
    if not value:
        return "-"
    try:
        return datetime.fromisoformat(value).strftime("%d.%m.%Y %H:%M")
    except Exception:
        return str(value)


async def validate_bot_token(token):
    token = token.strip()
    if not token or len(token) < 20:
        raise RuntimeError("Bot token noto'g'ri.")
    r = await asyncio.to_thread(requests.get, f"https://api.telegram.org/bot{token}/getMe", timeout=20)
    try:
        data = r.json()
    except Exception:
        raise RuntimeError("Telegram javobi noto'g'ri.")
    if not r.ok or not data.get("ok"):
        raise RuntimeError("Bot token ishlamaydi.")
    return data["result"]


def copy_catalog_to_child(db_path):
    src = main_conn()
    games_rows = src.execute("SELECT * FROM games").fetchall()
    prod_rows = src.execute("SELECT * FROM products").fetchall()
    settings_rows = src.execute("SELECT key,value FROM settings WHERE key IN ('payment_card','channel_id')").fetchall()
    src.close()
    c = sqlite3.connect(db_path, timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    # Child SQLite bazasida provider kodlarini ham saqlaymiz; Bay2Game buyurtmasi
    # ichki sonli ID emas, asl product_code orqali yuborilishi kerak.
    game_cols = {row[1] for row in c.execute("PRAGMA table_info(games)").fetchall()}
    product_cols = {row[1] for row in c.execute("PRAGMA table_info(products)").fetchall()}
    game_fields = ["game_id", "name", "id_label", "requires_server", "amount_based", "active", "updated_at"]
    for optional in ("provider_game_code", "game_fields_json", "provider"):
        if optional in game_cols:
            game_fields.append(optional)
    product_fields = ["game_id", "paket_id", "game_name", "package_name", "price_usd", "api_price_uzs", "sale_price", "active", "updated_at"]
    for optional in ("provider_product_code", "provider", "provider_group", "provider_required_fields_json", "provider_sku_kind", "provider_price_usd"):
        if optional in product_cols:
            product_fields.append(optional)

    game_sql = (
        f"INSERT OR REPLACE INTO games({','.join(game_fields)}) "
        f"VALUES({','.join('?' for _ in game_fields)})"
    )
    product_sql = (
        f"INSERT OR REPLACE INTO products({','.join(product_fields)}) "
        f"VALUES({','.join('?' for _ in product_fields)})"
    )
    for r in games_rows:
        c.execute(game_sql, tuple(r[x] for x in game_fields))
    for r in prod_rows:
        c.execute(product_sql, tuple(r[x] for x in product_fields))
    for r in settings_rows:
        c.execute("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (r["key"], r["value"]))
    c.commit(); c.close()


def propagate_product_price(game_id, paket_id, price):
    c = main_conn()
    rows = c.execute("SELECT db_path FROM child_bots").fetchall()
    c.close()
    for r in rows:
        try:
            db = r["db_path"]
            cc = sqlite3.connect(db, timeout=30)
            cc.execute("UPDATE products SET sale_price=?,updated_at=? WHERE game_id=? AND paket_id=?", (float(price), datetime.now().isoformat(), game_id, paket_id))
            cc.commit(); cc.close()
        except Exception:
            log.exception("Child katalog narxini yangilash xatosi")


def sync_all_child_catalogs():
    c = main_conn(); rows = c.execute("SELECT db_path FROM child_bots").fetchall(); c.close()
    for r in rows:
        try: copy_catalog_to_child(r["db_path"])
        except Exception: log.exception("Child katalog sync xatosi")


async def start_child_bot(bot_id):
    if bot_id in CHILD_APPS:
        return
    row = child_bot_row(bot_id)
    if not row or not child_active(row):
        return
    old_db = CURRENT_DB.get()
    CURRENT_DB.set(row["db_path"])
    try:
        init_db()
        ensure_external_schema()
    finally:
        CURRENT_DB.set(old_db or MAIN_DB)
    token = decrypt_token(row["token_enc"])
    app = build_application(token, child=True)
    CHILD_APPS[bot_id] = app
    await app.initialize()
    await app.start()
    if app.updater:
        await app.updater.start_polling(drop_pending_updates=True)
    log.info("Child bot ishga tushdi: @%s (%s)", row["bot_username"], bot_id)


async def stop_child_bot(bot_id):
    app = CHILD_APPS.pop(bot_id, None)
    if not app:
        return
    try:
        if app.updater:
            await app.updater.stop()
        await app.stop()
        await app.shutdown()
    except Exception:
        log.exception("Child bot to'xtatishda xato")


async def manage_child_bots(context):
    # Child botlar muddat sababli o'chirilmaydi.
    set_request_db(context)
    c = main_conn()
    rows = c.execute("SELECT * FROM child_bots").fetchall()
    c.close()

    for row in rows:
        bot_id = int(row["bot_id"])
        try:
            c = main_conn()
            c.execute(
                "UPDATE child_bots SET status='active' WHERE bot_id=?",
                (bot_id,)
            )
            c.commit()
            c.close()

            if bot_id not in CHILD_APPS:
                await start_child_bot(bot_id)
        except Exception as e:
            # Bitta noto'g'ri shifrlangan token scheduler'ni to'xtatmasin.
            log.error("Child bot %s start bo'lmadi: %s", bot_id, e)


def build_application(token, child=False):
    # concurrent_updates: uzoq handler (katalog sync, ID tekshirish) boshqa foydalanuvchilarni kutdirmasin.
    app = Application.builder().token(token).concurrent_updates(True).build()
    app.add_error_handler(error_handler)
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("admin", admin_command))
    app.add_handler(CommandHandler("cancel", cancel_command))
    app.add_handler(CallbackQueryHandler(subscription_check_callback, pattern=r"^donuz_sub_check$"))
    app.add_handler(CallbackQueryHandler(callback_router))
    app.add_handler(MessageHandler(filters.PHOTO | filters.ANIMATION | filters.VIDEO, media_router))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_router))
    if app.job_queue:
        app.job_queue.run_repeating(check_orders, interval=15, first=10)
        if not child:
            app.job_queue.run_repeating(autopay_expire_job, interval=60, first=20)
    return app


async def child_platform_access(update, context):
    # Platforma cheklovi yo'q.
    return True


# ============================================================
# TELEGRAM STARS / PREMIUM — BAY2GAME ONLY
# ============================================================
_B2TG_TZ = ZoneInfo("Asia/Tashkent")


def b2tg_now_text():
    """Buyurtma vaqtini O'zbekiston vaqti bilan sekundigacha qaytaradi."""
    return datetime.now(_B2TG_TZ).strftime("%Y-%m-%d %H:%M:%S")


def buyurtma_yoz(bot_id, uid, order_id, game_id, paket_id, nom, player_id,
                 narx, status, server_id="", service_type=""):
    try:
        c = conn()
        try:
            now = datetime.now().isoformat()
            c.execute(
                "INSERT INTO orders(bot_id,user_id,playpay_order_id,provider_order_id,game_id,paket_id,"
                "product_name,player_id,fields_json,sale_price,status,created_at,updated_at,provider,service_type) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (int(bot_id or 0), int(uid), str(order_id), str(order_id), int(game_id or 0),
                 int(paket_id or 0), str(nom), str(player_id),
                 json.dumps({"server_id": server_id} if server_id else {}),
                 float(narx), str(status), now, now, "bay2game", service_type),
            )
            c.commit()
        finally:
            c.close()
    except Exception:
        log.exception("Buyurtmani bazaga yozishda xato: %s", order_id)


def save_external_order(uid, provider, service_type, order_id, target, price=0, status="processing"):
    buyurtma_yoz(0, uid, order_id, 0, 0, "Telegram " + service_type.title(), target,
                 price, status, service_type=service_type)


async def b2tg_admin_report(context, *, result, uid, username, game_name,
                            product_name, price, started_at, order_id="-",
                            http_status="-", api_data=None, balance_action="-"):
    """Har bir Stars/Premium buyurtmasi haqida egasiga batafsil hisobot."""
    try:
        owner_id = int(bot_admin_id(context) or 0)
        if not owner_id:
            return
        raw = json.dumps(api_data or {}, ensure_ascii=False, default=str)
        if len(raw) > 2200:
            raw = raw[:2200] + "..."
        user = "@" + str(username).lstrip("@") if username else "-"
        report = (
            f"📋 TELEGRAM BUYURTMA HISOBOTI\n\n"
            f"🕒 Vaqt (Toshkent): {started_at}\n"
            f"📌 Natija: {result}\n"
            f"📦 Xizmat: {game_name} — {product_name}\n"
            f"👤 Qabul qiluvchi: {user}\n"
            f"🆔 Telegram User ID: {uid}\n"
            f"💰 Summa: {price:,.0f} so'm\n"
            f"🧾 Buyurtma ID: {order_id}\n"
            f"🌐 API HTTP: {http_status}\n"
            f"💳 Balans amali: {balance_action}\n"
            f"🧩 API javobi: {raw}"
        )
        await context.bot.send_message(chat_id=owner_id, text=report)
    except Exception:
        log.exception("Stars/Premium buyurtma hisobotini adminga yuborib bo'lmadi")


def _b2tg_provider_status(data):
    """Javob ichidagi aniq yakuniy holatni topadi; noaniq javobni failure demaydi."""
    if not isinstance(data, dict):
        return ""
    candidates = [data]
    raw = data.get("raw")
    if isinstance(raw, dict):
        candidates.append(raw)
        nested = raw.get("data")
        if isinstance(nested, dict):
            candidates.append(nested)
            if isinstance(nested.get("order"), dict):
                candidates.append(nested["order"])
        if isinstance(raw.get("order"), dict):
            candidates.append(raw["order"])
    nested = data.get("data")
    if isinstance(nested, dict):
        candidates.append(nested)
        if isinstance(nested.get("order"), dict):
            candidates.append(nested["order"])
    for item in reversed(candidates):
        status = str(item.get("status") or "").strip().lower()
        if status:
            return status
    return ""
def bay2game_telegram_keyboard():
    # Foydalanuvchiga katalogdagi har bir kategoriya emas, faqat ikki xizmat ko'rsatiladi.
    rows = [
        [InlineKeyboardButton("⭐ Telegram Stars", callback_data="b2tg_type_stars")],
        [InlineKeyboardButton("💎 Telegram Premium", callback_data="b2tg_type_premium")],
        [InlineKeyboardButton("🔙 Orqaga", callback_data="back_home")],
    ]
    return InlineKeyboardMarkup(rows)


async def _b2tg_edit_or_replace(q, text, reply_markup=None, parse_mode="HTML"):
    """Avval eski bot xabarini tahrirlaydi; imkonsiz bo'lsa o'chirib yangisini yuboradi."""
    try:
        await q.message.edit_text(
            text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
        )
        return
    except Exception:
        pass
    try:
        await q.message.delete()
    except Exception:
        pass
    await q.message.chat.send_message(
        text,
        parse_mode=parse_mode,
        reply_markup=reply_markup,
    )


async def bay2game_telegram_menu(update, context):
    q = update.callback_query
    await _b2tg_edit_or_replace(
        q,
        "⭐ <b>Stars / 💎 Premium</b>\n\nKerakli xizmatni tanlang:",
        reply_markup=bay2game_telegram_keyboard(),
    )


async def bay2game_telegram_type(update, context, service_type, page=0):
    """Tanlangan Telegram xizmatining paketlarini sahifalab chiqaradi."""
    q = update.callback_query
    service_type = str(service_type or "").lower()
    if service_type not in ("stars", "premium"):
        await q.message.reply_text("❌ Xizmat turi noto'g'ri.")
        return

    c = conn()
    try:
        rows = c.execute(
            """
            SELECT g.game_id, g.name AS game_name,
                   p.paket_id, p.package_name, p.sale_price,
                   p.provider_product_code
            FROM games g
            JOIN products p ON p.game_id = g.game_id
            WHERE g.active = 1 AND p.active = 1
            ORDER BY g.name, p.paket_id
            """
        ).fetchall()
    finally:
        c.close()

    matched = []
    seen = set()
    for row in rows:
        game_name = str(row["game_name"] or "").strip()
        package_name = str(row["package_name"] or "").strip()
        product_code = str(row["provider_product_code"] or "").strip().upper()
        # Bay2Game'ning aniq mahsulot kodlari bilan ajratamiz.
        # Masalan TELEGRAM_50_Stars va TELEGRAM_Premium_12_Months.
        # Boshqa o'yinlardagi Premium Pass/Gift paketlari shu sabab chiqmaydi.
        is_stars_code = product_code.startswith("TELEGRAM_") and product_code.endswith("_STARS") and "PREMIUM" not in product_code
        is_premium_code = product_code.startswith("TELEGRAM_PREMIUM_")
        if service_type == "stars" and not is_stars_code:
            continue
        if service_type == "premium" and not is_premium_code:
            continue
        key = (int(row["game_id"]), int(row["paket_id"]))
        if key in seen:
            continue
        seen.add(key)
        matched.append(row)

    # Paketlarni nom/id bo'yicha emas, haqiqiy miqdor yoki muddat bo'yicha tartiblaymiz.
    def _b2tg_package_order(row):
        code = str(row["provider_product_code"] or "").strip().upper()
        name = str(row["package_name"] or "").strip().upper()
        if service_type == "stars":
            # TELEGRAM_50_STARS -> 50; nomidan ham zaxira tarzida sonni olamiz.
            match = re.search(r"TELEGRAM_(\d+)_STARS", code)
            if not match:
                match = re.search(r"(\d+)\s*(?:STARS|STAR)", name)
            amount = int(match.group(1)) if match else 10**12
            return (amount, name, int(row["paket_id"]))
        # TELEGRAM_Premium_12_Months -> 12; turli nomlanishlarni ham qabul qiladi.
        match = re.search(r"TELEGRAM_PREMIUM_(\d+)_MONTHS?", code)
        if not match:
            match = re.search(r"(\d+)\s*(?:MONTHS?|MOY|OY)", name)
        months = int(match.group(1)) if match else 10**12
        return (months, name, int(row["paket_id"]))

    matched.sort(key=_b2tg_package_order)
    label = "Telegram Stars" if service_type == "stars" else "Telegram Premium"
    if not matched:
        await q.message.reply_text(
            f"📦 {label} paketlari katalogda topilmadi.\n\n"
            "Katalogni yangilashni administrator tekshirishi kerak."
        )
        return

    # Har bir sahifada ko'pi bilan 8 ta mahsulot: Telegram markup limitidan oshmasin.
    page_size = 8
    total_pages = (len(matched) + page_size - 1) // page_size
    try:
        page = max(0, min(int(page), total_pages - 1))
    except (TypeError, ValueError):
        page = 0
    page_rows = matched[page * page_size:(page + 1) * page_size]
    buttons = []
    for row in page_rows:
        try:
            price = float(row["sale_price"] or 0)
        except (TypeError, ValueError):
            price = 0
        package_name = str(row["package_name"] or "Paket").strip()
        # Tugma matni qisqa bo'lsin, uzun katalog nomlari markupni haddan tashqari kattalashtirmasin.
        if len(package_name) > 48:
            package_name = package_name[:45] + "..."
        game_id = int(row["game_id"])
        paket_id = int(row["paket_id"])
        if price > 0:
            button_text = f"{package_name} — {price:,.0f} so'm"
            buttons.append([InlineKeyboardButton(
                button_text[:64], callback_data=f"b2tg_pkg_{game_id}_{paket_id}"
            )])
        else:
            buttons.append([InlineKeyboardButton(
                f"{package_name[:40]} — Narx yuklanmagan",
                callback_data="b2tg_noprice",
            )])

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Oldingi", callback_data=f"b2tg_page_{service_type}_{page-1}"))
    if page + 1 < total_pages:
        nav.append(InlineKeyboardButton("Keyingi ➡️", callback_data=f"b2tg_page_{service_type}_{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([InlineKeyboardButton("🔙 Xizmatlarga qaytish", callback_data="telegram_services")])
    await _b2tg_edit_or_replace(
        q,
        f"📦 {label} paketlari (sahifa {page+1}/{total_pages}):",
        reply_markup=InlineKeyboardMarkup(buttons),
        parse_mode=None,
    )


async def bay2game_telegram_no_price(update, context):
    q = update.callback_query
    await q.message.reply_text("⚠️ Bu paket uchun narx yuklanmagan. Iltimos, boshqa paketni tanlang yoki keyinroq urinib ko'ring.")


async def bay2game_telegram_game(update, context, game_id):
    q = update.callback_query
    c = conn()
    try:
        game = c.execute("SELECT name FROM games WHERE game_id=? AND active=1", (game_id,)).fetchone()
        products = c.execute(
            "SELECT paket_id,package_name,sale_price FROM products WHERE game_id=? AND active=1 ORDER BY paket_id",
            (game_id,),
        ).fetchall()
    finally:
        c.close()
    if not game or not products:
        await q.message.reply_text("❌ Paket topilmadi. Admin katalogni yangilasin.")
        return
    context.user_data.clear()
    rows = []
    for item in products:
        try:
            price = float(item["sale_price"] or 0)
        except Exception:
            price = 0
        if price <= 0:
            continue
        rows.append([InlineKeyboardButton(
            f"{item['package_name']} — {price:,.0f} so'm",
            callback_data=f"b2tg_pkg_{game_id}_{int(item['paket_id'])}"
        )])
    rows.append([InlineKeyboardButton("🔙 Orqaga", callback_data="telegram_services")])
    if len(rows) == 1:
        await q.message.reply_text("❌ Ushbu xizmat uchun narxli paket topilmadi.")
        return
    await q.message.reply_text(f"📦 {game['name']} — paketni tanlang:", reply_markup=InlineKeyboardMarkup(rows))


async def bay2game_telegram_package(update, context, game_id, paket_id):
    q = update.callback_query
    c = conn()
    try:
        row = c.execute(
            "SELECT g.name AS game_name,p.package_name,p.sale_price FROM games g JOIN products p ON p.game_id=g.game_id WHERE g.game_id=? AND p.paket_id=? AND g.active=1 AND p.active=1",
            (game_id, paket_id),
        ).fetchone()
    finally:
        c.close()
    if not row or float(row["sale_price"] or 0) <= 0:
        await q.message.reply_text("❌ Paket yoki narx topilmadi. Katalogni yangilang.")
        return
    context.user_data["b2tg_game_id"] = game_id
    context.user_data["b2tg_paket_id"] = paket_id
    context.user_data["b2tg_game_name"] = row["game_name"]
    context.user_data["b2tg_product_name"] = row["package_name"]
    context.user_data["b2tg_price"] = float(row["sale_price"])
    context.user_data["state"] = "b2tg_username"
    await _b2tg_edit_or_replace(
        q,
        f"📦 {row['game_name']}\n🎁 {row['package_name']}\n💰 {float(row['sale_price']):,.0f} so'm\n\n"
        "👤 Qabul qiluvchining Telegram username'ini yuboring (@username).",
        reply_markup=None,
        parse_mode=None,
    )
    context.user_data["b2tg_prompt_message_id"] = q.message.message_id
    context.user_data["b2tg_prompt_chat_id"] = q.message.chat_id


async def bay2game_telegram_confirm(update, context):
    q = update.callback_query
    uid = q.from_user.id
    started_at = b2tg_now_text()
    game_id = int(context.user_data.get("b2tg_game_id", 0) or 0)
    paket_id = int(context.user_data.get("b2tg_paket_id", 0) or 0)
    username = str(context.user_data.get("b2tg_username", "")).strip().lstrip("@")
    price = float(context.user_data.get("b2tg_price", 0) or 0)
    game_name = str(context.user_data.get("b2tg_game_name", "Telegram service"))
    product_name = str(context.user_data.get("b2tg_product_name", "Package"))
    if not game_id or not paket_id or not username or price <= 0:
        await _b2tg_edit_or_replace(q, "❌ Buyurtma ma'lumotlari eskirgan. Qaytadan urinib ko'ring.", reply_markup=None, parse_mode=None)
        context.user_data.clear()
        return
    balance_before = get_balance(uid)
    if balance_before < Decimal(str(price)):
        await _b2tg_edit_or_replace(q, f"❌ Balans yetarli emas.\nKerak: {price:,.0f} so'm\nBalans: {balance_before:,.0f} so'm", reply_markup=None, parse_mode=None)
        return

    add_balance(uid, -price, "purchase", f"Telegram {game_name} {product_name}")
    api_status, api_data = None, {}
    order_id = "-"
    try:
        api_status, api_data = await asyncio.to_thread(api_post, "/order", {
            "game_id": game_id, "paket_id": paket_id, "player_id": username
        })
        if not isinstance(api_data, dict):
            api_data = {"response": str(api_data)}
        # ID/ref ni xato tekshiruvidan oldin ham ajratamiz — admin hisobotida yo'qolmasin.
        raw_data = api_data.get("raw") if isinstance(api_data.get("raw"), dict) else {}
        nested_data = raw_data.get("data") if isinstance(raw_data.get("data"), dict) else raw_data
        nested_order = nested_data.get("order") if isinstance(nested_data.get("order"), dict) else nested_data
        order_id = str(
            api_data.get("order_id") or api_data.get("reference") or
            nested_order.get("order_id") or nested_order.get("reference") or "-"
        )
        if not api_data.get("ok"):
            raise RuntimeError(str(api_data.get("error") or api_data.get("message") or api_data)[:500])
        if not order_id:
            # API javobida ID bo'lmasa ham, bu yetkazib berilmaganini anglatmaydi.
            raise RuntimeError("API javobida buyurtma ID yo'q; yetkazib berish holati tekshirilishi kerak")
        service_type = "stars" if "star" in (game_name + " " + product_name).lower() else "premium"
        save_external_order(uid, "bay2game", service_type, order_id, "@" + username, price=price, status=str(api_data.get("status", "processing")))
        final_status = str(api_data.get("status", "processing"))
        await _b2tg_edit_or_replace(
            q,
            f"✅ Buyurtma qabul qilindi!\n\n🆔 Buyurtma: {order_id}\n👤 @{username}\n📦 {game_name} — {product_name}\n💰 {price:,.0f} so'm\n📊 Holat: {holat(final_status)}\n🕒 {started_at}",
            reply_markup=None, parse_mode=None,
        )
        await b2tg_admin_report(
            context, result="QABUL QILINDI", uid=uid, username=username,
            game_name=game_name, product_name=product_name, price=price,
            started_at=started_at, order_id=order_id, http_status=api_status,
            api_data=api_data, balance_action=f"-{price:,.0f} so'm (xarid)",
        )
        await notify_order_channel(
            context,
            f"⭐ TELEGRAM BUYURTMA #{order_id}\n\n"
            f"👤 Telegram ID: {uid}\n📨 Qabul qiluvchi: @{username}\n"
            f"📦 {game_name} — {product_name}\n💰 {price:,.0f} so'm\n"
            f"📊 Holat: {final_status}\n🕒 {started_at}"
        )
        context.user_data.clear()
    except Exception as exc:
        log.exception("Telegram Stars/Premium buyurtmasida xato")
        provider_status = _b2tg_provider_status(api_data)
        # Faqat provayder aniq yakuniy rad etgan bo'lsa qaytaramiz.
        # Timeout, HTTP 402 yoki noaniq javobda mahsulot yetib borishi mumkin;
        # bunday vaziyatda avtomatik refund ikki marta foyda berib qo'yishi mumkin.
        definite_failure = api_data.get("ok") is False or provider_status in XATO_HOLATLAR
        if definite_failure:
            add_balance(uid, price, "refund", f"Telegram buyurtma qaytarildi: {product_name}")
            balance_action = f"+{price:,.0f} so'm (aniq rad etildi, refund)"
            result = "RAD ETILDI — PUL QAYTARILDI"
            user_text = "❌ Buyurtma rad etildi. Pul balansingizga qaytarildi."
        else:
            balance_action = f"-{price:,.0f} so'm ushlab turildi; admin tekshirishi kerak"
            result = "NOANIQ — ADMIN TEKSHIRUVI KERAK"
            user_text = "⏳ Buyurtma holati tekshirilmoqda. Mahsulot kelgan bo'lishi mumkin, shu sabab pul avtomatik qaytarilmadi. Admin tekshiradi."
        await _b2tg_edit_or_replace(q, user_text + f"\n🕒 {started_at}", reply_markup=None, parse_mode=None)
        await b2tg_admin_report(
            context, result=result + f" | Xato: {str(exc)[:400]}", uid=uid,
            username=username, game_name=game_name, product_name=product_name,
            price=price, started_at=started_at, order_id=order_id,
            http_status=api_status if api_status is not None else "so'rov xatosi",
            api_data=api_data, balance_action=balance_action,
        )
        await notify_bot_owner_technical(context, uid, str(exc))
        context.user_data.clear()


# ============================================================
# USER
# ============================================================

def ensure_user(u):

    if not u:
        return

    # Foydalanuvchi balansi barcha ulangan botlar uchun
    # asosiy botning DBsida saqlanadi. Shu sabab child botdan
    # kirgan user ham asosiy botdagi o'z balansidan foydalanadi.
    c = None
    try:
        # main_conn() dan foydalanish har doim asosiy DBni beradi.
        c = main_conn()
        now = datetime.now().isoformat()

        c.execute(
            """
            INSERT OR IGNORE INTO users
            (user_id,username,first_name,created_at)
            VALUES (?,?,?,?)
            """,
            (
                u.id,
                u.username or "",
                u.first_name or "",
                now
            )
        )

        c.execute(
            """
            UPDATE users
            SET username=?,
                first_name=?
            WHERE user_id=?
            """,
            (
                u.username or "",
                u.first_name or "",
                u.id
            )
        )

        c.commit()
    finally:
        if c is not None:
            c.close()


def user_exists(uid):

    c = main_conn()

    r = c.execute(
        """
        SELECT user_id
        FROM users
        WHERE user_id=?
        """,
        (uid,)
    ).fetchone()

    c.close()

    return r is not None


def get_balance(uid):

    c = main_conn()

    r = c.execute(
        """
        SELECT balance
        FROM users
        WHERE user_id=?
        """,
        (uid,)
    ).fetchone()

    c.close()

    return (
        Decimal(str(r["balance"]))
        if r
        else Decimal("0")
    )


def add_balance(
    uid,
    amount,
    tx_type="manual",
    note=""
):

    amount = Decimal(str(amount))

    c = main_conn()

    c.execute(
        """
        UPDATE users
        SET balance=balance+?
        WHERE user_id=?
        """,
        (
            float(amount),
            uid
        )
    )

    c.execute(
        """
        INSERT INTO balance_history
        (user_id,amount,type,note,created_at)
        VALUES (?,?,?,?,?)
        """,
        (
            uid,
            float(amount),
            tx_type,
            note,
            datetime.now().isoformat()
        )
    )

    c.commit()
    c.close()


def mark_main_bot_user(uid):
    """Return True only the first time this Telegram user starts the main bot."""
    c = main_conn()
    try:
        cur = c.execute(
            "INSERT OR IGNORE INTO main_bot_users(user_id, first_started_at) VALUES(?,?)",
            (int(uid), datetime.now().isoformat()),
        )
        c.commit()
        return cur.rowcount == 1
    finally:
        c.close()


def register_referral(invited_uid, payload):
    """Register one valid referral and award the configured bonus once."""
    try:
        referrer_uid = int(str(payload).removeprefix("ref_"))
    except (TypeError, ValueError):
        return None

    if referrer_uid <= 0 or referrer_uid == int(invited_uid):
        return None

    c = main_conn()
    try:
        c.execute("BEGIN IMMEDIATE")
        referrer = c.execute(
            "SELECT user_id FROM users WHERE user_id=?", (referrer_uid,)
        ).fetchone()
        already = c.execute(
            "SELECT 1 FROM referrals WHERE invited_user_id=?", (int(invited_uid),)
        ).fetchone()
        if not referrer or already:
            c.rollback()
            return None

        setting = c.execute(
            "SELECT value FROM settings WHERE key='referral_bonus_uzs'"
        ).fetchone()
        try:
            bonus = max(0.0, float(setting["value"] if setting else 100))
        except (TypeError, ValueError):
            bonus = 100.0

        now = datetime.now().isoformat()
        c.execute(
            "INSERT INTO referrals(invited_user_id,referrer_user_id,bonus,created_at) VALUES(?,?,?,?)",
            (int(invited_uid), referrer_uid, bonus, now),
        )
        if bonus > 0:
            c.execute("UPDATE users SET balance=balance+? WHERE user_id=?", (bonus, referrer_uid))
            c.execute(
                "INSERT INTO balance_history(user_id,amount,type,note,created_at) VALUES(?,?,?,?,?)",
                (referrer_uid, bonus, "referral_bonus", f"Referal: {invited_uid}", now),
            )
        c.commit()
        return {"referrer_id": referrer_uid, "bonus": bonus}
    except Exception:
        c.rollback()
        log.exception("Referalni ro'yxatdan o'tkazishda xato")
        return None
    finally:
        c.close()


def referral_stats(uid):
    c = main_conn()
    try:
        row = c.execute(
            "SELECT COUNT(*) AS total, COALESCE(SUM(bonus),0) AS earned FROM referrals WHERE referrer_user_id=?",
            (int(uid),),
        ).fetchone()
        return int(row["total"] or 0), float(row["earned"] or 0)
    finally:
        c.close()


# ============================================================
# BAY2GAME API
# ============================================================

def get_bay2game_usd_uzs():
    """USD kursini DB sozlamasidan oladi; admin o'zgartirishi mumkin."""
    try:
        value = Decimal(str(get_setting("bay2game_usd_uzs", BAY2GAME_USD_UZS)))
        if value > 0:
            return value
    except Exception:
        pass
    return BAY2GAME_USD_UZS

def bay2game_internal_id(value):
    """String game/product code ni DB uchun barqaror sonli ID ga aylantiradi."""
    raw = str(value or "").strip()
    if raw.isdigit():
        number = int(raw)
        # Grand Mobile va eski maxsus IDlar bilan to'qnashmasin.
        if number not in (PUBG_GAME_ID, PUBG_GLOBAL_GAME_ID, MOBILE_LEGENDS_GAME_ID, MOBILE_LEGENDS_GLOBAL_GAME_ID, GRAND_MOBILE_GAME_ID):
            return number
    return 100000000 + (int(hashlib.sha256(raw.encode()).hexdigest()[:12], 16) % 800000000)


def bay2game_request(path, params=None):
    params = dict(params or {})
    params["api_key"] = BAY2GAME_API_KEY
    try:
        response = requests.get(
            f"{BAY2GAME_BASE}/{path.lstrip('/')}",
            params=params,
            timeout=12,
        )
        try:
            data = response.json()
        except Exception:
            data = {"error": response.text[:500]}
        if not isinstance(data, dict):
            data = {"data": data}
        # API javoblari barcha endpointlarda bir xil `ok` maydoniga ega bo'lmasligi mumkin.
        data.setdefault("http_status", response.status_code)
        if response.status_code >= 400:
            data.setdefault("ok", False)
            data.setdefault("error", data.get("message") or f"HTTP {response.status_code}")
        elif "ok" not in data:
            status_value = str(data.get("status", "")).lower()
            explicit_failure = data.get("success") is False
            data["ok"] = (not explicit_failure) and status_value not in ("error", "failed", "failure") and not data.get("error")
        log.info(
            "Provider API request path=%s HTTP=%s status=%s ok=%s error=%s",
            path,
            response.status_code,
            str(data.get("status", ""))[:80],
            data.get("ok"),
            str(data.get("error") or data.get("message") or "")[:300],
        )
        return response.status_code, data
    except Exception as exc:
        log.exception("Bay2Game API so'rovi xatosi: %s", path)
        return 0, {"ok": False, "error": str(exc)}


def api_headers():
    # Eski boshqa kod bilan moslik uchun saqlangan; Bay2Game api_key query parametridan foydalanadi.
    return {"Accept": "application/json", "Content-Type": "application/json"}


def api_get(path, params=None):
    return bay2game_request(path, params)


def get_games_api():
    """Bay2Game /categories javobidagi barcha ichma-ich o'yinlarni yig'adi."""
    status, data = bay2game_request("/categories")
    if not data.get("ok"):
        log.error(
            "Bay2Game categories xatosi: HTTP=%s keys=%s error=%s",
            status, list(data.keys()), data.get("error") or data.get("message")
        )
        return []

    # Javob sxemasi o'zgarishi mumkin. Shu sababli faqat categories/games
    # nomli kalitlarni emas, barcha ichma-ich dict/list qiymatlarini ko'ramiz.
    code_keys = (
        "game_code", "gameCode", "category_code", "categoryCode",
        "game_id", "gameId", "category_id", "categoryId",
        "code", "slug", "id",
    )
    name_keys = (
        "name", "game_name", "gameName", "category_name",
        "categoryName", "title", "slug",
    )
    product_keys = {
        "product_code", "productcode", "product_id", "productid",
        "sku", "sell_price", "price_usd", "package_name",
    }

    found = []
    seen = set()
    visited = set()

    def walk(value, path="root", depth=0):
        if depth > 12:
            return
        if isinstance(value, list):
            for index, item in enumerate(value):
                walk(item, f"{path}[{index}]", depth + 1)
            return
        if not isinstance(value, dict):
            return

        # Bir xil obyekt turli wrapperlarda takrorlansa, qayta ishlamaymiz.
        marker_obj = id(value)
        if marker_obj in visited:
            return
        visited.add(marker_obj)

        lower_keys = {str(k).lower() for k in value.keys()}
        code = next((value.get(k) for k in code_keys if value.get(k) not in (None, "")), None)
        name = next((value.get(k) for k in name_keys if value.get(k) not in (None, "")), None)
        is_product = bool(lower_keys & product_keys)
        if code is not None and name is not None and not is_product:
            code_text = str(code).strip()
            name_text = str(name).strip()
            unique_key = code_text.lower()
            if code_text and name_text and unique_key not in seen:
                seen.add(unique_key)
                found.append(value)
                log.debug("Bay2Game game topildi: path=%s code=%s name=%s", path, code_text, name_text)

        # API yangi wrapper kalit qo'shsa ham ichidagi ro'yxat yo'qolmasin.
        for key, child in value.items():
            if isinstance(child, (dict, list)):
                walk(child, f"{path}.{key}", depth + 1)

    walk(data)
    if found:
        log.info("Bay2Game katalogidan jami %s ta o'yin topildi (HTTP %s)", len(found), status)
        return found

    # Javob mazmunini maxfiy ma'lumotlarsiz log qilamiz; API key yozilmaydi.
    def describe(value, depth=0):
        if depth > 4:
            return type(value).__name__
        if isinstance(value, dict):
            return {str(k): describe(v, depth + 1) for k, v in list(value.items())[:30]}
        if isinstance(value, list):
            return {"type": "list", "length": len(value), "first_item": describe(value[0], depth + 1) if value else None}
        if isinstance(value, str):
            return value[:100]
        return value

    log.error(
        "Bay2Game /categories javobida o'yinlar topilmadi: HTTP=%s shape=%s",
        status, describe(data)
    )
    return []


def bay2game_game_internal_id(game_code, name=""):
    """PUBG/ML eski IDlarini saqlaydi, qolgan API o'yinlariga barqaror ID beradi."""
    label = re.sub(r"[^a-z0-9]", "", str(name or "").lower())
    code = str(game_code or "").strip()
    if "pubg" in label:
        # Global va oddiy PUBG yozuvlarini bitta DB ID ostida birlashtirmaymiz.
        if "global" in label:
            return PUBG_GLOBAL_GAME_ID
        return PUBG_GAME_ID
    if "mobilelegends" in label or "mobilelegend" in label or label in ("mlbb",):
        # Russia (mavjud 54 ID) saqlanadi. Global esa API qaytargan
        # haqiqiy game_code asosida alohida ID oladi; taxminiy ID ishlatilmaydi.
        if "global" in label or "global" in code.lower():
            return bay2game_internal_id("mobile_legends_global:" + code)
        return MOBILE_LEGENDS_GAME_ID
    if "grandmobile" in label:
        return GRAND_MOBILE_GAME_ID
    return bay2game_internal_id(code)


def _field_names(game_fields):
    names = []
    if isinstance(game_fields, list):
        for field in game_fields:
            if isinstance(field, str):
                names.append(field.lower())
            elif isinstance(field, dict):
                names.extend(str(field.get(k, "")).lower() for k in ("name", "code", "key", "field"))
    elif isinstance(game_fields, dict):
        names.extend(str(k).lower() for k in game_fields.keys())
        names.extend(str(v).lower() for v in game_fields.values() if isinstance(v, str))
    return re.sub(r"[^a-z0-9]", "", " ".join(names))


def get_packages_api(game_id):
    """API qaytargan PUBG va boshqa o'yinlarning barcha paketlarini oladi."""
    c = conn()
    try:
        row = c.execute(
            "SELECT provider_game_code,name FROM games WHERE game_id=?",
            (int(game_id),),
        ).fetchone()
    finally:
        c.close()

    game_code = str(row["provider_game_code"] or "") if row else ""
    if not game_code:
        game_code = str(game_id)

    candidates = [game_code]
    low = game_code.lower()
    # Bay2Game'da Free Fire'ning haqiqiy kodi: freefire_global (16 ta paket).
    if "freefire" in low.replace("_", "").replace("-", "") and low != "freefire_global":
        candidates = ["freefire_global", game_code]
    if low.endswith("_id") and len(low) > 3:
        candidates.append(game_code[:-3])
    if "freefire" in low.replace("_", "").replace("-", "") or "free fire" in str(row["name"] if row else "").lower():
        candidates += ["freefire_global", "FREEFIRE_GLOBAL", "FreeFire_Global", "freefire", "FREEFIRE", "free_fire"]
    seen_codes_try = set()
    status, data = 0, {"ok": False}
    for cand in candidates:
        if cand in seen_codes_try:
            continue
        seen_codes_try.add(cand)
        status, data = bay2game_request("/products", {"game_code": cand})
        if data.get("ok"):
            if cand != game_code:
                log.info("Bay2Game products zaxira kod bilan topildi: %s -> %s", game_code, cand)
                game_code = cand
            break
    if not data.get("ok"):
        log.warning("Bay2Game products olinmadi game_code=%s (sinalgan: %s): %s",
                    game_code, ", ".join(candidates), data.get("error", data))
        return None

    # API turli javob formatlaridan foydalanishi mumkin:
    # products/items/results, yoki data ichidagi shu maydonlar.
    def find_product_list(value, depth=0):
        if depth > 5:
            return None
        if isinstance(value, list):
            dict_items = [item for item in value if isinstance(item, dict)]
            if dict_items and any(
                any(key in item for key in (
                    "product_code", "productCode", "code", "sku", "product_id", "id"
                ))
                for item in dict_items
            ):
                return dict_items
            # Ba'zi APIlar ro'yxatni data ichida yana o'rab yuboradi.
            for item in value:
                found = find_product_list(item, depth + 1)
                if found is not None:
                    return found
            return None
        if isinstance(value, dict):
            for key in ("products", "items", "results", "data", "packages", "records"):
                if key in value:
                    found = find_product_list(value[key], depth + 1)
                    if found is not None:
                        return found
        return None

    products = find_product_list(data)
    if products is None:
        log.warning("Bay2Game products javob formatini aniqlab bo'lmadi: keys=%s", list(data.keys()))
        return None

    packages = []
    seen_codes = set()
    for product in products:
        product_code = (
            product.get("product_code") or product.get("productCode") or
            product.get("product_id") or product.get("code") or
            product.get("sku") or product.get("id")
        )
        if product_code in (None, ""):
            continue
        product_code = str(product_code).strip()
        if not product_code or product_code in seen_codes:
            continue
        seen_codes.add(product_code)

        # Narx API formatiga qarab sell_price, price yoki nested price ichida kelishi mumkin.
        raw_price = product.get("sell_price")
        if raw_price is None:
            raw_price = product.get("price_usd")
        if raw_price is None:
            raw_price = product.get("price")
        if isinstance(raw_price, dict):
            raw_price = raw_price.get("usd", raw_price.get("amount", raw_price.get("value", 0)))
        try:
            usd = Decimal(str(raw_price or 0))
        except Exception:
            log.warning("Bay2Game mahsulot narxi noto'g'ri: code=%s", product_code)
            continue
        if usd < 0:
            continue

        packages.append({
            "paket_id": bay2game_internal_id(product_code),
            "product_code": product_code,
            "name": str(
                product.get("name") or product.get("product_name") or
                product.get("title") or product.get("amount") or product_code
            ),
            "price": {
                "usd": str(usd),
                "amount": str(usd * get_bay2game_usd_uzs()),
            },
            "sell_price": str(usd),
            "status": product.get("status", "active"),
        })

    log.info("Bay2Game products olindi | game_code=%s | packages=%s", game_code, len(packages))
    return {
        "game_name": row["name"] if row else game_code,
        "game_code": game_code,
        "packages": packages,
    }


def playpay_check_id(game_id, player_id, server_id=None, charname=None):
    """Faqat o'yinchi ID/nikini tekshiradi. PlayPay katalogi yoki buyurtma API ishlatilmaydi."""
    player_id = str(player_id or "").strip()
    if not player_id:
        return 400, {"ok": False, "valid": False, "error": "Player ID kiritilmagan."}
    if not PLAYPAY_API_KEY:
        return 503, {"ok": False, "valid": False, "error": "ID tekshirish sozlanmagan."}

    try:
        c = main_conn()
        local_game = c.execute(
            "SELECT name, provider_game_code FROM games WHERE game_id=? LIMIT 1",
            (int(game_id),)
        ).fetchone()
        c.close()
        if not local_game:
            return 404, {"ok": False, "valid": False, "error": "O'yin katalogda topilmadi."}

        game_name = str(local_game["name"] or "").strip().lower()
        game_code = str(local_game["provider_game_code"] or "").strip().lower()
        if "pubg" in game_name:
            game_code = "pubgm"
        if not game_code:
            if "pubg" in game_name:
                game_code = "pubgm"
            elif "mobile legends" in game_name or "mlbb" in game_name:
                game_code = "mlbb"
            elif "free fire" in game_name:
                game_code = "freefire"
            else:
                return 400, {"ok": False, "valid": False, "error": "Bu o'yin uchun tekshiruv kodi sozlanmagan."}

        payload = {"game": game_code, "user_id": player_id}
        if server_id:
            payload["server_id"] = str(server_id).strip()
        if charname:
            payload["charname"] = str(charname).strip()

        response = requests.post(
            f"{PLAYPAY_BASE}/games/checkPlayerId",
            headers={"X-API-Key": PLAYPAY_API_KEY, "Accept": "application/json", "Content-Type": "application/json"},
            json=payload,
            timeout=25,
        )
        try:
            data = response.json()
        except Exception:
            data = {}
        if not isinstance(data, dict):
            data = {}
        if response.status_code >= 400:
            return response.status_code, {"ok": False, "valid": False, "error": str(data.get("message") or data.get("error") or "ID tekshirilmadi.")}

        valid_value = data.get("valid")
        valid = (str(valid_value).strip().lower() == "valid") if isinstance(valid_value, str) else bool(valid_value)
        return response.status_code, {
            "ok": True,
            "valid": valid,
            "player_name": str(data.get("name") or "").strip(),
            "game_code": game_code,
            "player_id": player_id,
        }
    except requests.RequestException as exc:
        log.warning("ID tekshirish tarmoq xatosi: %s", type(exc).__name__)
        return 0, {"ok": False, "valid": False, "error": "ID tekshirish vaqtida aloqa xatosi."}
    except Exception:
        log.exception("ID tekshirish ichki xatosi")
        return 0, {"ok": False, "valid": False, "error": "ID tekshirishda ichki xatolik."}


def bay2game_create_order(product_code, player_id, server_id=""):
    reference = "DONUZ-" + uuid.uuid4().hex[:24].upper()
    params = {
        "product_code": str(product_code),
        "game_user_id": str(player_id).strip(),
        "reference": reference,
    }
    if server_id:
        params["game_zone_id"] = str(server_id).strip()
    status, raw = bay2game_request("/create_order", params)
    nested = raw.get("data") if isinstance(raw.get("data"), dict) else raw
    payload = nested.get("order") if isinstance(nested.get("order"), dict) else nested
    order_status = str(payload.get("status") or nested.get("status") or raw.get("status") or "processing").lower()
    failed = (
        status < 200 or status >= 300 or not raw.get("ok")
        or order_status in ("failed", "failure", "error", "rejected", "cancelled")
    )
    if status == 0 or status >= 500:
        return status, {"ok": True, "order_id": reference, "reference": reference,
                        "status": "processing", "raw": raw}
    if failed:
        error_text = str(
            raw.get("error") or raw.get("message") or
            nested.get("error") or nested.get("message") or
            f"Buyurtma rad etildi (HTTP {status}, status={order_status})."
        )
        log.error(
            "Avtomatik buyurtma API tomonidan rad etildi: HTTP=%s status=%s error=%s response_keys=%s",
            status, order_status, error_text[:500], list(raw.keys())
        )
        return status, {"ok": False, "error": error_text, "raw": raw}
    provider_reference = str(payload.get("reference") or nested.get("reference") or raw.get("reference") or reference)
    normalized_status = "success" if order_status in ("success", "completed", "complete", "done") else "processing"
    return status, {
        "ok": True,
        "order_id": provider_reference,
        "reference": provider_reference,
        "status": normalized_status,
        "price": {"amount": payload.get("amount_usd", payload.get("sell_price", payload.get("amount", 0)))},
        "charged": {"amount": payload.get("amount_usd", payload.get("sell_price", payload.get("amount", 0)))},
        "raw": raw,
    }


def api_post_no_idempotency(path, body):
    if path == "/check_id":
        return playpay_check_id(body.get("game_id"), body.get("player_id"), body.get("server_id"), body.get("charname"))
    return 400, {"ok": False, "error": "Bu so'rov qo'llab-quvvatlanmaydi."}


def api_post(path, body):
    if path != "/order":
        return 400, {"ok": False, "error": "Xizmat manzili topilmadi."}
    try:
        game_id = int(body.get("game_id"))
        paket_id = int(body.get("paket_id"))
        player_id = str(body.get("player_id") or "").strip()
        server_id = str(body.get("server_id") or "").strip()
        c = conn()
        product = c.execute(
            "SELECT provider_product_code,price_usd FROM products WHERE game_id=? AND paket_id=? AND active=1",
            (game_id, paket_id),
        ).fetchone()
        c.close()
        if not product or not product["provider_product_code"]:
            return 400, {"ok": False, "error": "Mahsulot kodi topilmadi. Katalogni yangilang."}
        return bay2game_create_order(product["provider_product_code"], player_id, server_id)
    except Exception as exc:
        log.exception("Bay2Game order adapter xatosi")
        return 0, {"ok": False, "error": str(exc)}


def get_playpay_order(order_id):
    status, data = bay2game_request("/check_order", {"reference": str(order_id)})
    if not data.get("ok"):
        return status, data
    nested = data.get("data") if isinstance(data.get("data"), dict) else data
    order = nested.get("order") if isinstance(nested.get("order"), dict) else nested
    order_status = str(order.get("status") or nested.get("status") or data.get("status") or "processing").lower()
    if order_status in ("completed", "complete", "done"):
        order_status = "success"
    return status, {"ok": True, "order": {"status": order_status, "reference": order.get("reference", order_id)}, "raw": data}


def get_playpay_balance():
    """Bay2Game reseller profili va API balansini turli javob shakllaridan o'qiydi."""
    status, data = bay2game_request("/profile")
    if not data.get("ok"):
        return status, data
    nested = data.get("data") if isinstance(data.get("data"), dict) else data
    profile = data.get("profile") if isinstance(data.get("profile"), dict) else None
    if profile is None and isinstance(nested.get("profile"), dict):
        profile = nested.get("profile")
    if profile is None:
        profile = nested
    balance = profile.get("balance", profile.get("balance_usd", profile.get("api_balance", nested.get("balance", 0))))
    if isinstance(balance, dict):
        amount = balance.get("amount", balance.get("usd", balance.get("value", 0)))
        currency = balance.get("currency", "USD")
    else:
        amount, currency = balance, "USD"
    return status, {
        "ok": True,
        "balance": {"amount": amount, "currency": currency},
        "profile": profile,
        "raw": data,
    }


# ============================================================
# YUPAY — FAQAT ROBLOX KATALOGI VA BUYURTMALARI
# ============================================================

def yupay_request(method, path, body=None):
    """YuPay Merchant API. Bearer kalit yoki hujjatdagi HMAC imzosi bilan ishlaydi."""
    method = str(method or "GET").upper()
    # YUPAY_BASE sifatida domenning o'zi yoki /merchant/v1 bilan tugaydigan
    # manzil berilgan bo'lishi mumkin. Endpointni har doim bitta marta qo'shamiz.
    endpoint = "/merchant/v1" + ("/" + str(path or "").lstrip("/") if path else "")
    base = YUPAY_BASE.rstrip("/")
    if base.endswith("/merchant/v1"):
        base = base[:-len("/merchant/v1")]
    elif base.endswith("/merchant/v1/catalog"):
        base = base[:-len("/merchant/v1/catalog")]
    raw_path = endpoint
    url = base + endpoint
    body_bytes = b"" if body is None else json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"

    if YUPAY_API_KEY:
        headers["Authorization"] = "Bearer " + YUPAY_API_KEY
    elif YUPAY_KEY_ID and YUPAY_SECRET:
        timestamp = str(int(datetime.utcnow().timestamp()))
        digest = hashlib.sha256(body_bytes).hexdigest()
        canonical = "\n".join((timestamp, method, raw_path, "", digest))
        signature = hmac.new(YUPAY_SECRET.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
        headers.update({
            "X-Merchant-Key": YUPAY_KEY_ID,
            "X-Merchant-Timestamp": timestamp,
            "X-Merchant-Signature": signature,
        })
    else:
        return 503, {"ok": False, "error": "YUPAY_API_KEY yoki YUPAY_KEY_ID/YUPAY_SECRET sozlanmagan."}

    try:
        response = requests.request(method, url, headers=headers, data=body_bytes if body is not None else None, timeout=35)
        try:
            data = response.json()
        except Exception:
            data = {"error": response.text[:500]}
        if not isinstance(data, dict):
            data = {"data": data}
        data["http_status"] = response.status_code
        if response.status_code >= 400:
            data["ok"] = False
            data.setdefault("error", data.get("detail") or data.get("message") or f"HTTP {response.status_code}")
        else:
            data["ok"] = data.get("ok", data.get("success", True)) is not False
        log.info("YuPay API %s %s HTTP=%s ok=%s", method, path, response.status_code, data.get("ok"))
        return response.status_code, data
    except Exception as exc:
        log.exception("YuPay API so'rovida xato")
        return 0, {"ok": False, "error": str(exc)}


def get_yupay_catalog():
    status, data = yupay_request("GET", "/catalog")
    if not data.get("ok"):
        return status, data, []
    brands = data.get("brands")
    if not isinstance(brands, list):
        nested = data.get("data")
        if isinstance(nested, dict):
            brands = nested.get("brands", [])
        elif isinstance(nested, list):
            brands = nested
        else:
            brands = []
    return status, data, [x for x in brands if isinstance(x, dict)] if isinstance(brands, list) else []


def _yupay_field_keys(fields):
    return {str(x.get("key") or "").strip().lower() for x in fields if isinstance(x, dict)} if isinstance(fields, list) else set()


def _yupay_group(brand, product, required_fields, sku=None):
    """SKU darajasida ajratadi: Robux nominali ota mahsulot Gift Card deb
    nomlangan bo'lsa ham Robux bo'limiga tushadi. Aniq Gift Card SKU esa
    Gift Card bo'lib qoladi.
    """
    sku = sku if isinstance(sku, dict) else {}
    product_words = " ".join(str(x or "") for x in (
        product.get("name"), product.get("slug"), product.get("product_type"),
        product.get("type"),
    )).lower()
    # YuPay ba'zan nominalni name/title emas, boshqa SKU maydonlarida beradi.
    # SKU ichidagi barcha matnli qiymatlarni ham tekshiramiz.
    sku_words = " ".join(str(x or "") for x in (
        sku.get("name"), sku.get("sku_code"), sku.get("title"),
        sku.get("description"), sku.get("kind"), sku.get("label"),
        sku.get("display_name"), sku.get("amount"), sku.get("value"),
        sku.get("denomination"), sku.get("unit"), sku.get("currency"),
    )).lower()
    try:
        sku_words += " " + json.dumps(sku, ensure_ascii=False, default=str).lower()
    except Exception:
        pass
    brand_words = " ".join(str(x or "") for x in (
        brand.get("category_name"), brand.get("category_slug"),
        brand.get("name"), brand.get("slug"),
    )).lower()
    gift_terms = ("gift card", "giftcard", "gift-card", "voucher", "подар", "ваучер", "карта")
    keys = _yupay_field_keys(required_fields)

    # Eng aniq belgi — SKU nomi/kodi ichidagi Robux miqdori.
    if "robux" in sku_words or "robux" in product_words:
        return "robux"

    # O'yinchi ID/username so'raydigan mahsulot — to'g'ridan-to'g'ri Robux.
    if keys.intersection({"player_id", "user_id", "roblox_id", "username"}):
        return "robux"

    # Gift Card ekanini SKU yoki mahsulot nomi tasdiqlasa shu guruh.
    if any(term in (sku_words + " " + product_words) for term in gift_terms):
        return "gift_card"

    # Faqat umumiy brand/kategoriya nomi asosida gift card deb belgilamaymiz.
    # Email yoki recipient email maydoni odatda kod yuboriladigan kartani anglatadi.
    if keys.intersection({"email", "recipient_email", "customer_email"}):
        return "gift_card"
    if any(term in brand_words for term in gift_terms):
        return "gift_card"
    return ""


def sync_yupay_roblox_catalog():
    """YuPay katalogidan faqat Roblox SKUlarini Robux/Gift Card qilib saqlaydi."""
    status, response, brands = get_yupay_catalog()
    if not response.get("ok"):
        return False, "YuPay katalogini olishda xato: " + str(response.get("error") or status)

    roblox_brands = [b for b in brands if "roblox" in (str(b.get("slug") or "") + " " + str(b.get("name") or "")).lower()]
    if not roblox_brands:
        return False, "YuPay katalogida Roblox brendi topilmadi. Mavjud o'yinlar o'zgartirilmadi."

    prepared = []
    for brand in roblox_brands:
        products = brand.get("products") or []
        if not isinstance(products, list):
            continue
        for product in products:
            if not isinstance(product, dict):
                continue
            required_fields = product.get("required_fields") or []
            if not isinstance(required_fields, list):
                required_fields = []
            skus = product.get("skus") or []
            if not isinstance(skus, list):
                continue
            for sku in skus:
                if not isinstance(sku, dict):
                    continue
                group = _yupay_group(brand, product, required_fields, sku)
                if not group:
                    log.warning(
                        "YuPay Roblox SKU turi aniqlanmadi, o'tkazildi: product=%s sku=%s",
                        product.get("name") or product.get("slug"),
                        sku.get("name") or sku.get("sku_code")
                    )
                    continue
                # fixed SKU — aniq nominal. Unit/amount turini noto'g'ri narxda sotmaslik uchun hozircha o'tkazamiz.
                if str(sku.get("kind") or "fixed").lower() != "fixed":
                    log.warning("YuPay Roblox fixed bo'lmagan SKU o'tkazildi: %s", sku.get("sku_code"))
                    continue
                sku_id = str(sku.get("sku_id") or "").strip()
                if not sku_id:
                    continue
                try:
                    usd = Decimal(str(sku.get("price_usd") or "0"))
                except Exception:
                    continue
                if usd <= 0:
                    continue
                fallback_rate = get_setting("bay2game_usd_uzs", YUPAY_USD_UZS)
                api_uzs = usd * Decimal(str(get_setting("yupay_usd_uzs", fallback_rate) or fallback_rate))
                try:
                    roblox_markup = Decimal(str(get_setting("roblox_markup_percent", DEFAULT_MARKUP)))
                except Exception:
                    roblox_markup = DEFAULT_MARKUP
                sale_price = (api_uzs * (Decimal("1") + roblox_markup / Decimal("100"))).quantize(Decimal("1"))
                sku_name = str(sku.get("name") or sku.get("sku_code") or product.get("name") or sku_id)
                product_name = str(product.get("name") or product.get("slug") or "Roblox")
                prepared.append({
                    "sku_id": sku_id, "group": group, "name": sku_name,
                    "product_name": product_name, "usd": usd,
                    "api_uzs": api_uzs, "sale_price": sale_price,
                    "required_fields": required_fields,
                    "sku_kind": "fixed",
                })

    if not prepared:
        return False, "Roblox uchun sotuvga yaroqli fixed SKU topilmadi. Mavjud katalog o'zgartirilmadi."

    now = datetime.now().isoformat()
    c = conn()
    try:
        c.execute(
            "INSERT OR REPLACE INTO games(game_id,name,id_label,requires_server,amount_based,active,updated_at,provider_game_code,game_fields_json,provider) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (ROBLOX_GAME_ID, "Roblox", "Roblox ID", 0, 0, 1, now, "roblox", "[]", "yupay")
        )
        # Eski provayderdan qolgan Roblox qatorlari ham foydalanuvchiga chiqmasin.
        c.execute("UPDATE games SET active=0 WHERE LOWER(COALESCE(name,'')) LIKE '%%roblox%%' AND COALESCE(provider,'bay2game')!='yupay' AND game_id!=?", (ROBLOX_GAME_ID,))
        c.execute("UPDATE products SET active=0 WHERE LOWER(COALESCE(game_name,'')) LIKE '%%roblox%%' AND COALESCE(provider,'bay2game')!='yupay'")
        c.execute("UPDATE products SET active=0 WHERE game_id=? AND provider='yupay'", (ROBLOX_GAME_ID,))
        for item in prepared:
            paket_id = bay2game_internal_id("yupay:" + item["sku_id"])
            c.execute(
                """INSERT OR REPLACE INTO products(
                    game_id,paket_id,game_name,package_name,price_usd,api_price_uzs,sale_price,active,updated_at,
                    provider_product_code,provider,provider_group,provider_required_fields_json,provider_sku_kind,provider_price_usd
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (ROBLOX_GAME_ID, paket_id, "Roblox", item["name"], float(item["usd"]), float(item["api_uzs"]),
                 float(item["sale_price"]), 1, now, item["sku_id"], "yupay", item["group"],
                 json.dumps(item["required_fields"], ensure_ascii=False), item["sku_kind"], str(item["usd"]))
            )
        c.commit()
    except Exception:
        c.rollback()
        log.exception("YuPay Roblox katalogini DB ga yozishda xato")
        return False, "Roblox katalogini saqlashda xato."
    finally:
        c.close()

    counts = {"robux": 0, "gift_card": 0}
    for item in prepared:
        counts[item["group"]] = counts.get(item["group"], 0) + 1
    return True, f"Roblox katalogi yangilandi: {counts['robux']} ta Robux, {counts['gift_card']} ta Gift Card paketi."


def sync_yupay_google_play_catalog():
    """YuPay katalogidan Google Play (gift card) SKUlarini olib saqlaydi.

    Har bir YuPay mahsuloti (masalan, mamlakat/region) alohida bo'lim bo'ladi,
    ichida fixed nominal paketlar turadi.
    """
    status, response, brands = get_yupay_catalog()
    if not response.get("ok"):
        return False, "YuPay katalogini olishda xato: " + str(response.get("error") or status)

    def _norm(value):
        return re.sub(r"[^a-z0-9]", "", str(value or "").lower())

    def _is_gp(*values):
        return any("googleplay" in _norm(v) for v in values)

    prepared = []
    seen = set()
    for brand in brands:
        brand_name = str(brand.get("name") or brand.get("slug") or "Google Play").strip()
        brand_match = _is_gp(brand.get("slug"), brand.get("name"))
        products = brand.get("products") or []
        if not isinstance(products, list):
            continue
        for product in products:
            if not isinstance(product, dict):
                continue
            if not (brand_match or _is_gp(product.get("slug"), product.get("name"))):
                continue
            required_fields = product.get("required_fields") or []
            if not isinstance(required_fields, list):
                required_fields = []
            skus = product.get("skus") or []
            if not isinstance(skus, list):
                continue
            product_name = str(product.get("name") or product.get("slug") or "").strip()
            if "google" in product_name.lower():
                section = product_name
            else:
                section = (brand_name + " " + product_name).strip() or "Google Play"
            for sku in skus:
                if not isinstance(sku, dict):
                    continue
                if str(sku.get("kind") or "fixed").lower() != "fixed":
                    log.warning("YuPay Google Play fixed bo'lmagan SKU o'tkazildi: %s", sku.get("sku_code"))
                    continue
                sku_id = str(sku.get("sku_id") or "").strip()
                if not sku_id or sku_id in seen:
                    continue
                try:
                    usd = Decimal(str(sku.get("price_usd") or "0"))
                except Exception:
                    continue
                if usd <= 0:
                    continue
                fallback_rate = get_setting("bay2game_usd_uzs", YUPAY_USD_UZS)
                api_uzs = usd * Decimal(str(get_setting("yupay_usd_uzs", fallback_rate) or fallback_rate))
                try:
                    gp_markup = Decimal(str(get_setting("google_play_markup_percent", DEFAULT_MARKUP)))
                except Exception:
                    gp_markup = DEFAULT_MARKUP
                sale_price = (api_uzs * (Decimal("1") + gp_markup / Decimal("100"))).quantize(Decimal("1"))
                sku_name = str(sku.get("name") or sku.get("sku_code") or product_name or sku_id)
                seen.add(sku_id)
                prepared.append({
                    "sku_id": sku_id, "section": section, "name": sku_name, "usd": usd,
                    "api_uzs": api_uzs, "sale_price": sale_price,
                    "required_fields": required_fields,
                })

    if not prepared:
        return False, "YuPay katalogida Google Play uchun sotuvga yaroqli fixed SKU topilmadi. Mavjud katalog o'zgartirilmadi."

    now = datetime.now().isoformat()
    c = conn()
    try:
        c.execute(
            "INSERT OR REPLACE INTO games(game_id,name,id_label,requires_server,amount_based,active,updated_at,provider_game_code,game_fields_json,provider) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (GOOGLE_PLAY_GAME_ID, "Google Play", "Google Play", 0, 0, 1, now, "google_play", "[]", "yupay")
        )
        c.execute("UPDATE products SET active=0 WHERE game_id=? AND provider='yupay'", (GOOGLE_PLAY_GAME_ID,))
        for item in prepared:
            paket_id = bay2game_internal_id("yupay:" + item["sku_id"])
            c.execute(
                """INSERT OR REPLACE INTO products(
                    game_id,paket_id,game_name,package_name,price_usd,api_price_uzs,sale_price,active,updated_at,
                    provider_product_code,provider,provider_group,provider_required_fields_json,provider_sku_kind,provider_price_usd
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (GOOGLE_PLAY_GAME_ID, paket_id, item["section"], item["name"], float(item["usd"]), float(item["api_uzs"]),
                 float(item["sale_price"]), 1, now, item["sku_id"], "yupay", "gift_card",
                 json.dumps(item["required_fields"], ensure_ascii=False), "fixed", str(item["usd"]))
            )
        c.commit()
    except Exception:
        c.rollback()
        log.exception("YuPay Google Play katalogini DB ga yozishda xato")
        return False, "Google Play katalogini saqlashda xato."
    finally:
        c.close()

    sections = {item["section"] for item in prepared}
    return True, f"Google Play katalogi yangilandi: {len(prepared)} ta paket, {len(sections)} ta bo'lim."


def get_yupay_order(merchant_order_id):
    from urllib.parse import quote
    status, data = yupay_request("GET", "/orders/" + quote(str(merchant_order_id), safe=""))
    if not data.get("ok"):
        return status, data
    order = data.get("order") if isinstance(data.get("order"), dict) else data
    delivery = order.get("delivery") if isinstance(order.get("delivery"), dict) else {}
    artifact = delivery.get("artifact") if isinstance(delivery.get("artifact"), dict) else {}
    code = artifact.get("code")
    if not code and isinstance(artifact.get("codes"), list):
        code = "\n".join(str(x) for x in artifact["codes"])
    return status, {
        "ok": True,
        "order": order,
        "status": str(order.get("status") or "paid").lower(),
        "delivery_code": str(code or ""),
        "failure_reason": str(order.get("failure_reason") or ""),
        "refunded_usd": str(order.get("refunded_usd") or "0"),
        "price_usd": str(order.get("price_usd") or "0"),
        "order_id": str(order.get("order_id") or merchant_order_id),
    }


def yupay_place_order(sku_id, expected_price, fulfillment_data, merchant_order_id):
    payload = {
        "expected_price": str(expected_price),
        "fulfillment_data": fulfillment_data or {},
        "merchant_order_id": str(merchant_order_id),
        "sku_id": str(sku_id),
    }
    status, created = yupay_request("POST", "/orders", payload)
    if not created.get("ok"):
        # Tarmoq uzilib qolgan bo'lsa, idempotency ID bilan buyurtma yaratilganini tekshiramiz.
        check_status, check = get_yupay_order(merchant_order_id)
        if check.get("ok"):
            return check_status, check
        # 5xx/timeout holatida POST serverda bajarilgan bo'lishi mumkin.
        # Bunday vaziyatda mijozga pulni qaytarib yuborib, providerda buyurtma qolishiga yo'l qo'ymaymiz.
        if status == 0 or int(status or 0) >= 500:
            return status, {
                "ok": True, "order_id": str(merchant_order_id), "status": "paid",
                "delivery_code": "", "failure_reason": "status_check_pending",
                "refunded_usd": "0", "price_usd": str(expected_price),
            }
        return status, {"ok": False, "error": created.get("error") or created.get("detail") or "YuPay buyurtmani qabul qilmadi."}
    check_status, check = get_yupay_order(merchant_order_id)
    if check.get("ok"):
        return check_status, check
    # POST muvaffaqiyatli bo'ldi: status endpoint vaqtincha ishlamasa ham pulni qaytarmaymiz.
    nested = created.get("order") if isinstance(created.get("order"), dict) else created
    return status, {
        "ok": True, "order_id": str(nested.get("order_id") or merchant_order_id),
        "status": str(nested.get("status") or "paid").lower(),
        "delivery_code": "", "failure_reason": "", "refunded_usd": "0", "price_usd": str(expected_price),
    }


def _yupay_field_label(field):
    key = str(field.get("key") or "field")
    label = field.get("label")
    if isinstance(label, dict):
        label = label.get("uz") or label.get("ru") or label.get("en") or ""
    label = str(label or "").strip()
    if label:
        return label
    defaults = {"player_id": "Roblox ID", "user_id": "Roblox ID", "username": "Roblox username", "email": "Email"}
    return defaults.get(key.lower(), key.replace("_", " ").title())


# ============================================================
# NARX
# ============================================================

def calc_sale_price(api_uzs):

    try:

        price = Decimal(
            str(api_uzs)
        )

    except Exception:

        price = Decimal("0")

    # Foydalanuvchi talabi: API tannarxiga hech qanday foiz qo'shilmaydi.
    return max(Decimal("0"), price).quantize(Decimal("1"))


def recalc_donat_prices(percent):
    """Donat ustamasi o'zgarganda saqlangan paketlar narxini darhol yangilaydi.

    Faqat oddiy donat (Bay2Game o'yinlari) qayta hisoblanadi: Premium, Stars,
    Roblox (YuPay) va Grand Mobile narxlariga tegilmaydi.
    """
    percent = Decimal(str(percent))
    now = datetime.now().isoformat()
    updated = []
    c = conn()
    try:
        rows = c.execute(
            "SELECT game_id,paket_id,game_name,package_name,api_price_uzs,provider,provider_product_code "
            "FROM products"
        ).fetchall()
        for row in rows:
            if str(row["provider"] or "bay2game").lower() == "yupay":
                continue
            if int(row["game_id"]) == int(GRAND_MOBILE_GAME_ID):
                continue
            words = (str(row["game_name"] or "") + " " + str(row["package_name"] or "")).lower()
            if "premium" in words or "star" in words:
                continue
            if telegram_stars_amount(row["provider_product_code"], row["package_name"]):
                continue
            base = Decimal(str(row["api_price_uzs"] or 0))
            if base <= 0:
                continue
            new_price = (base * (Decimal("1") + percent / Decimal("100"))).quantize(Decimal("1"))
            c.execute(
                "UPDATE products SET sale_price=?,updated_at=? WHERE game_id=? AND paket_id=?",
                (float(new_price), now, row["game_id"], row["paket_id"]),
            )
            updated.append((row["game_id"], row["paket_id"], new_price))
        c.commit()
    finally:
        c.close()
    # Mijoz botlari katalogiga ham yangi narxni yuboramiz.
    try:
        mc = main_conn()
        child_dbs = [r["db_path"] for r in mc.execute("SELECT db_path FROM child_bots").fetchall()]
        mc.close()
        for db in child_dbs:
            try:
                cc = sqlite3.connect(db, timeout=30)
                cc.executemany(
                    "UPDATE products SET sale_price=?,updated_at=? WHERE game_id=? AND paket_id=?",
                    [(float(pr), now, g, k) for g, k, pr in updated],
                )
                cc.commit(); cc.close()
            except Exception:
                log.exception("Child katalog donat narxini yangilash xatosi")
    except Exception:
        log.exception("Child botlar ro'yxatini olishda xato")
    return len(updated)


# ============================================================
# GAME SAQLASH
# ============================================================

def save_game(game):

    c = conn()

    c.execute(
        """
        INSERT OR REPLACE INTO games
        (
            game_id,
            name,
            id_label,
            requires_server,
            amount_based,
            active,
            updated_at
        )
        VALUES (?,?,?,?,?,?,?)
        """,
        (
            int(game["game_id"]),
            game.get(
                "name",
                str(game["game_id"])
            ),
            game.get(
                "id_label",
                "Player ID"
            ),
            1 if game.get(
                "requires_server"
            ) else 0,
            1 if game.get(
                "amount_based"
            ) else 0,
            1,
            datetime.now().isoformat()
        )
    )

    c.commit()
    c.close()


# ============================================================
# PACKAGE SAQLASH
# ============================================================

def save_package(
    game_id,
    game_name,
    package
):

    try:

        paket_id = int(
            package["paket_id"]
        )

    except Exception:

        return

    price = package.get(
        "price",
        {}
    ) or {}

    try:

        usd = Decimal(
            str(
                price.get(
                    "usd",
                    "0"
                )
            )
        )

    except Exception:

        usd = Decimal("0")

    try:

        uzs = Decimal(
            str(
                price.get(
                    "amount",
                    "0"
                )
            )
        )

    except Exception:

        uzs = Decimal("0")

    sale_price = calc_sale_price(
        uzs
    )

    c = conn()

    c.execute(
        """
        INSERT OR REPLACE INTO products
        (
            game_id,
            paket_id,
            game_name,
            package_name,
            price_usd,
            api_price_uzs,
            sale_price,
            active,
            updated_at,
            provider_product_code
        )
        VALUES (?,?,?,?,?,?,?,?,?,?)
        """,
        (
            game_id,
            paket_id,
            game_name,
            package.get(
                "name",
                "Paket"
            ),
            float(usd),
            float(uzs),
            float(sale_price),
            1,
            datetime.now().isoformat(),
            str(package.get("product_code") or "")
        )
    )

    c.commit()
    c.close()

    log.info(
        "PACKAGE SAVED | game=%s | paket=%s | API=%s | SALE=%s",
        game_id,
        paket_id,
        uzs,
        sale_price
    )


# ============================================================
# PUBG 141
# ============================================================

def ensure_pubg():
    """PUBG Mobile (game_code=pubgm) doim bazada va faol bo'lsin."""
    c = conn()
    row = c.execute(
        "SELECT game_id FROM games WHERE game_id=?",
        (PUBG_GAME_ID,)
    ).fetchone()
    c.close()

    if not row:
        save_game({
            "game_id": PUBG_GAME_ID,
            "name": "PUBG Mobile",
            "id_label": "Player ID",
            "requires_server": False,
            "amount_based": False
        })

    c = conn()
    try:
        c.execute(
            "UPDATE games SET name=?, provider_game_code=COALESCE(NULLIF(provider_game_code,''),'pubg_mobile'), active=1 WHERE game_id=?",
            ("PUBG Mobile", PUBG_GAME_ID)
        )
        c.commit()
    finally:
        c.close()


# ============================================================
# MOBILE LEGENDS 54
# ============================================================

def ensure_mobile_legends():

    c = conn()

    row = c.execute(
        """
        SELECT game_id
        FROM games
        WHERE game_id=?
        """,
        (
            MOBILE_LEGENDS_GAME_ID,
        )
    ).fetchone()

    c.close()

    if not row:

        save_game({
            "game_id": MOBILE_LEGENDS_GAME_ID,
            "name": "Mobile Legends",
            "id_label": "User ID",
            "requires_server": True,
            "amount_based": False
        })


# ============================================================
# CATALOG SYNC
# FAQAT ADMIN 🔄 KATALOG ORQALI ISHLAYDI
# ============================================================

def telegram_stars_amount(product_code="", package_name=""):
    """Telegram Stars paketidagi miqdorni aniqlaydi; Premium paketlarini hisoblamaydi."""
    code = str(product_code or "").strip().upper()
    name = str(package_name or "").strip().upper()
    if not (code.startswith("TELEGRAM_") and code.endswith("_STARS") and "PREMIUM" not in code):
        return 0
    match = re.search(r"TELEGRAM_(\d+)_STARS", code)
    if not match:
        match = re.search(r"(\d+)\s*(?:STARS|STAR)", name)
    return int(match.group(1)) if match else 0


def sync_catalog():
    """Bay2Game categories va products katalogini yangilaydi.

    /categories kaliti yaroqsiz yoki API javobi bo'sh bo'lsa, qo'shimcha
    qidiruv so'rovlarini yubormaymiz. Bu timeoutlar yig'ilib ketishini
    oldini oladi va avval saqlangan katalogni o'chirmaydi.
    """
    categories = get_games_api() or []
    if not categories:
        return False, (
            "⚠️ Bay2Game katalogi olinmadi. API javobida o'yinlar yo'q yoki "
            "API kaliti yaroqsiz (invalid api key). Avval Render Environment "
            "ichidagi BAY2GAME_API_KEY qiymatini tekshiring. Saqlangan katalog o'zgartirilmadi."
        )

    # PUBG faqat game_code=pubgm bilan olinadi; Midasbuy yozuvlari tashlab yuboriladi.
    categories = [
        cat for cat in categories
        if not (isinstance(cat, dict) and "midasbuy" in re.sub(r"[^a-z0-9]", "", json.dumps(cat, ensure_ascii=False).lower()[:300]))
    ]

    game_count = 0
    product_count = 0
    # Katalogni yangilash mavjud o'yinlarni o'chirib qo'ymasligi kerak.
    # API javobida vaqtincha ko'rinmay qolgan PUBG / Mobile Legends ham saqlanadi.

    # Katalog yangilanishini sekinlashtiradigan takroriy /categories?search
    # so'rovlari olib tashlandi. PUBG Global faqat asosiy katalogda bo'lsa olinadi.

    for category in categories:
        if not isinstance(category, dict):
            continue
        game_code = str(
            category.get("game_code") or category.get("gameCode") or category.get("category_code") or
            category.get("categoryCode") or category.get("game_id") or category.get("category_id") or
            category.get("code") or category.get("slug") or category.get("id") or ""
        ).strip()
        name = str(
            category.get("name") or category.get("game_name") or category.get("gameName") or
            category.get("category_name") or category.get("title") or category.get("slug") or game_code
        ).strip()
        # Roblox katalogi faqat YuPay'dan olinadi; bu provider uni yozmasin.
        if "roblox" in name.lower() or "roblox" in game_code.lower():
            continue
        # B2G Gift Cards ro'yxatda kerak emas.
        if "b2g gift" in name.lower():
            continue
        # Google Play katalogi faqat YuPay'dan olinadi.
        if "google play" in name.lower() or "googleplay" in game_code.lower().replace("_", "").replace("-", "").replace(" ", ""):
            continue
        # API qaytargan o'yinlarni to'liq ko'rsatamiz; nomi PUBG Delay bo'lsa ham yashirmaymiz.
        # Ayrim provayderlar regionni nomda emas, alohida maydonda qaytaradi.
        region = str(category.get("region") or category.get("server") or category.get("version") or "").strip()
        if region and region.lower() in ("global", "global version", "international") and "global" not in name.lower():
            if any(term in name.lower() for term in ("pubg", "mobile legends", "mobilelegend", "mlbb")):
                name = f"{name} Global"
        if not game_code:
            continue
        if "free" in name.lower() or "freefire" in game_code.lower().replace("_", ""):
            # Free Fire uchun API qaytargan haqiqiy kodlarni logga chiqaramiz.
            log.info("FREEFIRE CATEGORY: name=%s game_code=%s raw=%s", name, game_code, json.dumps(category, ensure_ascii=False)[:500])
        if game_code.lower() == "pubgm":
            name = "PUBG Mobile"
        gid = bay2game_game_internal_id(game_code, name)
        fields = category.get("game_fields") or category.get("gameFields") or category.get("fields") or category.get("required_fields") or category.get("input_fields") or []
        names = _field_names(fields)
        requires_server = "serverid" in names or "zoneid" in names or "gamezoneid" in names
        id_label = "User ID" if "userid" in names else "Player ID"
        try:
            c = conn()
            c.execute(
                "INSERT OR REPLACE INTO games(game_id,name,id_label,requires_server,amount_based,active,updated_at,provider_game_code,game_fields_json) VALUES(?,?,?,?,?,?,?,?,?)",
                (gid, name, id_label, 1 if requires_server else 0, 0, 1, datetime.now().isoformat(), game_code, json.dumps(fields, ensure_ascii=False)),
            )
            c.commit()
            c.close()
            game_count += 1
        except Exception:
            log.exception("Bay2Game game saqlash xatosi: %s", game_code)
            try: c.close()
            except Exception: pass
            continue

        data = get_packages_api(gid)
        if not data:
            continue
        if gid == PUBG_GAME_ID and data.get("packages"):
            # Eski (Midasbuy) paketlar o'chadi; faqat pubgm paketlari qoladi.
            try:
                c = conn()
                c.execute("UPDATE products SET active=0 WHERE game_id=?", (gid,))
                c.commit()
                c.close()
            except Exception:
                log.exception("PUBG eski paketlarini o'chirish xatosi")
        for product in data.get("packages", []):
            try:
                product_code = str(product.get("product_code") or "").strip()
                if not product_code:
                    continue
                paket_id = bay2game_internal_id(product_code)
                usd = Decimal(str(product.get("sell_price", product.get("price", {}).get("usd", 0)) or 0))
                api_uzs = usd * get_bay2game_usd_uzs()
                package_name = str(product.get("name") or product.get("product_name") or product_code)
                service_words = (str(name) + " " + package_name).lower()
                # Stars, Premium va barcha o'yinlar: Bay2Game API tannarxi, ustamasiz.
                sale_price = calc_sale_price(api_uzs)
                product_status = str(product.get("status", "active")).lower()
                active = 0 if product_status in ("inactive", "disabled", "unavailable", "out_of_stock") else 1
                c = conn()
                c.execute(
                    "INSERT OR REPLACE INTO products(game_id,paket_id,game_name,package_name,price_usd,api_price_uzs,sale_price,active,updated_at,provider_product_code) VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (gid, paket_id, name, package_name, float(usd), float(api_uzs), float(sale_price), active, datetime.now().isoformat(), product_code),
                )
                c.commit()
                c.close()
                product_count += 1
            except Exception:
                log.exception("Bay2Game product saqlash xatosi game=%s", game_code)
                try: c.close()
                except Exception: pass

    # Mobile Legends Global — foydalanuvchi taqdim etgan Bay2Game SKU ro'yxati.
    # Buyurtma endpointi product_code bilan ishlaydi; game_code taxmin qilinmaydi.
    global_products = [
        ("MLBB_GLOBAL_5", "5", "0.09"),
        ("MLBB_GLOBAL_12", "12", "0.21"),
        ("MLBB_GLOBAL_19", "19", "0.33"),
        ("MLBB_GLOBAL_28", "28", "0.50"),
        ("MLBB_GLOBAL_44", "44", "0.74"),
        ("MLBB_GLOBAL_Weekly_Elite_Pack", "Weekly Elite Pack", "0.92"),
        ("MLBB_GLOBAL_55", "55", "0.92"),
        ("MLBB_GLOBAL_Diamond_Pass", "Diamond Pass", "0.94"),
        ("MLBB_GLOBAL_59", "59", "0.98"),
        ("MLBB_GLOBAL_85", "85", "1.41"),
        ("MLBB_GLOBAL_Weekly", "Weekly", "1.79"),
        ("MLBB_GLOBAL_165", "165", "2.74"),
        ("MLBB_GLOBAL_170", "170", "2.83"),
        ("MLBB_GLOBAL_240", "240", "4.01"),
        ("MLBB_GLOBAL_Monthly_Elite_Pack", "Monthly Elite Pack", "4.58"),
        ("MLBB_GLOBAL_275", "275", "4.58"),
        ("MLBB_GLOBAL_296", "296", "4.92"),
        ("MLBB_GLOBAL_408", "408", "6.77"),
        ("MLBB_GLOBAL_Twilight", "Twilight", "9.21"),
        ("MLBB_GLOBAL_565", "565", "9.21"),
        ("MLBB_GLOBAL_568", "568", "9.24"),
        ("MLBB_GLOBAL_875", "875", "14.17"),
        ("MLBB_GLOBAL_2010", "2010", "30.80"),
        ("MLBB_GLOBAL_4830", "4830", "73.88"),
    ]
    try:
        c = conn()
        c.execute(
            "INSERT OR REPLACE INTO games(game_id,name,id_label,requires_server,amount_based,active,updated_at,provider_game_code,game_fields_json) VALUES(?,?,?,?,?,?,?,?,?)",
            (MOBILE_LEGENDS_GLOBAL_GAME_ID, "Mobile Legends Global", "User ID", 1, 0, 1,
             datetime.now().isoformat(), "mlbb_global", json.dumps(["user_id", "server_id"]))
        )
        game_count += 1
        usd_rate = get_bay2game_usd_uzs()
        for product_code, title, reseller_usd in global_products:
            usd = Decimal(reseller_usd)
            api_uzs = usd * usd_rate
            sale_price = calc_sale_price(api_uzs)
            c.execute(
                "INSERT OR REPLACE INTO products(game_id,paket_id,game_name,package_name,price_usd,api_price_uzs,sale_price,active,updated_at,provider_product_code) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (MOBILE_LEGENDS_GLOBAL_GAME_ID, bay2game_internal_id(product_code),
                 "Mobile Legends Global", title, float(usd), float(api_uzs), float(sale_price),
                 1, datetime.now().isoformat(), product_code)
            )
            product_count += 1
        c.commit()
        c.close()
    except Exception:
        log.exception("Mobile Legends Global katalogini saqlashda xatolik")
        try:
            c.close()
        except Exception:
            pass

    if not categories:
        return False, (
            "⚠️ Mobile Legends Global'ning saqlangan 24 ta paketi saqlandi, "
            "lekin Bay2Game /categories API o'yinlar ro'yxatini qaytarmadi. "
            "Render logidagi 'Bay2Game /categories javobida o'yinlar topilmadi' qatorini yuboring."
        )
    if game_count == 0:
        return False, "Katalogda saqlash mumkin bo'lgan o'yin topilmadi."
    return True, f"✅ Katalog yangilandi: {game_count} ta o'yin, {product_count} ta paket."


def ensure_mobile_legends_global_catalog():
    """Global paketlarini startup paytida DB ga yozadi; katalog tugmasini kutmaydi."""
    global_products = [
        ("MLBB_GLOBAL_5", "5", "0.09"),
        ("MLBB_GLOBAL_12", "12", "0.21"),
        ("MLBB_GLOBAL_19", "19", "0.33"),
        ("MLBB_GLOBAL_28", "28", "0.50"),
        ("MLBB_GLOBAL_44", "44", "0.74"),
        ("MLBB_GLOBAL_Weekly_Elite_Pack", "Weekly Elite Pack", "0.92"),
        ("MLBB_GLOBAL_55", "55", "0.92"),
        ("MLBB_GLOBAL_Diamond_Pass", "Diamond Pass", "0.94"),
        ("MLBB_GLOBAL_59", "59", "0.98"),
        ("MLBB_GLOBAL_85", "85", "1.41"),
        ("MLBB_GLOBAL_Weekly", "Weekly", "1.79"),
        ("MLBB_GLOBAL_165", "165", "2.74"),
        ("MLBB_GLOBAL_170", "170", "2.83"),
        ("MLBB_GLOBAL_240", "240", "4.01"),
        ("MLBB_GLOBAL_Monthly_Elite_Pack", "Monthly Elite Pack", "4.58"),
        ("MLBB_GLOBAL_275", "275", "4.58"),
        ("MLBB_GLOBAL_296", "296", "4.92"),
        ("MLBB_GLOBAL_408", "408", "6.77"),
        ("MLBB_GLOBAL_Twilight", "Twilight", "9.21"),
        ("MLBB_GLOBAL_565", "565", "9.21"),
        ("MLBB_GLOBAL_568", "568", "9.24"),
        ("MLBB_GLOBAL_875", "875", "14.17"),
        ("MLBB_GLOBAL_2010", "2010", "30.80"),
        ("MLBB_GLOBAL_4830", "4830", "73.88"),
    ]
    c = conn()
    try:
        c.execute(
            "INSERT OR REPLACE INTO games(game_id,name,id_label,requires_server,amount_based,active,updated_at,provider_game_code,game_fields_json) VALUES(?,?,?,?,?,?,?,?,?)",
            (MOBILE_LEGENDS_GLOBAL_GAME_ID, "Mobile Legends Global", "User ID", 1, 0, 1,
             datetime.now().isoformat(), "mlbb_global", json.dumps(["user_id", "server_id"]))
        )
        rate = get_bay2game_usd_uzs()
        for code, title, usd_text in global_products:
            usd = Decimal(usd_text)
            api_uzs = usd * rate
            sale_price = calc_sale_price(api_uzs)
            c.execute(
                "INSERT OR REPLACE INTO products(game_id,paket_id,game_name,package_name,price_usd,api_price_uzs,sale_price,active,updated_at,provider_product_code) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (MOBILE_LEGENDS_GLOBAL_GAME_ID, bay2game_internal_id(code),
                 "Mobile Legends Global", title, float(usd), float(api_uzs),
                 float(sale_price), 1, datetime.now().isoformat(), code)
            )
        c.commit()
    finally:
        c.close()


def add_one_calendar_month(value):
    """Sana/vaqtni keyingi kalendar oyga o'tkazadi; kun bo'lmasa oy oxiriga moslaydi."""
    import calendar
    month_index = value.month  # 1..12
    year = value.year + (1 if month_index == 12 else 0)
    month = 1 if month_index == 12 else month_index + 1
    day = min(value.day, calendar.monthrange(year, month)[1])
    return value.replace(year=year, month=month, day=day)


def process_due_omonats(notify=True):
    """Muddat yetgan omonatni bir marta yopib, asosiy summa + 1% foydani qaytaradi."""
    now = datetime.now()
    due_ids = []
    c = main_conn()
    try:
        due = c.execute(
            "SELECT id FROM omonats WHERE status='active' AND matures_at<=? ORDER BY id",
            (now.isoformat(),)
        ).fetchall()
        due_ids = [int(row["id"]) for row in due]
        for oid in due_ids:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute(
                "SELECT * FROM omonats WHERE id=? AND status='active' AND matures_at<=?",
                (oid, now.isoformat())
            ).fetchone()
            if not row:
                c.commit()
                continue
            total = round(float(row["principal"]) + float(row["profit"]), 2)
            c.execute("UPDATE users SET balance=balance+? WHERE user_id=?", (total, row["user_id"]))
            c.execute(
                "INSERT INTO balance_history(user_id,amount,type,note,created_at) VALUES(?,?,?,?,?)",
                (row["user_id"], total, "omonat_maturity", f"Omonat #{oid}: asosiy summa va foyda", now.isoformat())
            )
            c.execute(
                "UPDATE omonats SET status='matured', paid_at=?, closed_at=? WHERE id=? AND status='active'",
                (now.isoformat(), now.isoformat(), oid)
            )
            c.commit()
            if notify and BOT_TOKEN:
                try:
                    requests.post(
                        f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                        json={
                            "chat_id": int(row["user_id"]),
                            "text": (
                                f"✅ Mablagʻingiz muddati tugadi va balansingizga qaytarildi! #{oid} muddati tugadi!\n\n"
                                f"💰 Qaytarilgan summa: {float(row['principal']):,.0f} so'm\n"
                                f"📈 Foyda: {float(row['profit']):,.0f} so'm\n"
                                f"✅ Balansga qaytarildi: {total:,.0f} so'm"
                            )
                        }, timeout=10
                    )
                except Exception:
                    log.exception("Omonat muddati tugagani haqida xabar yuborilmadi: %s", oid)
    except Exception:
        c.rollback()
        log.exception("Omonatlarni muddatida qaytarish xatosi")
    finally:
        c.close()


def omonat_worker():
    """Render qayta ishga tushganda ham muddati o'tgan omonatlarni tekshiradi."""
    while True:
        try:
            process_due_omonats(notify=True)
        except Exception:
            log.exception("Omonat worker xatosi")
        import time
        time.sleep(30)


async def transfer_start(update, context):
    q = update.callback_query
    context.user_data["state"] = "transfer_recipient"
    context.user_data.pop("transfer_to", None)
    context.user_data.pop("transfer_amount", None)
    await q.message.reply_text(
        "💸 <b>Balansdan pul o'tkazish</b>\n\n"
        "Pul yubormoqchi bo'lgan foydalanuvchining Telegram ID raqamini yuboring.\n\n"
        "⚠️ Qabul qiluvchi ushbu botni avval ishga tushirgan bo'lishi kerak.",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Bekor qilish", callback_data="cancel")]])
    )


async def transfer_confirm(update, context):
    q = update.callback_query
    sender_id = q.from_user.id
    recipient_id = context.user_data.get("transfer_to")
    amount_value = context.user_data.get("transfer_amount")

    try:
        recipient_id = int(recipient_id)
        amount = Decimal(str(amount_value))
    except Exception:
        context.user_data.pop("state", None)
        await q.message.reply_text("❌ O'tkazma ma'lumotlari topilmadi. Qaytadan boshlang.", reply_markup=main_menu())
        return

    if recipient_id == sender_id or amount <= 0:
        await q.message.reply_text("❌ O'zingizga pul yubora olmaysiz yoki summa noto'g'ri.", reply_markup=main_menu())
        context.user_data.clear()
        return

    c = main_conn()
    try:
        # Bir vaqtning o'zida kelgan so'rovlar balansni manfiyga tushirmasligi uchun.
        c.execute("BEGIN IMMEDIATE")
        sender = c.execute("SELECT balance FROM users WHERE user_id=?", (sender_id,)).fetchone()
        recipient = c.execute("SELECT user_id, username, first_name FROM users WHERE user_id=?", (recipient_id,)).fetchone()

        if sender is None:
            c.rollback()
            await q.message.reply_text("❌ Sizning hisobingiz topilmadi. /start bosing.", reply_markup=main_menu())
            context.user_data.clear()
            return
        if recipient is None:
            c.rollback()
            await q.message.reply_text("❌ Qabul qiluvchi topilmadi. U avval botni /start bilan ishga tushirsin.")
            return
        if Decimal(str(sender["balance"] or 0)) < amount:
            c.rollback()
            await q.message.reply_text(
                f"❌ Balansingiz yetarli emas.\n\n💰 Balans: {Decimal(str(sender['balance'] or 0)):,.0f} so'm\n💸 Kerak: {amount:,.0f} so'm",
                reply_markup=main_menu()
            )
            context.user_data.clear()
            return

        cur = c.execute(
            "UPDATE users SET balance=balance-? WHERE user_id=? AND balance>=?",
            (float(amount), sender_id, float(amount))
        )
        if cur.rowcount != 1:
            c.rollback()
            await q.message.reply_text("❌ Balans o'zgargan bo'lishi mumkin. Qayta urinib ko'ring.", reply_markup=main_menu())
            context.user_data.clear()
            return

        c.execute("UPDATE users SET balance=balance+? WHERE user_id=?", (float(amount), recipient_id))
        now = datetime.now().isoformat()
        c.execute(
            "INSERT INTO balance_history(user_id,amount,type,note,created_at) VALUES(?,?,?,?,?)",
            (sender_id, -float(amount), "transfer_out", f"Pul o'tkazildi: {recipient_id}", now)
        )
        c.execute(
            "INSERT INTO balance_history(user_id,amount,type,note,created_at) VALUES(?,?,?,?,?)",
            (recipient_id, float(amount), "transfer_in", f"Pul qabul qilindi: {sender_id}", now)
        )
        c.commit()
        new_sender_balance = c.execute("SELECT balance FROM users WHERE user_id=?", (sender_id,)).fetchone()["balance"]
        new_recipient_balance = c.execute("SELECT balance FROM users WHERE user_id=?", (recipient_id,)).fetchone()["balance"]
    except Exception:
        c.rollback()
        log.exception("Foydalanuvchilar o'rtasida pul o'tkazish xatosi")
        await q.message.reply_text("❌ O'tkazma bajarilmadi. Mablag'lar o'zgartirilmadi, qayta urinib ko'ring.", reply_markup=main_menu())
        context.user_data.clear()
        return
    finally:
        c.close()

    context.user_data.clear()
    recipient_name = (recipient["first_name"] or "")
    if recipient["username"]:
        recipient_name += f" (@{recipient['username']})"
    await q.message.reply_text(
        "✅ <b>Pul muvaffaqiyatli o'tkazildi!</b>\n\n"
        f"👤 Qabul qiluvchi: {recipient_name or 'Foydalanuvchi'}\n"
        f"🆔 Telegram ID: <code>{recipient_id}</code>\n"
        f"💸 O'tkazildi: <b>{amount:,.0f} so'm</b>\n"
        f"💰 Qolgan balans: <b>{Decimal(str(new_sender_balance)):,.0f} so'm</b>",
        parse_mode="HTML",
        reply_markup=main_menu()
    )
    try:
        await context.bot.send_message(
            chat_id=recipient_id,
            text=("💰 <b>Balansingizga pul tushdi!</b>\n\n"
                  f"👤 Yuboruvchi ID: <code>{sender_id}</code>\n"
                  f"➕ Qabul qilindi: <b>{amount:,.0f} so'm</b>\n"
                  f"💰 Yangi balans: <b>{Decimal(str(new_recipient_balance)):,.0f} so'm</b>"),
            parse_mode="HTML"
        )
    except Exception:
        # Pul o'tkazmasi bajarilgan; bildirishnoma yuborilmasligi hisob-kitobni bekor qilmaydi.
        log.info("Transfer qabul qiluvchiga Telegram bildirishnomasi yuborilmadi: %s", recipient_id)


# ============================================================
# MENU
# ============================================================

def main_menu():

    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🎮 O'yinlar", callback_data="games")],
        [InlineKeyboardButton("🚗 Grand Mobile", callback_data="grand_mobile")],
        [InlineKeyboardButton("⭐ Stars / 💎 Premium", callback_data="telegram_services")],
        # Virtual raqam orqali SMS tasdiqlashni chetlab o'tishga yordam beradigan
        # xarid oqimi menyuda ko'rsatilmaydi.
        [InlineKeyboardButton("💳 Balans to'ldirish", callback_data="deposit")],
        [InlineKeyboardButton("💸 Pul o'tkazish", callback_data="transfer_start")],
        [InlineKeyboardButton("💸 Balans yechish", callback_data="withdraw")],
        [InlineKeyboardButton("🔗 Referal", callback_data="referral")],
        [InlineKeyboardButton("📦 Buyurtmalarim", callback_data="orders")],
        [
            InlineKeyboardButton("🎁 Promo kod", callback_data="promo"),
            InlineKeyboardButton("👤 Profil", callback_data="profile")
        ]
    ])


def admin_kb(context=None):
    # Maxsus platforma tugmalari faqat asosiy DONUZ/Bay2Game admin botida ko'rinadi.
    show_platform_controls = context is not None and not is_child_bot(context)
    rows = [
        [
            InlineKeyboardButton(
                "💰 Balans + / -",
                callback_data="adm_addbalance"
            )
        ],
        [
            InlineKeyboardButton(
                "💳 To'lovlar",
                callback_data="adm_payments"
            ),
            InlineKeyboardButton(
                "📊 Statistika",
                callback_data="adm_stats"
            )
        ],
        [
            InlineKeyboardButton(
                "🏆 Reyting",
                callback_data="adm_rating"
            ),
            InlineKeyboardButton(
                "👤 Foydalanuvchilar",
                callback_data="adm_users"
            )
        ],
        [
            InlineKeyboardButton("🎮 Donat ustama", callback_data="adm_markup_donat"),
            InlineKeyboardButton("📱 SIM ustama", callback_data="adm_markup_sim")
        ],
        [InlineKeyboardButton("🎮 Roblox ustama (Robux + Gift Card)", callback_data="adm_markup_roblox")],
        [InlineKeyboardButton("▶️ Google Play ustama", callback_data="adm_markup_google_play")],
        [InlineKeyboardButton("🔗 Referal bonusini sozlash", callback_data="adm_referral_bonus")],
        [
            InlineKeyboardButton("⭐ 1 ta Stars narxi", callback_data="adm_markup_stars"),
            InlineKeyboardButton("💎 Premium ustama", callback_data="adm_markup_premium")
        ],
        [
            InlineKeyboardButton("💵 Donat narxlari", callback_data="adm_prices")
        ],
        [
            InlineKeyboardButton(
                "🎁 Promo",
                callback_data="adm_promo"
            ),
            InlineKeyboardButton(
                "💳 Karta",
                callback_data="adm_card"
            )
        ],
        [InlineKeyboardButton("📢 Post", callback_data="adm_post")],
    ]
    if show_platform_controls:
        rows.append([InlineKeyboardButton("🤖 Avto to'lov", callback_data="adm_autopay")])
    return InlineKeyboardMarkup(rows)


# ============================================================
# MAJBURIY OBUNA: @donuz01
# ============================================================
DONUZ_CHANNEL = "@donuz01"


def subscription_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📢 Obuna bo'lish", url="https://t.me/donuz01")],
        [InlineKeyboardButton("✅ Obunani tekshirish", callback_data="donuz_sub_check")],
    ])


async def user_is_subscribed(bot, user_id):
    """Kanal a'zoligini tekshiradi. Bot kanal a'zoligini tekshira olishi kerak."""
    try:
        member = await bot.get_chat_member(chat_id=DONUZ_CHANNEL, user_id=int(user_id))
        return str(getattr(member, "status", "")) in ("member", "administrator", "creator", "owner")
    except Exception:
        log.exception("@donuz01 obunasini tekshirish amalga oshmadi; bot kanalga qo'shilgan/admin ekanini tekshiring")
        return False


async def subscription_check_callback(update, context):
    q = update.callback_query
    if not q:
        return
    try:
        await q.answer()
    except Exception:
        pass
    if await user_is_subscribed(context.bot, q.from_user.id):
        await _b2tg_edit_or_replace(q, "✅ Obuna tasdiqlandi! Endi botdan foydalanishingiz mumkin.", reply_markup=main_menu(), parse_mode=None)
    else:
        try:
            await q.edit_message_text(
                "❗ Botdan foydalanish uchun avval @donuz01 kanaliga obuna bo'ling, so'ng tekshirish tugmasini bosing.",
                reply_markup=subscription_keyboard()
            )
        except Exception:
            await q.message.reply_text(
                "❗ Avval @donuz01 kanaliga obuna bo'ling.",
                reply_markup=subscription_keyboard()
            )


# ============================================================
# START
# ============================================================

async def start(update, context):

    set_request_db(context)
    if update.effective_user and not await user_is_subscribed(context.bot, update.effective_user.id):
        if update.message:
            await update.message.reply_text(
                "👋 Botdan foydalanish uchun @donuz01 kanaliga obuna bo'lishingiz kerak.",
                reply_markup=subscription_keyboard()
            )
        return
    if not await child_platform_access(update, context):
        return
    is_main_bot = int(getattr(context.bot, "id", 0) or 0) == int(MAIN_BOT_ID or 0)
    is_new_main_user = mark_main_bot_user(update.effective_user.id) if is_main_bot else False
    ensure_user(update.effective_user)

    # Referal faqat asosiy DONUZ botini birinchi marta ochgan yangi foydalanuvchi uchun hisoblanadi.
    referral_result = None
    if (
        is_new_main_user
        and update.message
        and context.args
        and context.args[0].startswith("ref_")
    ):
        referral_result = register_referral(update.effective_user.id, context.args[0])
        if referral_result:
            try:
                await context.bot.send_message(
                    chat_id=referral_result["referrer_id"],
                    text=(
                        "🎉 Referalingiz botga qo'shildi!\n"
                        f"💰 Bonus: {referral_result['bonus']:,.0f} so'm balansingizga qo'shildi."
                    ),
                )
            except Exception:
                pass

    if not update.message:
        return

    await update.message.reply_text(
        "Assalomu Aleykum 👋\n\n"
        "🎮 Donat botiga xush kelibsiz!",
        reply_markup=main_menu()
    )


# ============================================================
# REFERAL VA BALANS YECHISH
# ============================================================

async def referral_menu(update, context):
    q = update.callback_query
    uid = q.from_user.id
    bonus_raw = get_setting("referral_bonus_uzs", "100")
    try:
        bonus = float(bonus_raw)
    except (TypeError, ValueError):
        bonus = 100.0
    count, earned = referral_stats(uid)
    username = MAIN_BOT_USERNAME
    if not username:
        try:
            me = await context.bot.get_me()
            username = me.username or ""
        except Exception:
            username = ""
    link = f"https://t.me/{username}?start=ref_{uid}" if username else "Bot username topilmadi."
    await q.message.reply_text(
        "🔗 <b>Sizning referal havolangiz</b>\n\n"
        f"{link}\n\n"
        f"👥 Taklif qilganlaringiz: <b>{count}</b> ta\n"
        f"💰 Jami referal bonusi: <b>{earned:,.0f} so'm</b>\n"
        f"🎁 Har bir yangi foydalanuvchi uchun: <b>{bonus:,.0f} so'm</b>\n\n"
        "Bonus faqat yangi foydalanuvchi havola orqali botni birinchi marta ochganda beriladi.",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Menyu", callback_data="back_home")]]),
        disable_web_page_preview=True,
    )


async def withdrawal_start(update, context):
    q = update.callback_query
    uid = q.from_user.id
    balance = get_balance(uid)
    if balance < 50000:
        return await q.message.reply_text(
            "❌ Balans yechish uchun kamida 50 000 so'm kerak.\n\n"
            f"💰 Hozirgi balansingiz: {balance:,.0f} so'm",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Menyu", callback_data="back_home")]]),
        )
    context.user_data["state"] = "withdraw_amount"
    context.user_data.pop("withdraw_amount", None)
    await q.message.reply_text(
        "💸 <b>Balans yechish</b>\n\n"
        f"💰 Balansingiz: {balance:,.0f} so'm\n"
        "📉 Minimal yechish: 50 000 so'm\n\n"
        "Yechmoqchi bo'lgan summangizni yuboring:",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Bekor qilish", callback_data="cancel")]]),
    )


async def handle_withdrawal_text(update, context, state, text):
    uid = update.effective_user.id
    if state == "withdraw_amount":
        try:
            amount_text = text.lower().replace("so'm", "").replace(" ", "").replace(",", "")
            if amount_text.count(".") == 1 and len(amount_text.split(".")[-1]) == 3:
                amount_text = amount_text.replace(".", "")
            amount = Decimal(amount_text)
        except (InvalidOperation, ValueError):
            await update.message.reply_text("❌ Summani raqam bilan yuboring. Masalan: 50000")
            return True
        if amount != amount.to_integral_value() or amount < 50000:
            await update.message.reply_text("❌ Minimal yechish summasi 50 000 so'm. Butun summani yuboring.")
            return True
        if amount > get_balance(uid):
            await update.message.reply_text(
                f"❌ Balansingiz yetarli emas. Hozirgi balans: {get_balance(uid):,.0f} so'm."
            )
            return True
        context.user_data["withdraw_amount"] = int(amount)
        context.user_data["state"] = "withdraw_details"
        await update.message.reply_text(
            f"💸 Yechiladigan summa: {amount:,.0f} so'm\n\n"
            "Pul tushishi uchun karta raqami yoki to'lov rekvizitlarini yuboring.\n"
            "Masalan: karta raqami va karta egasining ismi."
        )
        return True

    if state == "withdraw_details":
        details = text.strip()
        if len(details) < 5 or len(details) > 300:
            await update.message.reply_text("❌ Rekvizitlarni to'g'ri yuboring (5–300 belgi).")
            return True
        amount = int(context.user_data.get("withdraw_amount", 0) or 0)
        if amount < 50000:
            context.user_data.clear()
            await update.message.reply_text("❌ So'rov bekor qilindi. Qaytadan boshlang.", reply_markup=main_menu())
            return True

        c = main_conn()
        request_id = None
        try:
            c.execute("BEGIN IMMEDIATE")
            user_row = c.execute("SELECT balance, username, first_name FROM users WHERE user_id=?", (uid,)).fetchone()
            if not user_row or float(user_row["balance"] or 0) < amount:
                c.rollback()
                context.user_data.clear()
                await update.message.reply_text("❌ Balansingiz yetarli emas. So'rov yaratilmadi.", reply_markup=main_menu())
                return True
            now = datetime.now().isoformat()
            c.execute("UPDATE users SET balance=balance-? WHERE user_id=?", (amount, uid))
            c.execute(
                "INSERT INTO withdrawals(user_id,amount,payment_details,status,created_at) VALUES(?,?,?,'pending',?)",
                (uid, amount, details, now),
            )
            request_id = c.execute("SELECT last_insert_rowid() AS id").fetchone()["id"]
            c.execute(
                "INSERT INTO balance_history(user_id,amount,type,note,created_at) VALUES(?,?,?,?,?)",
                (uid, -amount, "withdrawal_pending", f"Yechish so'rovi #{request_id}", now),
            )
            c.commit()
        except Exception:
            c.rollback()
            log.exception("Balans yechish so'rovi yaratilmadi")
            await update.message.reply_text("❌ So'rovni yaratishda xatolik. Keyinroq urinib ko'ring.")
            return True
        finally:
            c.close()

        context.user_data.clear()
        await update.message.reply_text(
            f"✅ Balans yechish so'rovi yuborildi!\n\n"
            f"🆔 So'rov: #{request_id}\n"
            f"💰 Summa: {amount:,.0f} so'm\n"
            "⏳ Admin tekshiruvidan keyin to'lov amalga oshiriladi.",
            reply_markup=main_menu(),
        )
        try:
            await context.bot.send_message(
                chat_id=ADMIN_ID,
                text=(
                    f"💸 <b>Yangi balans yechish so'rovi #{request_id}</b>\n\n"
                    f"👤 {html.escape(user_row['first_name'] or 'Foydalanuvchi')} (@{html.escape(user_row['username'] or 'yo‘q')})\n"
                    f"🆔 User ID: <code>{uid}</code>\n"
                    f"💰 Summa: <b>{amount:,.0f} so'm</b>\n"
                    f"💳 Rekvizitlar: <code>{html.escape(details)}</code>"
                ),
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ To'landi", callback_data=f"adm_wd_ok_{request_id}"),
                    InlineKeyboardButton("❌ Rad etish", callback_data=f"adm_wd_no_{request_id}"),
                ]]),
            )
        except Exception:
            log.exception("Admin balans yechish so'rovi haqida xabardor qilinmadi")
        return True
    return False


# ============================================================
# GRAND MOBILE — MANUAL BUYURTMA
# Narxlar foydalanuvchi bergan ro'yxat bo'yicha o'zgarmaydi.
# ============================================================

async def grand_mobile(update, context):
    q = update.callback_query
    try:
        await q.answer()
    except Exception:
        pass

    kb = []
    for gc, price in GRAND_MOBILE_PRICES.items():
        kb.append([InlineKeyboardButton(
            f"📱 {gc} GC — {price:,.0f} so'm 💸",
            callback_data=f"grand:{gc}"
        )])

    await q.message.reply_text(
        "🚗 Grand Mobile ID orqali 💸\n\n"
        "📱 Paketni tanlang:\n\n"
        "Oddiy narx GRAND MOBILE da nechi X bo'lsa,\n"
        "shuncha baravar ko'p GC tushadi.\n"
        "Misol: 5X → 1 GC o'rniga 5 GC tushadi.",
        reply_markup=InlineKeyboardMarkup(kb)
    )


async def grand_package(update, context):
    q = update.callback_query
    try:
        await q.answer()
        gc = int(q.data.split(":", 1)[1])
    except Exception:
        return await q.message.reply_text("❌ Grand Mobile paketi xato.")

    if gc not in GRAND_MOBILE_PRICES:
        return await q.message.reply_text("❌ Paket topilmadi.")

    context.user_data.clear()
    context.user_data.update({
        "grand_gc": gc,
        "grand_price": Decimal(str(GRAND_MOBILE_PRICES[gc])),
        "state": "grand_player_id",
    })

    await q.message.reply_text(
        f"🚗 Grand Mobile\n\n"
        f"📦 {gc} GC\n"
        f"💰 {GRAND_MOBILE_PRICES[gc]:,.0f} so'm\n\n"
        "🆔 Grand Mobile ID ni yuboring:\n\n"
        "⚠️ Bu buyurtma manual tekshiriladi.\n"
        "Bekor qilish: /cancel"
    )


async def grand_confirm(update, context):
    q = update.callback_query
    try:
        await q.answer()
    except Exception:
        pass

    uid = q.from_user.id
    gc = int(context.user_data.get("grand_gc", 0))
    price = Decimal(str(context.user_data.get("grand_price", 0)))
    player_id = str(context.user_data.get("grand_player_id", "")).strip()

    if gc not in GRAND_MOBILE_PRICES or not player_id:
        await q.message.reply_text("❌ Buyurtma ma'lumotlari to'liq emas.")
        context.user_data.clear()
        return

    balance = Decimal(str(get_balance(uid)))
    if balance < price:
        await q.message.reply_text(
            f"❌ Balans yetarli emas.\n\n"
            f"💰 Kerak: {price:,.0f} so'm\n"
            f"💳 Balans: {balance:,.0f} so'm",
            reply_markup=main_menu()
        )
        return

    add_balance(uid, -price, "order_hold", f"Grand Mobile manual: {gc} GC")

    # Buyurtma bazaga yozilmaydi: faqat mijoz va buyurtmalar kanaliga yuboriladi.
    order_id = "MANUAL"

    context.user_data.clear()

    await q.message.reply_text(
        f"✅ Grand Mobile buyurtma qabul qilindi!\n\n"
        f"📦 {gc} GC\n"
        f"🆔 ID: {player_id}\n"
        f"💰 {price:,.0f} so'm\n"
        f"🔢 Buyurtma: #{order_id}\n"
        "📋 Status: Manual tekshiruvda",
        reply_markup=main_menu()
    )

    try:
        await context.bot.send_message(
            bot_admin_id(context),
            f"🚗 GRAND MOBILE MANUAL BUYURTMA #{order_id}\n\n"
            f"👤 User ID: {uid}\n"
            f"📦 {gc} GC\n"
            f"🆔 Grand Mobile ID: {player_id}\n"
            f"💰 Sotuv: {price:,.0f} so'm\n"
            "📋 Status: Manual tekshiruvda"
        )
    except Exception:
        log.exception("Grand Mobile admin xabari xatosi")

    await notify_order_channel(
        context,
        f"🚗 YANGI GRAND MOBILE BUYURTMA #{order_id}\n\n"
        f"👤 Telegram ID: {uid}\n📦 {gc} GC\n"
        f"🆔 Grand Mobile ID: {player_id}\n💰 {price:,.0f} so'm\n"
        "📊 Holat: manual_pending"
    )


# ============================================================
# GAMES
# BU YERDA API SYNC YO'Q
# ============================================================

def clean_game_name(name):
    """O'yin nomidan 'MIDASBUY' so'zini olib tashlaydi: 'PUBG MIDASBUY' -> 'PUBG'."""
    out = re.sub(r"[\s\-–—_|]*midas\s*buy[\s\-–—_|]*", " ", str(name or ""), flags=re.I).strip()
    return out or str(name or "")


async def games(update, context):

    q = update.callback_query

    try:
        await q.answer()
    except Exception:
        pass

    c = conn()

    rows = c.execute(
        """
        SELECT *
        FROM games
        WHERE active=1
          AND LOWER(name) NOT LIKE '%%b2g gift%%'
          AND LOWER(name) NOT LIKE '%%telegram%%'
          AND LOWER(COALESCE(provider_game_code,'')) NOT LIKE '%%telegram%%'
        ORDER BY
            CASE WHEN LOWER(name) LIKE '%%pubg%%' THEN 0 ELSE 1 END,
            CASE
                WHEN game_id=? THEN 0
                WHEN game_id=? THEN 1
                WHEN game_id=? THEN 2
                WHEN game_id=? THEN 3
                WHEN game_id=? THEN 4
                ELSE 5
            END,
            name
        """,
        (
            PUBG_GAME_ID,
            PUBG_GLOBAL_GAME_ID,
            MOBILE_LEGENDS_GAME_ID,
            MOBILE_LEGENDS_GLOBAL_GAME_ID,
            ROBLOX_GAME_ID,
        )
    ).fetchall()

    c.close()

    # Agar katalog hali yuklanmagan bo'lsa, foydalanuvchi
    # "🎮 O'yinlar" tugmasini bosganda avtomatik yangilaymiz.
    if not rows:
        try:
            ok, msg = await asyncio.to_thread(sync_catalog)
        except Exception as e:
            ok, msg = False, str(e)

        if ok:
            c = conn()
            rows = c.execute(
                """
                SELECT *
                FROM games
                WHERE active=1
                  AND LOWER(name) NOT LIKE '%%b2g gift%%'
                  AND LOWER(name) NOT LIKE '%%telegram%%'
                  AND LOWER(COALESCE(provider_game_code,'')) NOT LIKE '%%telegram%%'
                ORDER BY
                    CASE WHEN LOWER(name) LIKE '%%pubg%%' THEN 0 ELSE 1 END,
                    CASE
                        WHEN game_id=? THEN 0
                        WHEN game_id=? THEN 1
                        WHEN game_id=? THEN 2
                        WHEN game_id=? THEN 3
                        WHEN game_id=? THEN 4
                        ELSE 5
                    END,
                    name
                """,
                (PUBG_GAME_ID, PUBG_GLOBAL_GAME_ID, MOBILE_LEGENDS_GAME_ID, MOBILE_LEGENDS_GLOBAL_GAME_ID, ROBLOX_GAME_ID)
            ).fetchall()
            c.close()

    if not rows:
        await q.message.reply_text(
            "❌ Xatolik"
        )
        return

    kb = []

    for r in rows:

        kb.append([
            InlineKeyboardButton(
                "🎮 " + clean_game_name(r["name"]),
                callback_data=f"g:{r['game_id']}"
            )
        ])

    await _b2tg_edit_or_replace(
        q,
        "🎮 O'yinni tanlang:",
        reply_markup=InlineKeyboardMarkup(kb[:100]),
        parse_mode=None,
    )


async def roblox_category(update, context, group):
    q = update.callback_query
    if group not in ("robux", "gift_card"):
        return await q.message.reply_text("❌ Roblox bo'limi topilmadi.")
    c = conn()
    rows = c.execute(
        "SELECT paket_id,package_name,sale_price FROM products WHERE game_id=? AND provider='yupay' AND provider_group=? AND active=1",
        (ROBLOX_GAME_ID, group)
    ).fetchall()
    c.close()
    if not rows:
        return await q.message.reply_text("❌ Bu bo'limda hozircha paket yo'q. Admin katalogni yangilasin.")
    title = "💎 Robux" if group == "robux" else "🎁 Gift Card"

    def _roblox_nominal(value):
        raw = str(value or "")
        match = re.search(r"\d[\d,._ ]*", raw)
        if not match:
            return float("inf")
        digits = re.sub(r"[^0-9]", "", match.group(0))
        try:
            return int(digits) if digits else float("inf")
        except Exception:
            return float("inf")

    # Bir xil nominaldagi takroriy SKUlar bitta tugma bo'lib chiqadi.
    # Bir xil nominaldan bir nechta kelsa, eng arzonini qoldiramiz.
    unique = {}
    for row in rows:
        package_name = str(row["package_name"] or "Roblox")
        nominal = _roblox_nominal(package_name)
        if group == "robux":
            if "robux" not in package_name.lower():
                package_name = f"{package_name} Robux"
            dedupe_key = ("robux", nominal) if nominal != float("inf") else ("name", package_name.casefold())
        else:
            dedupe_key = ("name", re.sub(r"\s+", " ", package_name).strip().casefold())
        old_row = unique.get(dedupe_key)
        if old_row is None or float(row["sale_price"] or 0) < float(old_row["sale_price"] or 0):
            unique[dedupe_key] = {"paket_id": row["paket_id"], "package_name": package_name, "sale_price": row["sale_price"]}

    rows = sorted(unique.values(), key=lambda row: (_roblox_nominal(row["package_name"]), row["package_name"].casefold()))
    kb = []
    for row in rows:
        price = child_price(row["sale_price"], get_child_markup(context))
        # Har bir paket alohida qatorda va narx to'liq so'mda ko'rsatiladi.
        kb.append([InlineKeyboardButton(f"📦 {row['package_name']} — {price:,.0f} so'm", callback_data=f"o:{ROBLOX_GAME_ID}:{int(row['paket_id'])}")])
    await _b2tg_edit_or_replace(
        q,
        f"{title}\n\nPaketni tanlang:",
        reply_markup=InlineKeyboardMarkup(kb[:100]),
        parse_mode=None,
    )


async def google_play_category(update, context, key):
    q = update.callback_query
    c = conn()
    rows = c.execute(
        "SELECT paket_id,game_name,package_name,sale_price FROM products WHERE game_id=? AND provider='yupay' AND active=1",
        (GOOGLE_PLAY_GAME_ID,)
    ).fetchall()
    c.close()
    rows = [r for r in rows if str(bay2game_internal_id(str(r["game_name"] or "Google Play"))) == str(key)]
    if not rows:
        return await q.message.reply_text("❌ Bu bo'limda hozircha paket yo'q. Admin katalogni yangilasin.")
    title = str(rows[0]["game_name"] or "Google Play")
    rows = sorted(rows, key=lambda r: (float(r["sale_price"] or 0), str(r["package_name"] or "")))
    markup = get_child_markup(context)
    kb = []
    for row in rows:
        price = child_price(row["sale_price"], markup)
        kb.append([InlineKeyboardButton(
            f"📦 {row['package_name']} — {price:,.0f} so'm",
            callback_data=f"o:{GOOGLE_PLAY_GAME_ID}:{int(row['paket_id'])}"
        )])
    await _b2tg_edit_or_replace(
        q,
        f"▶️ {title}\n\nPaketni tanlang:",
        reply_markup=InlineKeyboardMarkup(kb[:100]),
        parse_mode=None,
    )


# ============================================================
# GAME PACKAGES
# BU YERDA API'DAN OLINMAYDI
# FAQAT DATABASE'DAGI KATALOG ISHLATILADI
# ============================================================

async def game(update, context):

    q = update.callback_query

    try:
        game_id = int(q.data.split(":", 1)[1])
    except Exception:
        await q.message.reply_text("❌ O'yin ID xato.")
        return

    try:
        await q.answer()
    except Exception:
        pass

    c = conn()
    g = c.execute(
        "SELECT * FROM games WHERE game_id=? AND active=1",
        (game_id,)
    ).fetchone()
    rows = c.execute(
        """
        SELECT * FROM products
        WHERE game_id=? AND active=1
        ORDER BY paket_id
        """,
        (game_id,)
    ).fetchall()
    c.close()

    # Paketlar lokal DB'da bo'lmasa, aynan tanlangan o'yin paketlarini
    # Bay2Game katalogidan yangilaymiz.
    if g and not rows and game_id not in (ROBLOX_GAME_ID, GOOGLE_PLAY_GAME_ID):
        try:
            data = await asyncio.to_thread(get_packages_api, game_id)
            if data:
                for package in data.get("packages", []):
                    if package.get("paket_id"):
                        save_package(game_id, g["name"], package)
        except Exception:
            log.exception("Tanlangan o'yin paketlarini yangilash xatosi: %s", game_id)

        c = conn()
        rows = c.execute(
            """
            SELECT * FROM products
            WHERE game_id=? AND active=1
            ORDER BY paket_id
            """,
            (game_id,)
        ).fetchall()
        c.close()

    if not g:
        await q.message.reply_text(
            "❌ O'yin topilmadi.\n\n"
            "Iltimos, keyinroq tugmasini bosib yangilang."
        )
        return

    if game_id == ROBLOX_GAME_ID:
        c = conn()
        groups = c.execute(
            "SELECT provider_group,COUNT(*) AS n FROM products WHERE game_id=? AND provider='yupay' AND active=1 GROUP BY provider_group",
            (ROBLOX_GAME_ID,)
        ).fetchall()
        c.close()
        available = {str(row["provider_group"]): int(row["n"] or 0) for row in groups}
        # Ikkala bo'lim ham doim ko'rinsin; paket yo'q bo'lsa ichiga kirganda xabar beriladi.
        kb = [
            [InlineKeyboardButton("💎 Robux", callback_data="rbcat:robux")],
            [InlineKeyboardButton("🎁 Gift Card", callback_data="rbcat:gift_card")],
        ]
        return await _b2tg_edit_or_replace(
            q,
            "🎮 Roblox\n\nBo'limni tanlang:",
            reply_markup=InlineKeyboardMarkup(kb),
            parse_mode=None,
        )

    if game_id == GOOGLE_PLAY_GAME_ID:
        c = conn()
        sec_rows = c.execute(
            "SELECT DISTINCT game_name FROM products WHERE game_id=? AND provider='yupay' AND active=1 ORDER BY game_name",
            (GOOGLE_PLAY_GAME_ID,)
        ).fetchall()
        c.close()
        names = [str(r["game_name"] or "Google Play") for r in sec_rows]
        if not names:
            return await q.message.reply_text("❌ Google Play paketlari hozircha yo'q. Admin katalogni yangilasin.")
        if len(names) == 1:
            return await google_play_category(update, context, str(bay2game_internal_id(names[0])))
        kb = [[InlineKeyboardButton("▶️ " + n, callback_data=f"gpcat:{bay2game_internal_id(n)}")] for n in names[:100]]
        return await _b2tg_edit_or_replace(
            q,
            "▶️ Google Play\n\nBo'limni tanlang:",
            reply_markup=InlineKeyboardMarkup(kb),
            parse_mode=None,
        )

    if not rows:
        await q.message.reply_text(
            f"❌ {g['name']} uchun paketlar hozircha mavjud emas.\n\n"
            "🛠 Texnik nosozlik yuz berdi. Keyinroq qayta urinib ko'ring."
        )
        return

    game_name = clean_game_name(g["name"])
    id_label = g["id_label"] or "Player ID"
    requires_server = bool(g["requires_server"])

    if game_id in (PUBG_GAME_ID, PUBG_GLOBAL_GAME_ID):
        id_label = "Player ID"
        requires_server = False
    elif game_id in (MOBILE_LEGENDS_GAME_ID, MOBILE_LEGENDS_GLOBAL_GAME_ID):
        id_label = "User ID"
        requires_server = True

    context.user_data.update({
        "game_id": game_id,
        "game_name": game_name,
        "id_label": id_label,
        "requires_server": requires_server
    })

    # PUBG: faqat Bay2Game (pubgm) paketlari; bir xil nominal takrorlansa (masalan 8100UC va 8100)
    # eng arzonini qoldiramiz.
    rows = list(rows)
    if game_id == PUBG_GAME_ID:
        rows = [
            r for r in rows
            if str(r["provider_product_code"] or "").strip()
            and str(r["provider"] or "bay2game").lower() == "bay2game"
        ] or rows
        _best = {}
        for r in rows:
            try:
                _price = float(r["sale_price"] or 0)
            except Exception:
                continue
            _key = re.sub(r"\s*uc$", "", str(r["package_name"] or "").strip().lower())
            if _key not in _best or _price < float(_best[_key]["sale_price"] or 0):
                _best[_key] = r
        rows = list(_best.values())

    # Hamma o'yinlarda paketlar arzondan qimmatga qarab tartiblanadi.
    def _sale_sort_key(r):
        try:
            return (float(r["sale_price"] or 0), int(r["paket_id"]))
        except Exception:
            return (float("inf"), 0)
    rows.sort(key=_sale_sort_key)

    markup = get_child_markup(context)
    kb = []
    skipped = 0

    for r in rows:
        try:
            sale = Decimal(str(r["sale_price"]))
            price = child_price(sale, markup)
            paket_id = int(r["paket_id"])
            package_name = str(r["package_name"] or "Paket")
        except Exception:
            skipped += 1
            continue

        kb.append([
            InlineKeyboardButton(
                f"📦 {package_name} — {price:,.0f} so'm",
                callback_data=f"o:{game_id}:{paket_id}"
            )
        ])

    if not kb:
        await q.message.reply_text("❌ Paketlar topilmadi.")
        return

    # Paketlarni uzun ID+nom+narx ro'yxati qilib alohida yubormaymiz.
    # Foydalanuvchi paketni tugmadan tanlaydi; keyin ID/username kiritadi.
    await q.message.reply_text(
        f"🎮 {game_name}\n\n"
        "📦 Paketni tanlang:",
        reply_markup=InlineKeyboardMarkup(kb)
    )


# ============================================================
# OFFER
# BU YERDA API FALLBACK YO'Q
# ============================================================

async def offer(update, context):

    q = update.callback_query

    try:

        _, gid, pid = q.data.split(
            ":",
            2
        )

        game_id = int(gid)
        paket_id = int(pid)

    except Exception:

        await q.message.reply_text(
            "❌ Paket ID xato."
        )

        return

    try:
        await q.answer()
    except Exception:
        pass

    c = conn()

    r = c.execute(
        """
        SELECT *
        FROM products
        WHERE game_id=?
          AND paket_id=?
          AND active=1
        """,
        (
            game_id,
            paket_id
        )
    ).fetchone()

    g = c.execute(
        """
        SELECT *
        FROM games
        WHERE game_id=?
          AND active=1
        """,
        (game_id,)
    ).fetchone()

    c.close()

    if game_id in (MOBILE_LEGENDS_GAME_ID, MOBILE_LEGENDS_GLOBAL_GAME_ID):

        id_label = "User ID"
        requires_server = True

    elif game_id in (PUBG_GAME_ID, PUBG_GLOBAL_GAME_ID):

        id_label = "Player ID"
        requires_server = False

    else:

        id_label = (
            g["id_label"]
            if g
            else "Player ID"
        )

        requires_server = (
            bool(g["requires_server"])
            if g
            else False
        )

    if not r:

        await q.message.reply_text(
            "❌ Paket hozir mavjud emas.\n\n"
            "Iltimos, keyinroq "
            "qayta urinib ko'ring."
        )

        return

    provider = str(r["provider"] or "bay2game") if "provider" in r.keys() else "bay2game"
    if provider == "yupay":
        try:
            required_fields = json.loads(r["provider_required_fields_json"] or "[]")
        except Exception:
            required_fields = []
        required_fields = [x for x in required_fields if isinstance(x, dict) and x.get("required", True)]
        brand_label = "Roblox" if game_id == ROBLOX_GAME_ID else str(r["game_name"] or "Google Play")
        context.user_data.update({
            "game_id": game_id, "paket_id": paket_id,
            "offer_name": r["package_name"], "game_name": r["game_name"],
            "price": child_price(r["sale_price"], get_child_markup(context)),
            "id_label": f"{brand_label} ma'lumoti", "requires_server": False,
            "provider": "yupay", "yupay_sku_id": str(r["provider_product_code"] or ""),
            "yupay_expected_price": str(r["provider_price_usd"] or r["price_usd"]),
            "yupay_required_fields": required_fields, "yupay_field_index": 0,
            "yupay_fulfillment_data": {}, "player_id": "", "state": "yupay_field" if required_fields else None,
        })
        if required_fields:
            field = required_fields[0]
            await q.message.reply_text(
                f"🎮 {brand_label} — {r['package_name']}\n💰 Narx: {child_price(r['sale_price'], get_child_markup(context)):,.0f} so'm\n\n"
                f"{_yupay_field_label(field)} ni yuboring:\nBekor qilish uchun /cancel"
            )
            return
        return await confirm_order(q.message, context)

    context.user_data.update({

        "game_id": game_id,

        "paket_id": paket_id,

        "offer_name": r[
            "package_name"
        ],

        "game_name": r[
            "game_name"
        ],

        "price": child_price(r["sale_price"], get_child_markup(context)),

        "id_label": id_label,

        "requires_server": requires_server,

        "state": "player_id"
    })

    await q.message.reply_text(
        f"🎮 {clean_game_name(r['game_name'])}\n"
        f"📦 {r['package_name']}\n"
        f"💰 Narx: "
        f"{child_price(r['sale_price'], get_child_markup(context)):,.0f} so'm\n\n"
        f"🆔 {id_label} ni yuboring:\n\n"
        "Bekor qilish uchun /cancel"
    )


# ============================================================
# CONFIRM ORDER
# ============================================================

async def confirm_order(
    message,
    context
):

    price = Decimal(
        str(
            context.user_data.get(
                "price",
                0
            )
        )
    )

    promo = context.user_data.get(
        "promo_code"
    )

    discount = Decimal("0")

    if promo:

        c = conn()

        r = c.execute(
            """
            SELECT *
            FROM promo_codes
            WHERE code=?
              AND active=1
            """,
            (promo,)
        ).fetchone()

        c.close()

        if r and (
            r["max_uses"] == 0
            or r["used"] < r["max_uses"]
        ):

            discount = (
                price
                *
                Decimal(
                    str(r["percent"])
                )
                /
                Decimal("100")
            )

    final_price = max(
        Decimal("0"),
        price - discount
    )

    context.user_data[
        "final_price"
    ] = final_price

    player_id = str(
        context.user_data.get("player_id")
        or (context.user_data.get("yupay_fulfillment_data") or {}).get("player_id")
        or (context.user_data.get("yupay_fulfillment_data") or {}).get("user_id")
        or (context.user_data.get("yupay_fulfillment_data") or {}).get("username")
        or (context.user_data.get("yupay_fulfillment_data") or {}).get("email")
        or ""
    ).strip()

    server_id = str(
        context.user_data.get(
            "server_id",
            ""
        )
    ).strip()

    id_label = context.user_data.get(
        "id_label",
        "Player ID"
    )

    extra = ""

    if context.user_data.get(
        "requires_server",
        False
    ):

        extra = (
            f"🌐 Server ID: {server_id}\n"
        )

    if context.user_data.get("provider") == "yupay":
        for field_key, field_value in (context.user_data.get("yupay_fulfillment_data") or {}).items():
            extra += f"📝 {str(field_key).replace('_', ' ').title()}: {field_value}\n"

    game_name = context.user_data.get('game_name') or context.user_data.get('offer_game_name') or ''
    if not game_name:
        game_name = context.user_data.get('offer_name', 'O\'yin')

    player_name = str(context.user_data.get('player_name', '')).strip()

    await message.reply_text(
        f"🎮 {game_name}\n\n"
        f"📦 {context.user_data.get('offer_name','Paket')}\n"
        f"💰 Narx: {final_price:,.0f} so'm\n\n"
        + (f"🆔 {id_label}: {player_id}\n" if player_id else "")
        + (f"👤 Nickname: {player_name}\n" if player_name else "")
        + extra
        + (f"🎁 Chegirma: {discount:,.0f} so'm\n" if discount else "")
        + "\n"
        "Tasdiqlaysizmi?",
        reply_markup=InlineKeyboardMarkup([
            [
                InlineKeyboardButton(
                    "✅ Tasdiqlash",
                    callback_data="confirm"
                )
            ],
            [
                InlineKeyboardButton(
                    "❌ Bekor qilish",
                    callback_data="cancel"
                )
            ]
        ])
    )


# ============================================================
# CONFIRM -> BAY2GAME
# ============================================================

async def confirm(update, context):

    q = update.callback_query

    uid = q.from_user.id

    try:
        await q.answer()
    except Exception:
        pass

    try:

        price = Decimal(
            str(
                context.user_data.get(
                    "final_price",
                    0
                )
            )
        )

    except Exception:

        price = Decimal("0")

    if price <= 0:

        await q.message.reply_text(
            "❌ Buyurtma narxi xato."
        )

        return

    current = get_balance(uid)
    balance_before = current

    if current < price:

        await q.message.reply_text(
            "❌ Balans yetarli emas.\n\n"
            f"💰 Balans: {current:,.0f} so'm\n"
            f"💵 Kerak: {price:,.0f} so'm",
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton(
                        "💳 Balans to'ldirish",
                        callback_data="deposit"
                    )
                ],
                [
                    InlineKeyboardButton(
                        "❌ Bekor qilish",
                        callback_data="cancel"
                    )
                ]
            ])
        )

        return

    game_id = context.user_data.get(
        "game_id"
    )

    paket_id = context.user_data.get(
        "paket_id"
    )

    yupay_fulfillment_data = context.user_data.get("yupay_fulfillment_data") or {}
    player_id = str(
        context.user_data.get("player_id")
        or yupay_fulfillment_data.get("player_id")
        or yupay_fulfillment_data.get("user_id")
        or yupay_fulfillment_data.get("roblox_id")
        or yupay_fulfillment_data.get("username")
        or ""
    ).strip()

    server_id = str(
        context.user_data.get(
            "server_id",
            ""
        )
    ).strip()

    requires_server = bool(
        context.user_data.get(
            "requires_server",
            False
        )
    )

    c = conn()
    product_row = c.execute(
        "SELECT provider,provider_product_code,provider_price_usd,price_usd,provider_group FROM products WHERE game_id=? AND paket_id=? AND active=1",
        (int(game_id or 0), int(paket_id or 0))
    ).fetchone()
    c.close()
    order_provider = str(product_row["provider"] or "bay2game") if product_row and "provider" in product_row.keys() else "bay2game"

    if order_provider != "yupay" and not player_id:

        await q.message.reply_text(
            "❌ Player/User ID kiritilmagan."
        )

        return

    if requires_server and not server_id:

        await q.message.reply_text(
            "❌ Server ID kiritilmagan."
        )

        return

    # Nickname tekshiruvi mavjud bo'lmagan o'yinlarda ham buyurtma oqimi ishlaydi.
    # Muhimi: tekshirilmagan IDni nickname sifatida ko'rsatmaymiz.
    player_name = str(context.user_data.get("player_name", "")).strip()

    if game_id is None or paket_id is None:

        await q.message.reply_text(
            "❌ Buyurtma ma'lumotlari topilmadi."
        )

        return

    body = {
        "game_id": int(game_id),
        "paket_id": int(paket_id),
        "player_id": player_id
    }

    if requires_server:

        body["server_id"] = server_id

    log.info(
        "ORDER BODY: %s",
        body
    )

    # ========================================================
    # BALANSNI USHLAB TURISH
    # ========================================================

    add_balance(
        uid,
        -price,
        "order_hold",
        f"Avtomatik buyurtma: {game_id}/{paket_id}"
    )

    # ========================================================
    # BAY2GAME
    # ========================================================

    if order_provider == "yupay":
        fulfillment_data = yupay_fulfillment_data
        sku_id = str(product_row["provider_product_code"] or context.user_data.get("yupay_sku_id") or "")
        expected_price = str(product_row["provider_price_usd"] or product_row["price_usd"] or context.user_data.get("yupay_expected_price") or "0")
        merchant_order_id = f"donuz-{uid}-{uuid.uuid4().hex}"
        status, data = await asyncio.to_thread(
            yupay_place_order, sku_id, expected_price, fulfillment_data, merchant_order_id
        )
    else:
        status, data = await asyncio.to_thread(
            api_post,
            "/order",
            body
        )

    if not data.get("ok"):

        add_balance(
            uid,
            price,
            "order_refund",
            "Avtomatik buyurtma xatosi: "
            f"{data.get('error','unknown')}"
        )

        # Foydalanuvchiga provider/API yoki sayt nomi ko'rsatilmaydi.
        await q.message.reply_text(
            "❌ Buyurtma bekor qilindi\n\n"
            f"💰 Pul balansingizga qaytarildi: {price:,.0f} so'm",
            reply_markup=main_menu()
        )

        await notify_bot_owner_technical(
            context,
            uid,
            details=data.get("error") or data.get("message") or f"HTTP status: {status}",
        )

        return

    playpay_id = data.get(
        "order_id",
        ""
    )

    order_status = str(data.get("status", "processing") or "processing").lower()
    delivery_code = str(data.get("delivery_code") or "")
    if order_provider == "yupay":
        if order_status in ("delivered", "success", "completed", "complete"):
            if str(product_row["provider_group"] or "") == "gift_card" and not delivery_code:
                order_status = "processing"
            else:
                order_status = "success"
        else:
            order_status = "processing"
        c = conn()
        try:
            c.execute(
                """INSERT INTO orders(bot_id,user_id,playpay_order_id,game_id,paket_id,product_name,player_id,fields_json,cost_usd,charged_usd,sale_price,status,created_at,updated_at,notified,provider,provider_order_id,service_type)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (int(context.bot.id or 0), uid, str(data.get("order_id") or merchant_order_id), int(game_id), int(paket_id),
                 str(context.user_data.get("offer_name") or "Roblox"), player_id,
                 json.dumps(fulfillment_data, ensure_ascii=False), float(product_row["price_usd"] or 0),
                 float(product_row["price_usd"] or 0), float(price), order_status,
                 datetime.now().isoformat(), datetime.now().isoformat(), "0", "yupay", merchant_order_id, str(product_row["provider_group"] or "robux"))
            )
            c.commit()
        finally:
            c.close()

    api_price = data.get(
        "price",
        {}
    ) or {}

    charged = data.get(
        "charged",
        {}
    ) or {}

    cost_usd = Decimal(
        str(
            api_price.get(
                "amount",
                api_price.get(
                    "usd",
                    "0"
                )
            )
            or "0"
        )
    )

    charged_usd = Decimal(
        str(
            charged.get(
                "amount",
                charged.get(
                    "usd",
                    "0"
                )
            )
            or "0"
        )
    )

    if order_provider != "yupay":
        buyurtma_yoz(context.bot.id, uid, playpay_id, game_id, paket_id,
                     context.user_data.get("offer_name", "Paket"), player_id, price,
                     order_status, server_id if requires_server else "")

    # Buyurtma bazaga yozilmaydi. Provayder IDsi xabar uchun ishlatiladi.
    local_order_id = str(playpay_id or "QABUL QILINDI")

    id_label = context.user_data.get(
        "id_label",
        "Player ID"
    )

    user_extra = ""

    if requires_server:

        user_extra = (
            f"🌐 Server ID: {server_id}\n"
        )

    if order_provider == "yupay":
        result_text = (
            f"✅ Buyurtmangiz qabul qilindi!\n\n📦 {context.user_data.get('offer_name','Paket')}\n"
            f"💰 {price:,.0f} so'm\n🔢 Buyurtma raqami: {playpay_id}\n"
        )
        if delivery_code:
            result_text += f"\n🎁 Gift Card kodi:\n<code>{html.escape(delivery_code)}</code>\n"
        else:
            result_text += "\n⏳ Yetkazish jarayonda. Tayyor bo'lganda bot xabar beradi.\n"
        await q.message.reply_text(result_text, parse_mode="HTML", reply_markup=main_menu())
    else:
        await q.message.reply_text(
            f"✅ Buyurtma yuborildi!\n\n"
            f"📦 {context.user_data.get('offer_name','Paket')}\n"
            f"🆔 {id_label}: {player_id}\n"
            f"{user_extra}"
            f"💰 {price:,.0f} so'm\n"
            f"🔢 Buyurtma raqami: {playpay_id}\n"
            f"📊 Holat: {holat(order_status)}",
            reply_markup=main_menu()
        )

    # Har bir o'yin buyurtmasi kanalga ham yuboriladi.
    try:
        _tg_user = q.from_user
        _game_title = str(context.user_data.get("game_name") or context.user_data.get("offer_game_name") or context.user_data.get("selected_game_name") or f"O'yin {game_id}")
        _channel_username = f"@{_tg_user.username}" if getattr(_tg_user, "username", None) else "username yo'q"
        _channel_notice = (
            f"🛒 YANGI BUYURTMA #{local_order_id}\n\n"
            f"👤 Mijoz: {getattr(_tg_user, 'full_name', 'User')}\n"
            f"🔗 Username: {_channel_username}\n🆔 Telegram ID: {uid}\n"
            f"🎮 Xizmat: {_game_title}\n"
            f"📦 Paket: {context.user_data.get('offer_name', 'Paket')}\n"
            + (f"🆔 O'yinchi ID: {player_id}\n" if order_provider != "yupay" else "📝 Buyurtma ma'lumotlari qabul qilindi\n")
            + (f"🌐 Server ID: {server_id}\n" if requires_server else "")
            + f"💰 Summa: {price:,.0f} so'm\n🔢 Buyurtma ID: {playpay_id or '-'}\n📊 Holat: {order_status}"
        )
        await notify_order_channel(context, _channel_notice)
    except Exception:
        log.exception("Buyurtmani kanalga tayyorlashda xato")

    # ========================================================
    # ADMIN: batafsil buyurtma hisoboti
    # ========================================================

    try:
        order_time = datetime.now(ZoneInfo("Asia/Tashkent")).strftime("%Y-%m-%d %H:%M:%S")
        tg_user = q.from_user
        display_name = " ".join(x for x in [getattr(tg_user, "first_name", ""), getattr(tg_user, "last_name", "")] if x).strip() or "Noma'lum"
        tg_username = f"@{tg_user.username}" if getattr(tg_user, "username", None) else "username yo'q"
        game_name = str(context.user_data.get("game_name") or context.user_data.get("offer_game_name") or context.user_data.get("selected_game_name") or "").strip()
        if not game_name:
            try:
                game_row = conn().execute("SELECT name FROM games WHERE game_id=? LIMIT 1", (int(game_id),)).fetchone()
                if game_row:
                    game_name = str(game_row["name"] if hasattr(game_row, "keys") else game_row[0])
            except Exception:
                log.exception("Admin hisobotida o'yin nomini topib bo'lmadi")
        if not game_name:
            try:
                product_row = conn().execute("SELECT game_name FROM products WHERE game_id=? AND paket_id=? LIMIT 1", (int(game_id), int(paket_id))).fetchone()
                if product_row:
                    game_name = str(product_row["game_name"] if hasattr(product_row, "keys") else product_row[0])
            except Exception:
                pass
        if not game_name:
            game_name = f"O'yin (ID: {game_id})"
        package_name = str(context.user_data.get("offer_name") or "Paket")
        name_low = (game_name + " " + package_name).lower()
        package_icon = "💎" if any(x in name_low for x in ("olmos", "diamond", "almaz", "gem")) else ("⭐" if "star" in name_low else ("🎮" if "level up" in name_low else "📦"))
        balance_after = get_balance(uid)
        await context.bot.send_message(
            bot_admin_id(context),
            f"🛒 YANGI BUYURTMA {local_order_id}#\n\n"
            f"🕒 Vaqt (Toshkent): {order_time}\n"
            f"👤 Ism: {display_name}\n"
            f"🔗 Username: {tg_username}\n"
            f"🆔 Telegram ID: {uid}\n\n"
            f"🎮 O'yin: {game_name}\n"
            + (f"🆔 O'yinchi ID: {player_id}\n" if order_provider != "yupay" else "📝 Buyurtma ma'lumotlari qabul qilindi\n")
            + (f"🌐 Server ID: {server_id}\n" if requires_server else "")
            + f"{package_icon} Paket: {package_name}\n"
            f"💰 Sotuv narxi: {price:,.0f} so'm\n"
            f"💳 Oldingi balans: {balance_before:,.0f} so'm\n"
            f"💳 Keyingi balans: {balance_after:,.0f} so'm\n"
            f"🔢 Provayder buyurtma ID: {playpay_id or '-'}\n"
            f"📊 Holat: {order_status}\n"
            f"💵 API xarajati: {charged_usd} USD"
        )

    except Exception as e:
        log.error("Admin buyurtma xabari xatosi: %s", e)

    # ========================================================
    # PROMO
    # ========================================================

    promo = context.user_data.get(
        "promo_code"
    )

    if promo:

        c = conn()

        exists = c.execute(
            """
            SELECT 1
            FROM promo_users
            WHERE user_id=?
              AND code=?
            """,
            (
                uid,
                promo
            )
        ).fetchone()

        if not exists:

            c.execute(
                """
                INSERT OR IGNORE INTO promo_users
                (user_id,code)
                VALUES (?,?)
                """,
                (
                    uid,
                    promo
                )
            )

            c.execute(
                """
                UPDATE promo_codes
                SET used=used+1
                WHERE code=?
                """,
                (promo,)
            )
            # Once the configured total-use limit is reached, deactivate the code.
            c.execute(
                "UPDATE promo_codes SET active=0 WHERE code=? AND max_uses>0 AND used>=max_uses",
                (promo,)
            )

        c.commit()
        c.close()

    context.user_data.clear()


# ============================================================
# CANCEL
# ============================================================

async def cancel(update, context):

    q = update.callback_query

    try:
        await q.answer()
    except Exception:
        pass

    context.user_data.clear()

    await q.message.reply_text(
        "❌ Bekor qilindi.",
        reply_markup=main_menu()
    )


# ============================================================
# BALANCE
# ============================================================

async def balance_cb(update, context):

    q = update.callback_query

    await q.message.reply_text(
        "💰 Balansingiz:\n\n"
        f"{get_balance(q.from_user.id):,.0f} so'm",
        reply_markup=main_menu()
    )


# ============================================================
# DEPOSIT
# ============================================================

async def deposit(update, context):

    q = update.callback_query

    context.user_data[
        "state"
    ] = "deposit_amount"

    card = get_setting(
        "payment_card",
        PAYMENT_CARD
    )

    await q.message.reply_text(
        "💳 Balans to'ldirish\n\n"
        f"Karta: `{card}`\n\n"
        "Qancha pul tashlamoqchisiz?\n"
        "Masalan: 50000",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup([
            [
                InlineKeyboardButton(
                    "❌ Bekor qilish",
                    callback_data="cancel"
                )
            ]
        ])
    )


# ============================================================
# USER TEXT
# ============================================================

async def text_handler(update, context):

    u = update.effective_user

    ensure_user(u)

    text = update.message.text.strip()

    state = context.user_data.get(
        "state"
    )

    if state in ("withdraw_amount", "withdraw_details"):
        if await handle_withdrawal_text(update, context, state, text):
            return

    # ========================================================
    # FOYDALANUVCHILAR O'RTASIDA PUL O'TKAZISH
    # ========================================================
    if state == "transfer_recipient":
        try:
            recipient_id = int(text.strip())
        except Exception:
            await update.message.reply_text("❌ Telegram ID faqat raqam bo'lishi kerak. Masalan: 123456789")
            return
        if recipient_id <= 0 or recipient_id == u.id:
            await update.message.reply_text("❌ O'zingizga pul yubora olmaysiz. Boshqa foydalanuvchi ID sini kiriting.")
            return
        c = main_conn()
        try:
            recipient = c.execute("SELECT user_id, username, first_name FROM users WHERE user_id=?", (recipient_id,)).fetchone()
        finally:
            c.close()
        if recipient is None:
            await update.message.reply_text("❌ Foydalanuvchi topilmadi. U botni avval /start bilan ishga tushirsin.")
            return
        context.user_data["transfer_to"] = recipient_id
        context.user_data["state"] = "transfer_amount"
        name = recipient["first_name"] or "Foydalanuvchi"
        username = f" (@{recipient['username']})" if recipient["username"] else ""
        await update.message.reply_text(
            f"👤 Qabul qiluvchi: {name}{username}\n🆔 ID: {recipient_id}\n\n"
            "💸 Qancha pul o'tkazmoqchisiz? Summani so'mda yuboring.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Bekor qilish", callback_data="cancel")]])
        )
        return

    if state == "transfer_amount":
        try:
            amount = Decimal(text.replace(" ", "").replace(",", "").replace("so'm", ""))
        except Exception:
            await update.message.reply_text("❌ Summani raqamda yuboring. Masalan: 5000")
            return
        if amount != amount.to_integral_value() or amount < 1000 or amount > 1000000000:
            await update.message.reply_text("❌ O'tkazma summasi butun son bo'lishi va 1 000 dan 1 000 000 000 so'mgacha bo'lishi kerak.")
            return
        recipient_id = context.user_data.get("transfer_to")
        if not recipient_id or int(recipient_id) == u.id:
            context.user_data.clear()
            await update.message.reply_text("❌ Qabul qiluvchi ma'lumoti yo'q. Qaytadan boshlang.", reply_markup=main_menu())
            return
        balance = get_balance(u.id)
        if balance < amount:
            await update.message.reply_text(f"❌ Balansingiz yetarli emas.\n💰 Balans: {balance:,.0f} so'm\n💸 Kerak: {amount:,.0f} so'm", reply_markup=main_menu())
            context.user_data.clear()
            return
        c = main_conn()
        try:
            recipient = c.execute("SELECT username, first_name FROM users WHERE user_id=?", (int(recipient_id),)).fetchone()
        finally:
            c.close()
        if recipient is None:
            context.user_data.clear()
            await update.message.reply_text("❌ Qabul qiluvchi topilmadi. Qaytadan boshlang.", reply_markup=main_menu())
            return
        context.user_data["transfer_amount"] = int(amount)
        context.user_data["state"] = "transfer_confirm"
        recipient_name = recipient["first_name"] or "Foydalanuvchi"
        if recipient["username"]:
            recipient_name += f" (@{recipient['username']})"
        await update.message.reply_text(
            "🔎 <b>O'tkazmani tasdiqlang</b>\n\n"
            f"👤 Qabul qiluvchi: {recipient_name}\n"
            f"🆔 ID: <code>{int(recipient_id)}</code>\n"
            f"💸 Summa: <b>{amount:,.0f} so'm</b>\n"
            f"💰 Hozirgi balans: {balance:,.0f} so'm\n"
            f"💰 O'tkazmadan keyin: {balance - amount:,.0f} so'm",
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Tasdiqlash", callback_data="transfer_confirm")],
                [InlineKeyboardButton("❌ Bekor qilish", callback_data="cancel")]
            ])
        )
        return

    # ========================================================
    # BAY2GAME: STARS / PREMIUM USERNAME
    # ========================================================
    if state == "b2tg_username":
        name = text.strip().lstrip("@")
        if not name or " " in name or len(name) > 64:
            await update.message.reply_text("❌ Username noto'g'ri. Masalan: @username")
            return
        context.user_data["b2tg_username"] = name
        context.user_data["state"] = None
        price = float(context.user_data.get("b2tg_price", 0) or 0)
        # Username yozilgan foydalanuvchi xabarini chatni toza saqlash uchun o'chirishga urinib ko'ramiz.
        try:
            await update.message.delete()
        except Exception:
            pass
        prompt_id = context.user_data.get("b2tg_prompt_message_id")
        prompt_chat_id = context.user_data.get("b2tg_prompt_chat_id", update.effective_chat.id)
        confirm_text = (
            f"🔎 Buyurtmani tekshiring:\n\n"
            f"📦 {context.user_data.get('b2tg_game_name', '')}\n"
            f"🎁 {context.user_data.get('b2tg_product_name', '')}\n"
            f"👤 @{name}\n💰 {price:,.0f} so'm\n"
            f"💳 Balans: {float(get_balance(u.id)):,.0f} so'm\n\nTasdiqlaysizmi?"
        )
        markup = InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ Tasdiqlash", callback_data="b2tg_confirm"),
            InlineKeyboardButton("❌ Bekor qilish", callback_data="cancel"),
        ]])
        edited = False
        if prompt_id:
            try:
                await context.bot.edit_message_text(
                    chat_id=prompt_chat_id, message_id=int(prompt_id), text=confirm_text,
                    reply_markup=markup,
                )
                edited = True
            except Exception:
                pass
        if not edited:
            await update.effective_chat.send_message(confirm_text, reply_markup=markup)
        return

    # ========================================================
    # DEPOSIT
    # ========================================================

    if state == "deposit_amount":

        try:

            amount = Decimal(
                text.replace(",", "")
                .replace(" ", "")
            )

        except InvalidOperation:

            await update.message.reply_text(
                "❌ Summani raqamda yuboring."
            )

            return

        if amount <= 0:

            await update.message.reply_text(
                "❌ Noto'g'ri summa."
            )

            return

        if autopay_active(context):
            await autopay_start_deposit(update, context, u, amount)
            return

        context.user_data.update({
            "state": "waiting_receipt",
            "deposit_amount": float(amount)
        })

        card = get_setting(
            "payment_card",
            PAYMENT_CARD
        )

        await update.message.reply_text(
            f"💳 To'lov kartasi:\n\n"
            f"`{card}`\n\n"
            f"💰 Tashlaydigan summa: "
            f"{amount:,.0f} so'm\n\n"
            "⚠️ Aynan shu summani tashlang.\n"
            "To'lovdan keyin 📸 chek rasmini yuboring.\n\n"
            "Chek admin tomonidan tekshiriladi.",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton(
                        "❌ Bekor qilish",
                        callback_data="cancel"
                    )
                ]
            ])
        )

        return

    # ========================================================
    # PROMO
    # ========================================================

    if state == "promo":

        code = text.upper()

        c = conn()

        r = c.execute(
            """
            SELECT *
            FROM promo_codes
            WHERE code=?
              AND active=1
            """,
            (code,)
        ).fetchone()

        used = c.execute(
            """
            SELECT 1
            FROM promo_users
            WHERE user_id=?
              AND code=?
            """,
            (
                u.id,
                code
            )
        ).fetchone()

        c.close()

        if not r:

            await update.message.reply_text(
                "❌ Promo kod noto'g'ri."
            )

            return

        if (
            r["max_uses"] > 0
            and
            r["used"] >= r["max_uses"]
        ):

            await update.message.reply_text(
                "❌ Promo kodi limiti tugagan."
            )

            return

        if used:

            await update.message.reply_text(
                "❌ Bu promo koddan oldin foydalangansiz."
            )

            return

        context.user_data[
            "promo_code"
        ] = code

        context.user_data[
            "state"
        ] = None

        await update.message.reply_text(
            f"✅ {code} qabul qilindi!\n"
            f"🎁 Chegirma: {r['percent']}%"
        )

        return

    # ========================================================
    # GRAND MOBILE ID
    # ========================================================
    if state == "grand_player_id":
        if not text or len(text) > 100:
            await update.message.reply_text("❌ Grand Mobile ID noto'g'ri.")
            return

        context.user_data["grand_player_id"] = text
        gc = int(context.user_data.get("grand_gc", 0))
        price = Decimal(str(context.user_data.get("grand_price", 0)))
        balance = Decimal(str(get_balance(u.id)))
        context.user_data["state"] = None

        await update.message.reply_text(
            f"🚗 Grand Mobile\n\n"
            f"📦 {gc} GC\n"
            f"💰 {price:,.0f} so'm\n"
            f"🆔 Grand Mobile ID: {text}\n\n"
            f"💳 Balans: {balance:,.0f} so'm\n\n"
            "⚠️ Manual buyurtma admin tomonidan bajariladi.\n"
            "Tasdiqlaysizmi?",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ Tasdiqlash", callback_data="grand_confirm"),
                InlineKeyboardButton("❌ Bekor qilish", callback_data="cancel"),
            ]])
        )
        return

    # ========================================================
    # YUPAY ROBLOX: katalogdagi required_fields bo'yicha ma'lumot yig'ish
    # ========================================================
    if state == "yupay_field":
        fields = context.user_data.get("yupay_required_fields") or []
        index = int(context.user_data.get("yupay_field_index", 0) or 0)
        if index >= len(fields):
            context.user_data["state"] = None
            return await confirm_order(update.message, context)
        field = fields[index]
        key = str(field.get("key") or "").strip()
        if not key:
            await update.message.reply_text("❌ Maydon nomi noto'g'ri. /cancel bosing va admin bilan bog'laning.")
            context.user_data["state"] = None
            return
        if not text or len(text) > 200:
            await update.message.reply_text("❌ Ma'lumot noto'g'ri. Qayta yuboring.")
            return
        pattern = str(field.get("pattern") or "").strip()
        if pattern:
            try:
                if not re.fullmatch(pattern, text):
                    await update.message.reply_text(f"❌ {_yupay_field_label(field)} formati noto'g'ri. Qayta yuboring.")
                    return
            except re.error:
                log.error("YuPay required_fields regex noto'g'ri: %s", key)
        context.user_data.setdefault("yupay_fulfillment_data", {})[key] = text
        index += 1
        context.user_data["yupay_field_index"] = index
        if index < len(fields):
            next_field = fields[index]
            await update.message.reply_text(f"{_yupay_field_label(next_field)} ni yuboring:")
            return
        context.user_data["state"] = None
        return await confirm_order(update.message, context)

    # ========================================================
    # PLAYER / USER ID
    # ========================================================

    async def validate_game_id():

        game_id = context.user_data.get("game_id")
        player_id = str(
            context.user_data.get("player_id", "")
        ).strip()
        server_id = str(
            context.user_data.get("server_id", "")
        ).strip()

        # Mobile Legends Russia va Global uchun nickname/ID lookup qilinmaydi.
        if game_id in (MOBILE_LEGENDS_GAME_ID, MOBILE_LEGENDS_GLOBAL_GAME_ID):
            context.user_data.pop("player_name", None)
            context.user_data["state"] = None
            await update.message.reply_text(
                "✅ User ID va Server ID qabul qilindi.\n"
                "ℹ️ Mobile Legends uchun nickname tekshiruvi talab qilinmaydi."
            )
            await confirm_order(update.message, context)
            return

        if not PLAYPAY_API_KEY:
            await update.message.reply_text(
                "❌ ID tekshirish xizmati sozlanmagan. Administrator PLAYPAY_API_KEY ni Render Environment'ga qo'shishi kerak."
            )
            context.user_data["state"] = None
            return

        await update.message.reply_text(
            "🔎 ID tekshirilmoqda..."
        )

        status, data = await asyncio.to_thread(
            playpay_check_id,
            game_id,
            player_id,
            server_id if server_id else None,
            context.user_data.get("charname") or None
        )

        if not isinstance(data, dict):
            await update.message.reply_text(
                "❌ Tekshiruv vaqtida xatolik yuz berdi. Iltimos, keyinroq qayta urinib ko'ring."
            )
            context.user_data["state"] = None
            return

        if data.get("ok") is False:
            error = str(data.get("error") or data.get("message") or "Tekshiruv xatosi")
            await update.message.reply_text(
                "❌ ID tekshirilmadi.\n\nID yoki server ma'lumotlarini tekshirib, qayta urinib ko'ring."
            )
            context.user_data["state"] = None
            return

        # Agar API haqiqiy nickname tekshiruvini qo'llamasa, IDni nickname sifatida
        # ko'rsatmaymiz va foydalanuvchiga tekshiruv mavjud emasligini ochiq aytamiz.
        if data.get("validation_supported") is False:
            context.user_data.pop("player_name", None)
            context.user_data["state"] = None
            await update.message.reply_text(
                "⚠️ ID formati qabul qilindi, lekin hisob egasining nickname'ini "
                "oldindan tekshirish hozircha mavjud emas.\n"
                "Buyurtmani tasdiqlashdan oldin ID to'g'riligini o'zingiz tekshiring."
            )
            await confirm_order(update.message, context)
            return

        valid = data.get("valid")
        if valid is None:
            valid = data.get("success")
        if valid is None:
            valid = data.get("is_valid")

        if not bool(valid):
            await update.message.reply_text(
                "❌ ID noto'g'ri yoki o'yinchi topilmadi.\n\n"
                "🆔 ID ni tekshirib, qaytadan buyurtma bering."
            )
            context.user_data["state"] = None
            context.user_data.pop("player_name", None)
            return

        player_name = str(
            data.get("player_name")
            or data.get("nickname")
            or data.get("name")
            or data.get("username")
            or ""
        ).strip()

        context.user_data["player_name"] = player_name
        context.user_data["state"] = None

        await update.message.reply_text(
            "✅ ID qabul qilindi.\n\n"
            f"🆔 ID: <code>{html.escape(player_id)}</code>",
            parse_mode="HTML"
        )

        await confirm_order(
            update.message,
            context
        )

    if state == "player_id":

        if len(text) > 100:

            await update.message.reply_text(
                "❌ ID juda uzun."
            )

            return

        context.user_data[
            "player_id"
        ] = text

        if context.user_data.get(
            "requires_server",
            False
        ):

            context.user_data[
                "state"
            ] = "server_id"

            await update.message.reply_text(
                "🌐 Server ID ni yuboring:\n\n"
                "Masalan: 1234"
            )

            return

        # Server kerak bo'lmasa, ID'ni hozir tekshiramiz.
        if not context.user_data.get("requires_server", False):
            await validate_game_id()
            return

        return

    # ========================================================
    # SERVER ID
    # ========================================================

    if state == "server_id":

        if len(text) > 100:

            await update.message.reply_text(
                "❌ Server ID juda uzun."
            )

            return

        context.user_data[
            "server_id"
        ] = text

        await validate_game_id()

        return


# ============================================================
# RECEIPT
# ============================================================

async def photo_handler(update, context):

    u = update.effective_user

    ensure_user(u)

    if context.user_data.get(
        "state"
    ) != "waiting_receipt":

        return

    amount = Decimal(
        str(
            context.user_data.get(
                "deposit_amount",
                0
            )
        )
    )

    if amount <= 0:

        await update.message.reply_text(
            "❌ Summa xatosi."
        )

        return

    photo_id = (
        update.message.photo[-1].file_id
    )

    auto_pid = context.user_data.get("auto_payment_id")
    if auto_pid:
        if await autopay_attach_receipt(update, context, u, auto_pid, photo_id):
            return

    c = conn()

    try:
        # Eski va yangi DB sxemalarini qo'llab-quvvatlaymiz:
        # eski bazada amount NOT NULL bo'lsa ham, ikkala summa ustuniga qiymat yoziladi.
        payment_columns = {
            str(r["name"])
            for r in c.execute("PRAGMA table_info(payments)").fetchall()
        }

        payment_values = {
            "user_id": int(u.id),
            "amount": float(amount),
            "requested_amount": float(amount),
            "approved_amount": 0.0,
            "photo_id": str(photo_id),
            "status": "pending",
            "created_at": datetime.now().isoformat(),
            "approved_at": None,
        }

        insert_columns = [
            name for name in payment_values
            if name in payment_columns
        ]

        required_columns = {"user_id", "photo_id", "status", "created_at"}
        if not required_columns.issubset(set(insert_columns)):
            raise RuntimeError(
                "payments jadvalida kerakli ustunlar yo'q: "
                + ", ".join(sorted(required_columns - set(insert_columns)))
            )

        # Ustunlar, placeholderlar va qiymatlar bir ro'yxatdan tuziladi:
        # parametrlar soni SQL placeholderlari soniga doim teng bo'ladi.
        columns_sql = ",".join('"' + name.replace('"', '""') + '"' for name in insert_columns)
        placeholders = ",".join("?" for _ in insert_columns)
        values = tuple(payment_values[name] for name in insert_columns)

        cur = c.execute(
            f"INSERT INTO payments ({columns_sql}) VALUES ({placeholders})",
            values
        )
        pid = cur.lastrowid
        if pid is None:
            row = c.execute("SELECT id FROM payments WHERE user_id=? AND photo_id=? ORDER BY id DESC LIMIT 1", (u.id, photo_id)).fetchone()
            pid = row["id"] if row else None
        if pid is None:
            raise RuntimeError("To'lov yozildi, lekin payment ID olinmadi")

        c.commit()
    except Exception as e:
        try:
            c.rollback()
        except Exception:
            pass
        log.exception("Balans to'ldirish chekini bazaga yozishda xatolik: %s", e)
        await update.message.reply_text(
            "❌ Chekni bazaga saqlashda xatolik yuz berdi. "
            "Chek yuborilmadi, iltimos qayta urinib ko'ring yoki adminga yozing."
        )
        return
    finally:
        try:
            c.close()
        except Exception:
            pass

    await update.message.reply_text(
        "✅ Chek adminga yuborildi.\n\n"
        "Admin tekshirganidan keyin balansingizga "
        "tasdiqlangan summa qo'shiladi."
    )

    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                "✅ Qabul qilish",
                callback_data=f"payok:{pid}"
            ),
            InlineKeyboardButton(
                "❌ Rad etish",
                callback_data=f"payno:{pid}"
            )
        ]
    ])

    await context.bot.send_photo(
        bot_admin_id(context),
        photo_id,
        caption=(
            f"💳 TO'LOV #{pid}\n\n"
            f"👤 User ID: {u.id}\n"
            f"👤 @{u.username or 'username yo‘q'}\n"
            f"💰 So'ralgan: "
            f"{amount:,.0f} so'm\n"
            f"🕐 "
            f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        ),
        reply_markup=kb
    )

    context.user_data.clear()


# ============================================================
# PAYMENT ACTION
# ============================================================

async def payment_action(update, context):

    q = update.callback_query

    if q.from_user.id != bot_admin_id(context):

        await q.answer(
            "Siz admin emassiz.",
            show_alert=True
        )

        return

    try:
        await q.answer()
    except Exception:
        pass

    action, pid_text = q.data.split(
        ":",
        1
    )

    try:

        pid = int(pid_text)

    except Exception:

        await q.message.reply_text(
            "❌ To'lov ID xato."
        )

        return

    c = conn()

    payment = c.execute(
        """
        SELECT *
        FROM payments
        WHERE id=?
        """,
        (pid,)
    ).fetchone()

    c.close()

    if not payment:

        await q.message.reply_text(
            "❌ To'lov topilmadi."
        )

        return

    if payment["status"] not in ("pending", "auto_pending"):

        await q.message.reply_text(
            "⚠️ Bu to'lov allaqachon ko'rilgan."
        )

        return

    if action == "payno":

        c = conn()

        c.execute(
            """
            UPDATE payments
            SET status='rejected',
                approved_at=?
            WHERE id=?
              AND status IN ('pending','auto_pending')
            """,
            (
                datetime.now().isoformat(),
                pid
            )
        )

        c.commit()
        c.close()

        await context.bot.send_message(
            payment["user_id"],
            "❌ To'lovingiz admin tomonidan rad etildi."
        )

        await q.message.reply_text(
            "❌ To'lov rad etildi."
        )

        return

    context.user_data[
        "admin_state"
    ] = "approve_payment"

    context.user_data[
        "payment_id"
    ] = pid

    await q.message.reply_text(
        f"💳 To'lov #{pid}\n\n"
        f"👤 User: {payment['user_id']}\n"
        f"💰 So'ralgan: "
        f"{payment['requested_amount']:,.0f} so'm\n\n"
        "Balansga qancha qo'shilsin?\n"
        "Masalan: 50000"
    )


# ============================================================
# PROFILE
# ============================================================

async def profile(update, context):

    q = update.callback_query

    c = conn()

    r = c.execute(
        """
        SELECT *
        FROM users
        WHERE user_id=?
        """,
        (
            q.from_user.id,
        )
    ).fetchone()

    orders = c.execute(
        """
        SELECT COUNT(*) AS x
        FROM orders
        WHERE user_id=?
        """,
        (
            q.from_user.id,
        )
    ).fetchone()["x"]

    c.close()

    if not r:
        return

    created = datetime.fromisoformat(
        r["created_at"]
    )

    await q.message.reply_text(
        f"👤 PROFIL\n\n"
        f"🆔 ID: {r['user_id']}\n"
        f"👤 Username: @{r['username'] or 'yo‘q'}\n"
        f"💰 Balans: {r['balance']:,.0f} so'm\n"
        f"📦 Buyurtmalar: {orders}\n"
        f"📅 Sana: {created.strftime('%d.%m.%Y')}\n"
        f"⏰ Vaqt: {created.strftime('%H:%M')}",
        reply_markup=main_menu()
    )


# ============================================================
# ORDERS
# ============================================================

async def orders_cb(update, context):

    q = update.callback_query

    c = conn()

    rows = c.execute(
        """
        SELECT *
        FROM orders
        WHERE user_id=?
        ORDER BY id DESC
        LIMIT 20
        """,
        (
            q.from_user.id,
        )
    ).fetchall()

    c.close()

    if not rows:

        await q.message.reply_text(
            "📦 Buyurtmalar yo'q."
        )

        return

    text = "📦 BUYURTMALARIM\n\n"

    for r in rows:

        fields = {}

        try:

            fields = json.loads(
                r["fields_json"] or "{}"
            )

        except Exception:

            pass

        server = fields.get(
            "server_id",
            ""
        )

        text += (
            f"#{r['id']} — "
            f"{r['product_name']}\n"
            f"🆔 {r['player_id']}\n"
        )

        if server:

            text += (
                f"🌐 Server ID: {server}\n"
            )

        text += (
            f"💰 {r['sale_price']:,.0f} so'm\n"
            f"📊 {holat(r['status'])}\n"
            f"🔢 Buyurtma ID: "
            f"{r['playpay_order_id']}\n"
            f"🕐 {r['created_at']}\n\n"
        )

    await q.message.reply_text(
        text
    )


# ============================================================
# PROMO
# ============================================================

async def promo_cb(update, context):

    q = update.callback_query

    context.user_data[
        "state"
    ] = "promo"

    await q.message.reply_text(
        "🎁 Promo kodni yuboring:",
        reply_markup=InlineKeyboardMarkup([
            [
                InlineKeyboardButton(
                    "❌ Bekor qilish",
                    callback_data="cancel"
                )
            ]
        ])
    )


# ============================================================
# ADMIN COMMAND
# ============================================================

async def admin_command(update, context):

    set_request_db(context)
    if update.effective_user.id != bot_admin_id(context):

        await update.message.reply_text(
            "❌ Siz admin emassiz."
        )

        return

    await update.message.reply_text(
        "👑 ADMIN PANEL",
        reply_markup=admin_kb(context)
    )


# ============================================================
# ADMIN STATS
# ============================================================

def sum_history(
    start,
    end=None,
    positive=True
):

    c = conn()

    op = ">" if positive else "<"

    if end:

        r = c.execute(
            f"""
            SELECT COALESCE(SUM(amount),0)
            FROM balance_history
            WHERE created_at>=?
              AND created_at<?
              AND amount {op} 0
            """,
            (
                start,
                end
            )
        ).fetchone()

    else:

        r = c.execute(
            f"""
            SELECT COALESCE(SUM(amount),0)
            FROM balance_history
            WHERE created_at>=?
              AND amount {op} 0
            """,
            (
                start,
            )
        ).fetchone()

    c.close()

    value = Decimal(
        str(r[0] or 0)
    )

    return (
        value
        if positive
        else abs(value)
    )


def period_stats(
    days=None,
    exact_day=False
):

    now = datetime.now()

    if exact_day:

        start = datetime(
            now.year,
            now.month,
            now.day
        )

        end = start + timedelta(
            days=1
        )

    else:

        start = (
            now -
            timedelta(days=days)
        )

        end = None

    income = sum_history(
        start.isoformat(),
        (
            end.isoformat()
            if end
            else None
        ),
        True
    )

    outgoing = sum_history(
        start.isoformat(),
        (
            end.isoformat()
            if end
            else None
        ),
        False
    )

    return income, outgoing


async def admin_stats(update, context):

    q = update.callback_query

    today_income, today_out = period_stats(
        exact_day=True
    )

    today = datetime.now().date()

    ystart = datetime.combine(
        today - timedelta(days=1),
        datetime.min.time()
    )

    yend = datetime.combine(
        today,
        datetime.min.time()
    )

    yesterday_income = sum_history(
        ystart.isoformat(),
        yend.isoformat(),
        True
    )

    yesterday_out = sum_history(
        ystart.isoformat(),
        yend.isoformat(),
        False
    )

    week_income, week_out = period_stats(
        days=7
    )

    month_income, month_out = period_stats(
        days=30
    )

    c = conn()

    total_users = c.execute(
        "SELECT COUNT(*) FROM users"
    ).fetchone()[0]

    today_users = c.execute(
        """
        SELECT COUNT(*)
        FROM users
        WHERE created_at>=?
        """,
        (
            datetime.combine(
                today,
                datetime.min.time()
            ).isoformat(),
        )
    ).fetchone()[0]

    week_users = c.execute(
        """
        SELECT COUNT(*)
        FROM users
        WHERE created_at>=?
        """,
        (
            (
                datetime.now()
                -
                timedelta(days=7)
            ).isoformat(),
        )
    ).fetchone()[0]

    month_users = c.execute(
        """
        SELECT COUNT(*)
        FROM users
        WHERE created_at>=?
        """,
        (
            (
                datetime.now()
                -
                timedelta(days=30)
            ).isoformat(),
        )
    ).fetchone()[0]

    total_orders = c.execute(
        "SELECT COUNT(*) FROM orders"
    ).fetchone()[0]

    today_orders = c.execute(
        """
        SELECT COUNT(*)
        FROM orders
        WHERE created_at>=?
        """,
        (
            datetime.combine(
                today,
                datetime.min.time()
            ).isoformat(),
        )
    ).fetchone()[0]

    total_balance = c.execute(
        """
        SELECT COALESCE(SUM(balance),0)
        FROM users
        """
    ).fetchone()[0]

    c.close()

    await q.message.reply_text(
        "📊 ADMIN STATISTIKA\n\n"
        "🟢 BUGUN\n"
        f"💵 Kirim: {today_income:,.0f} so'm\n"
        f"🔴 Chiqim: {today_out:,.0f} so'm\n"
        f"👥 Yangi user: {today_users}\n"
        f"📦 Buyurtma: {today_orders}\n\n"
        "🟡 KECHA\n"
        f"💵 Kirim: {yesterday_income:,.0f} so'm\n"
        f"🔴 Chiqim: {yesterday_out:,.0f} so'm\n\n"
        "🔵 1 HAFTA\n"
        f"💵 Kirim: {week_income:,.0f} so'm\n"
        f"🔴 Chiqim: {week_out:,.0f} so'm\n"
        f"👥 Yangi user: {week_users}\n\n"
        "🟣 1 OY\n"
        f"💵 Kirim: {month_income:,.0f} so'm\n"
        f"🔴 Chiqim: {month_out:,.0f} so'm\n"
        f"👥 Yangi user: {month_users}\n\n"
        "📌 UMUMIY\n"
        f"👥 Jami user: {total_users}\n"
        f"📦 Jami buyurtma: {total_orders}\n"
        f"💰 Userlar balanslari jami: "
        f"{total_balance:,.0f} so'm"
    )


# ============================================================
# ADMIN USERS
# ============================================================

async def admin_users(update, context):

    q = update.callback_query

    c = conn()

    rows = c.execute(
        """
        SELECT *
        FROM users
        ORDER BY created_at DESC
        LIMIT 50
        """
    ).fetchall()

    c.close()

    if not rows:

        await q.message.reply_text(
            "👥 Foydalanuvchilar yo'q."
        )

        return

    text = "👥 FOYDALANUVCHILAR\n\n"

    for r in rows:

        text += (
            f"👤 {r['first_name'] or 'User'}\n"
            f"🆔 ID: {r['user_id']}\n"
            f"🔗 @{r['username'] or 'yo‘q'}\n"
            f"💰 Balans: "
            f"{(r['balance'] or 0):,.0f} so'm\n"
            f"📅 {r['created_at']}\n\n"
        )

    qism = ""
    for blok in text.split("\n\n"):
        if len(qism) + len(blok) > 3500:
            await q.message.reply_text(qism)
            qism = ""
        qism += blok + "\n\n"
    if qism.strip():
        await q.message.reply_text(qism)


# ============================================================
# ADMIN BALANCE
# ============================================================

async def admin_addbalance_start(
    update,
    context
):

    q = update.callback_query

    context.user_data.clear()

    context.user_data[
        "admin_state"
    ] = "balance_user"

    await q.message.reply_text(
        "👤 User ID yuboring.\n\n"
        "Keyin + yoki - summa kiritasiz."
    )


# ============================================================
# ADMIN PAYMENTS
# ============================================================

async def admin_payments(update, context):

    q = update.callback_query

    c = conn()

    rows = c.execute(
        """
        SELECT *
        FROM payments
        ORDER BY id DESC
        LIMIT 30
        """
    ).fetchall()

    c.close()

    if not rows:

        await q.message.reply_text(
            "💳 To'lovlar yo'q."
        )

        return

    text = "💳 TO'LOVLAR\n\n"

    for r in rows:

        text += (
            f"#{r['id']} | User: {r['user_id']}\n"
            f"💰 So'ralgan: "
            f"{r['requested_amount']:,.0f}\n"
            f"✅ Tasdiqlangan: "
            f"{r['approved_amount']:,.0f}\n"
            f"📊 {r['status']}\n"
            f"🕐 {r['created_at']}\n\n"
        )

    await q.message.reply_text(
        text
    )


# ============================================================
# ADMIN ORDERS
# ============================================================

async def admin_orders(update, context):

    q = update.callback_query

    c = conn()

    rows = c.execute(
        """
        SELECT *
        FROM orders
        ORDER BY id DESC
        LIMIT 50
        """
    ).fetchall()

    c.close()

    if not rows:

        await q.message.reply_text(
            "📦 Buyurtmalar yo'q."
        )

        return

    text = "📦 BUYURTMALAR\n\n"

    for r in rows:

        fields = {}

        try:

            fields = json.loads(
                r["fields_json"] or "{}"
            )

        except Exception:

            pass

        text += (
            f"#{r['id']}\n"
            f"👤 User: {r['user_id']}\n"
            f"🎮 Game ID: {r['game_id']}\n"
            f"📦 {r['product_name']}\n"
            f"🆔 Player/User ID: {r['player_id']}\n"
        )

        if fields.get("server_id"):

            text += (
                f"🌐 Server ID: "
                f"{fields['server_id']}\n"
            )

        text += (
            f"💰 Sotuv: "
            f"{r['sale_price']:,.0f} so'm\n"
            f"📊 {r['status']}\n"
            f"🔢 Buyurtma ID: "
            f"{r['playpay_order_id']}\n"
            f"🕐 {r['created_at']}\n\n"
        )

    await q.message.reply_text(
        text
    )


# ============================================================
# ADMIN PRICES
# ============================================================

async def admin_prices(update, context):

    q = update.callback_query

    c = conn()

    rows = c.execute(
        """
        SELECT *
        FROM products
        WHERE active=1
        ORDER BY game_name, package_name
        LIMIT 100
        """
    ).fetchall()

    c.close()

    if not rows:

        await q.message.reply_text(
            "❌ Avval 🔄 Katalog tugmasini bosing."
        )

        return

    kb = []

    for r in rows:

        kb.append([
            InlineKeyboardButton(
                f"{r['game_name'][:14]} | "
                f"{r['package_name'][:18]} | "
                f"{r['sale_price']:,.0f}",
                callback_data=(
                    f"price:"
                    f"{r['game_id']}:"
                    f"{r['paket_id']}"
                )
            )
        ])

    await q.message.reply_text(
        "💵 O'zgartiriladigan paketni tanlang:",
        reply_markup=InlineKeyboardMarkup(
            kb
        )
    )


async def price_callback(update, context):

    q = update.callback_query

    if q.from_user.id != bot_admin_id(context):

        await q.answer(
            "Siz admin emassiz.",
            show_alert=True
        )

        return

    try:

        _, gid, pid = q.data.split(
            ":",
            2
        )

        game_id = int(gid)
        paket_id = int(pid)

    except Exception:

        await q.message.reply_text(
            "❌ ID xato."
        )

        return

    c = conn()

    r = c.execute(
        """
        SELECT *
        FROM products
        WHERE game_id=?
          AND paket_id=?
        """,
        (
            game_id,
            paket_id
        )
    ).fetchone()

    c.close()

    if not r:

        await q.message.reply_text(
            "❌ Mahsulot topilmadi."
        )

        return

    context.user_data.clear()

    context.user_data[
        "admin_state"
    ] = "set_price"

    context.user_data[
        "price_key"
    ] = (
        game_id,
        paket_id
    )

    await q.message.reply_text(
        f"📦 {r['game_name']}\n"
        f"🎁 {r['package_name']}\n"
        f"💰 Hozirgi: "
        f"{r['sale_price']:,.0f} so'm\n\n"
        "Yangi sotuv narxini yuboring:"
    )


async def admin_markup_start(update, context, kind):
    q = update.callback_query
    if q.from_user.id != bot_admin_id(context):
        await q.answer("Siz admin emassiz.", show_alert=True)
        return
    labels = {
        "donat": ("🎮 Donat", "donat_markup_percent", DEFAULT_MARKUP),
        "sim": ("📱 SIM", "sim_markup_percent", SIM_MARKUP_PERCENT),
        "stars": ("⭐ Stars", "stars_markup_percent", TELEGRAM_MARKUP_PERCENT),
        "premium": ("💎 Premium", "premium_markup_percent", TELEGRAM_MARKUP_PERCENT),
        "roblox": ("🎮 Roblox (Robux + Gift Card)", "roblox_markup_percent", DEFAULT_MARKUP),
        "google_play": ("▶️ Google Play", "google_play_markup_percent", DEFAULT_MARKUP),
    }
    label, key, default = labels[kind]
    try:
        current = Decimal(str(get_setting(key, default)))
    except Exception:
        current = Decimal(str(default))
    context.user_data.clear()
    context.user_data["admin_state"] = f"markup_{kind}"
    await q.message.reply_text(
        f"{label} ustama sozlamasi\n\n"
        f"📈 Hozirgi ustama: {current:g}%\n"
        "💱 Narx UZS da hisoblanadi.\n\n"
        "Yangi ustama foizini yuboring.\n"
        "Masalan: 10\n"
        "0 = ustamasiz"
    )


# ============================================================
# ADMIN PROMO / CARD / POST
# ============================================================

async def admin_promo_start(update, context):

    q = update.callback_query

    context.user_data.clear()

    context.user_data[
        "admin_state"
    ] = "promo_admin"

    await q.message.reply_text(
        "🎁 Promo yaratish:\n\n"
        "KOD FOIZ LIMIT\n\n"
        "Misol: SALE10 10 100\n"
        "0 limit = cheksiz"
    )


async def admin_card_start(update, context):

    q = update.callback_query

    context.user_data.clear()

    context.user_data[
        "admin_state"
    ] = "set_card"

    await q.message.reply_text(
        f"💳 Hozirgi karta:\n"
        f"{get_setting('payment_card', PAYMENT_CARD)}\n\n"
        "Yangi karta raqamini yuboring:"
    )


async def admin_post_start(update, context):

    q = update.callback_query

    context.user_data.clear()

    context.user_data[
        "admin_state"
    ] = "post_content"

    await q.message.reply_text(
        "📢 Kanalga post yuborish.\n\n"
        "Avval post matnini yuboring.\n"
        "Keyin rasm/GIF/video yuboring.\n\n"
        "Faqat matn bo'lsa MATN deb yozing."
    )


# ============================================================
# ADMIN TEXT
# ============================================================

async def admin_text_handler(update, context):

    if update.effective_user.id != bot_admin_id(context):

        return False

    state = context.user_data.get(
        "admin_state"
    )

    text = update.message.text.strip()

    if not state:

        return False

    # ========================================================
    # BAY2GAME USD KURSI
    # ========================================================
    if state == "bay2game_usd_uzs":
        try:
            rate = Decimal(text.replace(" ", "").replace(",", ".").replace("so'm", ""))
        except Exception:
            await update.message.reply_text("❌ Kursni raqamda yuboring. Masalan: 13000")
            return True
        if rate < 1 or rate > 100000000:
            await update.message.reply_text("❌ Kurs 1 dan 100 000 000 so'mgacha bo'lishi kerak.")
            return True
        set_setting("bay2game_usd_uzs", str(rate))
        context.user_data.clear()
        await update.message.reply_text(
            f"✅ Valyuta kursi saqlandi: 1 USD = {rate:,.2f} so'm\n"
            "🔄 Katalog va paket narxlari yangilanmoqda..."
        )
        ok, result = await asyncio.to_thread(sync_catalog)
        if ok:
            await asyncio.to_thread(sync_all_child_catalogs)
        await update.message.reply_text(
            f"{'✅' if ok else '⚠️'} {result}\n\n"
            "Yangi kurs katalog paketlariga qo'llandi.",
            reply_markup=admin_kb(context)
        )
        return True

    # ========================================================
    # REFERAL BONUSI
    # ========================================================
    if state == "referral_bonus":
        try:
            bonus = Decimal(text.replace(" ", "").replace(",", ""))
        except Exception:
            await update.message.reply_text("❌ Bonusni raqamda yuboring. Masalan: 100")
            return True
        if bonus < 0 or bonus > 100000000:
            await update.message.reply_text("❌ Bonus 0 dan 100 000 000 so'mgacha bo'lishi kerak.")
            return True
        set_setting("referral_bonus_uzs", str(int(bonus)))
        context.user_data.clear()
        await update.message.reply_text(
            f"✅ Referal bonusi saqlandi: {int(bonus):,} so'm\n"
            "Bu qiymat keyingi yangi referallarga qo'llanadi.",
            reply_markup=admin_kb(context)
        )
        return True

    # ========================================================
    # TELEGRAM STARS UNIT PRICE
    # ========================================================
    if state == "set_stars_unit_price":
        try:
            unit_price = Decimal(text.replace(",", "").replace(" ", "").replace("so'm", "").strip())
        except Exception:
            await update.message.reply_text("❌ Narx raqam bo'lishi kerak. Masalan: 200")
            return True
        if unit_price < 0 or unit_price > Decimal("100000000"):
            await update.message.reply_text("❌ Narx 0 dan 100 000 000 so'mgacha bo'lishi kerak.")
            return True
        set_setting("stars_unit_price_uzs", str(unit_price))
        c = conn()
        rows = c.execute(
            "SELECT game_id,paket_id,package_name,provider_product_code FROM products WHERE active=1"
        ).fetchall()
        changed = 0
        propagated = []
        for row in rows:
            amount = telegram_stars_amount(row["provider_product_code"], row["package_name"])
            if not amount:
                continue
            if unit_price > 0:
                new_price = (unit_price * amount).quantize(Decimal("1"))
                c.execute(
                    "UPDATE products SET sale_price=?,updated_at=? WHERE game_id=? AND paket_id=?",
                    (float(new_price), datetime.now().isoformat(), row["game_id"], row["paket_id"])
                )
                propagated.append((row["game_id"], row["paket_id"], new_price))
                changed += 1
        c.commit()
        c.close()
        for game_id, paket_id, new_price in propagated:
            propagate_product_price(game_id, paket_id, new_price)
        context.user_data.clear()
        if unit_price > 0:
            reply = (f"✅ 1 ta Stars narxi saqlandi: {unit_price:,.0f} so'm\n"
                     f"📦 {changed} ta Stars paketi yangilandi.\n"
                     "Misol: 50 Stars = 50 × belgilangan narx.\n"
                     "Keyingi katalog yangilanishida ham shu narx ishlatiladi.")
        else:
            reply = ("✅ 1 ta Stars narxi o'chirildi.\n"
                     "Endi Stars paketlari eski foizli ustama bo'yicha hisoblanadi.\n"
                     "Narxlarni yangilash uchun katalogni qayta sinxronlang.")
        await update.message.reply_text(reply, reply_markup=admin_kb(context))
        return True

    # ========================================================
    # ALOHIDA USTAMALAR
    # ========================================================
    if state in ("markup_donat", "markup_sim", "markup_stars", "markup_premium", "markup_roblox", "markup_google_play"):
        try:
            percent = Decimal(text.replace(",", ".").replace("%", "").strip())
        except Exception:
            await update.message.reply_text("❌ Foizni raqamda yuboring. Masalan: 10")
            return True
        if percent < 0 or percent > 1000:
            await update.message.reply_text("❌ Foiz 0 dan 1000 gacha bo'lishi kerak.")
            return True
        kind = state.replace("markup_", "")
        keys = {"donat":"donat_markup_percent", "sim":"sim_markup_percent", "stars":"stars_markup_percent", "premium":"premium_markup_percent", "roblox":"roblox_markup_percent", "google_play":"google_play_markup_percent"}
        labels = {"donat":"🎮 Donat", "sim":"📱 SIM / Virtual raqam", "stars":"⭐ Stars", "premium":"💎 Premium", "roblox":"🎮 Roblox (Robux + Gift Card)", "google_play":"▶️ Google Play"}
        set_setting(keys[kind], str(percent))
        donat_changed = 0
        if kind == "donat":
            # Ustama qo'yilishi bilan mavjud donat paketlari yangi narxda ko'rinsin.
            donat_changed = await asyncio.to_thread(recalc_donat_prices, percent)
        if kind in ("roblox", "google_play"):
            target_game_id = ROBLOX_GAME_ID if kind == "roblox" else GOOGLE_PLAY_GAME_ID
            # Saqlangan YuPay paketlari (Roblox / Google Play) narxini darhol qayta hisoblaymiz.
            c = conn()
            rows = c.execute(
                "SELECT paket_id, api_price_uzs FROM products WHERE game_id=? AND provider='yupay'",
                (target_game_id,)
            ).fetchall()
            for row in rows:
                base = Decimal(str(row["api_price_uzs"] or 0))
                new_price = (base * (Decimal("1") + percent / Decimal("100"))).quantize(Decimal("1"))
                c.execute(
                    "UPDATE products SET sale_price=? WHERE game_id=? AND paket_id=? AND provider='yupay'",
                    (float(new_price), target_game_id, row["paket_id"])
                )
            c.commit()
            c.close()
        context.user_data.clear()
        await update.message.reply_text(
            f"✅ {labels[kind]} ustamasi saqlandi: {percent:g}%\n"
            + (f"📦 {donat_changed} ta paket narxi yangilandi.\n" if kind == "donat" else "")
            + "\nBu xizmatning ustamasi boshqalardan alohida.",
            reply_markup=admin_kb(context)
        )
        return True

    # ========================================================
    # BALANCE USER
    # ========================================================

    if state == "balance_user":

        try:

            uid = int(text)

        except Exception:

            await update.message.reply_text(
                "❌ User ID raqam bo'lishi kerak."
            )

            return True

        if not user_exists(uid):

            await update.message.reply_text(
                "❌ User topilmadi."
            )

            return True

        context.user_data[
            "balance_user"
        ] = uid

        context.user_data[
            "admin_state"
        ] = "balance_amount"

        await update.message.reply_text(
            "➕ Qo'shish: +50000\n"
            "➖ Ayirish: -50000\n\n"
            "Misol: +50000"
        )

        return True

    # ========================================================
    # BALANCE AMOUNT
    # ========================================================

    if state == "balance_amount":

        try:

            amount = Decimal(
                text.replace(",", "")
                .replace(" ", "")
            )

        except InvalidOperation:

            await update.message.reply_text(
                "❌ Masalan +50000 yoki -50000 yozing."
            )

            return True

        if amount == 0:

            await update.message.reply_text(
                "❌ 0 mumkin emas."
            )

            return True

        uid = context.user_data[
            "balance_user"
        ]

        if (
            amount < 0
            and
            get_balance(uid) < abs(amount)
        ):

            await update.message.reply_text(
                "❌ User balansida buncha pul yo'q."
            )

            return True

        add_balance(
            uid,
            amount,
            (
                "admin_add"
                if amount > 0
                else "admin_remove"
            ),
            "Admin tomonidan balans o'zgartirildi"
        )

        new_balance = get_balance(
            uid
        )

        try:

            await context.bot.send_message(
                uid,
                f"👑 Admin balansingizni o'zgartirdi.\n\n"
                f"{'➕' if amount > 0 else '➖'} "
                f"{abs(amount):,.0f} so'm\n"
                f"💰 Yangi balans: "
                f"{new_balance:,.0f} so'm"
            )

        except Exception:

            pass

        await update.message.reply_text(
            f"✅ Bajarildi.\n"
            f"👤 {uid}\n"
            f"{'➕' if amount > 0 else '➖'} "
            f"{abs(amount):,.0f} so'm\n"
            f"💰 Yangi balans: "
            f"{new_balance:,.0f} so'm",
            reply_markup=admin_kb(context)
        )

        context.user_data.clear()

        return True

    # ========================================================
    # APPROVE PAYMENT
    # ========================================================

    if state == "approve_payment":

        try:

            amount = Decimal(
                text.replace(",", "")
                .replace(" ", "")
            )

        except InvalidOperation:

            await update.message.reply_text(
                "❌ Faqat raqam yozing."
            )

            return True

        if amount <= 0:

            await update.message.reply_text(
                "❌ Summa 0 dan katta bo'lsin."
            )

            return True

        pid = context.user_data[
            "payment_id"
        ]

        c = conn()

        payment = c.execute(
            """
            SELECT *
            FROM payments
            WHERE id=?
            """,
            (pid,)
        ).fetchone()

        if not payment:

            c.close()

            context.user_data.clear()

            await update.message.reply_text(
                "❌ To'lov topilmadi."
            )

            return True

        if payment["status"] not in ("pending", "auto_pending"):

            c.close()

            context.user_data.clear()

            await update.message.reply_text(
                "⚠️ Bu to'lov allaqachon ko'rilgan."
            )

            return True

        upd = c.execute(
            """
            UPDATE payments
            SET status='approved',
                approved_amount=?,
                approved_at=?
            WHERE id=?
              AND status IN ('pending','auto_pending')
            """,
            (
                float(amount),
                datetime.now().isoformat(),
                pid
            )
        )

        if upd.rowcount != 1:

            c.rollback()
            c.close()

            context.user_data.clear()

            await update.message.reply_text(
                "⚠️ Bu to'lov allaqachon ko'rilgan (avto qabul qilingan bo'lishi mumkin)."
            )

            return True

        c.commit()
        c.close()

        add_balance(
            payment["user_id"],
            amount,
            "deposit",
            f"To'lov #{pid} tasdiqlandi"
        )

        new_balance = get_balance(
            payment["user_id"]
        )

        try:

            await context.bot.send_message(
                payment["user_id"],
                f"✅ To'lov tasdiqlandi!\n\n"
                f"➕ Balansga: "
                f"{amount:,.0f} so'm\n"
                f"💰 Yangi balans: "
                f"{new_balance:,.0f} so'm"
            )

        except Exception:

            pass

        await update.message.reply_text(
            f"✅ Balans qo'shildi.\n"
            f"👤 {payment['user_id']}\n"
            f"➕ {amount:,.0f} so'm",
            reply_markup=admin_kb(context)
        )

        context.user_data.clear()

        return True

    # ========================================================
    # SET PRICE
    # ========================================================

    if state == "set_price":

        try:

            price = Decimal(
                text.replace(",", "")
                .replace(" ", "")
            )

        except InvalidOperation:

            await update.message.reply_text(
                "❌ Narx raqam bo'lishi kerak."
            )

            return True

        if price < 0:

            await update.message.reply_text(
                "❌ Narx 0 yoki undan katta bo'lsin."
            )

            return True

        game_id, paket_id = (
            context.user_data[
                "price_key"
            ]
        )

        c = conn()

        c.execute(
            """
            UPDATE products
            SET sale_price=?,
                updated_at=?
            WHERE game_id=?
              AND paket_id=?
            """,
            (
                float(price),
                datetime.now().isoformat(),
                game_id,
                paket_id
            )
        )

        c.commit()
        c.close()

        # Admin belgilagan baza narxini barcha mijoz botlariga bir xil tarqatamiz.
        propagate_product_price(game_id, paket_id, price)

        await update.message.reply_text(
            f"✅ Baza narx o'zgartirildi: {price:,.0f} so'm\n"
            "🤖 Barcha mijoz botlariga yangilandi.",
            reply_markup=admin_kb(context)
        )

        context.user_data.clear()

        return True

    # ========================================================
    # CARD
    # ========================================================

    if state == "set_card":

        set_setting(
            "payment_card",
            text
        )

        context.user_data.clear()

        await update.message.reply_text(
            f"✅ Karta saqlandi:\n"
            f"{get_setting('payment_card')}",
            reply_markup=admin_kb(context)
        )

        return True

    # ========================================================
    # PROMO ADMIN
    # ========================================================

    if state == "promo_admin":

        parts = text.split()

        if len(parts) != 3:

            await update.message.reply_text(
                "Format: SALE10 10 100"
            )

            return True

        code = parts[0].upper()

        try:

            percent = float(parts[1])
            limit = int(parts[2])

        except Exception:

            await update.message.reply_text(
                "❌ Foiz va limit raqam bo'lsin."
            )

            return True

        if (
            percent <= 0
            or percent > 100
            or limit < 0
        ):

            await update.message.reply_text(
                "❌ Qiymatlar noto'g'ri."
            )

            return True

        c = conn()

        c.execute(
            """
            INSERT OR REPLACE INTO promo_codes
            (code,percent,max_uses,used,active)
            VALUES (?,?,?,0,1)
            """,
            (
                code,
                percent,
                limit
            )
        )

        c.commit()
        c.close()

        context.user_data.clear()

        await update.message.reply_text(
            f"✅ Promo yaratildi!\n"
            f"🎁 {code}\n"
            f"💸 {percent}%\n"
            f"🔢 Limit: {limit}",
            reply_markup=admin_kb(context)
        )

        return True

    # ========================================================
    # POST CONTENT
    # ========================================================

    if state == "post_content":

        context.user_data[
            "post_text"
        ] = text

        context.user_data[
            "admin_state"
        ] = "post_wait_media"

        await update.message.reply_text(
            "✅ Matn saqlandi.\n\n"
            "Endi rasm/GIF/video yuboring.\n"
            "Faqat matnli post bo'lsa MATN deb yozing."
        )

        return True

    # ========================================================
    # TEXT POST
    # ========================================================

    if (
        state == "post_wait_media"
        and
        text.upper() == "MATN"
    ):

        try:

            sent, failed = await send_channel_post(
                context,
                text=context.user_data.get("post_text", "")
            )

            context.user_data.clear()

            await update.message.reply_text(
                f"📣 Yuborish yakunlandi.\n\n✅ Yetkazildi: {sent}\n❌ Yuborilmadi: {failed}",
                reply_markup=admin_kb(context)
            )

        except Exception as e:

            await update.message.reply_text(
                f"❌ {e}"
            )

        return True

    return False


# ============================================================
# CHANNEL POST
# ============================================================

async def send_channel_post(
    context,
    text="",
    photo_id=None,
    animation_id=None,
    video_id=None
):
    """Admin postini kanalga emas, shu botdagi foydalanuvchilarning shaxsiy chatlariga yuboradi."""
    c = conn()
    try:
        rows = c.execute("SELECT user_id FROM users WHERE user_id IS NOT NULL").fetchall()
        user_ids = [int(row["user_id"]) for row in rows]
    finally:
        c.close()

    sent = 0
    failed = 0
    for user_id in user_ids:
        try:
            if photo_id:
                await context.bot.send_photo(chat_id=user_id, photo=photo_id, caption=text or None)
            elif animation_id:
                await context.bot.send_animation(chat_id=user_id, animation=animation_id, caption=text or None)
            elif video_id:
                await context.bot.send_video(chat_id=user_id, video=video_id, caption=text or None)
            else:
                await context.bot.send_message(chat_id=user_id, text=text)
            sent += 1
        except Exception as exc:
            failed += 1
            # Foydalanuvchi xabari yoki bot tokeni logga chiqarilmaydi.
            log.info("Broadcast yuborilmadi: user_id=%s, error_type=%s", user_id, type(exc).__name__)

    return sent, failed


async def admin_media_handler(
    update,
    context
):

    if update.effective_user.id != bot_admin_id(context):

        return

    if context.user_data.get(
        "admin_state"
    ) != "post_wait_media":

        return

    caption = context.user_data.get(
        "post_text",
        ""
    )

    try:

        if update.message.photo:

            sent, failed = await send_channel_post(
                context,
                text=caption,
                photo_id=update.message.photo[-1].file_id
            )

        elif update.message.animation:

            sent, failed = await send_channel_post(
                context,
                text=caption,
                animation_id=update.message.animation.file_id
            )

        elif update.message.video:

            sent, failed = await send_channel_post(
                context,
                text=caption,
                video_id=update.message.video.file_id
            )

        else:

            return

        context.user_data.clear()

        await update.message.reply_text(
            f"📣 Yuborish yakunlandi.\n\n✅ Yetkazildi: {sent}\n❌ Yuborilmadi: {failed}",
            reply_markup=admin_kb(context)
        )

    except Exception as e:

        await update.message.reply_text(
            f"❌ Post yuborilmadi: {e}"
        )


def refund_yupay_once(provider_order_id, user_id, amount, note="YuPay order refund"):
    """Provider order uchun mijoz balansini faqat bir marta qaytaradi."""
    c = main_conn()
    try:
        cur = c.execute(
            "INSERT OR IGNORE INTO provider_refunds(provider_order_id,user_id,amount,created_at) VALUES(?,?,?,?)",
            (str(provider_order_id), int(user_id), float(amount), datetime.now().isoformat())
        )
        inserted = int(getattr(cur, "rowcount", 0) or 0) > 0
        if inserted:
            c.execute("UPDATE users SET balance=balance+? WHERE user_id=?", (float(amount), int(user_id)))
            c.execute(
                "INSERT INTO balance_history(user_id,amount,type,note,created_at) VALUES(?,?,?,?,?)",
                (int(user_id), float(amount), "order_refund", str(note), datetime.now().isoformat())
            )
            result = True
        else:
            existing = c.execute("SELECT user_id FROM provider_refunds WHERE provider_order_id=?", (str(provider_order_id),)).fetchone()
            result = bool(existing and int(existing["user_id"]) == int(user_id))
        c.commit()
        return result
    except Exception:
        c.rollback()
        log.exception("YuPay qaytarimini yozishda xato: %s", provider_order_id)
        return False
    finally:
        c.close()


# ============================================================
# ORDER STATUS
# ============================================================

XATO_HOLATLAR = ("failed", "failure", "rejected", "cancelled", "canceled", "refunded")
OK_HOLATLAR = ("success", "completed", "complete", "done", "delivered")


def holat(status):
    st = str(status or "").lower()
    if st in OK_HOLATLAR:
        return "✅ Muvaffaqiyatli"
    if st in XATO_HOLATLAR:
        return "❌ Bekor qilindi"
    return "⏳ Kutilmoqda"


def bay2game_holati(reference):
    """Aniq javob bo'lmasa 'processing' qaytaradi: pul xato qaytarilmasin."""
    code, data = bay2game_request("/check_order", {"reference": str(reference)})
    if not 200 <= code < 300:
        return "processing"
    nested = data.get("data") if isinstance(data.get("data"), dict) else data
    order = nested.get("order") if isinstance(nested.get("order"), dict) else nested
    if order is data and str(order.get("reference") or "") != str(reference):
        return "processing"
    st = str(order.get("status") or "").lower()
    if st in OK_HOLATLAR:
        return "success"
    if st in XATO_HOLATLAR:
        return "failed"
    return "processing"


async def check_orders(context):
    set_request_db(context)
    c = conn()
    rows = c.execute(
        "SELECT * FROM orders WHERE LOWER(status) IN ('processing','pending','in_progress') "
        "ORDER BY updated_at ASC LIMIT 30"
    ).fetchall()
    c.close()

    for r in rows:
        try:
            ref = r["provider_order_id"] or r["playpay_order_id"]
            new_status, code = "processing", ""
            if ref and str(r["provider"] or "bay2game") == "yupay":
                _, data = await asyncio.to_thread(get_yupay_order, ref)
                if data.get("ok"):
                    st = str(data.get("status") or "").lower()
                    code = str(data.get("delivery_code") or "")
                    if st in XATO_HOLATLAR:
                        new_status = "failed"
                    elif st in OK_HOLATLAR and (str(r["service_type"] or "") != "gift_card" or code):
                        new_status = "success"
            elif ref:
                new_status = await asyncio.to_thread(bay2game_holati, ref)

            # Avval pul qaytariladi; yozilmasa keyingi tekshiruvda qayta uriniladi.
            if new_status == "failed" and not refund_yupay_once(
                    ref, int(r["user_id"]), Decimal(str(r["sale_price"] or 0)),
                    f"Buyurtma #{r['id']} bekor qilindi"):
                new_status = "processing"

            c = conn()
            c.execute("UPDATE orders SET status=?,updated_at=? WHERE id=?",
                      (new_status, datetime.now().isoformat(), r["id"]))
            c.commit()
            c.close()

            if new_status == "processing":
                continue
            msg = f"📦 Buyurtma #{r['id']} — {html.escape(str(r['product_name']))}\n📊 {holat(new_status)}"
            if new_status == "failed":
                msg += f"\n💰 {float(r['sale_price'] or 0):,.0f} so'm balansingizga qaytarildi."
            elif code:
                msg += f"\n\n🎁 Gift Card kodi:\n<code>{html.escape(code)}</code>"
            await context.bot.send_message(r["user_id"], msg, parse_mode="HTML")
        except Exception:
            log.exception("Buyurtma holatini tekshirishda xato")



import time

# ============================================================
# AVTO TO'LOV (Telethon userbot: HUMOcard / CardXabar)
# ============================================================
# Render Environment: API_ID, API_HASH, SESSION_STRING (+ requirements: telethon)
# Humo/Cardxabar xabarlari keladigan akkaunt sessiyasi bo'lishi shart.

AUTOPAY_API_ID = os.getenv("API_ID", "").strip()
AUTOPAY_API_HASH = os.getenv("API_HASH", "").strip()
AUTOPAY_SESSION = os.getenv("SESSION_STRING", "").strip()
AUTOPAY_MIN = 1000
AUTOPAY_MAX = 10_000_000
AUTOPAY_TTL_MIN = 15
AUTOPAY_BOT_KEYS = ("humo", "xabar", "uzcard")
AUTOPAY_LOCK = threading.Lock()
AUTOPAY_STATE = {"running": False, "error": "", "account": "", "last_msg": ""}


def ensure_autopay_schema():
    c = main_conn()
    try:
        c.execute("""
            CREATE TABLE IF NOT EXISTS auto_payment_log(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT DEFAULT '',
                amount REAL DEFAULT 0,
                payment_id INTEGER DEFAULT 0,
                user_id INTEGER DEFAULT 0,
                result TEXT DEFAULT '',
                note TEXT DEFAULT '',
                raw_text TEXT DEFAULT '',
                msg_key TEXT DEFAULT '',
                created_at TEXT
            )
        """)
        c.commit()
    finally:
        c.close()


def autopay_setting_on():
    c = main_conn()
    try:
        r = c.execute("SELECT value FROM settings WHERE key=?", ("autopay_enabled",)).fetchone()
        return (r["value"] if r else "1") != "0"
    finally:
        c.close()


def autopay_active(context):
    """Avto to'lov foydalanuvchiga ko'rsatiladimi (faqat asosiy bot, userbot ulangan, yoqilgan)."""
    try:
        if is_child_bot(context):
            return False
        return bool(AUTOPAY_STATE["running"]) and autopay_setting_on()
    except Exception:
        return False


def autopay_son_ol(s):
    s = s.replace("\u00a0", " ").replace(" ", "").strip()
    if not s:
        return None
    if "." in s and "," in s:
        if s.rfind(".") > s.rfind(","):
            s = s.replace(",", "")
        else:
            s = s.replace(".", "").replace(",", ".")
    elif "," in s:
        a, b = s.rsplit(",", 1)
        s = a.replace(",", "") + ("." + b if len(b) == 2 else b)
    elif "." in s:
        a, b = s.rsplit(".", 1)
        s = a.replace(".", "") + ("." + b if len(b) == 2 else b)
    try:
        return int(float(s))
    except ValueError:
        return None


def autopay_parse_amount(text):
    pats = [
        r"➕\s*([\d][\d\s\u00a0.,]*)",
        r"([\d][\d\s\u00a0.,]*)\s*(?:UZS|uzs|so['‘’`ʻ]?m|сум)",
    ]
    for p in pats:
        m = re.search(p, text)
        if m:
            v = autopay_son_ol(m.group(1))
            if v:
                return v
    return None


def autopay_is_income(text):
    t = text.lower()
    if "➖" in text:
        return False
    return any(b in t for b in ("➕", "пополн", "kirim", "tushum", "to'ldirish", "popolnenie"))


def autopay_log(c, source, amount, pid, uid, result, note, raw, msg_key=""):
    c.execute(
        "INSERT INTO auto_payment_log(source,amount,payment_id,user_id,result,note,raw_text,msg_key,created_at) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        (source, float(amount or 0), int(pid or 0), int(uid or 0), result, note,
         (raw or "")[:500], msg_key or "", datetime.now().isoformat()),
    )


def autopay_create(uid, base):
    """Noyob summali avto buyurtma yaratadi. (payment_id, summa) yoki None qaytaradi."""
    with AUTOPAY_LOCK:
        c = main_conn()
        try:
            now = datetime.now()
            cutoff = (now - timedelta(minutes=AUTOPAY_TTL_MIN)).isoformat()
            c.execute(
                "UPDATE payments SET status='auto_cancelled' "
                "WHERE user_id=? AND status='auto_pending' AND COALESCE(photo_id,'')=''",
                (int(uid),),
            )
            rows = c.execute(
                "SELECT requested_amount FROM payments WHERE status='auto_pending' AND created_at>=?",
                (cutoff,),
            ).fetchall()
            busy = {int(round(float(r[0] or 0))) for r in rows}
            amount = None
            for add in range(0, 100):
                if base + add not in busy:
                    amount = base + add
                    break
            if amount is None:
                c.rollback()
                return None
            cur = c.execute(
                "INSERT INTO payments (user_id, amount, requested_amount, approved_amount, photo_id, status, created_at) "
                "VALUES (?,?,?,?,?,?,?)",
                (int(uid), float(amount), float(amount), 0.0, "", "auto_pending", now.isoformat()),
            )
            pid = cur.lastrowid
            if pid is None:
                row = c.execute(
                    "SELECT id FROM payments WHERE user_id=? AND status='auto_pending' ORDER BY id DESC LIMIT 1",
                    (int(uid),),
                ).fetchone()
                pid = row["id"] if row else None
            c.commit()
            return (pid, amount) if pid else None
        except Exception:
            try:
                c.rollback()
            except Exception:
                pass
            log.exception("Avto buyurtma yaratishda xato")
            return None
        finally:
            c.close()


def autopay_process(amount, raw, source, msg_key):
    """Userbot xabaridan kelgan summa bo'yicha buyurtmani topadi va balansga qo'shadi."""
    with AUTOPAY_LOCK:
        c = main_conn()
        try:
            if msg_key:
                if c.execute("SELECT 1 FROM auto_payment_log WHERE msg_key=?", (msg_key,)).fetchone():
                    return None
            r = c.execute("SELECT value FROM settings WHERE key=?", ("autopay_enabled",)).fetchone()
            if r and r["value"] == "0":
                autopay_log(c, source, amount, 0, 0, "off", "Avto to'lov o'chirilgan", raw, msg_key)
                c.commit()
                return {"result": "off", "amount": amount}
            cutoff = (datetime.now() - timedelta(minutes=AUTOPAY_TTL_MIN)).isoformat()
            row = c.execute(
                "SELECT id, user_id FROM payments WHERE status='auto_pending' AND created_at>=? "
                "AND ABS(requested_amount-?)<0.5 ORDER BY id DESC LIMIT 1",
                (cutoff, float(amount)),
            ).fetchone()
            if not row:
                autopay_log(c, source, amount, 0, 0, "unmatched",
                            "Pul tushdi, lekin mos buyurtma topilmadi yoki muddati tugagan", raw, msg_key)
                c.commit()
                return {"result": "unmatched", "amount": amount}
            pid, uid = int(row["id"]), int(row["user_id"])
            now = datetime.now().isoformat()
            cur = c.execute(
                "UPDATE payments SET status='approved', approved_amount=?, approved_at=? "
                "WHERE id=? AND status='auto_pending'",
                (float(amount), now, pid),
            )
            if cur.rowcount != 1:
                c.rollback()
                c2 = main_conn()
                try:
                    autopay_log(c2, source, amount, pid, uid, "unmatched",
                                "Buyurtma bir vaqtda boshqa yo'l bilan ko'rib chiqilgan", raw, msg_key)
                    c2.commit()
                finally:
                    c2.close()
                return {"result": "unmatched", "amount": amount}
            c.execute("UPDATE users SET balance=balance+? WHERE user_id=?", (float(amount), uid))
            c.execute(
                "INSERT INTO balance_history(user_id,amount,type,note,created_at) VALUES(?,?,?,?,?)",
                (uid, float(amount), "deposit", f"Avto to'lov #{pid}", now),
            )
            autopay_log(c, source, amount, pid, uid, "success", "Avto qabul qilindi", raw, msg_key)
            c.commit()
            b = c.execute("SELECT balance FROM users WHERE user_id=?", (uid,)).fetchone()
            return {"result": "success", "amount": amount, "user_id": uid, "payment_id": pid,
                    "balance": float(b["balance"]) if b else 0.0}
        except Exception as e:
            try:
                c.rollback()
            except Exception:
                pass
            log.exception("Avto to'lovni qayta ishlashda xato")
            try:
                c2 = main_conn()
                autopay_log(c2, source, amount, 0, 0, "error", f"Xato: {str(e)[:150]}", raw, msg_key)
                c2.commit()
                c2.close()
            except Exception:
                pass
            return {"result": "error", "amount": amount}
        finally:
            c.close()


def autopay_expire_sync():
    with AUTOPAY_LOCK:
        c = main_conn()
        try:
            cutoff = (datetime.now() - timedelta(minutes=AUTOPAY_TTL_MIN)).isoformat()
            rows = c.execute(
                "SELECT id, user_id, requested_amount, COALESCE(photo_id,'') AS pid_photo "
                "FROM payments WHERE status='auto_pending' AND created_at<?",
                (cutoff,),
            ).fetchall()
            for r in rows:
                if r["pid_photo"]:
                    # chek yuborilgan: admin qo'lda ko'radi
                    c.execute("UPDATE payments SET status='pending' WHERE id=? AND status='auto_pending'", (r["id"],))
                    continue
                cur = c.execute(
                    "UPDATE payments SET status='auto_expired' WHERE id=? AND status='auto_pending'", (r["id"],)
                )
                if cur.rowcount == 1:
                    autopay_log(c, "", r["requested_amount"], r["id"], r["user_id"], "expired",
                                "Buyurtma muddati tugadi, to'lov tushmadi", "")
            c.commit()
        except Exception:
            try:
                c.rollback()
            except Exception:
                pass
            log.exception("Avto buyurtmalarni tozalashda xato")
        finally:
            c.close()


async def autopay_expire_job(context):
    await asyncio.to_thread(autopay_expire_sync)


def _tg_send_sync(chat_id, text):
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=20,
        )
    except Exception:
        log.exception("Avto to'lov xabarini yuborishda xato")


async def _autopay_run():
    from telethon import TelegramClient, events
    from telethon.sessions import StringSession

    client = TelegramClient(StringSession(AUTOPAY_SESSION), int(AUTOPAY_API_ID), AUTOPAY_API_HASH)
    await client.connect()
    if not await client.is_user_authorized():
        AUTOPAY_STATE["running"] = False
        AUTOPAY_STATE["error"] = "SESSION_STRING yaroqsiz yoki bekor qilingan"
        log.error("Avto to'lov: SESSION_STRING yaroqsiz. gen_session.py bilan yangisini oling.")
        await client.disconnect()
        return False

    me = await client.get_me()
    AUTOPAY_STATE.update({"running": True, "error": "", "account": f"{me.first_name} ({me.id})"})
    log.info("Avto to'lov userbot ishga tushdi: %s", AUTOPAY_STATE["account"])

    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
    async def on_msg(event):
        try:
            sender = await event.get_sender()
            uname = (getattr(sender, "username", "") or "").lower()
            if not getattr(sender, "bot", False) or not any(k in uname for k in AUTOPAY_BOT_KEYS):
                return
            text = event.raw_text or ""
            if not autopay_is_income(text):
                return
            amount = autopay_parse_amount(text)
            AUTOPAY_STATE["last_msg"] = datetime.now().strftime("%d.%m %H:%M")
            log.info("Avto to'lov xabari: @%s summa=%s", uname, amount)
            if not amount:
                return
            res = await asyncio.to_thread(
                autopay_process, amount, text, uname, f"{event.chat_id}:{event.id}"
            )
            if not res:
                return
            if res["result"] == "success":
                await asyncio.to_thread(
                    _tg_send_sync, res["user_id"],
                    f"✅ To'lovingiz qabul qilindi!\n💰 Summa: {res['amount']:,.0f} so'm\n"
                    f"💼 Balansingiz: {res['balance']:,.0f} so'm",
                )
                if ADMIN_ID:
                    await asyncio.to_thread(
                        _tg_send_sync, ADMIN_ID,
                        f"🤖 Avto to'lov ✅\n👤 User: {res['user_id']}\n💰 {res['amount']:,.0f} so'm\n"
                        f"🧾 To'lov #{res['payment_id']}",
                    )
            elif res["result"] in ("unmatched", "error") and ADMIN_ID:
                await asyncio.to_thread(
                    _tg_send_sync, ADMIN_ID,
                    f"🤖 Avto to'lov ❌\n💰 {res['amount']:,.0f} so'm tushdi, lekin buyurtma topilmadi.\n"
                    "Admin panel → 🤖 Avto to'lov → ❌ Muvaffaqiyatsiz bo'limini ko'ring.",
                )
        except Exception:
            log.exception("Avto to'lov xabarini o'qishda xato")

    await client.run_until_disconnected()
    AUTOPAY_STATE["running"] = False
    return True


def _autopay_thread():
    while True:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            ok = loop.run_until_complete(_autopay_run())
            if ok is False:
                return  # sessiya yaroqsiz: qayta urinish befoyda
        except Exception as e:
            AUTOPAY_STATE["running"] = False
            AUTOPAY_STATE["error"] = f"{type(e).__name__}: {str(e)[:120]}"
            log.exception("Avto to'lov userbot xatosi, 30 soniyadan keyin qayta uriniladi")
        finally:
            try:
                loop.close()
            except Exception:
                pass
        time.sleep(30)


def start_autopay():
    if not (AUTOPAY_API_ID and AUTOPAY_API_HASH and AUTOPAY_SESSION):
        AUTOPAY_STATE["error"] = "API_ID / API_HASH / SESSION_STRING Environment'da yo'q"
        log.warning("Avto to'lov o'chiq: %s", AUTOPAY_STATE["error"])
        return
    try:
        import telethon  # noqa: F401
    except ImportError:
        AUTOPAY_STATE["error"] = "telethon o'rnatilmagan (requirements.txt ga telethon qo'shing)"
        log.warning("Avto to'lov o'chiq: %s", AUTOPAY_STATE["error"])
        return
    threading.Thread(target=_autopay_thread, daemon=True, name="autopay").start()


async def autopay_start_deposit(update, context, u, amount):
    """Avto rejimda noyob summa beradi. True = ishlandi."""
    if amount != amount.to_integral_value() or amount < AUTOPAY_MIN or amount > AUTOPAY_MAX:
        await update.message.reply_text(
            f"❌ Summa butun son bo'lishi va {AUTOPAY_MIN:,} dan {AUTOPAY_MAX:,} so'mgacha bo'lishi kerak."
        )
        return True
    base = int(amount)
    res = await asyncio.to_thread(autopay_create, u.id, base)
    if not res:
        await update.message.reply_text("❌ Hozir band, birozdan keyin qayta urinib ko'ring.")
        return True
    pid, final = res
    context.user_data.update({
        "state": "waiting_receipt",
        "deposit_amount": float(final),
        "auto_payment_id": int(pid),
    })
    card = get_setting("payment_card", PAYMENT_CARD)
    extra = ""
    if final != base:
        extra = f"\nℹ️ {base:,} so'm band bo'lgani uchun {final - base} so'm qo'shildi."
    await update.message.reply_text(
        "💳 To'lov kartasi:\n\n"
        f"`{card}`\n\n"
        f"💰 O'tkazing: *{final:,} so'm*{extra}\n\n"
        "⚠️ Aynan shu summani o'tkazing (tiyinigacha).\n"
        f"⏳ Buyurtma {AUTOPAY_TTL_MIN} daqiqa amal qiladi.\n"
        "🤖 To'lov avtomatik qabul qilinadi, chek yuborish shart emas.\n"
        "Avto ishlamasa, 📸 chekni shu yerga yuboring, admin tekshiradi.",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Bekor qilish", callback_data="cancel")]]),
    )
    return True


async def autopay_attach_receipt(update, context, u, auto_pid, photo_id):
    """Avto buyurtmaga chek biriktiradi. True = ishlandi (eski oqimga o'tmaydi)."""
    c = conn()
    try:
        row = c.execute("SELECT * FROM payments WHERE id=? AND user_id=?", (int(auto_pid), int(u.id))).fetchone()
        if not row:
            return False
        if row["status"] == "approved":
            context.user_data.clear()
            await update.message.reply_text("✅ To'lovingiz allaqachon avtomatik qabul qilingan.")
            return True
        if row["status"] != "auto_pending":
            return False
        cur = c.execute(
            "UPDATE payments SET photo_id=? WHERE id=? AND status='auto_pending'", (str(photo_id), int(auto_pid))
        )
        c.commit()
        if cur.rowcount != 1:
            context.user_data.clear()
            await update.message.reply_text("✅ To'lovingiz allaqachon qabul qilingan.")
            return True
    finally:
        c.close()

    await update.message.reply_text(
        "✅ Chek adminga yuborildi.\n"
        "Avto to'lov tushsa, balans darrov qo'shiladi. Aks holda admin tekshiradi."
    )
    kb = InlineKeyboardMarkup([[
        InlineKeyboardButton("✅ Qabul qilish", callback_data=f"payok:{auto_pid}"),
        InlineKeyboardButton("❌ Rad etish", callback_data=f"payno:{auto_pid}"),
    ]])
    await context.bot.send_photo(
        bot_admin_id(context),
        photo_id,
        caption=(
            f"💳 TO'LOV #{auto_pid} (🤖 avto kutilmoqda)\n\n"
            f"👤 User ID: {u.id}\n"
            f"👤 @{u.username or 'username yo‘q'}\n"
            f"💰 So'ralgan: {float(row['requested_amount']):,.0f} so'm\n"
            f"🕐 {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        ),
        reply_markup=kb,
    )
    context.user_data.clear()
    return True


async def autopay_admin(update, context):
    q = update.callback_query
    if q.from_user.id != ADMIN_ID or is_child_bot(context):
        try:
            await q.answer("Bu bo'lim faqat asosiy admin uchun.", show_alert=True)
        except Exception:
            pass
        return
    try:
        await q.answer()
    except Exception:
        pass
    d = q.data

    if d == "adm_autopay_toggle":
        set_setting("autopay_enabled", "0" if autopay_setting_on() else "1")
        d = "adm_autopay"

    if d in ("adm_autopay_ok", "adm_autopay_fail"):
        ok = d == "adm_autopay_ok"
        c = main_conn()
        try:
            if ok:
                rows = c.execute(
                    "SELECT * FROM auto_payment_log WHERE result='success' ORDER BY id DESC LIMIT 20"
                ).fetchall()
            else:
                rows = c.execute(
                    "SELECT * FROM auto_payment_log WHERE result<>'success' ORDER BY id DESC LIMIT 20"
                ).fetchall()
        finally:
            c.close()
        title = "✅ MUVAFFAQIYATLI AVTO TO'LOVLAR" if ok else "❌ MUVAFFAQIYATSIZ AVTO TO'LOVLAR"
        text = title + "\n\n"
        if not rows:
            text += "Hali yo'q."
        labels = {"unmatched": "Buyurtma topilmadi", "expired": "Muddati tugadi",
                  "off": "Avto o'chiq edi", "error": "Xato"}
        for r in rows:
            t = str(r["created_at"] or "")[:16].replace("T", " ")
            if ok:
                text += f"#{r['payment_id']} | User {r['user_id']}\n💰 {r['amount']:,.0f} so'm\n🕐 {t}\n\n"
            else:
                text += (
                    f"⚠️ {labels.get(r['result'], r['result'])}\n"
                    f"💰 {r['amount']:,.0f} so'm"
                    + (f" | User {r['user_id']}" if r["user_id"] else "")
                    + f"\n📝 {r['note']}\n🕐 {t}\n\n"
                )
        await q.message.reply_text(text[:4000])
        return

    # asosiy holat oynasi
    today = datetime.now().strftime("%Y-%m-%d")
    c = main_conn()
    try:
        def stat(since=""):
            rows = c.execute(
                "SELECT result, COUNT(*) AS n, COALESCE(SUM(amount),0) AS s FROM auto_payment_log "
                "WHERE created_at>=? GROUP BY result",
                (since,),
            ).fetchall()
            return {r["result"]: (int(r["n"]), float(r["s"])) for r in rows}
        st_today, st_all = stat(today), stat("")
    finally:
        c.close()

    def fmt_stat(st):
        ok_n, ok_s = st.get("success", (0, 0))
        bad_n = sum(n for k, (n, s) in st.items() if k != "success")
        return f"✅ {ok_n} ta ({ok_s:,.0f} so'm) | ❌ {bad_n} ta"

    on = autopay_setting_on()
    userbot = (
        f"🟢 Ulangan: {AUTOPAY_STATE['account']}" if AUTOPAY_STATE["running"]
        else f"🔴 Ulanmagan: {AUTOPAY_STATE['error'] or 'ishga tushmoqda...'}"
    )
    text = (
        "🤖 AVTO TO'LOV\n\n"
        f"Holati: {'🟢 Yoqilgan' if on else '🔴 O‘chirilgan'}\n"
        f"Userbot: {userbot}\n"
        f"Oxirgi xabar: {AUTOPAY_STATE['last_msg'] or '—'}\n\n"
        f"📅 Bugun: {fmt_stat(st_today)}\n"
        f"📊 Jami: {fmt_stat(st_all)}"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔴 O‘chirish" if on else "🟢 Yoqish", callback_data="adm_autopay_toggle")],
        [InlineKeyboardButton("✅ Muvaffaqiyatli", callback_data="adm_autopay_ok"),
         InlineKeyboardButton("❌ Muvaffaqiyatsiz", callback_data="adm_autopay_fail")],
        [InlineKeyboardButton("🔄 Yangilash", callback_data="adm_autopay")],
    ])
    await q.message.reply_text(text, reply_markup=kb)


# ============================================================
# RATING
# ============================================================

async def rating_callback(update, context):

    q = update.callback_query

    if q.from_user.id != bot_admin_id(context):

        return

    try:
        await q.answer()
    except Exception:
        pass

    period = q.data.split(":")[1]

    if period == "week":
        title, since = "1 HAFTALIK", (datetime.now() - timedelta(days=7)).isoformat()
    elif period == "month":
        title, since = "1 OYLIK", (datetime.now() - timedelta(days=30)).isoformat()
    else:
        title, since = "UMUMIY", ""

    # Reyting = haqiqiy sarflangan pul (balans tarixi). Qaytarilgan (refund) summalar ayiriladi.
    try:
        c = main_conn()
        try:
            rows = c.execute(
                """
                SELECT
                    user_id,
                    COALESCE(SUM(CASE WHEN type IN ('order_hold','purchase','order_refund','refund')
                                      THEN -amount ELSE 0 END), 0) AS spent,
                    COALESCE(SUM(CASE WHEN type IN ('order_hold','purchase')
                                      THEN 1 ELSE 0 END), 0) AS orders
                FROM balance_history
                WHERE created_at>=?
                GROUP BY user_id
                ORDER BY spent DESC
                LIMIT 20
                """,
                (since,)
            ).fetchall()

            result = []
            for r in rows:
                spent = float(r["spent"] or 0)
                if spent <= 0:
                    continue
                u = c.execute(
                    "SELECT username, first_name FROM users WHERE user_id=?",
                    (r["user_id"],)
                ).fetchone()
                result.append((r["user_id"], u, int(r["orders"] or 0), spent))
        finally:
            c.close()
    except Exception:
        log.exception("Reytingni hisoblashda xato")
        await q.message.reply_text("❌ Reytingni hisoblashda xatolik. Logni tekshiring.")
        return

    medals = ["🥇", "🥈", "🥉"]
    text = f"🏆 {title} REYTING\n(sarflangan pul bo'yicha)\n\n"

    for n, (uid, u, orders, spent) in enumerate(result, 1):
        name = (u["first_name"] if u else "") or "User"
        uname = (u["username"] if u else "") or "yo‘q"
        text += (
            f"{medals[n - 1] if n <= 3 else str(n) + '.'} {name} (@{uname})\n"
            f"🆔 {uid}\n"
            f"📦 Buyurtma: {orders}\n"
            f"💰 Sarflagan: {spent:,.0f} so'm\n\n"
        )

    if not result:
        text += "Hali ma'lumot yo'q."

    await q.message.reply_text(text[:4000])


# ============================================================
# ADMIN CALLBACK
# ============================================================

async def admin_callback(update, context):

    q = update.callback_query
    if q.from_user.id != bot_admin_id(context):

        return

    d = q.data

    platform_only_callbacks = {"adm_bay2game_rate", "adm_playpay_balance", "a_sync", "a_yupay_roblox_sync", "a_yupay_google_sync"}
    if d in platform_only_callbacks and (is_child_bot(context) or q.from_user.id != ADMIN_ID):
        await q.answer("Xatolik", show_alert=True)
        return

    if d.startswith("adm_wd_ok_") or d.startswith("adm_wd_no_"):
        if q.from_user.id != ADMIN_ID:
            return await q.message.reply_text("❌ Bu amal faqat platforma admini uchun.")
        try:
            request_id = int(d.rsplit("_", 1)[1])
        except (ValueError, IndexError):
            return await q.message.reply_text("❌ So'rov raqami noto'g'ri.")
        approve = d.startswith("adm_wd_ok_")
        c = main_conn()
        row = None
        try:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT * FROM withdrawals WHERE id=?", (request_id,)).fetchone()
            if not row or row["status"] != "pending":
                c.rollback()
                return await q.message.reply_text("ℹ️ Bu so'rov allaqachon ko'rib chiqilgan yoki topilmadi.")
            now = datetime.now().isoformat()
            new_status = "approved" if approve else "rejected"
            c.execute("UPDATE withdrawals SET status=?, decided_at=? WHERE id=? AND status='pending'", (new_status, now, request_id))
            if not approve:
                amount = float(row["amount"])
                c.execute("UPDATE users SET balance=balance+? WHERE user_id=?", (amount, row["user_id"]))
                c.execute(
                    "INSERT INTO balance_history(user_id,amount,type,note,created_at) VALUES(?,?,?,?,?)",
                    (row["user_id"], amount, "withdrawal_refund", f"Yechish so'rovi #{request_id} rad etildi", now),
                )
            c.commit()
        except Exception:
            c.rollback()
            log.exception("Yechish so'rovini ko'rib chiqishda xato")
            return await q.message.reply_text("❌ So'rovni yangilashda xatolik.")
        finally:
            c.close()
        result_text = (f"✅ #{request_id} so'rov to'langan deb belgilandi." if approve else f"❌ #{request_id} so'rov rad etildi, pul foydalanuvchi balansiga qaytarildi.")
        try:
            await context.bot.send_message(
                chat_id=row["user_id"],
                text=(
                    f"✅ Balans yechish so'rovingiz #{request_id} tasdiqlandi. Admin to'lovni amalga oshirgan bo'lishi kerak."
                    if approve else
                    f"❌ Balans yechish so'rovingiz #{request_id} rad etildi. {float(row['amount']):,.0f} so'm balansingizga qaytarildi."
                ),
            )
        except Exception:
            pass
        try:
            await q.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return await q.message.reply_text(result_text)

    if d == "adm_referral_bonus":
        context.user_data.clear()
        context.user_data["admin_state"] = "referral_bonus"
        await q.message.reply_text(
            "🔗 Referal bonusi sozlamasi\n\n"
            f"Hozirgi bonus: {get_setting('referral_bonus_uzs', '100')} so'm\n"
            "Har bir yangi taklif uchun bonus summasini yuboring.\n"
            "Masalan: 100"
        )

    elif d == "adm_addbalance":

        await admin_addbalance_start(
            update,
            context
        )

    elif d.startswith("adm_autopay"):

        await autopay_admin(
            update,
            context
        )

    elif d == "adm_payments":

        await admin_payments(
            update,
            context
        )

    elif d == "adm_stats":

        await admin_stats(
            update,
            context
        )

    elif d == "adm_rating":

        await q.message.reply_text(
            "🏆 Reytingni tanlang:",
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton(
                        "🏆 1 haftalik",
                        callback_data="rating:week"
                    )
                ],
                [
                    InlineKeyboardButton(
                        "🏆 1 oylik",
                        callback_data="rating:month"
                    )
                ],
                [
                    InlineKeyboardButton(
                        "🏆 Umumiy",
                        callback_data="rating:all"
                    )
                ]
            ])
        )

    elif d == "adm_users":

        await admin_users(
            update,
            context
        )

    elif d == "adm_orders":

        await admin_orders(
            update,
            context
        )

    elif d == "adm_prices":

        await admin_prices(
            update,
            context
        )


    elif d == "adm_markup_donat":
        await admin_markup_start(update, context, "donat")

    elif d == "adm_markup_sim":
        await admin_markup_start(update, context, "sim")

    elif d == "adm_markup_roblox":
        await admin_markup_start(update, context, "roblox")
    elif d == "adm_markup_google_play":
        await admin_markup_start(update, context, "google_play")

    elif d == "adm_stars_unit_price":
        if q.from_user.id != bot_admin_id(context):
            await q.answer("Siz admin emassiz.", show_alert=True)
            return
        current = Decimal(str(get_setting("stars_unit_price_uzs", "0") or "0"))
        context.user_data.clear()
        context.user_data["admin_state"] = "set_stars_unit_price"
        await q.message.reply_text(
            "⭐ 1 ta Telegram Stars narxi\n\n"
            f"Hozirgi narx: {current:,.0f} so'm\n\n"
            "Bitta Stars uchun yangi narxni so'mda yuboring.\n"
            "Misol: 200\n"
            "0 yuborsangiz, eski foizli ustama hisobiga qaytadi."
        )

    elif d == "adm_markup_stars":
        if q.from_user.id != bot_admin_id(context):
            await q.answer("Siz admin emassiz.", show_alert=True)
            return
        current = Decimal(str(get_setting("stars_unit_price_uzs", "0") or "0"))
        context.user_data.clear()
        context.user_data["admin_state"] = "set_stars_unit_price"
        await q.message.reply_text(
            "⭐ 1 ta Telegram Stars narxi\n\n"
            f"Hozirgi narx: {current:,.0f} so'm\n\n"
            "Bitta Stars uchun yangi narxni so'mda yuboring.\n"
            "Misol: 200\n"
            "0 yuborsangiz, avvalgi foizli hisoblashga qaytadi."
        )

    elif d == "adm_markup_premium":
        await admin_markup_start(update, context, "premium")

    elif d == "adm_promo":

        await admin_promo_start(
            update,
            context
        )

    elif d == "adm_card":

        await admin_card_start(
            update,
            context
        )

    elif d == "adm_post":

        await admin_post_start(
            update,
            context
        )


    # ========================================================
    # FAQAT ADMIN KATALOG YANGILAYDI
    # ========================================================

    elif d == "a_sync":
        progress = await q.message.reply_text("🔄 Katalog yangilanmoqda...\n⏳ API javobi kutilmoqda.")
        try:
            # API so'rovlari fon oqimida bajariladi; admin menyusi bloklanmaydi.
            ok, result = await asyncio.wait_for(asyncio.to_thread(sync_catalog), timeout=240)
            if ok:
                await asyncio.to_thread(sync_all_child_catalogs)
            final_text = f"{'✅' if ok else '❌'} {result}"
        except asyncio.TimeoutError:
            final_text = (
                "⏱ Katalog yangilanishi 4 daqiqada tugamadi.\n"
                "Saqlangan katalog o'zgartirilmagan bo'lishi mumkin. Render Logs'dagi "
                "oxirgi Bay2Game API xatosini yuboring."
            )
        except Exception as exc:
            log.exception("Admin katalog sync xatosi")
            final_text = f"❌ Katalog yangilashda xato: {str(exc)[:300]}"
        try:
            await progress.edit_text(final_text, reply_markup=admin_kb(context))
        except Exception:
            await q.message.reply_text(final_text, reply_markup=admin_kb(context))

    elif d == "a_yupay_google_sync":
        await q.message.reply_text("▶️ Google Play katalogi yangilanmoqda...")
        ok, result = await asyncio.to_thread(sync_yupay_google_play_catalog)
        if ok:
            sync_all_child_catalogs()
        await q.message.reply_text(
            f"{'✅' if ok else '❌'} {result}",
            reply_markup=admin_kb(context)
        )

    elif d == "a_yupay_roblox_sync":
        await q.message.reply_text("🎮 Roblox katalogi yangilanmoqda...")
        ok, result = await asyncio.to_thread(sync_yupay_roblox_catalog)
        if ok:
            sync_all_child_catalogs()
        await q.message.reply_text(
            f"{'✅' if ok else '❌'} {result}",
            reply_markup=admin_kb(context)
        )


# ============================================================
# CALLBACK ROUTER
# ============================================================

async def callback_router(update, context):

    set_request_db(context)
    q = update.callback_query
    if not await child_platform_access(update, context):
        return
    if q and q.from_user.id != int(bot_admin_id(context) or 0) and not await user_is_subscribed(context.bot, q.from_user.id):
        try:
            await q.answer("Avval @donuz01 kanaliga obuna bo'ling.", show_alert=True)
        except Exception:
            pass
        try:
            await q.message.reply_text("❗ Botdan foydalanish uchun @donuz01 kanaliga obuna bo'ling.", reply_markup=subscription_keyboard())
        except Exception:
            pass
        return

    try:
        await q.answer()
    except Exception:
        pass

    d = q.data

    # Foydalanuvchilar o'rtasida pul o'tkazish
    if d == "transfer_start":
        ensure_user(q.from_user)
        return await transfer_start(update, context)
    if d == "transfer_confirm":
        return await transfer_confirm(update, context)


    if d.startswith("rbcat:"):
        return await roblox_category(update, context, d.split(":", 1)[1])
    if d.startswith("gpcat:"):
        return await google_play_category(update, context, d.split(":", 1)[1])

    # Telegram Stars / Premium — faqat ikkita aniq xizmat tanlovi.
    if d == "telegram_services":
        return await bay2game_telegram_menu(update, context)
    if d == "b2tg_type_stars":
        return await bay2game_telegram_type(update, context, "stars")
    if d == "b2tg_type_premium":
        return await bay2game_telegram_type(update, context, "premium")
    if d.startswith("b2tg_page_"):
        parts = d.split("_")
        if len(parts) == 4 and parts[2] in ("stars", "premium"):
            return await bay2game_telegram_type(update, context, parts[2], int(parts[3]))
    if d == "b2tg_noprice":
        return await bay2game_telegram_no_price(update, context)
    if d.startswith("b2tg_game_"):
        return await bay2game_telegram_game(update, context, int(d.rsplit("_", 1)[1]))
    if d.startswith("b2tg_pkg_"):
        parts = d.split("_")
        return await bay2game_telegram_package(update, context, int(parts[2]), int(parts[3]))
    if d == "b2tg_confirm":
        return await bay2game_telegram_confirm(update, context)
    if d == "grand_mobile":
        return await grand_mobile(update, context)
    if d.startswith("grand:"):
        return await grand_package(update, context)
    if d == "grand_confirm":
        return await grand_confirm(update, context)

    if d == "back_home":
        context.user_data.clear()
        return await q.message.edit_text(
            "Assalomu alaykum! Donuz botiga xush kelibsiz.",
            reply_markup=main_menu()
        )

    ensure_user(
        q.from_user
    )

    try:

        if d == "games":

            await games(
                update,
                context
            )

        # Eski callback saqlangan.
        # Asosiy menyuda endi Balans tugmasi yo'q.
        elif d == "balance":

            await balance_cb(
                update,
                context
            )

        elif d == "deposit":

            await deposit(
                update,
                context
            )

        elif d == "referral":
            await referral_menu(update, context)

        elif d == "withdraw":
            await withdrawal_start(update, context)

        elif d == "orders":

            await orders_cb(
                update,
                context
            )

        elif d == "profile":

            await profile(
                update,
                context
            )

        elif d == "promo":

            await promo_cb(
                update,
                context
            )

        elif d.startswith("g:"):

            await game(
                update,
                context
            )

        elif d.startswith("o:"):

            await offer(
                update,
                context
            )

        elif d == "confirm":

            await confirm(
                update,
                context
            )

        elif d == "cancel":

            await cancel(
                update,
                context
            )

        elif (
            d.startswith("payok:")
            or
            d.startswith("payno:")
        ):

            await payment_action(
                update,
                context
            )

        elif d.startswith("rating:"):

            await rating_callback(
                update,
                context
            )

        elif d.startswith("price:"):

            await price_callback(
                update,
                context
            )

        elif (
            d.startswith("adm_")
            or
            d in ("a_sync", "a_yupay_roblox_sync", "a_yupay_google_sync")
        ):

            await admin_callback(
                update,
                context
            )

    except Exception as e:

        log.exception(
            "Callback xato"
        )

        try:

            await q.message.reply_text(
                f"❌ Xatolik:\n{e}"
            )

        except Exception:

            pass


# ============================================================
# MEDIA ROUTER
# ============================================================

async def media_router(update, context):

    set_request_db(context)
    if not await child_platform_access(update, context):
        return

    if update.effective_user.id == bot_admin_id(context):

        if (
            context.user_data.get(
                "admin_state"
            )
            ==
            "post_wait_media"
        ):

            await admin_media_handler(
                update,
                context
            )

            return

    if update.message.photo:

        await photo_handler(
            update,
            context
        )


# ============================================================
# TEXT ROUTER
# ============================================================

async def text_router(update, context):

    set_request_db(context)
    if not await child_platform_access(update, context):
        return

    user = update.effective_user
    if user is None:
        return
    if user.id != int(bot_admin_id(context) or 0) and not await user_is_subscribed(context.bot, user.id):
        if update.message:
            await update.message.reply_text("❗ Botdan foydalanish uchun @donuz01 kanaliga obuna bo'ling.", reply_markup=subscription_keyboard())
        return

    if user.id == bot_admin_id(context):

        handled = await admin_text_handler(
            update,
            context
        )

        if handled:

            return

    await text_handler(
        update,
        context
    )


# ============================================================
# CANCEL COMMAND
# ============================================================

async def cancel_command(update, context):

    set_request_db(context)
    context.user_data.clear()

    await update.message.reply_text(
        "❌ Bekor qilindi.",
        reply_markup=(
            admin_kb(context)
            if update.effective_user.id == ADMIN_ID
            else main_menu()
        )
    )


# ============================================================
# ERROR HANDLER
# ============================================================

async def error_handler(
    update,
    context
):

    log.exception(
        "Unhandled exception:",
        exc_info=context.error
    )


# ============================================================
# AVTOMATIK KURS VA KATALOG YANGILASH
# ============================================================

CATALOG_AUTO_SYNC_SECONDS = 5 * 60 * 60


def update_bay2game_exchange_rate():
    """O'zbekiston Markaziy bankining USD kursini olib DB sozlamasiga yozadi."""
    urls = (
        "https://cbu.uz/uz/arkhiv-kursov-valyut/json/USD/",
        "https://cbu.uz/uz/arkhiv-kursov-valyut/json/",
    )
    last_error = None
    for url in urls:
        try:
            response = requests.get(url, timeout=12, headers={"Accept": "application/json"})
            response.raise_for_status()
            payload = response.json()
            rows = payload if isinstance(payload, list) else payload.get("data", [])
            for item in rows:
                if str(item.get("Ccy") or item.get("code") or "").upper() == "USD":
                    raw = item.get("Rate") or item.get("rate")
                    rate = Decimal(str(raw).replace(",", "."))
                    if rate <= 0:
                        raise ValueError("CBU USD kursi noto'g'ri")
                    set_setting("bay2game_usd_uzs", str(rate))
                    log.info("CBU USD kursi yangilandi: %s UZS", rate)
                    return rate
            raise ValueError("CBU javobida USD kursi topilmadi")
        except Exception as exc:
            last_error = exc
            log.warning("CBU kursini olishda xato (%s): %s", url, exc)
    raise RuntimeError(f"USD kursi yangilanmadi: {last_error}")


def automatic_catalog_worker():
    """Bot ishlayotgan paytda kurs va Bay2Game katalogini davriy yangilaydi."""
    # Telegram polling va DB to'liq ishga tushishi uchun qisqa kutish.
    import time
    time.sleep(20)
    while True:
        ok = False
        try:
            try:
                update_bay2game_exchange_rate()
            except Exception:
                log.warning("Kurs yangilanmadi, oxirgi kurs ishlatiladi")
            ok, message = sync_catalog()
            if ok:
                log.info("AUTO CATALOG SYNC: %s", message)
                sync_all_child_catalogs()
            else:
                log.error("AUTO CATALOG SYNC bajarilmadi: %s", message)
        except Exception:
            log.exception("Avtomatik kurs/katalog yangilashda xato")
        time.sleep(CATALOG_AUTO_SYNC_SECONDS if ok else 600)


# ============================================================
# MAIN
# ============================================================

def main():

    # --------------------------------------------------------
    # RENDER PORT SERVER
    # --------------------------------------------------------

    health_thread = threading.Thread(
        target=start_health_server,
        daemon=True
    )

    health_thread.start()

    # --------------------------------------------------------
    # DATABASE
    # --------------------------------------------------------

    CURRENT_DB.set(MAIN_DB)
    init_db()
    ensure_external_schema()
    ensure_autopay_schema()
    sec_init()

    ensure_pubg()
    ensure_mobile_legends()
    ensure_mobile_legends_global_catalog()

    # Eski PlayPay katalogi Bay2Game product_code bo'lmagan holda sotuvga chiqmasin.
    # Bay2Game katalogi admin panelidagi "Katalog" tugmasi orqali yangilanadi.
    c = conn()
    try:
        c.execute("UPDATE products SET active=0 WHERE COALESCE(provider_product_code,'')='' AND COALESCE(provider,'bay2game')='bay2game'")
        c.execute("UPDATE games SET active=0 WHERE COALESCE(provider_game_code,'')='' AND COALESCE(provider,'bay2game')='bay2game'")
        c.commit()
    finally:
        c.close()

    # --------------------------------------------------------
    # ENV TEKSHIRISH
    # --------------------------------------------------------

    if not BOT_TOKEN:

        raise SystemExit(
            "❌ BOT_TOKEN Environment Variable yozilmagan."
        )

    if not ADMIN_ID:

        raise SystemExit(
            "❌ ADMIN_ID Environment Variable yozilmagan."
        )

    if not BAY2GAME_API_KEY:

        raise SystemExit(
            "❌ API kaliti Environment Variable orqali kiritilmagan."
        )

    if Fernet is None:
        raise SystemExit("❌ cryptography o'rnatilmagan. requirements.txt ga cryptography qo'shing.")

    # Bay2Game narxlari va CBU kursini avtomatik yangilash (har 30 daqiqada).
    threading.Thread(target=automatic_catalog_worker, daemon=True, name="bay2game-auto-sync").start()

    # Omonat muddatlarini fon rejimida tekshirish (har 30 soniyada).
    threading.Thread(target=omonat_worker, daemon=True, name="omonat-worker").start()

    # Avto to'lov userbot (HUMOcard / CardXabar)
    start_autopay()

    # --------------------------------------------------------
    # TELEGRAM APP
    # --------------------------------------------------------

    global MAIN_BOT_ID, MAIN_BOT_USERNAME
    app = build_application(BOT_TOKEN, child=False)
    # Main bot identity
    async def _register_main():
        global MAIN_BOT_ID, MAIN_BOT_USERNAME
        me = await app.bot.get_me()
        MAIN_BOT_ID = me.id
        MAIN_BOT_USERNAME = me.username or ""
    # run_polling will initialize later, so fetch identity through a short temp request
    import requests as _requests
    rr = _requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getMe", timeout=20)
    if not rr.ok or not rr.json().get("ok"):
        raise SystemExit("❌ BOT_TOKEN ishlamaydi.")
    me = rr.json()["result"]
    MAIN_BOT_ID = int(me["id"])
    MAIN_BOT_USERNAME = me.get("username", "")

    # Existing child bots are started by the job queue after polling starts.

    # --------------------------------------------------------
    # LOG
    # --------------------------------------------------------

    print(
        "=============================="
    )

    print(
        "       DONUZ BAY2GAME BOT"
    )

    print("[BOT] Telegram bot ishga tushmoqda")
    print("[WEB] HTTP health server / yo'lida tayyor")

    print(
        f"       HTTP PORT: {PORT}"
    )

    print(
        "       PUBG GAME ID: 141"
    )

    print(
        "       MOBILE LEGENDS ID: 54"
    )

    print(
        "       MARKUP: 0% | WEB API: ON"
    )

    print(
        "       CATALOG AUTO SYNC: EVERY 30 MINUTES"
    )

    print(
        "=============================="
    )

    # --------------------------------------------------------
    # TELEGRAM POLLING
    # --------------------------------------------------------

    app.run_polling(
        drop_pending_updates=True
    )


# ============================================================
# RUN
# ============================================================

# ============================================================
# TUZATISH: shu blokni bot faylida  if __name__ == "__main__":
# qatoridan TEPAGA to'liq joylang. Boshqa joyga tegmang.
# ============================================================

def _norm(v):
    return re.sub(r"[^a-z0-9]", "", str(v or "").lower())


def _ruxsat(game_id, name="", code=""):
    """Faqat PUBG Global, Free Fire Global, Roblox, Google Play (US)."""
    if int(game_id) in (PUBG_GAME_ID, ROBLOX_GAME_ID, GOOGLE_PLAY_GAME_ID):
        return True
    if "telegram" in _norm(name) or "telegram" in _norm(code):
        return True
    return "freefireglobal" in (_norm(name), _norm(code))


def telegram_narxlari():
    unit = Decimal(str(get_setting("stars_unit_price_uzs", "0") or "0"))
    stars = Decimal(str(get_setting("stars_markup_percent", "0") or "0"))
    premium = Decimal(str(get_setting("premium_markup_percent", "0") or "0"))
    c = conn()
    try:
        rows = c.execute(
            "SELECT game_id,paket_id,package_name,provider_product_code,api_price_uzs FROM products"
        ).fetchall()
        for r in rows:
            code = str(r["provider_product_code"] or "").upper()
            if not code.startswith("TELEGRAM_"):
                continue
            base = Decimal(str(r["api_price_uzs"] or 0))
            soni = telegram_stars_amount(code, r["package_name"])
            if soni and unit > 0:
                narx = unit * soni
            else:
                narx = base * (1 + (stars if soni else premium) / 100)
            c.execute("UPDATE products SET sale_price=? WHERE game_id=? AND paket_id=?",
                      (float(narx.quantize(Decimal("1"))), r["game_id"], r["paket_id"]))
        c.commit()
    finally:
        c.close()


_eski_admin_text = admin_text_handler

async def admin_text_handler(update, context):
    state = context.user_data.get("admin_state")
    handled = await _eski_admin_text(update, context)
    if state in ("markup_premium", "markup_stars"):
        telegram_narxlari()
    return handled


def faqat_ruxsat_etilganlar():
    telegram_narxlari()
    c = conn()
    try:
        rows = c.execute("SELECT game_id,name,provider_game_code FROM games").fetchall()
        for r in rows:
            if not _ruxsat(r["game_id"], r["name"], r["provider_game_code"]):
                c.execute("UPDATE games SET active=0 WHERE game_id=?", (r["game_id"],))
                c.execute("UPDATE products SET active=0 WHERE game_id=?", (r["game_id"],))
        # Roblox va Google Play faqat YuPay'dan
        c.execute(
            "UPDATE products SET active=0 WHERE game_id IN (?,?) AND COALESCE(provider,'bay2game')!='yupay'",
            (ROBLOX_GAME_ID, GOOGLE_PLAY_GAME_ID),
        )
        c.execute("UPDATE games SET name=? WHERE game_id=?", ("PUBG Mobile Global", PUBG_GAME_ID))
        c.execute("UPDATE games SET name=? WHERE game_id=?", ("Google Play Global", GOOGLE_PLAY_GAME_ID))
        c.commit()
    finally:
        c.close()


# ---------- 1. USTAMA 0 ga tushib qolmaydi ----------
def calc_sale_price(api_uzs):
    try:
        price = Decimal(str(api_uzs))
    except Exception:
        price = Decimal("0")
    c = main_conn()
    try:
        r = c.execute("SELECT value FROM settings WHERE key=?", ("donat_markup_percent",)).fetchone()
    finally:
        c.close()
    percent = Decimal(str(r["value"])) if r else Decimal("0")
    return max(Decimal("0"), price * (1 + percent / 100)).quantize(Decimal("1"))


# ---------- 2. Bay2Game'dan faqat PUBG va Free Fire ----------
_eski_get_games_api = get_games_api


def _bolim_kodi(cat):
    for k in ("game_code", "gameCode", "category_code", "categoryCode", "game_id",
              "category_id", "code", "slug", "id"):
        if cat.get(k) not in (None, ""):
            return str(cat[k]).strip()
    return ""


def _telegram_bolimlari(barchasi, nomidan):
    """Nomidan topilmasa, TELEGRAM_ paket kodi bor bo'limlarni qidiradi."""
    # Avval aniq game_code bilan so'raymiz: kategoriyalar ro'yxatida bo'lmasligi mumkin.
    topilgan, korilgan = [], set()
    nomzodlar = [{"game_code": k, "name": "Telegram"} for k in
                 ("telegram", "TELEGRAM", "Telegram", "telegram_stars", "telegram_premium")]
    for cat in nomzodlar + list(nomidan):
        _, data = bay2game_request("/products", {"game_code": _bolim_kodi(cat)})
        matn = json.dumps(data, default=str).upper()
        kodlar = set(re.findall(r"TELEGRAM_(?:\d+_STARS|PREMIUM_\d+_MONTHS?)", matn))
        if kodlar - korilgan:
            korilgan |= kodlar
            topilgan.append(cat)
    if not topilgan:
        for cat in barchasi:
            kod = _bolim_kodi(cat)
            matn = _norm(json.dumps(cat, ensure_ascii=False, default=str))
            if not kod or any(x in matn for x in ("pubg", "freefire", "roblox", "googleplay")):
                continue
            _, data = bay2game_request("/products", {"game_code": kod})
            if "TELEGRAM_" in json.dumps(data, default=str).upper():
                topilgan.append(cat)
    if not topilgan:
        log.warning("Telegram Stars/Premium bo'limi topilmadi. Bay2Game bo'limlari: %s",
                    ", ".join(_bolim_kodi(c) for c in barchasi)[:1500])
    natija = []
    for cat in topilgan:
        nom = str(cat.get("name") or cat.get("game_name") or cat.get("title") or _bolim_kodi(cat))
        if "telegram" not in nom.lower():
            nom = "Telegram " + nom
        natija.append(dict(cat, name=nom))
    return natija


def get_games_api():
    pubg, freefire, telegram = [], [], []
    barchasi = _eski_get_games_api() or []
    for cat in barchasi:
        matn = _norm(" ".join(str(cat.get(k) or "") for k in (
            "game_code", "gameCode", "category_code", "code", "slug",
            "name", "game_name", "category_name", "title")))
        if "pubgm" in matn or "pubgmobile" in matn:
            pubg.append(cat)
        elif "telegram" in matn:
            telegram.append(cat)
        elif "freefire" in matn:
            freefire.append((("global" not in matn), len(freefire), cat))
    natija = _telegram_bolimlari(barchasi, telegram)
    if pubg:
        eng = min(enumerate(pubg), key=lambda x: (
            "global" not in _norm(_bolim_kodi(x[1])),
            _norm(_bolim_kodi(x[1])) not in ("pubgmobile", "pubgm"), x[0]))[1]
        natija.append(dict(eng, name="PUBG Mobile", region="", server="", version=""))
    glob = [c for global_emas, _, c in sorted(freefire, key=lambda x: x[:2]) if not global_emas]
    if not glob:
        _, data = bay2game_request("/products", {"game_code": "freefire_global"})
        if data.get("ok") and data.get("products"):
            glob = [{"game_code": "freefire_global", "game_fields": ["userid"]}]
    if glob:
        natija.append(dict(glob[0], name="Free Fire Global"))
    return natija


# ---------- Google Play: faqat US, nomi "Google Play Global" ----------
_eski_gp_sync = sync_yupay_google_play_catalog

def sync_yupay_google_play_catalog():
    ok, msg = _eski_gp_sync()
    if not ok:
        return ok, msg
    us = re.compile(r"(?<![a-z])(us|usa)(?![a-z])|united states|сша|🇺🇸")
    topildi, bolimlar = 0, set()
    c = conn()
    try:
        rows = c.execute(
            "SELECT paket_id,game_name,package_name FROM products "
            "WHERE game_id=? AND provider='yupay' AND active=1", (GOOGLE_PLAY_GAME_ID,)
        ).fetchall()
        for r in rows:
            bolimlar.add(str(r["game_name"]))
            if us.search(f"{r['game_name']} {r['package_name']}".lower()):
                c.execute("UPDATE products SET game_name=? WHERE game_id=? AND paket_id=?",
                          ("Google Play Global", GOOGLE_PLAY_GAME_ID, r["paket_id"]))
                topildi += 1
            else:
                c.execute("UPDATE products SET active=0 WHERE game_id=? AND paket_id=?",
                          (GOOGLE_PLAY_GAME_ID, r["paket_id"]))
        c.execute("UPDATE games SET name=? WHERE game_id=?", ("Google Play Global", GOOGLE_PLAY_GAME_ID))
        c.commit()
    finally:
        c.close()
    if not topildi:
        return False, "Google Play US topilmadi. YuPay bo'limlari: " + ", ".join(sorted(bolimlar))[:700]
    return True, f"Google Play Global yangilandi: {topildi} ta paket."


# ---------- 3. Har yangilanishda YuPay ham yangilanadi ----------
_eski_sync_catalog = sync_catalog

def sync_catalog():
    xabarlar, holatlar = [], []
    boshlandi = datetime.now().isoformat()
    for fn in (_eski_sync_catalog, sync_yupay_roblox_catalog, sync_yupay_google_play_catalog):
        try:
            ok, msg = fn()
        except Exception as exc:
            log.exception("Katalog yangilash xatosi")
            ok, msg = False, str(exc)
        holatlar.append(ok)
        xabarlar.append(msg)
    if holatlar[0]:
        c = conn()
        try:
            c.execute("UPDATE games SET active=0 WHERE COALESCE(provider,'bay2game')='bay2game' "
                      "AND COALESCE(updated_at,'')<?", (boshlandi,))
            c.commit()
        finally:
            c.close()
    faqat_ruxsat_etilganlar()
    return any(holatlar), "\n".join(xabarlar)


_eski_mlbb_global = ensure_mobile_legends_global_catalog

def ensure_mobile_legends_global_catalog():
    _eski_mlbb_global()
    faqat_ruxsat_etilganlar()   # bot yonganda ham ishlaydi


# ---------- 4. Boshqa o'yinlarni sotib bo'lmaydi ----------
_eski_api_post = api_post

def api_post(path, body):
    if path == "/order":
        gid = int(body.get("game_id") or 0)
        c = conn()
        try:
            g = c.execute("SELECT name,provider_game_code FROM games WHERE game_id=?", (gid,)).fetchone()
        finally:
            c.close()
        if (gid in (ROBLOX_GAME_ID, GOOGLE_PLAY_GAME_ID) or not g
                or not _ruxsat(gid, g["name"], g["provider_game_code"])):
            return 400, {"ok": False, "error": "Bu mahsulot bu yo'l orqali sotilmaydi."}
    return _eski_api_post(path, body)


GRAND_MOBILE_PRICES.clear()

_eski_web_catalog = web_catalog

def web_catalog():
    # Saytda Roblox/Google Play yo'q: ular faqat bot orqali (YuPay)
    return [g for g in _eski_web_catalog()
            if g["game_id"] not in (GRAND_MOBILE_GAME_ID, ROBLOX_GAME_ID, GOOGLE_PLAY_GAME_ID)
            and _ruxsat(g["game_id"], g["name"])]


_eski_web_create_order = web_create_order

def web_create_order(payload, user_id):
    if str(payload.get("game_id")) in (str(ROBLOX_GAME_ID), str(GOOGLE_PLAY_GAME_ID)):
        return {"ok": False, "error": "Roblox va Google Play faqat bot orqali sotiladi."}
    return _eski_web_create_order(payload, user_id)


_eski_main_menu = main_menu

def main_menu():
    return InlineKeyboardMarkup([
        row for row in _eski_main_menu().inline_keyboard
        if row[0].callback_data not in ("grand_mobile", "withdraw")
    ])


async def _yopiq(update, context, *args):
    context.user_data.clear()
    await update.callback_query.message.reply_text("❌ Bu xizmat mavjud emas.", reply_markup=main_menu())


grand_mobile = grand_package = grand_confirm = _yopiq


# ---------- Balans yechish olib tashlandi ----------
withdrawal_start = _yopiq


async def handle_withdrawal_text(update, context, state, text):
    context.user_data.clear()
    await update.message.reply_text("❌ Bu xizmat mavjud emas.", reply_markup=main_menu())
    return True


# ---------- So'rov cheklovi: 1 minutda 50 ta ----------
LIMIT_SONI, LIMIT_VAQT = 50, 60
_sorovlar, _limit_lock = {}, threading.Lock()


def limit_oshdi(kalit):
    now = time.monotonic()
    with _limit_lock:
        if len(_sorovlar) > 10000:
            for k in [k for k, v in _sorovlar.items() if now - v[-1] >= LIMIT_VAQT]:
                del _sorovlar[k]
        q = [t for t in _sorovlar.get(kalit, []) if now - t < LIMIT_VAQT]
        oshdi = len(q) >= LIMIT_SONI
        if not oshdi:
            q.append(now)
        _sorovlar[kalit] = q
    return oshdi


def _cheklangan(handler):
    async def ichki(update, context):
        u = update.effective_user
        if u and u.id != int(bot_admin_id(context) or 0) and limit_oshdi((context.bot.id, u.id)):
            if update.callback_query:
                await update.callback_query.answer(
                    "⏳ Juda ko'p so'rov. 1 daqiqa kuting.", show_alert=True)
            return
        return await handler(update, context)
    return ichki


start, admin_command, cancel_command, subscription_check_callback, callback_router, text_router, media_router = map(
    _cheklangan, (start, admin_command, cancel_command, subscription_check_callback,
                  callback_router, text_router, media_router))

# Sayt: har bir IP uchun
_eski_parse_request = WebAPIHandler.parse_request


def _parse_request_limit(self):
    if not _eski_parse_request(self):
        return False
    if self.path not in ("/", "/health") and limit_oshdi(("ip", _sec_client_ip(self))):
        self.send_response(429)
        self.send_header("Retry-After", "60")
        self.send_header("Content-Length", "0")
        self.send_header("Connection", "close")
        self._cors()
        self.end_headers()
        self.close_connection = True
        return False
    return True


WebAPIHandler.parse_request = _parse_request_limit


# ---------- /tg: Telegram Stars/Premium tekshiruvi (faqat admin) ----------
def _tg_hisobot():
    qatorlar = []
    for kod in ("telegram", "TELEGRAM", "Telegram", None):
        status, data = bay2game_request("/products", {"game_code": kod} if kod else None)
        matn = json.dumps(data, ensure_ascii=False, default=str)
        topildi = re.findall(r"TELEGRAM_\w+", matn, re.I)
        xato = "" if topildi else str(data.get("error") or data.get("message") or matn)[:200]
        qatorlar.append(f"{kod or 'kodsiz'}: HTTP {status}, {len(set(topildi))} ta kod {topildi[:3]} {xato}")
    bolimlar = [_bolim_kodi(c) for c in _eski_get_games_api() or []]
    qatorlar.append("Bo'limlar: " + ", ".join(bolimlar)[:1500])
    ok, xabar = sync_catalog()
    qatorlar.append(f"Yangilash: {ok}\n{xabar[:600]}")
    c = conn()
    try:
        n = c.execute("SELECT COUNT(*) FROM products WHERE active=1 AND "
                      "UPPER(provider_product_code) LIKE ?", ("TELEGRAM%",)).fetchone()[0]
    finally:
        c.close()
    qatorlar.append(f"Bazadagi faol Telegram paketlari: {n}")
    matn = "\n\n".join(qatorlar)
    return matn.replace(BAY2GAME_API_KEY, "***") if BAY2GAME_API_KEY else matn


async def tg_tekshir(update, context):
    set_request_db(context)
    if is_child_bot(context) or update.effective_user.id != ADMIN_ID:
        return
    await update.message.reply_text("🔎 Tekshirilmoqda, 1-3 daqiqa kuting...")
    try:
        matn = await asyncio.to_thread(_tg_hisobot)
    except Exception as exc:
        log.exception("/tg xatosi")
        matn = f"❌ Tekshiruv xatosi: {type(exc).__name__}"
    await update.message.reply_text(matn[:4000])


_eski_build_application = build_application


def build_application(token, child=False):
    app = _eski_build_application(token, child)
    app.add_handler(CommandHandler("tg", tg_tekshir))
    return app


# ---------- Eski "orders" jadvali (bot_id uuid) ----------
_eski_ensure_schema = ensure_external_schema


def ensure_external_schema():
    if DATABASE_URL and active_db() == MAIN_DB:
        c = conn()
        try:
            r = c.execute(
                "SELECT data_type FROM information_schema.columns WHERE table_schema='public' "
                "AND table_name='orders' AND column_name='bot_id'"
            ).fetchone()
            if r and r["data_type"] == "uuid":
                # O'chirilmaydi: eski jadval nomi o'zgaradi, yangisi yaratiladi.
                c.execute("ALTER TABLE orders RENAME TO orders_eski_" + datetime.now().strftime("%Y%m%d%H%M%S"))
                c.execute(
                    "CREATE TABLE orders(id INTEGER PRIMARY KEY AUTOINCREMENT, "
                    "bot_id INTEGER NOT NULL DEFAULT 0, user_id INTEGER, playpay_order_id TEXT, "
                    "game_id INTEGER, paket_id INTEGER, product_name TEXT, player_id TEXT, "
                    "fields_json TEXT, cost_usd REAL DEFAULT 0, charged_usd REAL DEFAULT 0, "
                    "sale_price REAL DEFAULT 0, status TEXT, created_at TEXT, updated_at TEXT, "
                    "notified TEXT DEFAULT '0')"
                )
                c.execute("ALTER TABLE orders ENABLE ROW LEVEL SECURITY")
                c.commit()
                log.info("orders jadvali yangidan yaratildi")
        finally:
            c.close()
    _eski_ensure_schema()


# ---------- /kurs 12500: cbu.uz ulanmasa qo'lda kiritish (faqat admin) ----------
async def kurs_buyrugi(update, context):
    set_request_db(context)
    if is_child_bot(context) or update.effective_user.id != ADMIN_ID:
        return
    try:
        rate = Decimal(context.args[0].replace(",", "."))
        if not 8000 <= rate <= 30000:
            raise ValueError
    except Exception:
        await update.message.reply_text(
            f"Hozirgi kurs: {get_bay2game_usd_uzs()} so'm\nO'zgartirish: /kurs 12500")
        return
    set_setting("bay2game_usd_uzs", str(rate))
    await update.message.reply_text(f"✅ Kurs: {rate} so'm. Narxlar yangilanmoqda...")
    ok, xabar = await asyncio.to_thread(sync_catalog)
    if ok:
        await asyncio.to_thread(sync_all_child_catalogs)
    await update.message.reply_text(f"{'✅' if ok else '❌'} {xabar[:1500]}")


_build_oldingi = build_application


def build_application(token, child=False):
    app = _build_oldingi(token, child)
    app.add_handler(CommandHandler("kurs", kurs_buyrugi))
    return app


# ---------- Dollar kursi: cbu.uz ulanmasa zaxira manba ----------
# Zaxira kurs: https://www.exchangerate-api.com (open.er-api.com)
_eski_kurs = update_bay2game_exchange_rate


def update_bay2game_exchange_rate():
    try:
        return _eski_kurs()
    except Exception as exc:
        log.warning("cbu.uz ishlamadi, zaxira kurs olinadi: %s", exc)
    r = requests.get("https://open.er-api.com/v6/latest/USD", timeout=15)
    r.raise_for_status()
    rate = Decimal(str(r.json()["rates"]["UZS"]))
    if not 8000 <= rate <= 30000:
        raise ValueError(f"Shubhali kurs: {rate}")
    set_setting("bay2game_usd_uzs", str(rate))
    log.info("Zaxira manbadan USD kursi: %s UZS", rate)
    return rate


if __name__ == "__main__":

    main()
