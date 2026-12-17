"""
Zaxira Bot - Mebel ustaxonasi uchun mahsulot kirim/chiqim va qoldiq kuzatuv boti.

Mahsulot nomi har doim shu tartibda yoziladi: <model> <detal>
Masalan: "laura tumba", "vena shkaf". Bot birinchi so'zni model deb,
qolganini detal deb tushunadi va shunga qarab guruhlaydi.

Buyruqlar:
  /kirim <model> <detal> <miqdor>   - mahsulot keldi (zaxiraga qo'shiladi)
  /chiqim <model> <detal> <miqdor>  - mahsulot ketdi/sotildi (zaxiradan ayiriladi)
  /qoldiq                            - barcha mahsulotlar qoldig'ini ko'rsatadi
  /qoldiq <model> <detal>            - bitta mahsulot qoldig'ini ko'rsatadi
  /modellar                          - modellar ro'yxatini tugmalar bilan ko'rsatadi,
                                        bosilganda o'sha model bo'yicha barcha
                                        detallar va qoldig'ini chiqaradi
  /tarix <model> <detal> [soni]      - mahsulot bo'yicha oxirgi harakatlar tarixi
  /ochir <model> <detal>             - mahsulotni ro'yxatdan o'chiradi (ehtiyot bo'ling)
  /royxatga                          - bir nechta modelni bir martada ro'yxatga
                                        qo'shadi (miqdori 0 dan boshlanadi), format:
                                        /royxatga
                                        laura: shkaf, tumba, krovat, kamod, parta
                                        vena: shkaf, tumba, krovat, kamod, parta
  /yordam yoki /start                - yordam matni

Faqat egasi (OWNER_ID muhit o'zgaruvchisida ko'rsatilgan foydalanuvchi)
/kirim, /chiqim va /ochir buyruqlaridan foydalana oladi. Boshqa hamma
(butun jamoa) faqat /qoldiq, /modellar va /tarix orqali ko'rib turadi,
o'zgartira olmaydi. Agar OWNER_ID sozlanmagan bo'lsa, cheklov ishlamaydi
(hamma hamma narsani qila oladi).
"""

import logging
import asyncio
import json
import os
import re
import sqlite3
import uuid
from datetime import date, datetime, time, timedelta, timezone

from telegram import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    ReactionTypeEmoji,
    ReplyKeyboardMarkup,
    Update,
)
from telegram.error import BadRequest, NetworkError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    TypeHandler,
    filters,
)
from telegram import MessageEntity

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)
# httpx har so'rovni (URL ichida bot tokeni bilan) INFO darajasida logga yozadi - tokenni
# loglarda ochiq qoldirmaslik uchun faqat ogohlantirish va xatolarni qoldiramiz.
logging.getLogger("httpcore").setLevel(logging.WARNING)


class _QuietPolling(logging.Filter):
    """httpx loglarida oddiy (muvaffaqiyatli) getUpdates so'rovlarini yashiradi, qolganini
    (javob yuborish sendMessage va har qanday xato) ko'rsatadi."""

    def filter(self, record):
        try:
            msg = record.getMessage()
        except Exception:
            return True
        return not ("getUpdates" in msg and "200 OK" in msg)


logging.getLogger("httpx").addFilter(_QuietPolling())
logging.getLogger("httpx").setLevel(logging.INFO)


class _TokenRedactor(logging.Filter):
    """Loglarda bot tokenini (…/bot123:ABC…/) yashiradi - har ehtimolga qarshi."""

    _pat = re.compile(r"bot\d+:[A-Za-z0-9_\-]+")

    def filter(self, record):
        try:
            msg = record.getMessage()
        except Exception:
            return True
        if "bot" in msg and self._pat.search(msg):
            record.msg = self._pat.sub("bot<TOKEN>", msg)
            record.args = ()
        return True


for _h in logging.getLogger().handlers:
    _h.addFilter(_TokenRedactor())

# Tugmalar tez-tez bosilganda (masalan '+'/'-' hisoblagichda chegaraga yetganda),
# Telegram "xabar o'zgarmadi" degan zararsiz xatoni beradi. Buni butun bot bo'ylab
# jim o'tkazib yuboramiz, shunda foydalanuvchiga ham, egaga ham keraksiz xato
# xabarlari kelmaydi.
_original_edit_message_text = CallbackQuery.edit_message_text


async def _safe_edit_message_text(self, *args, **kwargs):
    try:
        return await _original_edit_message_text(self, *args, **kwargs)
    except BadRequest as e:
        if "Message is not modified" in str(e):
            return None
        raise


CallbackQuery.edit_message_text = _safe_edit_message_text

# Railway'da /data volume ulangan bo'lsa, baza o'sha doimiy papkada saqlanadi
# (shunda deploy/qayta ishga tushganda ma'lumot o'chib qolmaydi). Aks holda
# botning o'z papkasida saqlanadi (mahalliy sinov uchun yetarli).
DATA_DIR = os.environ.get("DATA_DIR", os.path.dirname(__file__)).strip()
DB_PATH = os.path.join(DATA_DIR, "zaxira.db")

_owner_id_raw = os.environ.get("OWNER_ID", "").strip()
OWNER_ID = int(_owner_id_raw) if _owner_id_raw.isdigit() else None

ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "").strip()
AI_MODEL = os.environ.get("AI_MODEL", "claude-haiku-5-5").strip()

_group_chat_id_raw = os.environ.get("GROUP_CHAT_ID", "").strip()
GROUP_CHAT_ID = int(_group_chat_id_raw) if _group_chat_id_raw.lstrip("-").isdigit() else None

_worker_chat_id_raw = os.environ.get("WORKER_CHAT_ID", "").strip()
WORKER_CHAT_ID = int(_worker_chat_id_raw) if _worker_chat_id_raw.lstrip("-").isdigit() else None

LOW_STOCK_THRESHOLD = 3
TASHKENT_TZ = timezone(timedelta(hours=5))


def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS products (
            name TEXT PRIMARY KEY COLLATE NOCASE,
            model TEXT NOT NULL COLLATE NOCASE DEFAULT '',
            item TEXT NOT NULL COLLATE NOCASE DEFAULT '',
            quantity INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS transactions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            product TEXT NOT NULL,
            change_type TEXT NOT NULL,  -- 'kirim' or 'chiqim'
            amount INTEGER NOT NULL,
            user_name TEXT,
            user_id INTEGER,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            guruh_id INTEGER,                   -- bitta seansda birga yaratilgan buyurtmalar guruhi
            model TEXT NOT NULL COLLATE NOCASE,
            item TEXT COLLATE NOCASE,          -- NULL bo'lsa - butun komplekt
            amount INTEGER NOT NULL,
            deadline TEXT NOT NULL,             -- ISO sana: YYYY-MM-DD
            deadline_display TEXT NOT NULL,     -- masalan '5 avgust'
            customer TEXT,
            status TEXT NOT NULL DEFAULT 'kutilmoqda',  -- yoki 'bajarildi'
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute("PRAGMA table_info(orders)")
    orders_columns = {row[1] for row in cur.fetchall()}
    if "guruh_id" not in orders_columns:
        cur.execute("ALTER TABLE orders ADD COLUMN guruh_id INTEGER")
        # Eski buyurtmalar - har biri o'zining alohida guruhi (o'z ID'si bilan).
        cur.execute("UPDATE orders SET guruh_id = id WHERE guruh_id IS NULL")
    if "mod_type" not in orders_columns:
        # NULL = oddiy qator, '+' = komplektga qo'shilgan qo'shimcha, '-' = komplektdan ayirilgan (berilmaydi)
        cur.execute("ALTER TABLE orders ADD COLUMN mod_type TEXT")
    if "bajarildi_at" not in orders_columns:
        # Buyurtma haqiqatda qachon 'topshirildi' deb belgilanganini saqlaydi (hisobot uchun).
        cur.execute("ALTER TABLE orders ADD COLUMN bajarildi_at TEXT")
    if "dastavka" not in orders_columns:
        # 1 = mijoz uyiga o'rnatib berish yo'q, faqat jo'natib yuboriladi (masalan viloyatga).
        # Bunday holda 'sotish' o'rniga 'dastavkanarxi' ishlatiladi, ishchiga yig'ish puli yozilmaydi.
        cur.execute("ALTER TABLE orders ADD COLUMN dastavka INTEGER NOT NULL DEFAULT 0")
    if "tashqi_raqam" not in orders_columns:
        # Mijoz/guruh tomonidan berilgan tashqi (o'z) buyurtma raqami - botning ichki
        # raqamidan alohida, faqat solishtirish/qidirish uchun.
        cur.execute("ALTER TABLE orders ADD COLUMN tashqi_raqam TEXT")
    if "izoh" not in orders_columns:
        # Buyurtmaga qo'lda yozilgan erkin izoh (masalan "krovat 110 lik, ruchkasi anta ruchkasidan")
        cur.execute("ALTER TABLE orders ADD COLUMN izoh TEXT")
    if "chiqdi_at" not in orders_columns:
        # Mebel ombordan chiqib ketgan vaqt ("📦 Ombordan chiqdi"). Bo'sh bo'lmasa, zaxira allaqachon
        # ayrilgan - "bajarildi" paytida qayta ayrilmaydi.
        cur.execute("ALTER TABLE orders ADD COLUMN chiqdi_at TEXT")
    for col in ("chala_izoh", "chala_at", "chala_bitdi_at"):
        if col not in orders_columns:
            # Topshirilgan, lekin ishi chala qolgan buyurtma (oyna, truba, rostlash...).
            cur.execute(f"ALTER TABLE orders ADD COLUMN {col} TEXT")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS komplekt_tarkibi (
            model TEXT NOT NULL COLLATE NOCASE,
            item TEXT NOT NULL COLLATE NOCASE,
            soni INTEGER NOT NULL,
            PRIMARY KEY (model, item)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS qoshimcha_detallar (
            model TEXT NOT NULL COLLATE NOCASE,  -- '' = barcha modellarga tegishli
            item TEXT NOT NULL COLLATE NOCASE,
            PRIMARY KEY (model, item)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS upakovka_tartibi (
            model TEXT NOT NULL COLLATE NOCASE,  -- '' = barcha modellarga tegishli (umumiy tartib)
            item TEXT NOT NULL COLLATE NOCASE,
            tartib_raqami INTEGER NOT NULL,
            PRIMARY KEY (model, item)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS xomashyo (
            name TEXT PRIMARY KEY COLLATE NOCASE,
            quantity INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS xomashyo_tarkibi (
            model TEXT NOT NULL COLLATE NOCASE,  -- '' = barcha modellarga tegishli
            item TEXT NOT NULL COLLATE NOCASE,
            xomashyo TEXT NOT NULL COLLATE NOCASE,
            miqdor INTEGER NOT NULL,
            PRIMARY KEY (model, item, xomashyo)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS narxlar (
            turi TEXT NOT NULL COLLATE NOCASE,     -- 'upakovka' yoki 'yigish'
            model TEXT NOT NULL COLLATE NOCASE DEFAULT '',  -- '' = barcha modellar uchun umumiy
            item TEXT NOT NULL COLLATE NOCASE,     -- detal nomi, yoki 'komplekt'
            rate INTEGER NOT NULL,
            PRIMARY KEY (turi, model, item)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS workers (
            name TEXT PRIMARY KEY COLLATE NOCASE,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS worker_accounts (
            telegram_id INTEGER PRIMARY KEY,
            worker_name TEXT NOT NULL COLLATE NOCASE,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute("PRAGMA table_info(worker_accounts)")
    if "kirim_huquqi" not in [r[1] for r in cur.fetchall()]:
        # 1 = kirim/upakovka qila oladi (avvalgi holat), 0 = faqat ko'rish va "bajarildi" belgilash
        cur.execute("ALTER TABLE worker_accounts ADD COLUMN kirim_huquqi INTEGER NOT NULL DEFAULT 1")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS work_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker TEXT NOT NULL COLLATE NOCASE,
            turi TEXT NOT NULL COLLATE NOCASE,  -- 'upakovka' yoki 'yigish'
            order_id INTEGER,
            model TEXT,
            item TEXT,
            amount INTEGER NOT NULL,
            rate INTEGER NOT NULL,
            total INTEGER NOT NULL,
            paid INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        )
        """
    )
    # Eski bazalarda 'turi' ustuni bo'lmasligi mumkin - qo'shib olamiz.
    cur.execute("PRAGMA table_info(work_log)")
    work_log_columns = {row[1] for row in cur.fetchall()}
    if "turi" not in work_log_columns:
        cur.execute("ALTER TABLE work_log ADD COLUMN turi TEXT NOT NULL COLLATE NOCASE DEFAULT 'yigish'")

    cur.execute("PRAGMA table_info(narxlar)")
    narxlar_columns = {row[1] for row in cur.fetchall()}
    if "turi" not in narxlar_columns:
        # Eski (turi'siz) narxlar jadvali bo'lsa, uni 'yigish' turi bilan qayta quramiz.
        cur.execute("ALTER TABLE narxlar RENAME TO narxlar_old")
        cur.execute(
            """
            CREATE TABLE narxlar (
                turi TEXT NOT NULL COLLATE NOCASE,
                model TEXT NOT NULL COLLATE NOCASE DEFAULT '',
                item TEXT NOT NULL COLLATE NOCASE,
                rate INTEGER NOT NULL,
                PRIMARY KEY (turi, model, item)
            )
            """
        )
        cur.execute(
            "INSERT INTO narxlar (turi, model, item, rate) SELECT 'yigish', '', item, rate FROM narxlar_old"
        )
        cur.execute("DROP TABLE narxlar_old")
    elif "model" not in narxlar_columns:
        # 'turi' bor, lekin 'model' yo'q - shuni qo'shib, mavjud narxlarni umumiy ('') deb belgilaymiz.
        cur.execute("ALTER TABLE narxlar RENAME TO narxlar_old")
        cur.execute(
            """
            CREATE TABLE narxlar (
                turi TEXT NOT NULL COLLATE NOCASE,
                model TEXT NOT NULL COLLATE NOCASE DEFAULT '',
                item TEXT NOT NULL COLLATE NOCASE,
                rate INTEGER NOT NULL,
                PRIMARY KEY (turi, model, item)
            )
            """
        )
        cur.execute(
            "INSERT INTO narxlar (turi, model, item, rate) SELECT turi, '', item, rate FROM narxlar_old"
        )
        cur.execute("DROP TABLE narxlar_old")

    # Boshlang'ich ishchilar (agar hali qo'shilmagan bo'lsa).
    for default_worker in ("Hojiakbar", "Abdulloh"):
        cur.execute(
            "INSERT OR IGNORE INTO workers (name, created_at) VALUES (?, ?)",
            (default_worker, datetime.now().isoformat(timespec="seconds")),
        )

    # Eski bazalarda 'model' va 'item' ustunlari bo'lmasligi mumkin - qo'shib olamiz.
    cur.execute("PRAGMA table_info(products)")
    existing_columns = {row[1] for row in cur.fetchall()}
    if "model" not in existing_columns:
        cur.execute("ALTER TABLE products ADD COLUMN model TEXT NOT NULL COLLATE NOCASE DEFAULT ''")
    if "item" not in existing_columns:
        cur.execute("ALTER TABLE products ADD COLUMN item TEXT NOT NULL COLLATE NOCASE DEFAULT ''")

    # Model/item bo'sh qolgan (eski) yozuvlarni 'name' asosida to'ldiramiz.
    cur.execute("SELECT name FROM products WHERE model = '' OR item = ''")
    for (name,) in cur.fetchall():
        model, item = split_model_item(name)
        cur.execute(
            "UPDATE products SET model = ?, item = ? WHERE name = ?",
            (model, item or name, name),
        )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS pending_group_orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            model TEXT,
            item TEXT,
            amount INTEGER,
            deadline TEXT,
            deadline_display TEXT,
            customer TEXT,
            raw_text TEXT,
            source_chat_id INTEGER,
            status TEXT NOT NULL DEFAULT 'kutilmoqda',
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute("PRAGMA table_info(mijoz_tolovlar)")
    _mt_cols = {r[1] for r in cur.fetchall()}
    if _mt_cols and "izoh" not in _mt_cols:
        cur.execute("ALTER TABLE mijoz_tolovlar ADD COLUMN izoh TEXT")
    cur.execute("PRAGMA table_info(pending_group_orders)")
    pending_columns = {row[1] for row in cur.fetchall()}
    if "entries_json" not in pending_columns:
        cur.execute("ALTER TABLE pending_group_orders ADD COLUMN entries_json TEXT")
    if "source_message_id" not in pending_columns:
        cur.execute("ALTER TABLE pending_group_orders ADD COLUMN source_message_id INTEGER")
    for col, coltype in (("tashqi_raqam", "TEXT"), ("izoh", "TEXT"), ("dastavka", "INTEGER"),
                         ("ai_json", "TEXT"), ("savol", "TEXT"), ("aksessuar_json", "TEXT")):
        if col not in pending_columns:
            cur.execute(f"ALTER TABLE pending_group_orders ADD COLUMN {col} {coltype}")

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS mijoz_tolovlar (
            guruh_id INTEGER PRIMARY KEY,
            customer TEXT NOT NULL,
            expected_value INTEGER NOT NULL,
            received_amount INTEGER NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS upakovkachilar (
            name TEXT PRIMARY KEY COLLATE NOCASE
        )
        """
    )
    # Spinkasi qoqilgan ("tayyor") krovatlar soni - har model va krovat turi (krovat/krovat110) uchun.
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS spinka_stock (
            model TEXT NOT NULL COLLATE NOCASE,
            item TEXT NOT NULL COLLATE NOCASE,
            quantity INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (model, item)
        )
        """
    )
    # Buyurtma bajarilganda spinkali sondan qancha ayirilgani (bekor qilinsa qaytarish uchun).
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS spinka_sarf (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id INTEGER NOT NULL,
            model TEXT NOT NULL,
            item TEXT NOT NULL,
            amount INTEGER NOT NULL
        )
        """
    )
    # Har bir spinka yozuvi qaysi krovat turiga (krovat/krovat110) tegishli ekani.
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS spinka_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            work_log_id INTEGER,
            model TEXT NOT NULL,
            item TEXT NOT NULL,
            amount INTEGER NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS kirim_kim (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            model TEXT NOT NULL COLLATE NOCASE,
            item TEXT NOT NULL COLLATE NOCASE,
            amount INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'kutilmoqda',  -- kutilmoqda / berildi / hechkim / bekor
            worker TEXT,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS xom_kutish (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            model TEXT NOT NULL COLLATE NOCASE,
            item TEXT NOT NULL COLLATE NOCASE,
            amount INTEGER NOT NULL,
            user_name TEXT,
            user_id INTEGER,
            status TEXT NOT NULL DEFAULT 'kutilmoqda',  -- kutilmoqda / tasdiqlandi / rad / bekor
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS avanslar (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker TEXT NOT NULL COLLATE NOCASE,
            amount INTEGER NOT NULL,
            settled INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        )
        """
    )
    # Ustanovchi qo'lidagi mijoz puli: 'olindi' (mijozdan), 'berdi' (egaga), 'maosh' (o'z maoshiga).
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS sanoq (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            model TEXT NOT NULL COLLATE NOCASE,
            item TEXT NOT NULL COLLATE NOCASE,
            kutilgan INTEGER NOT NULL,
            haqiqiy INTEGER,
            status TEXT NOT NULL DEFAULT 'kutilmoqda',  -- kutilmoqda/togri/farq/tuzatildi/qoldirildi
            guruh_id INTEGER,
            user_name TEXT,
            created_at TEXT NOT NULL,
            answered_at TEXT
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS kassa (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            worker TEXT NOT NULL COLLATE NOCASE,
            currency TEXT NOT NULL,
            amount INTEGER NOT NULL,
            turi TEXT NOT NULL,
            guruh_id INTEGER,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            confirmed_at TEXT
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS order_aksessuar (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            guruh_id INTEGER NOT NULL,
            nomi TEXT NOT NULL COLLATE NOCASE,
            soni INTEGER NOT NULL,
            narx INTEGER NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS butlovchi (
            nomi TEXT PRIMARY KEY,
            soni INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS butlovchi_qoida (
            model TEXT NOT NULL DEFAULT '',
            item TEXT NOT NULL,
            butlovchi TEXT NOT NULL,
            miqdor INTEGER NOT NULL,
            UNIQUE(model, item, butlovchi)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS butlovchi_harakat (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            nomi TEXT NOT NULL,
            soni INTEGER NOT NULL,
            turi TEXT NOT NULL,
            guruh_id INTEGER,
            user_name TEXT,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute("PRAGMA table_info(butlovchi)")
    if "min_soni" not in {r[1] for r in cur.fetchall()}:
        cur.execute("ALTER TABLE butlovchi ADD COLUMN min_soni INTEGER NOT NULL DEFAULT 10")
    cur.execute("SELECT value FROM settings WHERE key = 'butlovchi_seeded'")
    if cur.fetchone() is None:
        for it, nomi in [("krovat", "poddon 90"), ("krovat", "karkas 90"), ("krovat", "mexanizm"),
                         ("krovat110", "poddon 110"), ("krovat110", "karkas 110"), ("krovat110", "mexanizm")]:
            cur.execute(
                "INSERT OR IGNORE INTO butlovchi_qoida (model, item, butlovchi, miqdor) VALUES ('', ?, ?, 1)",
                (it, nomi),
            )
        cur.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('butlovchi_seeded', '1')")
    cur.execute("PRAGMA table_info(mijoz_tolovlar)")
    if "izoh" not in {r[1] for r in cur.fetchall()}:
        cur.execute("ALTER TABLE mijoz_tolovlar ADD COLUMN izoh TEXT")
    cur.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('kirimxabar', '[\"nodir\"]')")
    cur.execute("SELECT value FROM settings WHERE key = 'aksessuar_seeded'")
    if cur.fetchone() is None:
        cur.execute("INSERT OR IGNORE INTO narxlar (turi, model, item, rate) VALUES ('aksessuar', '', 'truba', 5)")
        cur.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('aksessuar_izoh:truba', ?)",
            ("shkafga veshilka trubasi (turuba, truba shkafga, veshilka, shtanga)",),
        )
        cur.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('aksessuar_seeded', '1')")

    # Viloyat chegirmalari ($): viloyatga ketsa sotish narxidan ayriladigan summa (bir marta yoziladi).
    cur.execute("SELECT value FROM settings WHERE key = 'viloyat_seeded'")
    if cur.fetchone() is None:
        for v_item, v_rate in (("komplekt", 30), ("shkaf", 9), ("shkaf4eshik", 12), ("krovat", 7),
                               ("krovat110", 7), ("kamod", 4), ("parta", 8), ("tumba", 2)):
            cur.execute(
                "INSERT OR IGNORE INTO narxlar (turi, model, item, rate) VALUES ('viloyat', '', ?, ?)",
                (v_item, v_rate),
            )
        cur.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('viloyat_seeded', '1')")

    conn.commit()
    conn.close()


def get_setting(key: str):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT value FROM settings WHERE key = ?", (key,))
    row = cur.fetchone()
    conn.close()
    return row[0] if row else None


def set_setting(key: str, value: str):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO settings (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )
    conn.commit()
    conn.close()


DEFAULT_EXCHANGE_RATE = 12700  # 1 dollar necha so'm (agar /kurs bilan sozlanmagan bo'lsa)


def fetch_cbu_usd_rate():
    """O'zbekiston Markaziy Bankining rasmiy saytidan joriy USD/UZS kursini oladi.
    Xato bo'lsa (internet yo'q, sayt javob bermasa) None qaytaradi."""
    import urllib.request
    try:
        req = urllib.request.Request(
            "https://cbu.uz/ru/arkhiv-kursov-valyut/json/USD/",
            headers={"User-Agent": "Mozilla/5.0"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        rate = float(data[0]["Rate"])
        return round(rate)
    except Exception:
        return None


def get_exchange_rate() -> int:
    raw = get_setting("kurs")
    if raw and raw.isdigit():
        return int(raw)
    return DEFAULT_EXCHANGE_RATE


def parse_money_amount(text: str):
    """Foydalanuvchi kiritgan summani ($ deb yoki so'm deb) tahlil qilib, doim
    DOLLARGA aylantirib qaytaradi. Masalan '4000000 som' yoki '4000000so\'m' ->
    kursga bo'linib $ ga aylantiriladi. Oddiy raqam (masalan '350') -> $ deb olinadi.
    Qaytaradi: (usd_amount, was_som: bool) yoki None (agar tushunarsiz bo'lsa)."""
    cleaned = text.strip().lower().replace(" ", "")
    som_markers = ["som", "so'm", "sum", "so\u2018m"]
    for marker in som_markers:
        if cleaned.endswith(marker):
            number_part = cleaned[: -len(marker)]
            if number_part.isdigit():
                som_amount = int(number_part)
                usd_amount = round(som_amount / get_exchange_rate())
                return usd_amount, True
            return None
    if cleaned.isdigit():
        return int(cleaned), False
    return None


def normalize_product_name(name: str) -> str:
    return name.strip().lower()


def split_model_item(product_display: str):
    """'laura tumba' -> ('laura', 'tumba'). Bitta so'z bo'lsa item bo'sh qoladi."""
    parts = product_display.strip().split(maxsplit=1)
    model = parts[0] if parts else ""
    item = parts[1] if len(parts) > 1 else ""
    return model.lower(), item.lower()


MONTH_NAMES = {
    "yanvar": 1,
    "fevral": 2,
    "mart": 3,
    "aprel": 4,
    "may": 5,
    "iyun": 6,
    "iyul": 7,
    "avgust": 8,
    "sentyabr": 9,
    "oktyabr": 10,
    "noyabr": 11,
    "dekabr": 12,
}


def parse_amount(raw: str) -> int:
    amount = int(raw)
    if amount <= 0:
        raise ValueError("Miqdor musbat son bo'lishi kerak")
    return amount


def is_owner(update: Update) -> bool:
    if OWNER_ID is None:
        return True
    user = update.effective_user
    return bool(user and user.id == OWNER_ID)


def get_linked_worker(update: Update):
    """Agar shu Telegram foydalanuvchisi biror ishchiga bog'langan bo'lsa, ismini qaytaradi."""
    user = update.effective_user
    if not user:
        return None
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT worker_name FROM worker_accounts WHERE telegram_id = ?", (user.id,))
    row = cur.fetchone()
    conn.close()
    return row[0] if row else None


def is_member(update: Update) -> bool:
    """Jamoa a'zosi: egasi yoki botga bog'langan ixtiyoriy ishchi (ko'rish, 'bajarildi' belgilash)."""
    return is_owner(update) or get_linked_worker(update) is not None


def can_kirim(update: Update) -> bool:
    """Kirim/upakovka/spinka qilish huquqi: egasi yoki kirim huquqi berilgan bog'langan ishchi."""
    if is_owner(update):
        return True
    user = update.effective_user
    if not user:
        return False
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT kirim_huquqi FROM worker_accounts WHERE telegram_id = ?", (user.id,))
    row = cur.fetchone()
    conn.close()
    return bool(row and row[0] == 1)


def can_spinka(update: Update) -> bool:
    """Spinka yozish huquqi: egasi, to'liq kirim huquqli ishchi yoki 'faqat spinka' ishchi (kirim_huquqi = 2)."""
    if is_owner(update):
        return True
    user = update.effective_user
    if not user:
        return False
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT kirim_huquqi FROM worker_accounts WHERE telegram_id = ?", (user.id,))
    row = cur.fetchone()
    conn.close()
    return bool(row and row[0] in (1, 2))


async def deny_access(update: Update):
    target = update.effective_message
    if target is None:
        return
    if get_linked_worker(update) is not None:
        await target.reply_text(
            "Kechirasiz, bu amalni faqat egasi (yoki kirim huquqi berilgan ishchi) qila oladi. "
            "Siz ko'rishingiz (/qoldiq, /buyurtmalar) va buyurtmani 'bajarildi' deb belgilashingiz mumkin."
        )
    else:
        await target.reply_text("Kechirasiz, bu bot faqat ichki foydalanish uchun.")


MENU_BUTTONS = {
    "qoldiq": "📦 Qoldiq",
    "modellar": "📋 Modellar",
    "buyurtmalar": "📝 Buyurtmalar",
    "yordam": "❓ Yordam",
    "kirim": "📥 Kirim",
    "chiqim": "📤 Chiqim",
    "yangi_buyurtma": "🆕 Buyurtma",
    "mijozlar": "🏪 Mijozlar",
    "spinka": "🔨 Spinka",
    "tayyor_modellar": "✅ Tayyor modellar",
    "oyna": "🪟 Oyna",
    "ishchilar": "👷 Ishchilar",
    "mijoz_puli": "💰 Mijoz puli",
    "furnitura": "🔩 Furnituralar",
}

MAIN_MENU = ReplyKeyboardMarkup(
    [
        [MENU_BUTTONS["kirim"], MENU_BUTTONS["chiqim"]],
        [MENU_BUTTONS["qoldiq"], MENU_BUTTONS["modellar"]],
        [MENU_BUTTONS["yangi_buyurtma"], MENU_BUTTONS["buyurtmalar"]],
        [MENU_BUTTONS["mijozlar"], MENU_BUTTONS["spinka"]],
        [MENU_BUTTONS["oyna"], MENU_BUTTONS["tayyor_modellar"]],
        [MENU_BUTTONS["yordam"]],
    ],
    resize_keyboard=True,
    is_persistent=True,
)

FINISH_BUTTON = "✅ Tayyor"
OWNER_MENU = ReplyKeyboardMarkup(
    [
        [MENU_BUTTONS["kirim"], MENU_BUTTONS["chiqim"]],
        [MENU_BUTTONS["qoldiq"], MENU_BUTTONS["modellar"]],
        [MENU_BUTTONS["yangi_buyurtma"], MENU_BUTTONS["buyurtmalar"]],
        [MENU_BUTTONS["mijozlar"], MENU_BUTTONS["spinka"]],
        [MENU_BUTTONS["oyna"], MENU_BUTTONS["tayyor_modellar"]],
        [MENU_BUTTONS["ishchilar"], MENU_BUTTONS["furnitura"]],
        [MENU_BUTTONS["yordam"]],
    ],
    resize_keyboard=True,
    is_persistent=True,
)


USTANOVCHI_MENU = ReplyKeyboardMarkup(
    [
        [MENU_BUTTONS["kirim"], MENU_BUTTONS["chiqim"]],
        [MENU_BUTTONS["qoldiq"], MENU_BUTTONS["modellar"]],
        [MENU_BUTTONS["yangi_buyurtma"], MENU_BUTTONS["buyurtmalar"]],
        [MENU_BUTTONS["mijozlar"], MENU_BUTTONS["spinka"]],
        [MENU_BUTTONS["oyna"], MENU_BUTTONS["tayyor_modellar"]],
        [MENU_BUTTONS["mijoz_puli"], MENU_BUTTONS["yordam"]],
    ],
    resize_keyboard=True,
    is_persistent=True,
)


def is_ustanovchi(worker) -> bool:
    """Mijozdan pul oladigan ishchi: kassada yozuvi yoki yig'ish (o'rnatish) ishi bor."""
    if not worker:
        return False
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM kassa WHERE LOWER(worker) = LOWER(?) LIMIT 1", (worker,))
    found = cur.fetchone()
    if not found:
        cur.execute("SELECT 1 FROM work_log WHERE worker = ? AND turi = 'yigish' LIMIT 1", (worker,))
        found = cur.fetchone()
    conn.close()
    return bool(found)


def menu_for(update) -> ReplyKeyboardMarkup:
    """Egaga '👷 Ishchilar' tugmali menyu, ustanovchiga '💰 Mijoz puli' tugmali, boshqalarga oddiy menyu."""
    try:
        if OWNER_ID is not None and update.effective_user and update.effective_user.id == OWNER_ID:
            return OWNER_MENU
        w = get_linked_worker(update)
        fur_ok = bool(w) and w.lower() in fur_allowed_names()
        if is_ustanovchi(w):
            if fur_ok:
                return ReplyKeyboardMarkup(
                    USTANOVCHI_MENU.keyboard[:-1]
                    + ((MENU_BUTTONS["mijoz_puli"], MENU_BUTTONS["furnitura"]), (MENU_BUTTONS["yordam"],)),
                    resize_keyboard=True, is_persistent=True,
                )
            return USTANOVCHI_MENU
        if fur_ok:
            return ReplyKeyboardMarkup(
                MAIN_MENU.keyboard[:-1] + ((MENU_BUTTONS["furnitura"], MENU_BUTTONS["yordam"]),),
                resize_keyboard=True, is_persistent=True,
            )
    except Exception:
        pass
    return MAIN_MENU


FINISH_MENU = ReplyKeyboardMarkup([[FINISH_BUTTON]], resize_keyboard=True, is_persistent=True)


async def chatid(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    await update.message.reply_text(
        f"Chat ID: {chat.id}\nTuri: {chat.type}"
    )


async def buyurtmaguruhi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    chat = update.effective_chat
    if chat.type not in ("group", "supergroup"):
        await update.message.reply_text(
            "Bu buyruqni buyurtma qabul qilinadigan GURUH ichida yuboring "
            "(masalan 'ZAKAZ MIRANDA MAYA' guruhida).\n\n"
            "Agar bu guruhdan kelgan BARCHA buyurtmalar bitta do'konga tegishli bo'lsa "
            "(kim yozishidan qat'iy nazar), do'kon nomini ham qo'shib yozing:\n"
            "/buyurtmaguruhi Mebel For Home"
        )
        return
    set_setting("order_intake_group_id", str(chat.id))

    fixed_customer = " ".join(context.args).strip()
    if fixed_customer:
        set_setting("order_intake_customer", fixed_customer)
        customer_note = f"\n\n🏪 Bu guruhdan kelgan BARCHA buyurtmalar '{fixed_customer}' deb belgilanadi (kim yozishidan qat'iy nazar)."
    else:
        set_setting("order_intake_customer", "")
        customer_note = "\n\nMijoz nomi har safar xabar yozgan kishining ismidan olinadi."

    await update.message.reply_text(
        f"✅ Bu guruh ({chat.title}) endi buyurtma qabul qiluvchi guruh sifatida belgilandi."
        f"{customer_note}\n\n"
        "Endi bu guruhga yozilgan xabarlarni bot o'qib, sizga (shaxsiy xabarda) "
        "\"shunday tushundim\" deb tasdiqlash uchun yuboradi.\n\n"
        "⚠️ MUHIM: bot barcha xabarlarni ko'rishi uchun BotFather'da shu botga "
        "/setprivacy → Disable qilib qo'yish kerak (agar hali qilinmagan bo'lsa)."
    )


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if context.args and context.args[0] == "zakaz":
        await zk_start(update, context)
        return
    text = (
        "Assalomu alaykum! Men zaxira botiman.\n\n"
        "Pastdagi tugmalardan foydalanishingiz mumkin, yoki buyruqlarni "
        "to'g'ridan-to'g'ri yozing.\n\n"
        "Mahsulot nomini har doim shunday yozing: <model> <detal>\n"
        "Misol: laura tumba, vena shkaf\n\n"
        "Buyruqlar:\n"
        "/kirim <model> <detal> <miqdor> - mahsulot keldi\n"
        "/chiqim <model> <detal> <miqdor> - mahsulot sotildi/ketdi\n"
        "/qoldiq - barcha mahsulotlar qoldig'i\n"
        "/qoldiq <model> <detal> - bitta mahsulot qoldig'i\n"
        "/modellar - modellar bo'yicha tugmali ko'rinish\n"
        "/tarix <model> <detal> [soni] - oxirgi harakatlar\n"
        "/ochir <model> <detal> - mahsulotni ro'yxatdan o'chirish\n"
        "/tozalash hammasi - barcha sonlarni 0 ga qaytarish\n"
        "/modelnomi <eski> <yangi> - model nomini o'zgartirish\n"
        "/detalnomi <model> <eski detal> <yangi detal> - detal nomini o'zgartirish\n"
        "/komplekttarkibi <model> - komplekt tarkibini ko'rish\n"
        "/komplekttarkibi <model> <detal> <soni> - komplektda detaldan nechta ketishini sozlash\n"
        "/royxatga - bir nechta modelni birdaniga qo'shish\n"
        "/buyurtma <model> komplekt <kun> <oy> [mijoz] - buyurtma qabul qilish\n"
        "/buyurtma <model> <detal> <miqdor> <kun> <oy> [mijoz] - buyurtma qabul qilish\n"
        "/buyurtmalar - bajarilmagan buyurtmalar ro'yxati\n"
        "/bajarildi <raqam> - buyurtmani bajarilgan deb belgilaydi va zaxiradan chiqaradi\n"
        "/bekor <raqam> - buyurtmani bekor qiladi (zaxiraga tegmaydi)\n"
        "/narx <upakovka|yigish> <detal> <summa> - narx belgilash (barcha modellar)\n"
        "/modelnarx <upakovka|yigish> <model> <detal> <summa> - faqat bitta modelga maxsus narx\n"
        "/ishchiulash <ism> <telegram ID> - ishchini botga ulash (kirim huquqi)\n"
        "/narxlar - barcha narxlarni ko'rish\n"
        "/ishchilar - ishchilar ro'yxati\n"
        "/maosh [ism] - to'lanmagan maoshlarni ko'rish\n"
        "/tolandi <ism> - ishchi maoshini to'landi deb belgilash\n\n"
        "Avtomatik xabarlar:\n"
        f"- Har kuni ertalab: {LOW_STOCK_THRESHOLD} tadan kam qolgan mahsulotlar haqida ogohlantirish\n"
        "- Har kuni ertalab: guruhga to'liq qoldiq hisoboti (agar sozlangan bo'lsa)\n"
        "- Har kuni 9:00 va 14:00 da: ishchiga bajarilmagan buyurtmalar eslatmasi (agar sozlangan bo'lsa)\n"
        "- Har yakshanba kechqurun: haftalik sotuv hisoboti\n\n"
        "Misol:\n"
        "/kirim laura tumba 5\n"
        "/chiqim vena shkaf 2"
    )
    await update.message.reply_text(text, reply_markup=menu_for(update))


RESERVED_MODEL_WORDS = {
    "bekor", "kirim", "chiqim", "kirimbekor", "tuzatish", "ochirish", "ochir",
    "o'chirish", "qaytarish", "tarix", "qoldiq", "buyurtma",
}


async def dk_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Takror kirimni tasdiqlash tugmalari."""
    query = update.callback_query
    if not can_kirim(update):
        await query.answer("Sizda kirim huquqi yo'q.", show_alert=True)
        return
    _, action, token = query.data.split(":", 2)
    data = context.application.bot_data.get("dk_pending", {}).pop(token, None)
    await query.answer()
    if data is None:
        try:
            await query.edit_message_text("Bu so'rov eskirgan. Kerak bo'lsa buyruqni qayta yozing.")
        except BadRequest:
            pass
        return
    if action == "no":
        try:
            await query.edit_message_text("❌ Yozilmadi (takror deb belgilandi).")
        except BadRequest:
            pass
        return
    try:
        await query.edit_message_reply_markup(reply_markup=None)
    except BadRequest:
        pass
    change_type, args = data[0], data[1]
    fw = data[2] if len(data) > 2 else None
    await change_stock_core(update, context, change_type, args, allow_new=True, allow_dup=True, force_worker=fw)


async def nm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Noma'lum model/detalga kirim yozishni tasdiqlash tugmalari."""
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Faqat ega tasdiqlay oladi.", show_alert=True)
        return
    try:
        _, action, token = query.data.split(":", 2)
    except ValueError:
        await query.answer()
        return
    pending = context.application.bot_data.get("nm_pending", {})
    data = pending.pop(token, None)
    await query.answer()
    if data is None:
        try:
            await query.edit_message_text("Bu so'rov eskirgan. Buyruqni qaytadan yozing.")
        except BadRequest:
            pass
        return
    if action == "no":
        try:
            await query.edit_message_text("❌ Bekor qilindi. Hech narsa o'zgarmadi.")
        except BadRequest:
            pass
        return
    change_type, args = data[0], data[1]
    fw = data[2] if len(data) > 2 else None
    try:
        await query.edit_message_reply_markup(reply_markup=None)
    except BadRequest:
        pass
    await change_stock_core(update, context, change_type, args, allow_new=True, force_worker=fw)


def known_worker_names():
    conn = get_conn()
    cur = conn.cursor()
    names = {}
    for q in ("SELECT name FROM workers", "SELECT worker_name FROM worker_accounts", "SELECT name FROM upakovkachilar"):
        try:
            cur.execute(q)
            for (n,) in cur.fetchall():
                if n:
                    names[n.lower()] = n
        except sqlite3.Error:
            pass
    conn.close()
    return names


async def kirim_batch(update: Update, context: ContextTypes.DEFAULT_TYPE, text: str):
    """Ko'p qatorli kirim:
    /kirim Ibrohim
    laura shkaf 6
    maya parta 5"""
    lines = [ln.strip() for ln in text.split("\n")]
    head = lines[0].split(None, 1)
    first_rest = head[1].strip() if len(head) > 1 else ""
    item_lines = [ln for ln in lines[1:] if ln]

    worker = None
    if first_rest:
        if first_rest.split()[-1].isdigit():
            item_lines.insert(0, first_rest)  # birinchi qatorning o'zi mahsulot
        else:
            names = known_worker_names()
            worker = names.get(first_rest.lower())
            if worker is None:
                await update.message.reply_text(
                    f"'{first_rest}' degan ishchi topilmadi.\nMa'lum ishchilar: {', '.join(sorted(names.values())) or 'yo`q'}"
                )
                return

    linked = get_linked_worker(update)
    if not is_owner(update):
        if worker and linked and worker.lower() != linked.lower():
            await update.message.reply_text("Siz faqat o'zingiz nomingizdan kirim yoza olasiz. Ismni yozmang.")
            return
        worker = linked or ""
    elif worker is None:
        worker = ""  # ega ism yozmasa - upakovka puli yozilmaydi

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COALESCE(MAX(id), 0) FROM work_log")
    start_id = cur.fetchone()[0]
    conn.close()

    collected = []
    for ln in item_lines:
        args = ln.replace(",", " ").split()
        if len(args) < 3 or not args[-1].isdigit():
            collected.append(f"❓ tushunilmadi: {ln}")
            continue
        await change_stock_core(update, context, "kirim", args, force_worker=worker, collect=collected)

    total_qty = 0
    for ln in item_lines:
        t = ln.split()
        if t and t[-1].isdigit():
            total_qty += int(t[-1])
    who = f" ({worker} nomiga)" if worker else " (upakovka puli yozilmadi)"
    out = [f"📥 Ko'p qatorli kirim{who}: {len(item_lines)} ta qator, {total_qty} ta mebel", ""]
    out += collected or ["(alohida savollar yuqorida yuborildi)"]
    if worker:
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT COALESCE(SUM(total), 0) FROM work_log WHERE worker = ? AND turi = 'upakovka' AND id > ?",
            (worker, start_id),
        )
        tot = cur.fetchone()[0]
        conn.close()
        out += ["", f"💰 {worker} — shu kirimlar uchun upakovka: {format_money(tot, 'som')}"]
    out.append("\nSavol (oyna, takror, noma'lum detal) chiqqan qatorlar alohida xabarda - ularga javob bering.")
    await send_chunked(update.message, out)


async def kirim(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_kirim(update):
        await deny_access(update)
        return
    text = (update.message.text or "") if update.message else ""
    if "\n" in text.strip():
        await kirim_batch(update, context, text.strip())
        return
    await change_stock(update, context, "kirim")


async def chiqim(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    await change_stock(update, context, "chiqim")


async def change_stock(update: Update, context: ContextTypes.DEFAULT_TYPE, change_type: str):
    await change_stock_core(update, context, change_type, context.args)


async def change_stock_core(update: Update, context: ContextTypes.DEFAULT_TYPE, change_type: str, args, allow_new: bool = False, allow_dup: bool = False, force_worker=None, collect=None):
    if change_type == "kirim" and not can_kirim(update):
        await deny_access(update)
        return
    if len(args) < 3:
        cmd = "/kirim" if change_type == "kirim" else "/chiqim"
        await update.effective_message.reply_text(
            f"Foydalanish: {cmd} <model> <detal> <miqdor>\nMisol: {cmd} laura tumba 5"
        )
        return

    *name_parts, amount_raw = args
    product_display = " ".join(name_parts).strip()
    if not product_display:
        await update.effective_message.reply_text("Mahsulot nomini kiriting.")
        return

    try:
        amount = parse_amount(amount_raw)
    except ValueError:
        await update.effective_message.reply_text("Miqdor musbat butun son bo'lishi kerak. Misol: 5")
        return

    try:
        amount = parse_amount(amount_raw)
    except ValueError:
        await update.effective_message.reply_text("Miqdor musbat butun son bo'lishi kerak. Misol: 5")
        return

    user = update.effective_user
    user_name = user.full_name if user else "noma'lum"
    user_id = user.id if user else None

    conn = get_conn()
    cur = conn.cursor()

    # Ko'p so'zli modellarni (masalan 'bella spalniy') to'g'ri aniqlash uchun avval
    # bazadagi mavjud modellar bilan solishtiramiz (eng uzunidan boshlab).
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))
    lowered_parts = [p.lower() for p in name_parts]

    model = None
    item = None
    for candidate in all_models:
        candidate_tokens = candidate.split()
        if lowered_parts[: len(candidate_tokens)] == candidate_tokens:
            model = candidate
            item = " ".join(name_parts[len(candidate_tokens):]).strip().lower()
            break

    if model is None:
        # Hech qanday mavjud modelga mos kelmadi - yangi model deb, birinchi so'zni
        # model deb olamiz (eski, oddiy xatti-harakat).
        model, item = split_model_item(product_display)

    if not item:
        conn.close()
        await update.effective_message.reply_text(
            "Mahsulot nomini <model> <detal> ko'rinishida yozing.\nMisol: laura tumba"
        )
        return

    product_key = normalize_product_name(f"{model} {item}")

    cur.execute("SELECT quantity FROM products WHERE name = ?", (product_key,))
    row = cur.fetchone()

    if row is None:
        if change_type == "chiqim":
            conn.close()
            await update.effective_message.reply_text(
                f"'{product_display}' ro'yxatda yo'q, undan chiqim qilib bo'lmaydi."
            )
            return
        if not allow_new:
            first_word = (name_parts[0] if name_parts else "").lower()
            if first_word in RESERVED_MODEL_WORDS:
                conn.close()
                await update.effective_message.reply_text(
                    f"⚠️ '{first_word}' buyruq so'zi, model nomi emas. Hech narsa yozilmadi.\n"
                    "Agar kirimni bekor qilmoqchi bo'lsangiz, buyruqni bitta so'z qilib yozing: "
                    "/kirimbekor (ikki qatorda: 1-qator '/kirimbekor <model>', 2-qator '<detal> <miqdor>')."
                )
                return
            cur.execute("SELECT 1 FROM products WHERE model = ? LIMIT 1", (model,))
            model_known = cur.fetchone() is not None
            cur.execute("SELECT 1 FROM products WHERE item = ? LIMIT 1", (item,))
            item_known = cur.fetchone() is not None
            if not model_known or not item_known:
                conn.close()
                if not model_known:
                    what = f"'{model}' degan model ro'yxatda yo'q"
                else:
                    what = f"'{item}' degan detal hech bir modelda uchramagan (imlo xatosi bo'lishi mumkin)"
                pending = context.application.bot_data.setdefault("nm_pending", {})
                token = uuid.uuid4().hex[:8]
                pending[token] = (change_type, list(args), force_worker)
                await update.effective_message.reply_text(
                    f"⚠️ {what}.\nShunga qaramay '{model} {item}' ga {amount} ta {change_type} yozaymi?\n"
                    "Xato yozgan bo'lsangiz ❌ ni bosing - hech narsa o'zgarmaydi.",
                    reply_markup=InlineKeyboardMarkup([[
                        InlineKeyboardButton("✅ Ha, yangi qo'sh", callback_data=f"nm:ok:{token}"),
                        InlineKeyboardButton("❌ Yo'q", callback_data=f"nm:no:{token}"),
                    ]]),
                )
                return
        current_qty = 0
        cur.execute(
            "INSERT INTO products (name, model, item, quantity) VALUES (?, ?, ?, ?)",
            (product_key, model, item, 0),
        )
    else:
        current_qty = row[0]

    if change_type == "kirim" and not allow_dup:
        cutoff = (datetime.now() - timedelta(minutes=30)).isoformat(timespec="seconds")
        cur.execute(
            "SELECT created_at, user_name FROM transactions WHERE product = ? AND change_type = 'kirim' "
            "AND amount = ? AND created_at >= ? ORDER BY created_at DESC LIMIT 1",
            (product_key, amount, cutoff),
        )
        dup = cur.fetchone()
        if dup:
            conn.close()
            try:
                mins = max(1, int((datetime.now() - datetime.fromisoformat(dup[0])).total_seconds() // 60))
            except ValueError:
                mins = "?"
            pending = context.application.bot_data.setdefault("dk_pending", {})
            token = uuid.uuid4().hex[:8]
            pending[token] = (change_type, list(args), force_worker)
            await update.effective_message.reply_text(
                f"⚠️ {mins} daqiqa oldin xuddi shu kirim yozilgan: {product_key} — {amount} ta ({dup[1]}).\n"
                "Bu takror emasmi? Haqiqatan yana shuncha kelgan bo'lsa, '✅ Ha, yana yoz' ni bosing.",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ Ha, yana yoz", callback_data=f"dk:ok:{token}"),
                    InlineKeyboardButton("❌ Yo'q, takror", callback_data=f"dk:no:{token}"),
                ]]),
            )
            return

    if change_type == "kirim":
        new_qty = current_qty + amount
    else:
        if current_qty < amount:
            conn.close()
            await update.effective_message.reply_text(
                f"Xatolik: '{product_display}' dan faqat {current_qty} ta qolgan, "
                f"{amount} tani chiqarib bo'lmaydi."
            )
            return
        new_qty = current_qty - amount

    cur.execute(
        "UPDATE products SET quantity = ? WHERE name = ?",
        (new_qty, product_key),
    )
    cur.execute(
        """
        INSERT INTO transactions (product, change_type, amount, user_name, user_id, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (product_key, change_type, amount, user_name, user_id, datetime.now().isoformat(timespec="seconds")),
    )
    spinka_unready_line = ""
    if change_type == "chiqim" and item in SPINKA_ITEMS:
        unready_out = spinka_consume(cur, None, model, item, amount, current_qty)
        if unready_out:
            spinka_unready_line = f"\n⚠️ shundan {unready_out} tasi spinkasiz krovat edi."

    payment_line = ""
    xom_line = ""
    pending_xom_id = None
    pending_kim_id = None
    if change_type == "kirim":
        # Agar shu foydalanuvchi bog'langan ishchi bo'lsa, kirim = upakovka ishi
        # deb hisoblab, avtomatik to'lovni yozib qo'yamiz.
        cur.execute("SELECT worker_name FROM worker_accounts WHERE telegram_id = ?", (user_id,))
        wrow = cur.fetchone()
        if force_worker is not None:
            wrow = (force_worker,) if force_worker else None
        if wrow:
            worker = wrow[0]
            rate = get_rate(cur, "upakovka", model, item)
            total = amount * rate
            now = datetime.now().isoformat(timespec="seconds")
            cur.execute(
                """
                INSERT INTO work_log (worker, turi, order_id, model, item, amount, rate, total, paid, created_at)
                VALUES (?, 'upakovka', NULL, ?, ?, ?, ?, ?, 0, ?)
                """,
                (worker, model, item, amount, rate, total, now),
            )
            if rate == 0:
                payment_line = f"\n📦 {worker} — upakovka narxi belgilanmagan ('{item}' uchun /narx upakovka {item} <summa> bilan belgilang)."
            else:
                payment_line = f"\n📦 {worker} — upakovka: {total:,} so'm hisoblandi ({amount} x {rate:,}).".replace(",", " ")
        elif force_worker is None:
            # Ishchi o'zi emas (odatda ega kiritmoqda): upakovka puli kimga yozilishini so'raymiz.
            if upakovka_workers(cur):
                cur.execute(
                    "INSERT INTO kirim_kim (model, item, amount, status, created_at) "
                    "VALUES (?, ?, ?, 'kutilmoqda', ?)",
                    (model, item, amount, datetime.now().isoformat(timespec="seconds")),
                )
                pending_kim_id = cur.lastrowid

        # Tayyor mahsulotga xomashyo (masalan oyna) ketadigan bo'lsa, uni DARHOL ayirmaymiz:
        # avval "o'rnatildimi?" deb so'raymiz, faqat "Ha" bosilganda ayiramiz.
        xom_needs = get_xom_requirements(cur, model, item)
        if any(per_unit * amount for per_unit in xom_needs.values()):
            cur.execute(
                "INSERT INTO xom_kutish (model, item, amount, user_name, user_id, status, created_at) "
                "VALUES (?, ?, ?, ?, ?, 'kutilmoqda', ?)",
                (model, item, amount, user_name, user_id, datetime.now().isoformat(timespec="seconds")),
            )
            pending_xom_id = cur.lastrowid
            names = ", ".join(f"{x} -{per * amount}" for x, per in xom_needs.items() if per * amount)
            xom_line = f"\n\n🧵 {names}\n❓ Oyna/xomashyo o'rnatildimi? (Ha bosilganda omborxonadan ayiriladi)"

    conn.commit()
    conn.close()

    if change_type == "kirim" and not is_owner(update):
        try:
            await kirimxabar_buffer(update, context, model, item, product_display, amount, new_qty)
        except Exception as e:
            logger.warning("Kirim xabari buferi xato: %s", e)

    verb = "qo'shildi" if change_type == "kirim" else "ayirildi"
    emoji = "📥" if change_type == "kirim" else "📤"
    text = (
        f"{emoji} '{product_display}': {amount} ta {verb}.\n"
        f"Yangi qoldiq: {new_qty} ta.\n"
        f"Kiritdi: {user_name}"
    )
    if payment_line:
        text += payment_line
    if spinka_unready_line:
        text += spinka_unready_line
    if xom_line:
        text += xom_line
    if collect is not None and pending_xom_id is None and pending_kim_id is None:
        pay = ""
        if payment_line and "hisoblandi" in payment_line:
            pay = " · " + payment_line.strip().split("upakovka: ")[-1].split(" hisoblandi")[0]
        elif payment_line:
            pay = " · ⚠️ narx yo'q"
        collect.append(f"✅ {product_display} {'+' if change_type == 'kirim' else '-'}{amount} → {new_qty} ta{pay}{spinka_unready_line.strip() and ' ' + spinka_unready_line.strip()}")
        return
    if collect is not None:
        collect.append(f"⏳ {product_display} +{amount} → {new_qty} ta (oyna savoli alohida xabarda)")
    markup = None
    if pending_xom_id is not None:
        markup = InlineKeyboardMarkup(
            [[
                InlineKeyboardButton("✅ Ha, o'rnatildi", callback_data=f"xq:{pending_xom_id}:yes"),
                InlineKeyboardButton("❌ Yo'q", callback_data=f"xq:{pending_xom_id}:no"),
            ]]
        )
    await update.effective_message.reply_text(text, reply_markup=markup)
    if pending_kim_id is not None:
        await send_kim_question(update.effective_message, pending_kim_id, product_display, amount)


def kirimxabar_list():
    try:
        return [n.lower() for n in json.loads(get_setting("kirimxabar") or "[]")]
    except ValueError:
        return []


async def kirimxabar_buffer(update, context, model, item, product_display, amount, new_qty):
    """Belgilangan ishchi kirim qilsa - 30 soniya ichidagilarni yig'ib, egaga bitta xabar."""
    worker = get_linked_worker(update)
    if not worker or OWNER_ID is None or worker.lower() not in kirimxabar_list():
        return
    conn = get_conn()
    rate = get_rate(conn.cursor(), "upakovka", model, item)
    conn.close()
    uid = update.effective_user.id
    buf = context.bot_data.setdefault("kirimxabar_buf", {})
    entry = buf.get(uid)
    if entry is None:
        entry = {"worker": worker, "lines": [], "sum": 0}
        buf[uid] = entry
        if context.job_queue is not None:
            context.job_queue.run_once(kirimxabar_flush, 30, data=uid)
    entry["lines"].append(f"• {product_display} +{amount} → {new_qty} ta")
    entry["sum"] += amount * rate
    if context.job_queue is None:
        await kirimxabar_send(context, uid)


async def kirimxabar_send(context, uid):
    entry = context.bot_data.get("kirimxabar_buf", {}).pop(uid, None)
    if not entry:
        return
    text = (f"📥 {entry['worker']} kirim qildi ({datetime.now(TASHKENT_TZ):%H:%M}):\n" + "\n".join(entry["lines"])
            + (f"\n👷 Upakovka puli: {format_money(entry['sum'], 'som')}" if entry["sum"] else ""))
    try:
        await context.bot.send_message(chat_id=OWNER_ID, text=text)
    except Exception as e:
        logger.warning("Kirim xabari egaga yuborilmadi: %s", e)


async def kirimxabar_flush(context: ContextTypes.DEFAULT_TYPE):
    await kirimxabar_send(context, context.job.data)


async def kirimxabar_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    args = context.args or []
    names = kirimxabar_list()
    if len(args) >= 2 and args[-1].lower() in ("ha", "yoq", "yo'q"):
        name = " ".join(args[:-1]).strip()
        known = known_worker_names()
        real = known.get(name.lower())
        if not real:
            await update.message.reply_text(f"'{name}' degan ishchi topilmadi.")
            return
        if args[-1].lower() == "ha":
            if real.lower() not in names:
                names.append(real.lower())
        else:
            names = [n for n in names if n != real.lower()]
        set_setting("kirimxabar", json.dumps(names, ensure_ascii=False))
        await update.message.reply_text(
            f"✅ {real}: kirim qilganda sizga xabar " + ("keladi." if args[-1].lower() == "ha" else "kelmaydi.")
        )
        return
    await update.message.reply_text(
        "📥 Kirim qilganda sizga xabar keladigan ishchilar: " + (", ".join(n.capitalize() for n in names) or "hech kim")
        + "\n\nYoqish: /kirimxabar Nodir ha\nO'chirish: /kirimxabar Nodir yoq"
        + "\n(Kechki 🔍 nazoratda hamma ishchilarning bugungi kirimi baribir ko'rinadi.)"
    )


async def sb_start(update: Update, context: ContextTypes.DEFAULT_TYPE, mode: str):
    allowed = can_kirim(update) if mode == "kirim" else is_owner(update)
    if not allowed:
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products ORDER BY model")
    models = [row[0] for row in cur.fetchall()]
    conn.close()

    if not models:
        await update.message.reply_text("Hozircha hech qanday model ro'yxatga olinmagan.")
        return

    context.user_data["sb"] = {"mode": mode}
    title = "📥 Kirim" if mode == "kirim" else "📤 Chiqim"
    buttons = [[InlineKeyboardButton(m.capitalize(), callback_data=f"sb:model:{m}")] for m in models]
    buttons.append([InlineKeyboardButton("❌ Bekor qilish", callback_data="sb:cancel")])
    await update.message.reply_text(
        f"{title} — modelni tanlang:", reply_markup=InlineKeyboardMarkup(buttons)
    )


async def kirim_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await sb_start(update, context, "kirim")


async def chiqim_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await sb_start(update, context, "chiqim")


def sb_title(sb):
    return "📥 Kirim" if sb["mode"] == "kirim" else "📤 Chiqim"


def sb_grid_text(sb):
    counts = sb.get("counts", {})
    lines = [f"{sb_title(sb)} — {sb['model'].capitalize()}", "", "➕ / ➖ bilan sonini tering, keyin '✅ Saqlash' bosing."]
    chosen = [(it, counts[it]) for it in sb["item_list"] if counts.get(it)]
    if chosen:
        lines += ["", "Tanlandi:"] + [f"• {it}: {q} ta" for it, q in chosen]
    return "\n".join(lines)


def sb_grid_keyboard(sb):
    counts = sb.get("counts", {})
    rows = []
    for i, it in enumerate(sb["item_list"]):
        q = counts.get(it, 0)
        rows.append([
            InlineKeyboardButton("➖", callback_data=f"sb:m:{i}"),
            InlineKeyboardButton(f"{'✅ ' if q else ''}{it}: {q}", callback_data=f"sb:p:{i}"),
            InlineKeyboardButton("➕", callback_data=f"sb:p:{i}"),
        ])
    rows.append([InlineKeyboardButton("✅ Saqlash", callback_data="sb:save")])
    rows.append([
        InlineKeyboardButton("🔁 Boshqa model", callback_data="sb:restart"),
        InlineKeyboardButton("❌ Bekor", callback_data="sb:cancel"),
    ])
    return InlineKeyboardMarkup(rows)


async def sb_edit(query, text, markup):
    try:
        await query.edit_message_text(text, reply_markup=markup)
    except BadRequest as e:
        if "not modified" not in str(e).lower():
            raise


async def sb_do_save(update, context, query, sb, force_worker=None):
    counts = {it: q for it, q in sb.get("counts", {}).items() if q > 0}
    collected = []
    for it in sb["item_list"]:
        if it in counts:
            await change_stock_core(
                update, context, sb["mode"], [sb["model"], it, str(counts[it])],
                force_worker=force_worker, collect=collected,
            )
    who = ""
    if sb["mode"] == "kirim":
        if force_worker:
            who = f" ({force_worker} nomiga upakovka)"
        elif force_worker == "":
            who = " (upakovka puli yozilmadi)"
    head = f"{'✅ Kirim yozildi' if sb['mode'] == 'kirim' else '✅ Chiqim yozildi'} — {sb['model'].capitalize()}{who}:"
    out = [head] + (collected or ["⚠️ Hech narsa yozilmadi yoki savol bor — yuqoridagi xabarni ko'ring."])
    sb["counts"] = {}
    await sb_edit(query, "\n".join(out), InlineKeyboardMarkup([
        [InlineKeyboardButton(f"➕ Yana {sb['model'].capitalize()}", callback_data=f"sb:model:{sb['model']}")],
        [InlineKeyboardButton("🔁 Boshqa model", callback_data="sb:restart"),
         InlineKeyboardButton("✅ Tugatish", callback_data="sb:done")],
    ]))


def sb_item_keyboard(sb):
    buttons = [
        [InlineKeyboardButton(it, callback_data=f"sb:item:{i}")]
        for i, it in enumerate(sb["item_list"])
    ]
    buttons.append([InlineKeyboardButton("🔁 Boshqa model", callback_data="sb:restart")])
    buttons.append([InlineKeyboardButton("✅ Tugatish", callback_data="sb:done")])
    return InlineKeyboardMarkup(buttons)


def sb_qty_keyboard():
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("➖", callback_data="sb:qty:-1"),
                InlineKeyboardButton("➕", callback_data="sb:qty:+1"),
            ],
            [InlineKeyboardButton("✅ Tasdiqlash", callback_data="sb:qty:confirm")],
            [InlineKeyboardButton("⬅️ Orqaga", callback_data="sb:qty:cancel")],
        ]
    )


def sb_qty_text(sb):
    title = "📥 Kirim" if sb["mode"] == "kirim" else "📤 Chiqim"
    return f"{title} — {sb['model'].capitalize()} {sb['current_item']}\n\nHozirgi son: {sb['qty_value']} ta"


async def sb_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    sb = context.user_data.get("sb")
    mode = sb.get("mode") if sb else None
    allowed = is_owner(update) or (mode == "kirim" and can_kirim(update))
    if not allowed:
        await query.answer("Faqat egasi (yoki ruxsat berilgan ishchi kirim uchun) qila oladi.", show_alert=True)
        return
    await query.answer()
    data = query.data

    if data == "sb:cancel":
        context.user_data["sb"] = None
        await query.edit_message_text("Bekor qilindi.")
        return

    if data == "sb:restart":
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT model FROM products ORDER BY model")
        models = [row[0] for row in cur.fetchall()]
        conn.close()
        title = "📥 Kirim" if sb["mode"] == "kirim" else "📤 Chiqim"
        buttons = [[InlineKeyboardButton(m.capitalize(), callback_data=f"sb:model:{m}")] for m in models]
        buttons.append([InlineKeyboardButton("❌ Bekor qilish", callback_data="sb:cancel")])
        await query.edit_message_text(f"{title} — modelni tanlang:", reply_markup=InlineKeyboardMarkup(buttons))
        return

    if data == "sb:done":
        context.user_data["sb"] = None
        await query.edit_message_text("Tayyor.")
        return

    if sb is None:
        await query.edit_message_text("Sessiya tugagan. Qaytadan tugmani bosing.")
        return

    if data.startswith("sb:model:"):
        model = data.split(":", 2)[2]
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT item FROM products WHERE model = ? ORDER BY item", (model,))
        item_list = [row[0] for row in cur.fetchall()]
        conn.close()
        sb["model"] = model
        sb["item_list"] = item_list
        sb["counts"] = {}
        await sb_edit(query, sb_grid_text(sb), sb_grid_keyboard(sb))
        return

    if data.startswith("sb:p:") or data.startswith("sb:m:"):
        if "model" not in sb:
            await query.edit_message_text("Sessiya tugagan. Qaytadan tugmani bosing.")
            return
        idx = int(data.split(":")[2])
        it = sb["item_list"][idx]
        counts = sb.setdefault("counts", {})
        counts[it] = max(0, counts.get(it, 0) + (1 if data.startswith("sb:p:") else -1))
        await sb_edit(query, sb_grid_text(sb), sb_grid_keyboard(sb))
        return

    if data == "sb:back":
        await sb_edit(query, sb_grid_text(sb), sb_grid_keyboard(sb))
        return

    if data == "sb:save":
        if not any(q > 0 for q in sb.get("counts", {}).values()):
            await sb_edit(query, sb_grid_text(sb) + "\n\n⚠️ Hali hech narsa tanlanmadi — ➕ bilan son tering.", sb_grid_keyboard(sb))
            return
        if sb["mode"] == "kirim" and is_owner(update) and not get_linked_worker(update):
            conn = get_conn()
            cur = conn.cursor()
            workers = upakovka_workers(cur)
            conn.close()
            if workers:
                rows = [[InlineKeyboardButton(name, callback_data=f"sb:w:{rid}")] for rid, name in workers]
                rows.append([InlineKeyboardButton("🚫 Pul yozilmasin", callback_data="sb:w:0")])
                rows.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="sb:back")])
                await sb_edit(query, sb_grid_text(sb) + "\n\n👷 Upakovkani kim qildi? (pul o'shanga yoziladi)",
                              InlineKeyboardMarkup(rows))
                return
        await sb_do_save(update, context, query, sb)
        return

    if data.startswith("sb:w:"):
        rid = int(data.split(":")[2])
        worker = ""
        if rid:
            conn = get_conn()
            cur = conn.cursor()
            cur.execute("SELECT name FROM workers WHERE rowid = ?", (rid,))
            r = cur.fetchone()
            conn.close()
            worker = r[0] if r else ""
        await sb_do_save(update, context, query, sb, force_worker=worker)
        return

    if data.startswith("sb:item:"):
        idx = int(data.split(":", 2)[2])
        sb["current_item"] = sb["item_list"][idx]
        sb["qty_value"] = 1
        await query.edit_message_text(sb_qty_text(sb), reply_markup=sb_qty_keyboard())
        return

    if data in ("sb:qty:+1", "sb:qty:-1"):
        delta = 1 if data.endswith("+1") else -1
        sb["qty_value"] = max(1, sb["qty_value"] + delta)
        await query.edit_message_text(sb_qty_text(sb), reply_markup=sb_qty_keyboard())
        return

    if data == "sb:qty:cancel":
        title = "📥 Kirim" if sb["mode"] == "kirim" else "📤 Chiqim"
        await query.edit_message_text(
            f"{title} — {sb['model'].capitalize()} — detalni tanlang:", reply_markup=sb_item_keyboard(sb)
        )
        return

    if data == "sb:qty:confirm":
        args = [sb["model"], sb["current_item"], str(sb["qty_value"])]
        await change_stock_core(update, context, sb["mode"], args)
        title = "📥 Kirim" if sb["mode"] == "kirim" else "📤 Chiqim"
        await query.edit_message_text(
            f"{title} — {sb['model'].capitalize()} — yana detal tanlang:", reply_markup=sb_item_keyboard(sb)
        )
        return


def ob_item_menu_text(ob):
    lines = [f"🆕 Buyurtma — {ob['model'].capitalize()}\n", "Detallarni tanlang (bir nechtasini tanlashingiz mumkin):"]
    if ob["komplekt"]:
        lines.append(f"\n✅ Komplekt: {ob['komplekt_qty']} ta")
        for variant, q in ob.get("swaps", {}).items():
            lines.append(f"   🔄 {UPGRADE_BASE_ITEM[variant]} o'rniga {variant}: {q} ta")
        for r in ob.get("removes", []):
            lines.append(f"   ➖ {r}siz")
    if ob["items"]:
        lines.append("\nQo'shimcha detallar:" if ob["komplekt"] else "\nTanlanganlar:")
        for it, qty in ob["items"].items():
            lines.append(f"✅ {it}: {qty} ta")
    if ob.get("extra_items"):
        lines.append("\nBoshqa modellardan qo'shilganlar:")
        for (m, it), qty in ob["extra_items"].items():
            it_label = "komplekt (barchasi)" if it is None else it
            lines.append(f"✅ {m}: {it_label} — {qty} ta")
    return "\n".join(lines)


def model_has_komplekt(items):
    low = {str(i).lower() for i in items}
    return all(it in low for it in KOMPLEKT_ITEMS)


def ob_item_keyboard(ob):
    buttons = []
    for it in ob["item_list"]:
        label = f"✅ {it} ({ob['items'][it]})" if it in ob["items"] else it
        buttons.append([InlineKeyboardButton(label, callback_data=f"ob:item:{it}")])
    if model_has_komplekt(ob["item_list"]):
        buttons.append([InlineKeyboardButton("📦 Komplekt (barchasi)", callback_data="ob:komplekt")])
    if ob["komplekt"]:
        buttons.append([InlineKeyboardButton("🔄 Komplektda almashtirish / olib tashlash", callback_data="ob:swap:menu")])
    buttons.append([InlineKeyboardButton("🔁 Boshqa modeldan qo'shish", callback_data="ob:othermodel")])
    if ob["items"] or ob.get("extra_items") or ob["komplekt"]:
        buttons.append([InlineKeyboardButton("➡️ Davom etish", callback_data="ob:items:done")])
    buttons.append([InlineKeyboardButton("❌ Bekor qilish", callback_data="ob:cancel")])
    return InlineKeyboardMarkup(buttons)


def ob_swap_variants(ob):
    """Shu modelda bor almashtirish variantlari: ['krovat110', 'shkaf4eshik']."""
    items = {i.lower() for i in ob.get("item_list", [])}
    return [v for v, base in UPGRADE_BASE_ITEM.items() if v in items and base in items]


def ob_swap_text(ob):
    lines = [
        f"🆕 Buyurtma — {ob['model'].capitalize()}",
        f"📦 Komplekt: {ob['komplekt_qty']} ta",
        "",
        "Komplekt ichida almashtirish yoki olib tashlash bormi?",
        "(masalan oddiy krovat o'rniga 110 lik krovat, yoki kamodsiz)",
    ]
    for variant, q in ob.get("swaps", {}).items():
        lines.append(f"✅ {UPGRADE_BASE_ITEM[variant]} o'rniga {variant}: {q} ta")
    for r in ob.get("removes", []):
        lines.append(f"➖ {r}siz (hamma komplektdan)")
    return "\n".join(lines)


def ob_swap_keyboard(ob):
    swaps = ob.get("swaps", {})
    rows = []
    for variant in ob_swap_variants(ob):
        base = UPGRADE_BASE_ITEM[variant]
        q = swaps.get(variant, 0)
        if q:
            rows.append([
                InlineKeyboardButton("➖", callback_data=f"ob:swap:-:{variant}"),
                InlineKeyboardButton(f"✅ {base} → {variant}: {q}", callback_data=f"ob:swap:+:{variant}"),
                InlineKeyboardButton("➕", callback_data=f"ob:swap:+:{variant}"),
            ])
        else:
            rows.append([InlineKeyboardButton(f"🔄 {base} o'rniga {variant}", callback_data=f"ob:swap:+:{variant}")])
    removes = ob.get("removes", [])
    low = {i.lower() for i in ob.get("item_list", [])}
    rm_btns = [InlineKeyboardButton(("✅ " if it in removes else "➖ ") + f"{it}siz", callback_data=f"ob:rm:{it}")
               for it in KOMPLEKT_ITEMS if it in low]
    rows += [rm_btns[i:i + 3] for i in range(0, len(rm_btns), 3)]
    rows.append([InlineKeyboardButton(
        "✅ Tayyor" if (swaps or removes) else "✅ Yo'q, oddiy komplekt", callback_data="ob:swap:done")])
    return InlineKeyboardMarkup(rows)


def ob_qty_keyboard():
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("➖", callback_data="ob:qty:-1"),
                InlineKeyboardButton("➕", callback_data="ob:qty:+1"),
            ],
            [InlineKeyboardButton("✅ Tasdiqlash", callback_data="ob:qty:confirm")],
            [InlineKeyboardButton("⬅️ Orqaga", callback_data="ob:qty:cancel")],
        ]
    )


def ob_qty_text(ob):
    if ob["qty_mode"] == "komplekt":
        return f"📦 Komplekt: nechta?\n\nHozirgi son: {ob['qty_value']} ta"
    if ob["qty_mode"] == "other_item":
        item_label = "komplekt (barchasi)" if ob["qty_item"] is None else ob["qty_item"]
        return f"📐 {ob['qty_other_model']}: {item_label}: nechta?\n\nHozirgi son: {ob['qty_value']} ta"
    return f"📐 {ob['qty_item']}: nechta?\n\nHozirgi son: {ob['qty_value']} ta"


async def buyurtma_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products ORDER BY model")
    models = [row[0] for row in cur.fetchall()]
    conn.close()

    if not models:
        await update.message.reply_text("Hozircha hech qanday model ro'yxatga olinmagan.")
        return

    context.user_data["ob"] = None
    buttons = [[InlineKeyboardButton(m.capitalize(), callback_data=f"ob:model:{m}")] for m in models]
    await update.message.reply_text(
        "🆕 Yangi buyurtma — modelni tanlang:", reply_markup=InlineKeyboardMarkup(buttons)
    )


async def ob_show_item_menu(query, ob):
    await query.edit_message_text(ob_item_menu_text(ob), reply_markup=ob_item_keyboard(ob))


async def ob_show_customer_menu(message_or_query, context, edit=False):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT DISTINCT customer FROM orders WHERE customer IS NOT NULL ORDER BY id DESC LIMIT 6"
    )
    customers = [row[0] for row in cur.fetchall()]
    conn.close()

    ob = context.user_data["ob"]
    ob["customer_options"] = customers

    buttons = [
        [InlineKeyboardButton(c, callback_data=f"ob:customer:pick:{i}")]
        for i, c in enumerate(customers)
    ]
    buttons.append([InlineKeyboardButton("✍️ Yangi mijoz yozish", callback_data="ob:customer:new")])
    buttons.append([InlineKeyboardButton("🚫 Mijozsiz davom etish", callback_data="ob:customer:skip")])

    text = "👤 Mijozni tanlang:"
    markup = InlineKeyboardMarkup(buttons)
    if edit:
        await message_or_query.edit_message_text(text, reply_markup=markup)
    else:
        await message_or_query.reply_text(text, reply_markup=markup)


async def ob_show_month_menu(message_or_query, edit=False):
    month_names_ordered = [
        "yanvar", "fevral", "mart", "aprel", "may", "iyun",
        "iyul", "avgust", "sentyabr", "oktyabr", "noyabr", "dekabr",
    ]
    buttons = []
    row = []
    for i, m in enumerate(month_names_ordered, start=1):
        row.append(InlineKeyboardButton(m.capitalize(), callback_data=f"ob:month:{m}"))
        if len(row) == 3:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)

    text = "📅 Muddat oyini tanlang:"
    markup = InlineKeyboardMarkup(buttons)
    if edit:
        await message_or_query.edit_message_text(text, reply_markup=markup)
    else:
        await message_or_query.reply_text(text, reply_markup=markup)


OB_VILOYAT_Q = "🚛 Viloyatga ketadimi? (viloyatga ketsa o'rnatilmaydi, narxdan yig'ish chegirmasi ayriladi)"
OB_VILOYAT_KB = InlineKeyboardMarkup([[
    InlineKeyboardButton("🚛 Ha, viloyatga", callback_data="ob:vil:ha"),
    InlineKeyboardButton("🏠 Yo'q", callback_data="ob:vil:yoq"),
]])


async def ob_finalize_order(update: Update, context: ContextTypes.DEFAULT_TYPE):
    ob = context.user_data.get("ob")
    if not ob:
        return
    reply_target = update.message or update.callback_query.message

    day = ob["day"]
    month = MONTH_NAMES[ob["month"]]
    deadline = compute_deadline(day, month)
    if deadline is None:
        await reply_target.reply_text("Sana noto'g'ri. Qaytadan /buyurtma tugmasini bosing.")
        context.user_data["ob"] = None
        context.user_data["awaiting"] = None
        return

    deadline_display = f"{day} {ob['month']}"
    model = ob["model"]
    customer = ob["customer"]

    entries = []  # (model, item_or_None, amount, mod_type)
    if ob["komplekt"]:
        entries.append((model, None, ob["komplekt_qty"], None))
        for variant, qty in ob.get("swaps", {}).items():
            if qty > 0:
                entries.append((model, variant, qty, "+"))
        for r in ob.get("removes", []):
            entries.append((model, r, ob["komplekt_qty"], "-"))
    for item, qty in ob["items"].items():
        entries.append((model, item, qty, None))
    for (other_model, item), qty in ob.get("extra_items", {}).items():
        entries.append((other_model, item, qty, None))

    conn = get_conn()
    cur = conn.cursor()
    now = datetime.now().isoformat(timespec="seconds")
    created = []
    for entry_model, item, amount, mod_type in entries:
        cur.execute(
            """
            INSERT INTO orders (model, item, amount, mod_type, deadline, deadline_display, customer, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'kutilmoqda', ?)
            """,
            (entry_model, item, amount, mod_type, deadline.isoformat(), deadline_display, customer, now),
        )
        created.append((cur.lastrowid, entry_model, item, amount, mod_type))

    guruh_id = created[0][0]
    cur.execute(
        f"UPDATE orders SET guruh_id = ? WHERE id IN ({','.join('?' for _ in created)})",
        [guruh_id] + [oid for oid, _, _, _, _ in created],
    )
    raqam = ob.get("raqam")
    if raqam:
        cur.execute("UPDATE orders SET tashqi_raqam = ? WHERE guruh_id = ?", (raqam, guruh_id))
    izoh = ob.get("izoh")
    if izoh:
        cur.execute("UPDATE orders SET izoh = ? WHERE guruh_id = ?", (izoh, guruh_id))
    if ob.get("dastavka"):
        cur.execute("UPDATE orders SET dastavka = 1 WHERE guruh_id = ?", (guruh_id,))

    entries_4 = list(entries)
    shortage_text = shortage_warning_for_new_order(cur, entries_4)

    conn.commit()
    conn.close()

    what_all = "\n".join(
        "• " + (
            f"{entry_model} komplekt ({amount} ta)" if item is None
            else f"🔄 {UPGRADE_BASE_ITEM.get(item, '')} o'rniga {item} ({amount} ta)" if mod_type == "+"
            else f"➖ {item}siz" if mod_type == "-"
            else f"{entry_model} {item} ({amount} ta)"
        )
        for _, entry_model, item, amount, mod_type in created
    )
    lines = [f"📝 Yangi buyurtma qabul qilindi — {order_label(guruh_id, raqam)}:", what_all]
    lines.append(f"Muddat: {deadline_display}")
    if customer:
        lines.append(f"Kimdan: {customer}")
    if izoh:
        lines.append(f"📝 Izoh: {izoh}")
    if ob.get("dastavka"):
        lines.append("🚛 Viloyatga")
    lines.append("Holati: Kutilmoqda")
    if is_owner(update):
        lines.append(order_price_line(guruh_id).strip())
    if shortage_text:
        lines.append(shortage_text)

    context.user_data["ob"] = None
    context.user_data["awaiting"] = None
    await reply_target.reply_text("\n".join(lines), reply_markup=menu_for(update))


async def ob_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    data = query.data

    if data == "ob:noop":
        return

    if data == "ob:cancel":
        context.user_data["ob"] = None
        context.user_data["awaiting"] = None
        await query.edit_message_text("Bekor qilindi.")
        return

    if data.startswith("ob:model:"):
        model = data.split(":", 2)[2]
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT item FROM products WHERE model = ? ORDER BY item", (model,))
        item_list = [row[0] for row in cur.fetchall()]
        conn.close()

        context.user_data["ob"] = {
            "model": model,
            "item_list": item_list,
            "items": {},
            "extra_items": {},
            "komplekt": False,
            "komplekt_qty": 1,
            "customer": None,
            "day": None,
            "month": None,
        }
        ob = context.user_data["ob"]
        await ob_show_item_menu(query, ob)
        return

    ob = context.user_data.get("ob")
    if ob is None:
        await query.edit_message_text("Sessiya tugagan. Qaytadan '🆕 Buyurtma' tugmasini bosing.")
        return

    if data == "ob:othermodel":
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT model FROM products ORDER BY model")
        other_models = [row[0] for row in cur.fetchall() if row[0] != ob["model"]]
        conn.close()
        if not other_models:
            await query.answer("Boshqa model topilmadi.", show_alert=True)
            return
        buttons = [
            [InlineKeyboardButton(m.capitalize(), callback_data=f"ob:othermodel:pick:{m}")]
            for m in other_models
        ]
        buttons.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="ob:othermodel:back")])
        await query.edit_message_text("🔁 Qaysi modeldan detal qo'shamiz?", reply_markup=InlineKeyboardMarkup(buttons))
        return

    if data == "ob:othermodel:back":
        await ob_show_item_menu(query, ob)
        return

    if data.startswith("ob:othermodel:pick:"):
        other_model = data.split(":", 3)[3]
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT item FROM products WHERE model = ? ORDER BY item", (other_model,))
        other_item_list = [row[0] for row in cur.fetchall()]
        conn.close()
        ob["other_model_pending"] = other_model
        ob["other_item_list"] = other_item_list
        buttons = [
            [InlineKeyboardButton(it, callback_data=f"ob:othermodel:item:{other_model}|{it}")]
            for it in other_item_list
        ]
        if model_has_komplekt(other_item_list):
            buttons.append([InlineKeyboardButton("📦 Komplekt (barchasi)", callback_data=f"ob:othermodel:komplekt:{other_model}")])
        buttons.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="ob:othermodel")])
        await query.edit_message_text(
            f"🔁 {other_model.capitalize()} — qaysi detal?", reply_markup=InlineKeyboardMarkup(buttons)
        )
        return

    if data.startswith("ob:othermodel:komplekt:"):
        other_model = data.split(":", 3)[3]
        ob["qty_mode"] = "other_item"
        ob["qty_other_model"] = other_model
        ob["qty_item"] = None
        ob["qty_value"] = ob["extra_items"].get((other_model, None), 1)
        await query.edit_message_text(ob_qty_text(ob), reply_markup=ob_qty_keyboard())
        return

    if data.startswith("ob:othermodel:item:"):
        rest = data[len("ob:othermodel:item:"):]
        other_model, item = rest.split("|", 1)
        ob["qty_mode"] = "other_item"
        ob["qty_other_model"] = other_model
        ob["qty_item"] = item
        ob["qty_value"] = ob["extra_items"].get((other_model, item), 1)
        await query.edit_message_text(ob_qty_text(ob), reply_markup=ob_qty_keyboard())
        return

    if data.startswith("ob:item:"):
        item = data[len("ob:item:"):]
        ob["qty_mode"] = "item"
        ob["qty_item"] = item
        ob["qty_value"] = ob["items"].get(item, 1)
        await query.edit_message_text(ob_qty_text(ob), reply_markup=ob_qty_keyboard())
        return

    if data == "ob:komplekt":
        ob["qty_mode"] = "komplekt"
        ob["qty_value"] = ob.get("komplekt_qty", 1)
        await query.edit_message_text(ob_qty_text(ob), reply_markup=ob_qty_keyboard())
        return

    if data in ("ob:qty:+1", "ob:qty:-1"):
        delta = 1 if data.endswith("+1") else -1
        ob["qty_value"] = max(1, ob["qty_value"] + delta)
        await query.edit_message_text(ob_qty_text(ob), reply_markup=ob_qty_keyboard())
        return

    if data == "ob:qty:cancel":
        await ob_show_item_menu(query, ob)
        return

    if data == "ob:swap:menu":
        await query.edit_message_text(ob_swap_text(ob), reply_markup=ob_swap_keyboard(ob))
        return

    if data.startswith("ob:swap:+:") or data.startswith("ob:swap:-:"):
        variant = data.split(":", 3)[3]
        swaps = ob.setdefault("swaps", {})
        q = swaps.get(variant, 0) + (1 if data.startswith("ob:swap:+:") else -1)
        q = max(0, min(q, ob.get("komplekt_qty", 1)))
        if q:
            swaps[variant] = q
        else:
            swaps.pop(variant, None)
        try:
            await query.edit_message_text(ob_swap_text(ob), reply_markup=ob_swap_keyboard(ob))
        except BadRequest:
            pass
        return

    if data.startswith("ob:rm:"):
        it = data[6:]
        removes = ob.setdefault("removes", [])
        if it in removes:
            removes.remove(it)
        elif it in KOMPLEKT_ITEMS:
            removes.append(it)
        try:
            await query.edit_message_text(ob_swap_text(ob), reply_markup=ob_swap_keyboard(ob))
        except BadRequest:
            pass
        return

    if data == "ob:swap:done":
        await ob_show_item_menu(query, ob)
        return

    if data == "ob:qty:confirm":
        if ob["qty_mode"] == "komplekt":
            ob["komplekt"] = True
            ob["komplekt_qty"] = ob["qty_value"]
            swaps = ob.setdefault("swaps", {})
            for v in list(swaps):
                swaps[v] = min(swaps[v], ob["komplekt_qty"])
            await query.edit_message_text(ob_swap_text(ob), reply_markup=ob_swap_keyboard(ob))
        elif ob["qty_mode"] == "other_item":
            key = (ob["qty_other_model"], ob["qty_item"])
            ob["extra_items"][key] = ob["qty_value"]
            await ob_show_item_menu(query, ob)
        else:
            ob["items"][ob["qty_item"]] = ob["qty_value"]
            await ob_show_item_menu(query, ob)
        return

    if data == "ob:items:done":
        if not ob["items"] and not ob["komplekt"] and not ob.get("extra_items"):
            await query.answer("Kamida bitta detal, komplekt, yoki boshqa modeldan detal tanlang.", show_alert=True)
            return
        await ob_show_customer_menu(query, context, edit=True)
        return

    if data.startswith("ob:customer:pick:"):
        idx = int(data.split(":", 3)[3])
        ob["customer"] = ob["customer_options"][idx]
        await ob_show_month_menu(query, edit=True)
        return

    if data == "ob:customer:skip":
        ob["customer"] = None
        await ob_show_month_menu(query, edit=True)
        return

    if data == "ob:customer:new":
        context.user_data["awaiting"] = "buyurtma_customer"
        await query.edit_message_text("✍️ Mijoz nomini yozing:")
        return

    if data == "ob:izoh:skip":
        if not ob or context.user_data.get("awaiting") != "buyurtma_izoh":
            await query.edit_message_text("Bu so'rov eskirgan.")
            return
        ob["izoh"] = None
        context.user_data["awaiting"] = None
        await query.edit_message_text("📝 Izoh: yo'q")
        await query.message.reply_text(OB_VILOYAT_Q, reply_markup=OB_VILOYAT_KB)
        return

    if data in ("ob:vil:ha", "ob:vil:yoq"):
        ob["dastavka"] = data == "ob:vil:ha"
        await query.edit_message_text("🚛 Viloyatga ketadi" if ob["dastavka"] else "🏠 Viloyatga emas (o'rnatiladi)")
        await ob_finalize_order(update, context)
        return

    if data.startswith("ob:month:"):
        month = data.split(":", 2)[2]
        ob["month"] = month
        context.user_data["awaiting"] = "buyurtma_day"
        await query.edit_message_text(f"📅 Oy: {month.capitalize()}\n\nEndi kunni raqam bilan yozing (masalan: 14):")
        return


async def tayyor_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data["awaiting"] = None
    context.user_data["ob"] = None
    await update.message.reply_text("Tayyor. Bosh menyuga qaytdik.", reply_markup=menu_for(update))


async def handle_awaiting_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    awaiting = context.user_data.get("awaiting")
    if not awaiting:
        return  # oddiy xabar, buyruq emas - e'tiborsiz qoldiramiz

    text = (update.message.text or "").strip()

    if awaiting in ("zk_izoh", "zk_sana", "zk_son"):
        await zk_text(update, context, awaiting, text)
        return

    if awaiting == "buyurtma_customer":
        ob = context.user_data.get("ob")
        if ob is None:
            context.user_data["awaiting"] = None
            return
        ob["customer"] = text
        context.user_data["awaiting"] = None
        await ob_show_month_menu(update.message)
        return

    if awaiting == "buyurtma_day":
        ob = context.user_data.get("ob")
        if ob is None:
            context.user_data["awaiting"] = None
            return
        if not text.isdigit():
            await update.message.reply_text("Kunni faqat raqam bilan yozing. Misol: 14")
            return
        ob["day"] = int(text)
        if compute_deadline(ob["day"], MONTH_NAMES[ob["month"]]) is None:
            await update.message.reply_text("Sana noto'g'ri. Qaytadan /buyurtma tugmasini bosing.")
            context.user_data["ob"] = None
            context.user_data["awaiting"] = None
            return
        context.user_data["awaiting"] = "buyurtma_raqam"
        await update.message.reply_text(
            "🔢 Guruhdagi buyurtma raqamini yozing (masalan: 20).\n"
            "Guruhda bu buyurtma qaysi raqam bilan yozilgan bo'lsa, shuni kiriting."
        )
        return

    if awaiting == "buyurtma_raqam":
        ob = context.user_data.get("ob")
        if ob is None:
            context.user_data["awaiting"] = None
            return
        raqam = text.strip().lstrip("#№").rstrip(").:").strip()
        if not raqam.isdigit():
            await update.message.reply_text("Raqamni faqat son bilan yozing. Misol: 20")
            return
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT DISTINCT guruh_id FROM orders WHERE tashqi_raqam = ? AND status = 'kutilmoqda'",
            (raqam,),
        )
        dup = cur.fetchone()
        conn.close()
        if dup:
            await update.message.reply_text(
                f"⚠️ №{raqam} raqamli buyurtma allaqachon kutilmoqda (bot raqami: {dup[0]}).\n"
                "Boshqa raqam yozing (yoki bekor qilish uchun '✅ Tayyor' tugmasini bosing)."
            )
            return
        ob["raqam"] = raqam
        context.user_data["awaiting"] = "buyurtma_izoh"
        await update.message.reply_text(
            "📝 Izoh bormi? (masalan: krovat 110 lik, ruchkasi boshqacha)\n"
            "Yozib yuboring yoki izoh bo'lmasa tugmani bosing.",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🚫 Izohsiz", callback_data="ob:izoh:skip")]]
            ),
        )
        return

    if awaiting == "buyurtma_izoh":
        ob = context.user_data.get("ob")
        if ob is None:
            context.user_data["awaiting"] = None
            return
        ob["izoh"] = text
        context.user_data["awaiting"] = None
        await update.message.reply_text(OB_VILOYAT_Q, reply_markup=OB_VILOYAT_KB)
        return

    if awaiting == "new_oyna_name":
        context.user_data["awaiting"] = None
        name = text.strip().lower()
        if not name:
            await update.message.reply_text("Nom bo'sh bo'lmasligi kerak. Qaytadan /oyna deb yozing.")
            return
        oy = context.user_data.setdefault("oy", {})
        oy["name"] = name
        oy["qty"] = 1
        await update.message.reply_text(
            f"🪟 {name} — nechta kirim qilinadi?\n\nHozirgi son: {oy['qty']} ta",
            reply_markup=oy_qty_keyboard(),
        )
        return

    if awaiting == "worker_name_for_order":
        guruh_id = context.user_data.get("pending_order_id")
        context.user_data["awaiting"] = None
        context.user_data["pending_order_id"] = None
        if guruh_id is None:
            return
        context.user_data["pending_new_worker"] = {"guruh_id": guruh_id, "name": text}
        buttons = InlineKeyboardMarkup(
            [
                [InlineKeyboardButton("✅ Ha, to'g'ri", callback_data="neww:confirm")],
                [InlineKeyboardButton("❌ Yo'q, qayta yozaman", callback_data="neww:retry")],
            ]
        )
        await update.message.reply_text(
            f"Yangi ishchi: '{text}' — shu nom to'g'rimi?", reply_markup=buttons
        )
        return

    if awaiting in ("chala_izoh", "chala_pul"):
        await chala_text(update, context, awaiting, text)
        return

    if awaiting in ("fur_kirim", "fur_sanoq", "fur_min", "fur_newname", "fur_newqty"):
        await fur_text(update, context, awaiting, text)
        return

    if awaiting in ("mij_tolov", "mij_qarz"):
        await mijoz_text(update, context, awaiting, text)
        return

    if awaiting == "ko_summa":
        await kassa_olindi_amount(update, context, text)
        return

    if awaiting == "wk_avans":
        await wk_avans_amount(update, context, text)
        return

    if awaiting in ("kassa_berdi", "kassa_maosh"):
        await kassa_request(update, context, "berdi" if awaiting == "kassa_berdi" else "maosh", text)
        return

    if awaiting == "amount_received_for_order":
        pending = context.user_data.get("pending_payment")
        if pending is None:
            context.user_data["awaiting"] = None
            return
        parsed = parse_money_amount(text)
        if parsed is None:
            await update.message.reply_text(
                "Iltimos, faqat son kiriting (masalan 0 yoki 1500000 - dollarda), "
                "yoki so'mda bo'lsa oxiriga 'som' qo'shing (masalan 4000000som)."
            )
            return  # awaiting holati saqlanadi, qayta urinib ko'radi
        received, was_som = parsed
        if was_som:
            await update.message.reply_text(
                f"💱 So'm deb tanildi, kursga ko'ra (~{get_exchange_rate():,} so'm/$) ${received} deb hisoblanadi.".replace(",", " ")
            )
        expected = pending["expected_value"] or 0
        cash = parse_cash(text) or ("usd", received)
        if received > 0 and (expected == 0 or received > expected * 1.3 + 20):
            pending["received"] = received
            pending["cash"] = cash
            context.user_data["awaiting"] = None
            conn = get_conn()
            cur = conn.cursor()
            cur.execute("SELECT MAX(dastavka) FROM orders WHERE guruh_id = ?", (pending["guruh_id"],))
            dr = cur.fetchone()
            conn.close()
            sabab = []
            if dr and dr[0]:
                sabab.append("• buyurtma 'dastavka' (o'rnatishsiz) deb belgilangan — dastavka narxi bo'yicha hisoblandi")
            sabab.append("• ba'zi detallarga sotish narxi yozilmagan")
            sabab.append("• buyurtma tarkibi noto'g'ri (masalan komplekt detallarga bo'lib yozilgan)")
            await update.message.reply_text(
                f"⚠️ Kutilgan narx: {format_money(expected, 'usd')}, siz yozdingiz: {format_money(received, 'usd')}.\n"
                "Farq juda katta. Ehtimol:\n" + "\n".join(sabab) + "\n\nShunday yozaveraymi?",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ To'g'ri, yozaver", callback_data="pc:ok"),
                    InlineKeyboardButton("❌ Bekor, tekshiraman", callback_data="pc:no"),
                ]]),
            )
            return
        context.user_data["awaiting"] = None
        context.user_data["pending_payment"] = None
        result_text = await finalize_payment(
            update.effective_user,
            pending["guruh_id"],
            pending["worker"],
            pending["customer"],
            pending["expected_value"],
            received,
            cash=cash,
            bot=context.bot,
        )
        private = bool(update.effective_chat and update.effective_chat.type == "private")
        await update.message.reply_text(result_text, reply_markup=menu_for(update) if private else None)
        await ask_chala_question(update.message, pending["guruh_id"])
        return

    args = text.split()
    await change_stock_core(update, context, awaiting, args)
    # awaiting rejimi saqlanib qoladi - foydalanuvchi '✅ Tayyor' bosguncha
    # ketma-ket yana mahsulot yozishi mumkin.


def get_rate(cur, turi: str, model: str, item: str) -> int:
    """Narxni topadi: avval model uchun maxsus belgilangan narxni, topilmasa
    umumiy (barcha modellar uchun) narxni qaytaradi. Hech narsa topilmasa 0."""
    cur.execute(
        "SELECT rate FROM narxlar WHERE turi = ? AND model = ? AND item = ?",
        (turi, model, item),
    )
    row = cur.fetchone()
    if row:
        return row[0]
    cur.execute(
        "SELECT rate FROM narxlar WHERE turi = ? AND model = '' AND item = ?",
        (turi, item),
    )
    row = cur.fetchone()
    return row[0] if row else 0


def format_money(amount: int, currency: str = "som") -> str:
    """Summani chiroyli formatlaydi. currency='usd' bo'lsa dollar belgisi bilan,
    aks holda so'm bilan (ming ajratuvchi bo'shliq)."""
    formatted = f"{amount:,}".replace(",", " ")
    if currency == "usd":
        return f"{formatted}$"
    return f"{formatted} so'm"


def stock_indicator(quantity: int) -> str:
    if quantity <= 0:
        return "🔴"
    if quantity <= LOW_STOCK_THRESHOLD:
        return "🟡"
    return "🟢"


async def qoldiq(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    args = context.args
    conn = get_conn()
    cur = conn.cursor()

    if args:
        product_display = " ".join(args).strip()
        product_key = normalize_product_name(product_display)
        cur.execute("SELECT name, model, item, quantity FROM products WHERE name = ?", (product_key,))
        row = cur.fetchone()
        if row is None:
            conn.close()
            await update.message.reply_text(f"'{product_display}' ro'yxatda topilmadi.")
            return

        name, model, item, quantity = row
        total_demand = compute_all_pending_demand(cur)
        reserved = total_demand.get((model, item), 0)
        free = quantity - reserved
        spinka_line = None
        conn.close()

        lines = [f"{stock_indicator(quantity)} {name}: {quantity} ta (skladda)"]
        if reserved:
            lines.append(f"   📝 Band qilingan (kutilmoqda buyurtmalar): {reserved} ta")
            lines.append(f"   ✅ Erkin (yangi buyurtmaga bo'sh): {free} ta")
        if spinka_line:
            lines.append(spinka_line)
        await update.message.reply_text("\n".join(lines))
        return

    conn.close()
    # Argumentsiz chaqirilsa - modellar tugmalarini ko'rsatamiz (xuddi /modellar kabi).
    await modellar(update, context)


BOT_VERSION = "2026-12-17 (76) | ruchkalar: model bo'yicha furnitura, /furyukla jadvaldan"

KOMPLEKT_ITEMS = ["shkaf", "krovat", "tumba", "kamod", "parta"]

# Standart komplekt detalini "yangilangan variant" bilan almashtirish uchun ishlatiladi
# (masalan krovat110 - krovatning kattaroq varianti, shkaf4eshik - shkafning 4 eshikli varianti).
# Buyurtmada "+variant" qatori bo'lsa-yu, lekin mos "-standart" qatori yozilmagan bo'lsa ham,
# standart detal komplekt yoyilganda zaxiradan AVTOMATIK chiqarib tashlanadi (ikki marta
# ayirilib ketmasligi uchun - variant allaqachon o'zining alohida qatorida ayriladi).
UPGRADE_BASE_ITEM = {
    "krovat110": "krovat",
    "shkaf4eshik": "shkaf",
}


def upgrade_auto_exclusions(entries):
    """entries - [(model, item_or_None, amount, mod_type), ...]. Shu guruhda '+variant'
    qatori bo'lgan modellar uchun, mos standart detalni avtomatik chetlatish kerakligini
    aniqlaydi. Qaytaradi: {model: {excluded_item, ...}}."""
    extra_excluded = {}
    for entry_model, item, amount, mod_type in entries:
        if mod_type == "+" and item in UPGRADE_BASE_ITEM:
            base_item = UPGRADE_BASE_ITEM[item]
            extra_excluded.setdefault(entry_model, set()).add(base_item)
    return extra_excluded


async def komplektlar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products ORDER BY model")
    all_models = [row[0] for row in cur.fetchall()]
    if not all_models:
        conn.close()
        await update.message.reply_text("Hozircha hech qanday model ro'yxatga olinmagan.")
        return

    cur.execute("SELECT model, item, quantity FROM products")
    stock = {(m, i): q for m, i, q in cur.fetchall()}
    total_demand = compute_all_pending_demand(cur)
    conn.close()

    results = []
    for model in all_models:
        counts = {}
        for item in KOMPLEKT_ITEMS:
            qty = stock.get((model, item), 0)
            reserved = total_demand.get((model, item), 0)
            counts[item] = qty - reserved
        min_item = min(counts, key=lambda it: counts[it])
        min_count = counts[min_item]
        results.append((model, min_count, min_item, counts))

    results.sort(key=lambda r: -r[1])

    lines = ["📦 Modellar bo'yicha TAYYOR KOMPLEKT soni (erkin, band qilinmagan):\n"]
    for model, min_count, min_item, counts in results:
        icon = stock_indicator(min_count)
        lines.append(f"{icon} {model.capitalize()}: {min_count} ta komplekt (yetishmovchi: {min_item})")

    lines.append(
        f"\n📝 Komplekt = {' + '.join(KOMPLEKT_ITEMS)}. Eng kam bo'lgan detal soni komplekt sonini belgilaydi."
    )
    await update.message.reply_text("\n".join(lines))


def tayyor_modellar_text():
    """Do'konlar uchun: hozir sotish mumkin bo'lgan (band qilinmagan, krovati boshli) to'liq komplektlar."""
    ready = [(n, model) for model, n in tayyor_counts().items() if n > 0]
    ready.sort(key=lambda x: (-x[0], x[1]))
    when = datetime.now(TASHKENT_TZ).strftime("%d.%m.%Y, %H:%M")
    if not ready:
        return f"✅ HOZIR TAYYOR KOMPLEKTLAR\n\nHozircha tayyor komplekt yo'q.\n\n📅 {when} holatiga"
    lines = ["✅ HOZIR TAYYOR KOMPLEKTLAR", ""]
    for n, model in ready:
        lines.append(f"🛏 {model.capitalize()} — {n} ta komplekt")
    lines += ["", f"📅 {when} holatiga"]
    return "\n".join(lines)


async def tayyor_modellar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/tayyor - guruhda hamma (do'kon egalari ham), shaxsiy chatda hamma ko'ra oladi."""
    await update.effective_message.reply_text(tayyor_modellar_text())


async def modellar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products ORDER BY model")
    rows = cur.fetchall()
    conn.close()

    if not rows:
        await update.message.reply_text("Hozircha hech qanday model ro'yxatga olinmagan.")
        return

    buttons = [
        [InlineKeyboardButton(model.capitalize(), callback_data=f"model:{model}")]
        for (model,) in rows
    ]
    await update.message.reply_text(
        "📋 Modelni tanlang:", reply_markup=InlineKeyboardMarkup(buttons)
    )


async def model_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    if not query.data.startswith("model:"):
        return
    model = query.data.split(":", 1)[1]

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT item, quantity FROM products WHERE model = ? ORDER BY item",
        (model,),
    )
    rows = cur.fetchall()
    total_demand = compute_all_pending_demand(cur)
    spinka_block = []
    conn.close()

    if not rows:
        await query.edit_message_text(f"'{model}' bo'yicha mahsulot topilmadi.")
        return

    total = sum(qty for _, qty in rows)
    lines = [f"📦 {model.capitalize()} (jami {total} ta):\n"]
    any_reserved = False
    for item, quantity in rows:
        reserved = total_demand.get((model, item), 0)
        if reserved:
            any_reserved = True
            free = quantity - reserved
            lines.append(
                f"{stock_indicator(quantity)} {item}: {quantity} ta (band: {reserved}, erkin: {free})"
            )
        else:
            lines.append(f"{stock_indicator(quantity)} {item}: {quantity} ta")
    lines.extend(spinka_block)
    if any_reserved:
        lines.append("\n📝 \"Band\" - hali 'kutilmoqda' bo'lgan buyurtmalarga ajratilgan miqdor.")
    await query.edit_message_text("\n".join(lines))


async def tarix(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    args = context.args
    if not args:
        await update.message.reply_text("Foydalanish: /tarix <model> <detal> [soni]\nMisol: /tarix laura tumba 10")
        return

    limit = 10
    name_parts = args
    if args[-1].isdigit():
        limit = int(args[-1])
        name_parts = args[:-1]

    product_display = " ".join(name_parts).strip()
    if not product_display:
        await update.message.reply_text("Mahsulot nomini kiriting.")
        return

    product_key = normalize_product_name(product_display)
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT change_type, amount, user_name, created_at FROM transactions
        WHERE product = ? ORDER BY id DESC LIMIT ?
        """,
        (product_key, limit),
    )
    rows = cur.fetchall()
    conn.close()

    if not rows:
        await update.message.reply_text(f"'{product_display}' bo'yicha hech qanday harakat topilmadi.")
        return

    lines = [f"🕓 '{product_display}' tarixi (oxirgi {len(rows)} ta):\n"]
    for change_type, amount, user_name, created_at in rows:
        emoji = "📥" if change_type == "kirim" else "📤"
        lines.append(f"{emoji} {created_at} — {amount} ta ({change_type}) — {user_name}")
    await update.message.reply_text("\n".join(lines))


async def ochir(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    args = context.args
    if not args:
        await update.message.reply_text("Foydalanish: /ochir <model> <detal>")
        return
    product_display = " ".join(args).strip()
    product_key = normalize_product_name(product_display)

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM products WHERE name = ?", (product_key,))
    deleted = cur.rowcount
    conn.commit()
    conn.close()

    if deleted:
        await update.message.reply_text(f"'{product_display}' ro'yxatdan o'chirildi.")
    else:
        await update.message.reply_text(f"'{product_display}' ro'yxatda topilmadi.")


async def tozalash(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or args[0].lower() != "hammasi":
        await update.message.reply_text(
            "Bu buyruq BARCHA mahsulotlar sonini 0 ga qaytaradi "
            "(ro'yxat - model va detal nomlari - saqlanib qoladi).\n\n"
            "Tasdiqlash uchun aynan shu yozing:\n"
            "/tozalash hammasi"
        )
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM products")
    total = cur.fetchone()[0]
    cur.execute("UPDATE products SET quantity = 0")
    conn.commit()
    conn.close()

    await update.message.reply_text(
        f"🧹 Tozalandi. {total} ta mahsulotning barchasi 0 taga qaytarildi.\n"
        "Endi /kirim orqali haqiqiy sonlarni qaytadan kiritishingiz mumkin."
    )


async def buyurtmalartozalash(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or args[0].upper() != "TASDIQ":
        await update.message.reply_text(
            "Bu buyruq BARCHA buyurtmalar tarixini butunlay o'chiradi:\n"
            "• Buyurtmalar (kutilayotgan va bajarilgan)\n"
            "• Ishchi puli yozuvlari (ish haqi tarixi)\n"
            "• Mijozlar bilan hisob-kitob (kim qancha to'lagan)\n"
            "• Guruhdan kelgan tasdiqlanmagan takliflar\n\n"
            "❗ Narxlar, model ro'yxati, ishchi bog'lanishi, sozlamalar TEGILMAYDI - "
            "faqat buyurtma tarixi tozalanadi.\n\n"
            "Tasdiqlash uchun aynan shu yozing:\n"
            "/buyurtmalartozalash TASDIQ"
        )
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM orders")
    orders_count = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM work_log WHERE turi = 'yigish'")
    work_count = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM mijoz_tolovlar")
    tolov_count = cur.fetchone()[0]

    cur.execute("DELETE FROM orders")
    cur.execute("DELETE FROM work_log WHERE turi = 'yigish'")
    cur.execute("DELETE FROM mijoz_tolovlar")
    cur.execute("DELETE FROM pending_group_orders")
    conn.commit()
    conn.close()

    await update.message.reply_text(
        f"🧹 Tozalandi:\n"
        f"• {orders_count} ta buyurtma qatori o'chirildi\n"
        f"• {work_count} ta yig'ish puli yozuvi o'chirildi\n"
        f"• {tolov_count} ta mijoz to'lov yozuvi o'chirildi\n\n"
        "Narxlar, modellar va sozlamalar saqlanib qoldi. "
        "Endi /buyurtma orqali haqiqiy buyurtmalarni qaytadan kiritishingiz mumkin."
    )


async def narx(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Foydalanish: /narx <upakovka|yigish|sotish|spinka> <detal> <summa>\n"
        "Misol: /narx upakovka shkaf 5000\n"
        "Misol: /narx yigish shkaf 15000\n"
        "Misol: /narx sotish komplekt 1500000  (mijozga sotish narxi)\n"
        "Misol: /narx sotishayirish krovat 800000  (komplektdan ayirilganda kamayadigan summa)\n"
        "Misol: /narx spinka spinka 15000  (barcha modellar uchun spinka qoqish narxi)\n"
        "Komplekt uchun: /narx yigish komplekt 100000\n\n"
        "Bitta modelga maxsus narx uchun: /modelnarx <upakovka|yigish|sotish|spinka> <model> <detal> <summa>"
    )
    if len(args) < 3 or args[0].lower() not in ("upakovka", "yigish", "sotish", "sotishayirish", "dastavkanarxi", "spinka", "farqnarxi", "viloyat") or not args[-1].isdigit():
        await update.message.reply_text(usage)
        return

    turi = args[0].lower()
    rate = int(args[-1])
    item = " ".join(args[1:-1]).lower()
    if not item:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO narxlar (turi, model, item, rate) VALUES (?, '', ?, ?) "
        "ON CONFLICT(turi, model, item) DO UPDATE SET rate = excluded.rate",
        (turi, item, rate),
    )
    conn.commit()
    conn.close()

    turi_label = {"upakovka": "Upakovka", "yigish": "Yig'ish", "sotish": "Sotish", "sotishayirish": "Sotish (ayirish)", "dastavkanarxi": "Dastavka narxi", "spinka": "Spinka qoqish", "farqnarxi": "Farq narxi", "viloyat": "Viloyat chegirmasi"}[turi]
    currency = "usd" if turi in ("sotish", "sotishayirish", "dastavkanarxi", "farqnarxi", "viloyat") else "som"
    await update.message.reply_text(
        f"✅ {turi_label} — '{item}' (barcha modellar) narxi: {format_money(rate, currency)} deb belgilandi."
    )


async def modelnarx(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = [a.lower() for a in context.args]
    usage = (
        "Foydalanish: /modelnarx <upakovka|yigish|sotish|spinka> <model> <detal> <summa>\n"
        "Misol: /modelnarx yigish bella spalniy shkaf 20000\n"
        "Misol: /modelnarx sotish neo komplekt 1800000\n"
        "Misol: /modelnarx spinka bella krovat 15000\n\n"
        "Bu faqat ko'rsatilgan modelga tegishli, boshqa modellar umumiy narxda qoladi."
    )
    if len(args) < 4 or args[0] not in ("upakovka", "yigish", "sotish", "sotishayirish", "dastavkanarxi", "spinka", "farqnarxi", "viloyat") or not args[-1].isdigit():
        await update.message.reply_text(usage)
        return

    turi = args[0]
    rate = int(args[-1])
    middle = args[1:-1]  # <model...> <detal>

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))

    model = None
    item = None
    for candidate in all_models:
        candidate_tokens = candidate.split()
        if middle[: len(candidate_tokens)] == candidate_tokens:
            model = candidate
            item = " ".join(middle[len(candidate_tokens) :])
            break

    if model is None or not item:
        conn.close()
        await update.message.reply_text(
            f"Model yoki detal topilmadi.\nMavjud modellar: {', '.join(sorted(set(all_models)))}\n\n"
            + usage
        )
        return

    cur.execute(
        "INSERT INTO narxlar (turi, model, item, rate) VALUES (?, ?, ?, ?) "
        "ON CONFLICT(turi, model, item) DO UPDATE SET rate = excluded.rate",
        (turi, model, item, rate),
    )
    conn.commit()
    conn.close()

    turi_label = {"upakovka": "Upakovka", "yigish": "Yig'ish", "sotish": "Sotish", "sotishayirish": "Sotish (ayirish)", "dastavkanarxi": "Dastavka narxi", "spinka": "Spinka qoqish", "farqnarxi": "Farq narxi", "viloyat": "Viloyat chegirmasi"}[turi]
    currency = "usd" if turi in ("sotish", "sotishayirish", "dastavkanarxi", "farqnarxi", "viloyat") else "som"
    await update.message.reply_text(
        f"✅ {turi_label} — '{model} {item}' uchun maxsus narx: {format_money(rate, currency)}."
    )


async def narxtozalash(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    # Eski xato: bir xabarda bir nechta /narx qatori yuborilganda, ular bitta uzun
    # "detal" nomiga yopishib qolgan (ichida '/narx' so'zi bor). Shularni topib tozalaymiz.
    cur.execute("SELECT turi, model, item, rate FROM narxlar WHERE item LIKE '%/narx%'")
    rows = cur.fetchall()

    if not rows:
        conn.close()
        await update.message.reply_text("Hech qanday chalkash yozuv topilmadi. Ro'yxat toza.")
        return

    cur.execute("DELETE FROM narxlar WHERE item LIKE '%/narx%'")
    conn.commit()
    conn.close()

    lines = [f"🧹 {len(rows)} ta chalkash yozuv o'chirildi:\n"]
    for turi, model, item, rate in rows:
        prefix = f"{model} " if model else ""
        lines.append(f"• [{turi}] {prefix}{item[:40]}...")
    await update.message.reply_text("\n".join(lines))


async def narxlar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT turi, model, item, rate FROM narxlar ORDER BY turi, model, item")
    rows = cur.fetchall()
    conn.close()

    if not rows:
        await update.message.reply_text(
            "Hozircha hech qanday narx belgilanmagan.\nQo'shish: /narx <upakovka|yigish> <detal> <summa>"
        )
        return

    lines = ["💰 Narxlar:"]
    current_turi = None
    turi_icons = {"upakovka": "📦", "yigish": "🚚", "sotish": "🏷️", "sotishayirish": "➖", "dastavkanarxi": "🚚", "spinka": "🔨", "farqnarxi": "🔀", "viloyat": "🚛"}
    turi_labels = {"upakovka": "Upakovka", "yigish": "Yig'ish", "sotish": "Sotish (qo'shilganda)", "sotishayirish": "Sotish (ayirilganda)", "dastavkanarxi": "Dastavka narxi (o'rnatishsiz)", "spinka": "Spinka qoqish", "farqnarxi": "Farq narxi (o'rnatilsin-o'rnatilmasin bir xil)", "viloyat": "Viloyat chegirmasi (viloyatga ketsa sotishdan ayriladi)"}
    for turi, model, item, rate in rows:
        if turi != current_turi:
            icon = turi_icons.get(turi, "•")
            label = turi_labels.get(turi, turi)
            lines.append(f"\n{icon} {label}:")
            current_turi = turi
        currency = "usd" if turi in ("sotish", "sotishayirish", "dastavkanarxi", "farqnarxi", "viloyat") else "som"
        shown_item = "spinka (110 lik krovat)" if item == "spinka110" else item
        if model:
            lines.append(f"• {model} {shown_item} (maxsus): {format_money(rate, currency)}")
        else:
            lines.append(f"• {item}: {format_money(rate, currency)}")
    await update.message.reply_text("\n".join(lines))



async def maoshdebug(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT worker, COUNT(*), SUM(total) FROM work_log WHERE paid = 0 GROUP BY worker"
    )
    grouped_rows = cur.fetchall()
    cur.execute("SELECT DISTINCT worker FROM work_log WHERE paid = 0 ORDER BY worker")
    distinct_rows = cur.fetchall()
    conn.close()

    lines = ["🔍 Tashxis — to'lanmagan ishlar (worker ustuni bo'yicha, GROUP BY):\n"]
    if not grouped_rows:
        lines.append("(hech qanday to'lanmagan yozuv yo'q)")
    for worker, count, total in grouped_rows:
        lines.append(f"• repr={worker!r} — {count} ta yozuv, jami {format_money(total or 0, 'som')}")

    lines.append("\n🔍 SELECT DISTINCT worker natijasi:\n")
    if not distinct_rows:
        lines.append("(bo'sh)")
    for (worker,) in distinct_rows:
        lines.append(f"• repr={worker!r}")

    await send_chunked(update.message, lines)


async def ishchilar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT name FROM workers ORDER BY name")
    names = [row[0] for row in cur.fetchall()]
    cur.execute("SELECT worker_name, telegram_id FROM worker_accounts")
    linked = dict(cur.fetchall())
    conn.close()

    if not names:
        await update.message.reply_text("Hozircha hech qanday ishchi qo'shilmagan.")
        return

    lines = ["👷 Ishchilar:\n"]
    for name in names:
        if name in linked:
            lines.append(f"• {name} — bog'langan (kirim qila oladi)")
        else:
            lines.append(f"• {name} — bog'lanmagan")
    lines.append("\nBog'lash: /ishchiulash <ism> <telegram ID>")
    await update.message.reply_text("\n".join(lines))


async def ishchiulash(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) < 2 or not args[-1].isdigit():
        await update.message.reply_text(
            "Foydalanish: /ishchiulash <ism> <telegram ID>\n"
            "Misol: /ishchiulash Hojiakbar 6926878775\n\n"
            "Telegram ID ni olish uchun: ishchi botga shaxsiy chatda /chatid deb yozadi."
        )
        return

    telegram_id = int(args[-1])
    worker = " ".join(args[:-1])

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT OR IGNORE INTO workers (name, created_at) VALUES (?, ?)",
        (worker, datetime.now().isoformat(timespec="seconds")),
    )
    cur.execute(
        "INSERT INTO worker_accounts (telegram_id, worker_name, created_at) VALUES (?, ?, ?) "
        "ON CONFLICT(telegram_id) DO UPDATE SET worker_name = excluded.worker_name",
        (telegram_id, worker, datetime.now().isoformat(timespec="seconds")),
    )
    conn.commit()
    conn.close()

    await update.message.reply_text(
        f"✅ {worker} — Telegram ID {telegram_id} bilan bog'landi.\n"
        f"Endi u botga /kirim orqali mahsulot kirim qila oladi (upakovka ishi sifatida hisoblanadi)."
    )


async def qoshimchadetal(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Bu detal oddiy 'komplekt' buyurtma qilinganda AVTOMATIK qo'shilmasin, "
        "faqat maxsus (+detal) bilan buyurtma qilinganda hisoblansin, deb belgilaydi.\n\n"
        "Foydalanish: /qoshimchadetal <detal> - barcha modellar uchun\n"
        "Yoki: /qoshimchadetal <model> <detal> - faqat bitta model uchun\n\n"
        "Ro'yxatni ko'rish: /qoshimchadetallar\n"
        "Olib tashlash: /qoshimchadetalochirish <detal> (yoki <model> <detal>)"
    )
    if not args or len(args) > 2:
        await update.message.reply_text(usage)
        return

    if len(args) == 1:
        model, item = "", args[0].lower()
    else:
        model, item = args[0].lower(), args[1].lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT OR IGNORE INTO qoshimcha_detallar (model, item) VALUES (?, ?)", (model, item)
    )
    conn.commit()
    conn.close()

    scope = "barcha modellar uchun" if not model else f"faqat '{model}' uchun"
    await update.message.reply_text(
        f"✅ '{item}' endi qo'shimcha detal deb belgilandi ({scope}). "
        f"Oddiy 'komplekt' buyurtmasida avtomatik hisoblanmaydi, faqat '+{item}' bilan qo'shilganda ishlaydi."
    )


async def narxochirish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Bitta narx yozuvini o'chiradi.\n\n"
        "Foydalanish: /narxochirish <upakovka|yigish|sotish|sotishayirish|kesim> <model> <detal>\n"
        "Misol (maxsus, model bilan): /narxochirish sotish neo shkaf\n"
        "Misol (umumiy, model'siz): /narxochirish upakovka umumiy \"bella spalniy trimo\"\n"
        "(model o'rniga 'umumiy' deb yozing, agar bu barcha modellar uchun umumiy narx bo'lsa)"
    )
    if len(args) < 3 or args[0].lower() not in ("upakovka", "yigish", "sotish", "sotishayirish", "dastavkanarxi", "kesim", "viloyat"):
        await update.message.reply_text(usage)
        return

    turi = args[0].lower()
    model_arg = args[1].lower()
    model = "" if model_arg in ("umumiy", "-", "hammasi") else model_arg
    item = " ".join(args[2:]).lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "DELETE FROM narxlar WHERE turi = ? AND model = ? AND item = ?", (turi, model, item)
    )
    deleted = cur.rowcount
    conn.commit()
    conn.close()

    scope = "umumiy" if not model else model
    if deleted:
        await update.message.reply_text(f"✅ '{scope} {item}' ({turi}) narxi o'chirildi.")
    else:
        await update.message.reply_text(f"'{model} {item}' ({turi}) uchun maxsus narx topilmadi.")


async def qoshimchadetalochirish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or len(args) > 2:
        await update.message.reply_text(
            "Foydalanish: /qoshimchadetalochirish <detal> (yoki <model> <detal>)"
        )
        return

    if len(args) == 1:
        model, item = "", args[0].lower()
    else:
        model, item = args[0].lower(), args[1].lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM qoshimcha_detallar WHERE model = ? AND item = ?", (model, item))
    deleted = cur.rowcount
    conn.commit()
    conn.close()

    if deleted:
        await update.message.reply_text(f"✅ '{item}' qo'shimcha-detal ro'yxatidan olib tashlandi.")
    else:
        await update.message.reply_text(f"'{item}' bu ro'yxatda topilmadi.")


async def tartibbelgila(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args:
        await update.message.reply_text(
            "Detallarni QADOQLASH tartibini (barcha modellar uchun umumiy) belgilaydi — "
            "birinchi yozilgan detal birinchi qadoqlanadi.\n\n"
            "Foydalanish: /tartibbelgila <detal1> <detal2> <detal3> ...\n"
            "Misol: /tartibbelgila shkaf tumba krovat kamod parta\n\n"
            "Bitta modelga maxsus tartib uchun: /modeltartib <model> <detal1> <detal2> ...\n"
            "Ko'rish uchun: /tartib <model>"
        )
        return

    items = [a.lower() for a in args]
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM upakovka_tartibi WHERE model = ''")
    for i, item in enumerate(items, start=1):
        cur.execute(
            "INSERT INTO upakovka_tartibi (model, item, tartib_raqami) VALUES ('', ?, ?)",
            (item, i),
        )
    conn.commit()
    conn.close()

    numbered = "\n".join(f"{i}. {item}" for i, item in enumerate(items, start=1))
    await update.message.reply_text(f"✅ Umumiy qadoqlash tartibi belgilandi:\n\n{numbered}")


async def modeltartib(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) < 2:
        await update.message.reply_text(
            "Foydalanish: /modeltartib <model> <detal1> <detal2> ...\n"
            "Misol: /modeltartib neo shkaf4eshik shkaf"
        )
        return

    model = args[0].lower()
    items = [a.lower() for a in args[1:]]
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM upakovka_tartibi WHERE model = ?", (model,))
    for i, item in enumerate(items, start=1):
        cur.execute(
            "INSERT INTO upakovka_tartibi (model, item, tartib_raqami) VALUES (?, ?, ?)",
            (model, item, i),
        )
    conn.commit()
    conn.close()

    numbered = "\n".join(f"{i}. {item}" for i, item in enumerate(items, start=1))
    await update.message.reply_text(f"✅ '{model}' uchun maxsus qadoqlash tartibi belgilandi:\n\n{numbered}")


async def tartib_korish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    args = context.args
    if not args:
        await update.message.reply_text(
            "Qadoqlash tartibini ko'rsatadi (agar modelga maxsus tartib bo'lmasa, umumiy tartib chiqadi).\n\n"
            "Foydalanish: /tartib <model>\nMisol: /tartib neo"
        )
        return

    model = " ".join(args).lower()
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT item, tartib_raqami FROM upakovka_tartibi WHERE model = ? ORDER BY tartib_raqami",
        (model,),
    )
    rows = cur.fetchall()
    scope = model
    if not rows:
        cur.execute(
            "SELECT item, tartib_raqami FROM upakovka_tartibi WHERE model = '' ORDER BY tartib_raqami"
        )
        rows = cur.fetchall()
        scope = "umumiy"
    conn.close()

    if not rows:
        await update.message.reply_text(
            "Hozircha hech qanday qadoqlash tartibi belgilanmagan.\n"
            "Belgilash: /tartibbelgila <detal1> <detal2> ..."
        )
        return

    lines = [f"📦 Qadoqlash tartibi ({scope}):\n"]
    lines.extend(f"{i}. {item}" for item, i in rows)
    await update.message.reply_text("\n".join(lines))


async def qoshimchadetallar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item FROM qoshimcha_detallar ORDER BY model, item")
    rows = cur.fetchall()
    conn.close()

    if not rows:
        await update.message.reply_text(
            "Hozircha hech qanday detal 'qo'shimcha' deb belgilanmagan.\n"
            "Belgilash: /qoshimchadetal <detal>"
        )
        return

    lines = ["🧩 Qo'shimcha detallar (oddiy komplektga avtomatik kirmaydi):\n"]
    for model, item in rows:
        scope = "barcha modellar" if not model else model
        lines.append(f"• {item} ({scope})")
    await update.message.reply_text("\n".join(lines))


def get_xom_requirements(cur, model: str, item: str):
    """Berilgan model+detal uchun kerak bo'ladigan xomashyolar ro'yxatini qaytaradi
    {xomashyo: miqdor}. Model-maxsus yozuv umumiy (model='') yozuvni ustidan yozadi."""
    cur.execute("SELECT xomashyo, miqdor FROM xomashyo_tarkibi WHERE model = ''  AND item = ?", (item,))
    result = dict(cur.fetchall())
    cur.execute("SELECT xomashyo, miqdor FROM xomashyo_tarkibi WHERE model = ? AND item = ?", (model, item))
    result.update(dict(cur.fetchall()))
    return result


def apply_xom_deduction(cur, model, item, amount):
    """Model+detal uchun amount dona tayyor mahsulotga ketadigan xomashyoni ombordan ayiradi
    (0 dan pastga tushirmaydi). Qaytaradi: matn qatorlari ro'yxati."""
    lines = []
    for xomashyo, per_unit in get_xom_requirements(cur, model, item).items():
        need = per_unit * amount
        if need == 0:
            continue
        cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (xomashyo,))
        xrow = cur.fetchone()
        current_xom = xrow[0] if xrow else 0
        new_xom = current_xom - need
        shortage = new_xom < 0
        if shortage:
            new_xom = 0
        cur.execute(
            "INSERT INTO xomashyo (name, quantity) VALUES (?, ?) "
            "ON CONFLICT(name) DO UPDATE SET quantity = excluded.quantity",
            (xomashyo, new_xom),
        )
        warn = " ⚠️ yetarli emas edi!" if shortage else ""
        lines.append(f"• {xomashyo}: -{need}{warn}")
    return lines


def latest_xom_record(cur, model, item, amount=None):
    """Shu model+detal uchun hali bekor qilinmagan eng so'nggi xom_kutish yozuvini qaytaradi
    (id, amount, status) yoki None. amount berilsa, miqdori mos keladigani oldinroq olinadi."""
    cur.execute(
        "SELECT id, amount, status FROM xom_kutish WHERE model = ? AND item = ? AND status != 'bekor' "
        "ORDER BY (amount = ?) DESC, id DESC LIMIT 1",
        (model, item, amount if amount is not None else -1),
    )
    return cur.fetchone()


def upakovka_workers(cur):
    """Upakovka puli yoziladigan ishchilar: [(rowid, name), ...]. Maxsus ro'yxat
    belgilanmagan bo'lsa (yoki undagi ismlar topilmasa) - hamma ishchilar."""
    cur.execute(
        "SELECT rowid, name FROM workers WHERE name IN (SELECT name FROM upakovkachilar) ORDER BY name"
    )
    rows = cur.fetchall()
    if rows:
        return rows
    cur.execute("SELECT rowid, name FROM workers ORDER BY name")
    return cur.fetchall()


def kim_keyboard(kid):
    conn = get_conn()
    cur = conn.cursor()
    workers = upakovka_workers(cur)
    conn.close()
    rows, row = [], []
    for rid, name in workers:
        row.append(InlineKeyboardButton(f"👷 {name}", callback_data=f"kk:{kid}:{rid}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("🚫 Hech kimga", callback_data=f"kk:{kid}:0")])
    return InlineKeyboardMarkup(rows)


async def send_kim_question(message, kid, product_display, amount):
    await message.reply_text(
        f"👷 Upakovka puli kimga yozilsin?\n📥 {product_display}: {amount} ta",
        reply_markup=kim_keyboard(kid),
    )


async def kk_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not can_kirim(update):
        await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return
    await query.answer()

    _, kid_str, wid_str = query.data.split(":")
    kid, wid = int(kid_str), int(wid_str)
    base = query.message.text or ""

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, amount, status FROM kirim_kim WHERE id = ?", (kid,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await query.edit_message_text(base + "\n\n⚠️ Bu so'rov topilmadi.")
        return
    model, item, amount, status = row
    if status != "kutilmoqda":
        conn.close()
        await query.edit_message_text(base + f"\n\n(Allaqachon hal qilingan: {status})")
        return

    if wid == 0:
        cur.execute("UPDATE kirim_kim SET status = 'hechkim' WHERE id = ?", (kid,))
        conn.commit()
        conn.close()
        await query.edit_message_text(base + "\n\n🚫 Upakovka puli hech kimga yozilmadi.")
        return

    cur.execute("SELECT name FROM workers WHERE rowid = ?", (wid,))
    wrow = cur.fetchone()
    if wrow is None:
        conn.close()
        await query.edit_message_text(base + "\n\n⚠️ Ishchi topilmadi.")
        return
    worker = wrow[0]

    rate = get_rate(cur, "upakovka", model, item)
    total = amount * rate
    cur.execute(
        """
        INSERT INTO work_log (worker, turi, order_id, model, item, amount, rate, total, paid, created_at)
        VALUES (?, 'upakovka', NULL, ?, ?, ?, ?, ?, 0, ?)
        """,
        (worker, model, item, amount, rate, total, datetime.now().isoformat(timespec="seconds")),
    )
    cur.execute("UPDATE kirim_kim SET status = 'berildi', worker = ? WHERE id = ?", (worker, kid))
    conn.commit()
    conn.close()

    if rate == 0:
        extra = f"⚠️ '{item}' uchun upakovka narxi belgilanmagan (/narx upakovka {item} <summa>)."
    else:
        extra = f"{total:,} so'm hisoblandi ({amount} x {rate:,}).".replace(",", " ")
    await query.edit_message_text(base + f"\n\n✅ {worker} — upakovka: {extra}")


async def kirimhuquqi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    args = context.args

    if not args:
        cur.execute("SELECT worker_name, kirim_huquqi FROM worker_accounts ORDER BY worker_name")
        rows = cur.fetchall()
        conn.close()
        if not rows:
            await update.message.reply_text("Botga bog'langan ishchi yo'q. Bog'lash: /ishchiulash <ism> <telegram id>")
            return
        lines = ["🔐 Bog'langan ishchilar huquqi:\n"]
        for name, h in rows:
            if h == 1:
                state = "kirim qila oladi ✅"
            elif h == 2:
                state = "faqat spinka 🔨 (kirim yo'q)"
            else:
                state = "faqat ko'rish va 'bajarildi' ⛔ (kirim yo'q)"
            lines.append(f"• {name}: {state}")
        lines.append("\nO'zgartirish: /kirimhuquqi <ishchi ismi> ha | yoq | spinka")
        lines.append("Misol: /kirimhuquqi Hojiakbar yoq")
        await update.message.reply_text("\n".join(lines))
        return

    if len(args) < 2 or args[-1].lower() not in ("ha", "yoq", "yo'q", "spinka"):
        conn.close()
        await update.message.reply_text(
            "Foydalanish: /kirimhuquqi <ishchi ismi> ha|yoq|spinka\n"
            "Misol: /kirimhuquqi Hojiakbar yoq\n"
            "Faqat spinka yozadigan ishchi: /kirimhuquqi Nodir spinka"
        )
        return

    name = " ".join(args[:-1]).strip()
    choice = args[-1].lower()
    value = 1 if choice == "ha" else (2 if choice == "spinka" else 0)
    cur.execute("UPDATE worker_accounts SET kirim_huquqi = ? WHERE worker_name = ?", (value, name))
    if cur.rowcount == 0:
        cur.execute("SELECT worker_name FROM worker_accounts ORDER BY worker_name")
        known = ", ".join(r[0] for r in cur.fetchall()) or "yo'q"
        conn.close()
        await update.message.reply_text(
            f"'{name}' botga bog'langan ishchilar orasida topilmadi.\nBog'langanlar: {known}"
        )
        return
    conn.commit()
    conn.close()
    if value == 1:
        await update.message.reply_text(f"✅ {name} endi kirim qila oladi.")
    elif value == 2:
        await update.message.reply_text(
            f"🔨 {name} endi faqat spinka yoza oladi (/spinkaqoqildi, 🔨 Spinka tugmasi). "
            "Kirim qila olmaydi, unga upakovka puli yozilmaydi."
        )
    else:
        await update.message.reply_text(
            f"⛔ {name} endi kirim qila olmaydi. U faqat ko'ra oladi va buyurtmani 'bajarildi' deb belgilay oladi."
        )


async def upakovkachilar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    text = " ".join(context.args).strip()
    cur.execute("SELECT name FROM workers ORDER BY name")
    all_workers = [r[0] for r in cur.fetchall()]

    if not text:
        cur.execute("SELECT name FROM upakovkachilar ORDER BY name")
        current = [r[0] for r in cur.fetchall()]
        conn.close()
        shown = ", ".join(current) if current else "hamma ishchilar"
        await update.message.reply_text(
            f"📦 Kirimda 'kim uchun?' tugmalarida chiqadigan ishchilar: {shown}\n\n"
            "O'zgartirish: /upakovkachilar Ibrohim, Abdulloh\n"
            "(ismlarni vergul bilan ajrating)\n"
            "Hammasini qaytarish: /upakovkachilar hammasi\n"
            f"Mavjud ishchilar: {', '.join(all_workers)}"
        )
        return

    if text.lower() == "hammasi":
        cur.execute("DELETE FROM upakovkachilar")
        conn.commit()
        conn.close()
        await update.message.reply_text("✅ Endi tugmalarda hamma ishchilar chiqadi.")
        return

    wanted = [n.strip() for n in text.split(",") if n.strip()]
    lookup = {w.lower(): w for w in all_workers}
    found, missing = [], []
    for n in wanted:
        if n.lower() in lookup:
            found.append(lookup[n.lower()])
        else:
            missing.append(n)
    if missing or not found:
        conn.close()
        await update.message.reply_text(
            f"⚠️ Bunday ishchi topilmadi: {', '.join(missing) if missing else text}\n"
            f"Mavjud ishchilar: {', '.join(all_workers)}\n"
            "Hech narsa o'zgartirilmadi."
        )
        return

    cur.execute("DELETE FROM upakovkachilar")
    for w in found:
        cur.execute("INSERT OR IGNORE INTO upakovkachilar (name) VALUES (?)", (w,))
    conn.commit()
    conn.close()
    await update.message.reply_text(
        f"✅ Kirimda 'kim uchun?' tugmalarida endi faqat shular chiqadi: {', '.join(found)}"
    )


async def kirimkimlar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_kirim(update):
        await deny_access(update)
        return
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT id, model, item, amount FROM kirim_kim WHERE status = 'kutilmoqda' ORDER BY id")
    rows = cur.fetchall()
    conn.close()
    if not rows:
        await update.message.reply_text("✅ Upakovka puli kimga yozilishi kutilayotgan kirim yo'q.")
        return
    await update.message.reply_text(f"⏳ Kimga yozilishi kutilayotgan kirimlar ({len(rows)} ta):")
    for kid, model, item, amount in rows:
        await send_kim_question(update.message, kid, f"{model} {item}", amount)


async def xq_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not can_kirim(update):
        await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return
    await query.answer()

    _, id_str, action = query.data.split(":")
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, amount, status FROM xom_kutish WHERE id = ?", (int(id_str),))
    row = cur.fetchone()
    base = query.message.text or ""
    if row is None:
        conn.close()
        await query.edit_message_text(base + "\n\n⚠️ Bu so'rov topilmadi.")
        return

    model, item, amount, status = row
    if status != "kutilmoqda":
        conn.close()
        holat = {"tasdiqlandi": "oyna ayirilgan", "rad": "oyna ayirilmagan", "bekor": "kirim bekor qilingan"}.get(status, status)
        await query.edit_message_text(base + f"\n\n(Allaqachon ko'rib chiqilgan: {holat})")
        return

    if action == "yes":
        lines = apply_xom_deduction(cur, model, item, amount)
        cur.execute("UPDATE xom_kutish SET status = 'tasdiqlandi' WHERE id = ?", (int(id_str),))
        conn.commit()
        conn.close()
        await query.edit_message_text(base + "\n\n✅ O'rnatildi, omborxonadan ayirildi:\n" + "\n".join(lines))
    else:
        cur.execute("UPDATE xom_kutish SET status = 'rad' WHERE id = ?", (int(id_str),))
        conn.commit()
        conn.close()
        await query.edit_message_text(base + "\n\n❌ O'rnatilmadi - omborxonadan ayirilmadi.")


async def oynatasdiq(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_kirim(update):
        await deny_access(update)
        return
    await send_pending_xom(update.message)


async def send_pending_xom(message):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, model, item, amount, user_name, created_at FROM xom_kutish "
        "WHERE status = 'kutilmoqda' ORDER BY id"
    )
    rows = cur.fetchall()
    result = []
    for rid, model, item, amount, user_name, created_at in rows:
        needs = get_xom_requirements(cur, model, item)
        names = ", ".join(f"{x} -{per * amount}" for x, per in needs.items() if per * amount)
        result.append((rid, model, item, amount, user_name, created_at, names))
    conn.close()

    if not result:
        await message.reply_text("✅ Oyna tasdig'ini kutayotgan kirim yo'q.")
        return
    await message.reply_text(f"⏳ Oyna tasdig'ini kutayotgan kirimlar ({len(result)} ta):")
    for rid, model, item, amount, user_name, created_at, names in result:
        markup = InlineKeyboardMarkup(
            [[
                InlineKeyboardButton("✅ Ha, o'rnatildi", callback_data=f"xq:{rid}:yes"),
                InlineKeyboardButton("❌ Yo'q", callback_data=f"xq:{rid}:no"),
            ]]
        )
        await message.reply_text(
            f"📥 {model} {item}: {amount} ta ({user_name}, {created_at.split('T')[0]})\n"
            f"🧵 {names or 'xomashyo tarkibi o`zgargan'}\n❓ Oyna/xomashyo o'rnatildimi?",
            reply_markup=markup,
        )


async def xomkirimlar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_kirim(update):
        await deny_access(update)
        return

    usage = (
        "Bir nechta xomashyoni, BITTA xabarda, har birini ALOHIDA QATORDA yozib, "
        "bittada omborga qo'shadi.\n\n"
        "Foydalanish:\n"
        "/xomkirimlar\n"
        "<nom> <miqdor>\n"
        "<nom> <miqdor>\n"
        "...\n\n"
        "Misol:\n"
        "/xomkirimlar\n"
        "kamod-oyna 40\n"
        "bella-oyna 25\n"
        "kafino-oyna 20"
    )
    text = update.message.text or ""
    lines = [ln.strip() for ln in text.split("\n")]
    lines = lines[1:] if lines else []
    lines = [ln for ln in lines if ln]

    if not lines:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    ok_lines = []
    bad_lines = []
    for ln in lines:
        tokens = ln.split()
        if len(tokens) < 2 or not tokens[-1].isdigit():
            bad_lines.append(ln)
            continue
        name = " ".join(tokens[:-1]).lower()
        amount = int(tokens[-1])
        cur.execute(
            "INSERT INTO xomashyo (name, quantity) VALUES (?, ?) "
            "ON CONFLICT(name) DO UPDATE SET quantity = quantity + excluded.quantity",
            (name, amount),
        )
        cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (name,))
        new_qty = cur.fetchone()[0]
        ok_lines.append((name, amount, new_qty))
    conn.commit()
    conn.close()

    reply = [f"✅ {len(ok_lines)} ta xomashyo qo'shildi:"]
    for name, amount, new_qty in ok_lines:
        reply.append(f"• {name}: +{amount} ta (yangi qoldiq: {new_qty} ta)")
    if bad_lines:
        reply.append(f"\n⚠️ Tushunilmadi ({len(bad_lines)} qator):")
        for ln in bad_lines:
            reply.append(f"  {ln}")
        reply.append("\nFormat: <nom> <miqdor>")
    await update.message.reply_text("\n".join(reply))


async def xomkirim(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_kirim(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) < 2 or not args[-1].isdigit():
        await update.message.reply_text(
            "Xomashyo (aksessuar) omboriga qo'shish.\n\n"
            "Foydalanish: /xomkirim <nom> <miqdor>\n"
            "Misol: /xomkirim ilgak 500"
        )
        return

    name = " ".join(args[:-1]).lower()
    amount = int(args[-1])

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO xomashyo (name, quantity) VALUES (?, ?) "
        "ON CONFLICT(name) DO UPDATE SET quantity = quantity + excluded.quantity",
        (name, amount),
    )
    cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (name,))
    new_qty = cur.fetchone()[0]
    conn.commit()
    conn.close()

    await update.message.reply_text(f"✅ '{name}': +{amount} ta. Yangi qoldiq: {new_qty} ta.")


async def xomqoldiq(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT name, quantity FROM xomashyo ORDER BY name")
    rows = cur.fetchall()
    band = compute_xom_commitments(cur)
    conn.close()

    if not rows:
        await update.message.reply_text("Xomashyo ombori hozircha bo'sh. Qo'shish: /xomkirim <nom> <miqdor>")
        return

    lines = ["🧵 Xomashyo qoldig'i:\n"]
    for name, qty in rows:
        lines.append(xom_stock_line(name, qty, band.get(name, 0)))
    if any(band.get(name, 0) for name, _ in rows):
        lines.append(XOM_BAND_FOOTER)
    await update.message.reply_text("\n".join(lines))


async def xomtarkibi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Bitta DETAL uchun (masalan shkaf) qancha xomashyo ketishini belgilaydi (BARCHA modellar uchun).\n\n"
        "Ko'rish: /xomtarkibi <detal>\n"
        "Belgilash: /xomtarkibi <detal> <xomashyo> <miqdor>\n"
        "Misol: /xomtarkibi shkaf ilgak 8\n\n"
        "Faqat bitta modelga maxsus qilish uchun: /xommodeltarkibi <model> <detal> <xomashyo> <miqdor>"
    )
    if not args:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()

    if len(args) == 1:
        item = args[0].lower()
        cur.execute("SELECT xomashyo, miqdor FROM xomashyo_tarkibi WHERE model = '' AND item = ?", (item,))
        rows = cur.fetchall()
        conn.close()
        if not rows:
            await update.message.reply_text(f"'{item}' uchun hali xomashyo tarkibi belgilanmagan.\n\n{usage}")
            return
        lines = [f"🧩 '{item}' uchun xomashyo tarkibi (barcha modellar):\n"]
        lines.extend(f"• {x}: {m} ta" for x, m in rows)
        await update.message.reply_text("\n".join(lines))
        return

    if len(args) != 3 or not args[-1].isdigit():
        conn.close()
        await update.message.reply_text(usage)
        return

    item, xomashyo, miqdor = args[0].lower(), args[1].lower(), int(args[2])
    cur.execute(
        "INSERT INTO xomashyo_tarkibi (model, item, xomashyo, miqdor) VALUES ('', ?, ?, ?) "
        "ON CONFLICT(model, item, xomashyo) DO UPDATE SET miqdor = excluded.miqdor",
        (item, xomashyo, miqdor),
    )
    conn.commit()
    conn.close()
    await update.message.reply_text(
        f"✅ '{item}' uchun (barcha modellar): 1 tasiga {miqdor} ta '{xomashyo}' kerak deb belgilandi."
    )


def fetch_fulfilled_order_groups(customer_filter=None, limit=20, date_filter=None, model_filter=None):
    conn = get_conn()
    cur = conn.cursor()
    conditions = ["status = 'bajarildi'"]
    params = []
    if customer_filter:
        conditions.append("LOWER(customer) = LOWER(?)")
        params.append(customer_filter)
    if date_filter:
        conditions.append("date(bajarildi_at) = ?")
        params.append(date_filter)
    if model_filter:
        # Buyurtma guruhida shu model kamida bitta qatorda bo'lsa, butun guruh ko'rsatiladi.
        conditions.append(
            "guruh_id IN (SELECT guruh_id FROM orders WHERE status = 'bajarildi' "
            "AND model = ? COLLATE NOCASE)"
        )
        params.append(model_filter)
    cur.execute(
        "SELECT id, guruh_id, model, item, amount, deadline, deadline_display, customer, mod_type, bajarildi_at, tashqi_raqam, izoh "
        "FROM orders WHERE " + " AND ".join(conditions) +
        " ORDER BY bajarildi_at DESC, guruh_id DESC, id ASC",
        params,
    )
    rows = cur.fetchall()
    conn.close()

    groups = {}
    order_of_groups = []
    for oid, guruh_id, model, item, amount, deadline_iso, deadline_display, customer, mod_type, bajarildi_at, tashqi_raqam, izoh in rows:
        gid = guruh_id if guruh_id is not None else oid
        if gid not in groups:
            groups[gid] = {
                "guruh_id": gid,
                "deadline_display": deadline_display,
                "customer": customer,
                "bajarildi_at": bajarildi_at,
                "tashqi_raqam": tashqi_raqam,
                "izoh": izoh,
                "items": [],
            }
            order_of_groups.append(gid)
        groups[gid]["items"].append((oid, model, item, amount, mod_type))

    ordered = [groups[gid] for gid in order_of_groups]
    return ordered[:limit]


def order_label(guruh_id, tashqi_raqam=None):
    """Guruhdagi raqam bo'lsa u asosiy ko'rsatiladi, botning raqami qavsda; bo'lmasa faqat botning raqami."""
    if tashqi_raqam:
        return f"№{tashqi_raqam} (bot raqami: {guruh_id})"
    return f"№{guruh_id}"


def format_fulfilled_group_text(group):
    bajarildi_date = group["bajarildi_at"].split("T")[0] if group["bajarildi_at"] else "?"
    lines = [
        f"✅ Buyurtma {order_label(group['guruh_id'], group.get('tashqi_raqam'))} — "
        f"{group['deadline_display']} (bajarildi: {bajarildi_date})"
    ]
    if group["customer"]:
        lines.append(f"Mijoz: {group['customer']}")
    if group.get("izoh"):
        lines.append(f"📝 Izoh: {group['izoh']}")
    lines.append("")
    for _, model, item, amount, mod_type in group["items"]:
        what = f"{model} komplekt" if item is None else f"{model} {item}"
        mark = "➕ " if mod_type == "+" else ("➖ " if mod_type == "-" else "")
        lines.append(f"• {mark}{what}: {amount} ta")
    return "\n".join(lines)


SPINKA_ITEMS = ("krovat", "krovat110")


def spinka_get(cur, model, item):
    cur.execute(
        "SELECT quantity FROM spinka_stock WHERE model = ? COLLATE NOCASE AND item = ? COLLATE NOCASE",
        (model.lower(), item.lower()),
    )
    row = cur.fetchone()
    return row[0] if row else 0


def spinka_set(cur, model, item, quantity):
    quantity = max(0, int(quantity))
    cur.execute(
        "INSERT INTO spinka_stock (model, item, quantity) VALUES (?, ?, ?) "
        "ON CONFLICT(model, item) DO UPDATE SET quantity = excluded.quantity",
        (model.lower(), item.lower(), quantity),
    )


def spinka_add(cur, model, item, delta):
    """Spinkali (tayyor) sonni delta ga o'zgartiradi (0 dan pastga tushmaydi)."""
    spinka_set(cur, model, item, spinka_get(cur, model, item) + delta)


def spinka_consume(cur, order_id, model, item, deduct, qty_before):
    """Krovat omborxonadan chiqqanda spinkali sondan ayiradi (avval tayyorlari chiqadi).
    order_id berilsa, ayirilgan miqdor yozib qo'yiladi (buyurtma bekor qilinsa qaytariladi).
    Qaytaradi: omborda bor edi-yu, lekin spinkasi qoqilmagan holda chiqqan krovatlar soni."""
    raw = spinka_get(cur, model, item)
    on_hand = max(qty_before, 0)
    ready_before = min(raw, on_hand)
    unready_shipped = max(0, min(deduct, on_hand) - ready_before)
    consumed = min(deduct, raw)
    if consumed > 0:
        spinka_add(cur, model, item, -consumed)
        if order_id is not None:
            cur.execute(
                "INSERT INTO spinka_sarf (order_id, model, item, amount) VALUES (?, ?, ?, ?)",
                (order_id, model.lower(), item.lower(), consumed),
            )
    return unready_shipped


def spinka_restore_orders(cur, order_ids):
    """Bekor qilingan (qaytarilgan/o'chirilgan) buyurtmalar uchun spinkali sonni qaytaradi.
    Qaytaradi: [(model, item, amount), ...]."""
    if not order_ids:
        return []
    placeholders = ",".join("?" for _ in order_ids)
    cur.execute(
        f"SELECT model, item, amount FROM spinka_sarf WHERE order_id IN ({placeholders})",
        list(order_ids),
    )
    rows = cur.fetchall()
    for model, item, amount in rows:
        spinka_add(cur, model, item, amount)
    cur.execute(f"DELETE FROM spinka_sarf WHERE order_id IN ({placeholders})", list(order_ids))
    return rows


def spinka_extra_line(cur, model, item, quantity, reserved=0):
    """Krovat/krovat110 qatori ostiga qo'shiladigan "spinkali / spinkasiz" qatori.
    Boshqa detallar uchun bo'sh qator qaytaradi."""
    if item not in SPINKA_ITEMS:
        return None
    raw = spinka_get(cur, model, item)
    on_hand = max(quantity, 0)
    if on_hand == 0 and raw == 0:
        return None
    ready = min(raw, on_hand)
    unready = on_hand - ready
    line = f"   🔨 spinkali: {ready} ta, spinkasiz: {unready} ta"
    if reserved:
        line += f" · tayyor erkin: {ready - reserved}"
    if raw > on_hand:
        line += f"\n   📦 zapas spinka: {raw - on_hand} ta"
    return line


def spinka_section(cur, model, qty_by_item):
    """Model ro'yxati ostiga qo'yiladigan alohida "Spinka" bo'limi (qatorlar ro'yxati).
    qty_by_item: {item: omborda soni}. Spinka ma'lumoti bo'lmasa bo'sh ro'yxat qaytaradi."""
    lines = []
    for item in SPINKA_ITEMS:
        on_hand = max(qty_by_item.get(item, 0), 0)
        raw = spinka_get(cur, model, item)
        if on_hand == 0 and raw == 0:
            continue
        ready = min(raw, on_hand)
        parts = [f"{ready} ta spinkali"]
        if on_hand - ready:
            parts.append(f"{on_hand - ready} tasi spinkasiz")
        if raw > on_hand:
            parts.append(f"{raw - on_hand} ta zapas spinka")
        lines.append(f"   {item}: " + ", ".join(parts))
    if not lines:
        return []
    return ["", "🔨 Spinka:"] + lines


def log_spinka_work(worker, model_display, amount, item="krovat"):
    """Spinka ishini work_log ga yozadi, spinkali (tayyor) sonni oshiradi va tayyor xabar qaytaradi."""
    conn = get_conn()
    cur = conn.cursor()
    rate = get_rate(cur, "spinka", model_display, "spinka")
    note_110 = ""
    if item == "krovat110":
        rate_110 = get_rate(cur, "spinka", model_display, "spinka110")
        if rate_110:
            rate = rate_110
        elif rate:
            note_110 = (
                f"\nℹ️ {model_display} 110 lik spinka narxi qo'yilmagan - oddiy narx olindi. "
                f"Qo'yish: /spinkanarxlar110 {model_display} <summa>"
            )
    total = amount * rate
    now = datetime.now(TASHKENT_TZ).isoformat()
    cur.execute(
        """
        INSERT INTO work_log (worker, turi, order_id, model, item, amount, rate, total, paid, created_at)
        VALUES (?, 'spinka', NULL, ?, 'spinka', ?, ?, ?, 0, ?)
        """,
        (worker, model_display, amount, rate, total, now),
    )
    work_log_id = cur.lastrowid
    cur.execute(
        "INSERT INTO spinka_log (work_log_id, model, item, amount, created_at) VALUES (?, ?, ?, ?, ?)",
        (work_log_id, model_display.lower(), item, amount, now),
    )
    spinka_add(cur, model_display, item, amount)
    ready_now = spinka_get(cur, model_display, item)
    cur.execute(
        "SELECT quantity FROM products WHERE model = ? COLLATE NOCASE AND item = ? COLLATE NOCASE",
        (model_display.lower(), item),
    )
    prow = cur.fetchone()
    stock_now = prow[0] if prow else None
    conn.commit()
    conn.close()

    status_line = ""
    if stock_now is not None:
        status_line = f"\n🔨 {model_display} {item}: spinkali {min(ready_now, max(stock_now, 0))} ta, spinkasiz {max(stock_now, 0) - min(ready_now, max(stock_now, 0))} ta."

    if rate == 0:
        return (
            f"⚠️ '{model_display}' uchun spinka qoqish narxi hali belgilanmagan.\n"
            f"Belgilash: /modelnarx spinka {model_display} spinka <summa>\n"
            f"(yoki barcha modellar uchun umumiy: /narx spinka spinka <summa>)\n\n"
            f"Ish {worker} nomiga 0 so'm bilan yozib qo'yildi — narx belgilangach, "
            f"/maosh orqali tekshirib, kerak bo'lsa tuzating." + status_line
        )
    kind = " 110 lik" if item == "krovat110" else ""
    return (
        f"🔨 {worker} — spinka qoqish: {model_display}{kind} ({amount} ta) — "
        f"{format_money(total, 'som')} hisoblandi ({amount} x {format_money(rate, 'som')})."
        + status_line + note_110
    )


def spinka_recent_dup(worker, model, item, amount, hours=24):
    """Oxirgi `hours` soat ichida shu ishchi xuddi shu spinkani yozganmi. Qaytaradi: vaqt yoki None."""
    cutoff = (datetime.now(TASHKENT_TZ) - timedelta(hours=hours)).isoformat()
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT w.created_at FROM work_log w JOIN spinka_log s ON s.work_log_id = w.id "
        "WHERE w.turi = 'spinka' AND LOWER(w.worker) = LOWER(?) AND LOWER(w.model) = LOWER(?) "
        "AND s.item = ? AND w.amount = ? AND w.created_at >= ? ORDER BY w.created_at DESC LIMIT 1",
        (worker, model, item, amount, cutoff),
    )
    row = cur.fetchone()
    conn.close()
    return row[0] if row else None


async def spinka_record(send, context, worker, model, amount, item, force=False):
    """Spinka ishini yozadi; 24 soat ichida xuddi shunday yozuv bo'lsa, avval tasdiq so'raydi.
    send(text, markup) - javob yuboradigan funksiya."""
    if not force:
        dup_at = spinka_recent_dup(worker, model, item, amount)
        if dup_at:
            try:
                when = datetime.fromisoformat(dup_at).astimezone(TASHKENT_TZ).strftime("%d.%m %H:%M")
            except ValueError:
                when = dup_at[:16]
            pending = context.application.bot_data.setdefault("sd_pending", {})
            token = uuid.uuid4().hex[:8]
            pending[token] = (worker, model, amount, item)
            kind = " 110 lik" if item == "krovat110" else ""
            await send(
                f"⚠️ {worker} {when} da xuddi shu spinkani yozgan: {model}{kind} — {amount} ta.\n"
                "Bu takror emasmi? Yana yangi spinka qoqilgan bo'lsa, '✅ Ha, yana yoz' ni bosing.",
                InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ Ha, yana yoz", callback_data=f"sd:ok:{token}"),
                    InlineKeyboardButton("❌ Yo'q, takror", callback_data=f"sd:no:{token}"),
                ]]),
            )
            return
    await send(log_spinka_work(worker, model, amount, item), None)


async def sd_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not can_spinka(update):
        await query.answer("Sizda spinka yozish huquqi yo'q.", show_alert=True)
        return
    _, action, token = query.data.split(":", 2)
    data = context.application.bot_data.get("sd_pending", {}).pop(token, None)
    await query.answer()
    if data is None:
        await query.edit_message_text("Bu so'rov eskirgan. Kerak bo'lsa qayta yozing.")
        return
    if action == "no":
        await query.edit_message_text("❌ Yozilmadi (takror deb belgilandi).")
        return
    worker, model, amount, item = data
    await query.edit_message_text(log_spinka_work(worker, model, amount, item))


async def kirimbekor(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    usage = (
        "Butunlay xato/ortiqcha kiritilgan kirimni to'liq bekor qiladi (zaxiradan ayiradi, "
        "xomashyoni qaytaradi, ishchi puli yozuvini o'chiradi) — masalan boshqa modelga "
        "(masalan 'vena') alohida to'g'ri kiritilgan bo'lsa-yu, xatolik bilan yana bir marta "
        "boshqa nom bilan (masalan 'aven') ham kiritib yuborilgan bo'lsa.\n\n"
        "Foydalanish:\n"
        "/kirimbekor <model>\n"
        "<detal> <miqdor>\n"
        "<detal> <miqdor>\n"
        "...\n\n"
        "Misol:\n"
        "/kirimbekor aven\n"
        "krovat 9\n"
        "kamod 1\n"
        "parta 1\n"
        "shkaf 1\n"
        "tumba 1"
    )
    text = update.message.text or ""
    lines = [ln.strip() for ln in text.split("\n") if ln.strip()]
    if len(lines) < 2:
        await update.message.reply_text(usage)
        return

    model = lines[0].replace("/kirimbekor", "").strip().lower()
    item_lines = lines[1:]
    if not model:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    results = []
    bad_lines = []
    for ln in item_lines:
        tokens = ln.split()
        if len(tokens) != 2 or not tokens[1].isdigit():
            bad_lines.append(ln)
            continue
        item, amount = tokens[0].lower(), int(tokens[1])

        # 1) Zaxiradan ayiramiz
        key = normalize_product_name(f"{model} {item}")
        cur.execute("SELECT quantity FROM products WHERE name = ?", (key,))
        row = cur.fetchone()
        current_qty = row[0] if row else 0
        cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (current_qty - amount, key))

        cur.execute(
            "UPDATE kirim_kim SET status = 'bekor' WHERE id = ("
            "SELECT id FROM kirim_kim WHERE model = ? AND item = ? AND status = 'kutilmoqda' "
            "ORDER BY id DESC LIMIT 1)",
            (model, item),
        )

        # 2) Xomashyoni qaytaramiz - faqat u haqiqatan ayrilgan bo'lsa ("Ha" bosilgan yoki eski kirim).
        restore_xom = True
        rec = latest_xom_record(cur, model, item, amount)
        if rec is not None:
            rid, ramount, rstatus = rec
            restore_xom = rstatus == "tasdiqlandi"
            if amount >= ramount:
                cur.execute("UPDATE xom_kutish SET status = 'bekor' WHERE id = ?", (rid,))
            else:
                cur.execute("UPDATE xom_kutish SET amount = ? WHERE id = ?", (ramount - amount, rid))
        if restore_xom:
            xom_needs = get_xom_requirements(cur, model, item)
            for xomashyo, per_unit in xom_needs.items():
                need = per_unit * amount
                cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (xomashyo,))
                xrow = cur.fetchone()
                current_xom = xrow[0] if xrow else 0
                cur.execute("UPDATE xomashyo SET quantity = ? WHERE name = ?", (current_xom + need, xomashyo))

        # 3) Bog'liq to'lanmagan upakovka ishchi puli yozuvini o'chiramiz
        cur.execute(
            """
            SELECT id, worker, total FROM work_log
            WHERE turi = 'upakovka' AND model = ? COLLATE NOCASE AND item = ? COLLATE NOCASE
                  AND amount = ? AND paid = 0
            ORDER BY created_at DESC LIMIT 1
            """,
            (model, item, amount),
        )
        wl_row = cur.fetchone()
        pay_note = ""
        if wl_row:
            log_id, worker, total = wl_row
            cur.execute("DELETE FROM work_log WHERE id = ?", (log_id,))
            pay_note = f", {worker}ning {format_money(total, 'som')} puli ham bekor qilindi"

        results.append(f"• {model} {item}: -{amount} ta bekor qilindi (yangi qoldiq: {current_qty - amount}){pay_note}")

    conn.commit()
    conn.close()

    reply = [f"✅ {len(results)} ta bekor qilindi:"]
    reply.extend(results)
    if bad_lines:
        reply.append(f"\n⚠️ Tushunilmadi ({len(bad_lines)} qator):")
        reply.extend(f"  {ln}" for ln in bad_lines)
    await update.message.reply_text("\n".join(reply))


async def kirimmodeltuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    usage = (
        "Xato modelga kirim qilingan bo'lsa (masalan 'vena' o'rniga 'aven' deb yozib yuborilgan), "
        "zaxirani, xomashyoni va ishchi puli yozuvini TO'G'RI modelga ko'chiradi.\n\n"
        "Foydalanish:\n"
        "/kirimmodeltuzatish <eski model> -> <yangi model>\n"
        "<detal> <miqdor>\n"
        "<detal> <miqdor>\n"
        "...\n\n"
        "Misol:\n"
        "/kirimmodeltuzatish aven -> vena\n"
        "krovat 9\n"
        "kamod 1\n"
        "parta 1\n"
        "shkaf 1\n"
        "tumba 1"
    )
    text = update.message.text or ""
    lines = [ln.strip() for ln in text.split("\n") if ln.strip()]
    if len(lines) < 2 or "->" not in lines[0]:
        await update.message.reply_text(usage)
        return

    header = lines[0].split("->")
    # Birinchi qatordagi "/kirimmodeltuzatish " prefiksini olib tashlaymiz
    old_model = header[0].replace("/kirimmodeltuzatish", "").strip().lower()
    new_model = header[1].strip().lower()
    item_lines = lines[1:]

    if not old_model or not new_model:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    results = []
    bad_lines = []
    for ln in item_lines:
        tokens = ln.split()
        if len(tokens) != 2 or not tokens[1].isdigit():
            bad_lines.append(ln)
            continue
        item, amount = tokens[0].lower(), int(tokens[1])

        # 1) Zaxirani ko'chirish: eski modeldan ayirib, yangi modelga qo'shamiz
        old_key = normalize_product_name(f"{old_model} {item}")
        new_key = normalize_product_name(f"{new_model} {item}")
        cur.execute("SELECT quantity FROM products WHERE name = ?", (old_key,))
        old_row = cur.fetchone()
        old_qty = old_row[0] if old_row else 0
        cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (old_qty - amount, old_key))

        cur.execute("SELECT quantity FROM products WHERE name = ?", (new_key,))
        new_row = cur.fetchone()
        if new_row is None:
            cur.execute(
                "INSERT INTO products (name, model, item, quantity) VALUES (?, ?, ?, ?)",
                (new_key, new_model, item, amount),
            )
        else:
            cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (new_row[0] + amount, new_key))

        # 2) Xomashyoni to'g'irlash: eski model tarkibini qaytarib, yangi model tarkibini ayiramiz
        old_needs = get_xom_requirements(cur, old_model, item)
        new_needs = get_xom_requirements(cur, new_model, item)
        xom_names = set(old_needs) | set(new_needs)
        rec = latest_xom_record(cur, old_model, item, amount)
        if rec is not None:
            rid, ramount, rstatus = rec
            # Yozuvni yangi modelga ko'chiramiz; ayirilmagan (kutilmoqda/rad) bo'lsa, ombor hisobi o'zgarmaydi.
            cur.execute("UPDATE xom_kutish SET model = ? WHERE id = ?", (new_model, rid))
            if rstatus != "tasdiqlandi":
                xom_names = set()
        for xomashyo in xom_names:
            delta = (old_needs.get(xomashyo, 0) - new_needs.get(xomashyo, 0)) * amount
            if delta:
                cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (xomashyo,))
                xrow = cur.fetchone()
                current_xom = xrow[0] if xrow else 0
                cur.execute(
                    "UPDATE xomashyo SET quantity = ? WHERE name = ?", (current_xom + delta, xomashyo)
                )

        # 3) Ishchi puli yozuvini to'g'irlash: eng oxirgi mos, to'lanmagan upakovka yozuvini topib,
        # modelini yangilaymiz va yangi modelning narxi bo'yicha qayta hisoblaymiz.
        cur.execute(
            """
            SELECT id, worker FROM work_log
            WHERE turi = 'upakovka' AND model = ? COLLATE NOCASE AND item = ? COLLATE NOCASE
                  AND amount = ? AND paid = 0
            ORDER BY created_at DESC LIMIT 1
            """,
            (old_model, item, amount),
        )
        wl_row = cur.fetchone()
        pay_note = ""
        if wl_row:
            log_id, worker = wl_row
            new_rate = get_rate(cur, "upakovka", new_model, item)
            new_total = amount * new_rate
            cur.execute(
                "UPDATE work_log SET model = ?, rate = ?, total = ? WHERE id = ?",
                (new_model, new_rate, new_total, log_id),
            )
            pay_note = f", {worker} puli qayta hisoblandi: {format_money(new_total, 'som')}"

        results.append(f"• {old_model} {item} ({amount} ta) → {new_model} {item}{pay_note}")

    conn.commit()
    conn.close()

    reply = [f"✅ {len(results)} ta ko'chirildi:"]
    reply.extend(results)
    if bad_lines:
        reply.append(f"\n⚠️ Tushunilmadi ({len(bad_lines)} qator):")
        reply.extend(f"  {ln}" for ln in bad_lines)
    await update.message.reply_text("\n".join(reply))


async def spinkaochirish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) < 2:
        await update.message.reply_text(
            "Xato/sinov uchun yozilgan spinka ishini o'chiradi (faqat hali to'lanmagan bo'lsa, "
            "eng oxirgi yozuvni o'chiradi).\n\n"
            "Foydalanish: /spinkaochirish <ishchi> <model>\n"
            "Misol: /spinkaochirish Hojiakbar vena"
        )
        return

    worker = args[0]
    model_display = " ".join(args[1:]).lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT id, amount, rate, total, created_at FROM work_log
        WHERE worker = ? COLLATE NOCASE AND model = ? COLLATE NOCASE AND turi = 'spinka' AND paid = 0
        ORDER BY created_at DESC LIMIT 1
        """,
        (worker, model_display),
    )
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(
            f"'{worker}' uchun '{model_display}' bo'yicha to'lanmagan spinka yozuvi topilmadi."
        )
        return

    log_id, amount, rate, total, created_at = row
    cur.execute("SELECT id, item FROM spinka_log WHERE work_log_id = ?", (log_id,))
    sl = cur.fetchone()
    spinka_item = sl[1] if sl else "krovat"
    cur.execute("DELETE FROM work_log WHERE id = ?", (log_id,))
    if sl:
        cur.execute("DELETE FROM spinka_log WHERE id = ?", (sl[0],))
    spinka_add(cur, model_display, spinka_item, -amount)
    conn.commit()
    conn.close()

    await update.message.reply_text(
        f"✅ O'chirildi: {worker} — {model_display} ({amount} ta, {format_money(total, 'som')}) "
        f"— {created_at.split('T')[0]}\n"
        f"🔨 {model_display} {spinka_item}: spinkali son {amount} taga kamaytirildi."
    )


async def spinkasoni(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Hozirgi omborda spinkasi qoqilgan krovatlar sonini qo'lda belgilaydi (bir marta, boshlang'ich)."""
    if not is_owner(update):
        await deny_access(update)
        return

    text = update.message.text or ""
    lines = [ln.strip() for ln in text.split("\n") if ln.strip()]
    entry_lines = []
    if lines:
        parts = lines[0].split(None, 1)
        if len(parts) > 1 and parts[1].strip():
            entry_lines.append(parts[1].strip())
        entry_lines.extend(lines[1:])

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    known_models = {m.lower() for (m,) in cur.fetchall()}

    if not entry_lines:
        cur.execute(
            "SELECT model, item, quantity FROM products WHERE item IN ('krovat', 'krovat110') ORDER BY model, item"
        )
        stock_rows = cur.fetchall()
        out = [
            "Omborda spinkasi qoqilgan krovatlar sonini belgilaydi (mavjud sonni almashtiradi).",
            "",
            "Foydalanish (bitta):  /spinkasoni vena 3",
            "Krovat110 uchun:      /spinkasoni vena krovat110 1",
            "Bir nechtasi (har birini yangi qatorga):",
            "/spinkasoni",
            "vena 3",
            "bella 2",
            "anta krovat110 1",
            "",
            "Hozirgi holat (spinkali / omborda jami):",
        ]
        for model, item, qty in stock_rows:
            raw = spinka_get(cur, model, item)
            if qty or raw:
                out.append(f"• {model} {item}: {raw} / {qty}")
        conn.close()
        await send_chunked(update.message, out)
        return

    done = []
    errors = []
    for ln in entry_lines:
        tokens = ln.replace(",", " ").split()
        if len(tokens) < 2 or not tokens[-1].isdigit():
            errors.append(f"• tushunilmadi: {ln}")
            continue
        qty_new = int(tokens[-1])
        words = [w.lower() for w in tokens[:-1]]
        item = "krovat"
        if words and words[-1] in SPINKA_ITEMS:
            item = words[-1]
            words = words[:-1]
        model = " ".join(words)
        if model not in known_models:
            errors.append(f"• '{model}' modeli topilmadi: {ln}")
            continue
        spinka_set(cur, model, item, qty_new)
        cur.execute(
            "SELECT quantity FROM products WHERE model = ? COLLATE NOCASE AND item = ? COLLATE NOCASE",
            (model, item),
        )
        prow = cur.fetchone()
        stock = prow[0] if prow else 0
        note = ""
        if qty_new > max(stock, 0):
            note = f" 📦 shundan {qty_new - max(stock, 0)} tasi zapas (krovatga hali qotirilmagan)"
        done.append(f"• {model} {item}: spinkali {qty_new} ta (omborda jami {stock} ta){note}")
    conn.commit()
    conn.close()

    out = []
    if done:
        out.append("✅ Saqlandi:")
        out.extend(done)
    if errors:
        out.append("\n⚠️ Bajarilmadi:")
        out.extend(errors)
    await send_chunked(update.message, out)


SPINKA_OY_QISQA = ["yan", "fev", "mar", "apr", "may", "iyn", "iyl", "avg", "sen", "okt", "noy", "dek"]


async def spinkatarix(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Spinka qoqish yozuvlari ro'yxati: sana, model, miqdor, ishchi, pul."""
    if not is_owner(update):
        await deny_access(update)
        return

    args = list(context.args or [])
    limit = 30
    if args and args[-1].isdigit():
        limit = max(1, min(int(args[-1]), 200))
        args = args[:-1]

    date_filter = None
    date_label = None
    lowered = [a.lower() for a in args]
    today = datetime.now(TASHKENT_TZ).date()
    if lowered and lowered[0] in ("kecha", "bugun"):
        date_filter = today - timedelta(days=1) if lowered[0] == "kecha" else today
        date_label = lowered[0]
        args = args[1:]
    elif len(lowered) >= 2 and lowered[0].isdigit() and lowered[1] in MONTH_NAMES:
        try:
            date_filter = date(today.year, MONTH_NAMES[lowered[1]], int(lowered[0]))
            date_label = f"{lowered[0]} {lowered[1]}"
            args = args[2:]
        except ValueError:
            pass

    rest_text = " ".join(args).strip().lower()
    worker_filter = None
    model_filter = None
    conn = get_conn()
    cur = conn.cursor()
    if rest_text:
        cur.execute("SELECT name FROM workers WHERE LOWER(name) = ?", (rest_text,))
        wrow = cur.fetchone()
        if wrow:
            worker_filter = wrow[0]
        else:
            cur.execute(
                "SELECT DISTINCT model FROM products WHERE LOWER(model) = ? "
                "UNION SELECT DISTINCT model FROM work_log WHERE turi = 'spinka' AND LOWER(model) = ?",
                (rest_text, rest_text),
            )
            mrow = cur.fetchone()
            if mrow:
                model_filter = mrow[0].lower()
            else:
                conn.close()
                await update.message.reply_text(
                    f"'{rest_text}' ishchi ham, model ham emas.\n\n"
                    "Foydalanish: /spinkatarix [ishchi yoki model] [kecha|bugun|15 oktyabr] [soni]\n"
                    "Misol: /spinkatarix Hojiakbar\n"
                    "Misol: /spinkatarix vena 10"
                )
                return

    cur.execute(
        """
        SELECT w.worker, w.model, w.amount, w.total, w.paid, w.created_at, COALESCE(l.item, 'krovat')
        FROM work_log w LEFT JOIN spinka_log l ON l.work_log_id = w.id
        WHERE w.turi = 'spinka'
        ORDER BY w.created_at DESC
        """
    )
    rows = cur.fetchall()
    conn.close()

    entries = []
    for worker, model, amount, total, paid, created_at, item in rows:
        try:
            dt = datetime.fromisoformat(created_at)
        except ValueError:
            continue
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=TASHKENT_TZ)
        dt = dt.astimezone(TASHKENT_TZ)
        if date_filter and dt.date() != date_filter:
            continue
        if worker_filter and worker.lower() != worker_filter.lower():
            continue
        if model_filter and model.lower() != model_filter:
            continue
        entries.append((dt, worker, model, item, amount, total, paid))

    title = "🔨 Spinka qoqish tarixi"
    if worker_filter:
        title += f" — {worker_filter}"
    if model_filter:
        title += f" — {model_filter}"
    if date_label:
        title += f" — {date_label}"
    if not entries:
        await update.message.reply_text(title + "\n\nYozuv topilmadi.")
        return

    shown = entries[:limit]
    out = [title + f" (oxirgi {len(shown)} ta)", ""]
    for dt, worker, model, item, amount, total, paid in shown:
        what = model if item == "krovat" else f"{model} {item}"
        status = "✅ to'langan" if paid else "⏳ to'lanmagan"
        out.append(
            f"📅 {dt.day} {SPINKA_OY_QISQA[dt.month - 1]} {dt:%H:%M} — {what} · {amount} ta · "
            f"{worker} · {format_money(total, 'som')} {status}"
        )
    total_amount = sum(e[4] for e in shown)
    total_sum = sum(e[5] for e in shown)
    unpaid_sum = sum(e[5] for e in shown if not e[6])
    out.append("")
    out.append(
        f"Jami: {total_amount} ta · {format_money(total_sum, 'som')} "
        f"(shundan to'lanmagan: {format_money(unpaid_sum, 'som')})"
    )
    await send_chunked(update.message, out)


async def oyna_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_kirim(update):
        await deny_access(update)
        return

    buttons = InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("📦 Qoldiqni ko'rish", callback_data="oy:qoldiq")],
            [InlineKeyboardButton("📥 Kirim qilish", callback_data="oy:kirim")],
            [InlineKeyboardButton("⏳ Tasdiqlanmaganlar", callback_data="oy:pending")],
        ]
    )
    await update.message.reply_text("🪟 Oyna — nima qilamiz?", reply_markup=buttons)


def oy_qty_keyboard():
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("➖", callback_data="oy:qty:-1"),
                InlineKeyboardButton("➕", callback_data="oy:qty:+1"),
            ],
            [InlineKeyboardButton("✅ Tasdiqlash", callback_data="oy:qty:confirm")],
            [InlineKeyboardButton("⬅️ Bekor qilish", callback_data="oy:qty:cancel")],
        ]
    )


def oyna_usage_label(cur, xomashyo_name):
    cur.execute(
        "SELECT DISTINCT model, item FROM xomashyo_tarkibi WHERE xomashyo = ? ORDER BY model",
        (xomashyo_name,),
    )
    rows = cur.fetchall()
    if not rows:
        return ""
    models = sorted({m for m, _ in rows})
    items = sorted({i for _, i in rows})
    # Bir nechta modelga umumiy bo'lsa — model nomlarini ko'rsatamiz;
    # bitta modelga xos bo'lsa — detal(lar) nomini ko'rsatamiz, lekin faqat
    # nom ichida u allaqachon yozilmagan bo'lsa (masalan "bella-kamod-oyna"
    # nomida "kamod" allaqachon bor — qayta yozish shart emas).
    if len(models) >= 2:
        if len(items) == 1:
            return " (" + ", ".join(models) + " — " + items[0] + ")"
        return " (" + ", ".join(f"{m} {i}" for m, i in rows) + ")"
    name_lower = xomashyo_name.lower()
    missing_items = [
        i for i in items
        if i.lower() not in name_lower
        and not (UPGRADE_BASE_ITEM.get(i.lower()) and UPGRADE_BASE_ITEM[i.lower()] in name_lower)
    ]
    if not missing_items:
        return ""
    return " (" + ", ".join(missing_items) + ")"


async def oyna_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_kirim(update):
        await update.callback_query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return

    query = update.callback_query
    await query.answer()
    data = query.data
    oy = context.user_data.setdefault("oy", {})

    if data == "oy:pending":
        await send_pending_xom(query.message)
        return

    if data == "oy:qoldiq":
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT name, quantity FROM xomashyo WHERE name LIKE '%oyna%' ORDER BY name")
        rows = cur.fetchall()
        if not rows:
            conn.close()
            await query.edit_message_text("Oyna ombori hozircha bo'sh.")
            return
        lines = ["🪟 Oyna qoldig'i:\n"]
        band = compute_xom_commitments(cur)
        for name, qty in rows:
            label = oyna_usage_label(cur, name)
            lines.append(xom_stock_line(name, qty, band.get(name, 0), label))
        if any(band.get(name, 0) for name, _ in rows):
            lines.append(XOM_BAND_FOOTER)
        conn.close()
        await query.edit_message_text("\n".join(lines))
        return

    if data == "oy:kirim":
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT name FROM xomashyo WHERE name LIKE '%oyna%' ORDER BY name")
        names = [row[0] for row in cur.fetchall()]
        buttons = []
        for n in names:
            label = oyna_usage_label(cur, n)
            buttons.append([InlineKeyboardButton(f"{n}{label}", callback_data=f"oy:name:{n}")])
        conn.close()
        buttons.append([InlineKeyboardButton("➕ Yangi oyna turi", callback_data="oy:newname")])
        await query.edit_message_text("🪟 Qaysi oyna?", reply_markup=InlineKeyboardMarkup(buttons))
        return

    if data == "oy:newname":
        context.user_data["awaiting"] = "new_oyna_name"
        await query.edit_message_text("✍️ Yangi oyna turining nomini yozing (masalan: laura-oyna):")
        return

    if data.startswith("oy:name:"):
        name = data.split(":", 2)[2]
        oy["name"] = name
        oy["qty"] = 1
        await query.edit_message_text(
            f"🪟 {name} — nechta kirim qilinadi?\n\nHozirgi son: {oy['qty']} ta",
            reply_markup=oy_qty_keyboard(),
        )
        return

    if data.startswith("oy:qty:"):
        action = data.split(":", 2)[2]
        if action == "cancel":
            context.user_data.pop("oy", None)
            await query.edit_message_text("Bekor qilindi.")
            return
        if action == "confirm":
            name = oy.get("name")
            amount = oy.get("qty", 1)
            context.user_data.pop("oy", None)
            if not name:
                await query.edit_message_text("Xatolik: oyna tanlanmagan. Qaytadan /oyna deb yozing.")
                return
            conn = get_conn()
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO xomashyo (name, quantity) VALUES (?, ?) "
                "ON CONFLICT(name) DO UPDATE SET quantity = quantity + excluded.quantity",
                (name, amount),
            )
            conn.commit()
            cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (name,))
            new_qty = cur.fetchone()[0]
            conn.close()
            await query.edit_message_text(
                f"✅ '{name}': +{amount} ta qo'shildi. Yangi qoldiq: {new_qty} ta."
            )
            return
        step = 1 if action == "+1" else -1
        oy["qty"] = max(1, oy.get("qty", 1) + step)
        name = oy.get("name", "")
        await query.edit_message_text(
            f"🪟 {name} — nechta kirim qilinadi?\n\nHozirgi son: {oy['qty']} ta",
            reply_markup=oy_qty_keyboard(),
        )
        return


def spinka_qoldiq_lines():
    """Spinkachi uchun oddiy ish varaqasi: avval buyurtmaga keraklisi, keyin qolgani, pastda zaxira."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT model, item, quantity FROM products WHERE item IN ('krovat', 'krovat110')"
    )
    stock = {(m.lower(), i.lower()): q for m, i, q in cur.fetchall()}
    cur.execute("SELECT model, item, quantity FROM spinka_stock")
    raw_all = {(m.lower(), i.lower()): q for m, i, q in cur.fetchall()}
    demand_all = compute_all_pending_demand(cur)
    conn.close()
    demand = {}
    for (m, i), q in demand_all.items():
        if i.lower() in SPINKA_ITEMS:
            demand[(m.lower(), i.lower())] = demand.get((m.lower(), i.lower()), 0) + q

    def label(model, item):
        return model.capitalize() + (" 110 lik krovat" if item == "krovat110" else " krovat")

    avval, keyin, zaxira = [], [], []
    for key in set(stock) | set(raw_all) | set(demand):
        on_hand = max(stock.get(key, 0), 0)
        raw = raw_all.get(key, 0)
        need_orders = demand.get(key, 0)
        urgent = max(0, need_orders - raw)
        later = max(0, (on_hand - raw) - urgent)
        if urgent:
            avval.append((urgent, label(*key)))
        if later:
            keyin.append((later, label(*key)))
        if raw > on_hand:
            zaxira.append((raw - on_hand, key[0].capitalize() + (" 110 lik" if key[1] == "krovat110" else "")))
    for lst in (avval, keyin, zaxira):
        lst.sort(key=lambda x: (-x[0], x[1]))

    lines = ["🔨 SPINKA ISHI"]
    n = 0
    if avval:
        lines += ["", "🔴 AVVAL SHULARNI QILING", "(mijoz buyurtmasi kutyapti):"]
        for cnt, name in avval:
            n += 1
            lines.append(f"{n}. {name} — {cnt} ta")
    if keyin:
        lines += ["", "🟡 KEYIN, VAQT BO'LSA:"]
        for cnt, name in keyin:
            n += 1
            lines.append(f"{n}. {name} — {cnt} ta")
    total = sum(c for c, _ in avval) + sum(c for c, _ in keyin)
    if total:
        lines += ["", f"Jami qilish kerak: {total} ta spinka"]
    else:
        lines += ["", "✅ Hozir spinka qilish kerak emas. Hamma krovatda spinka bor."]
    if zaxira:
        lines += ["", "📦 TAYYOR TURGAN SPINKALAR", "(krovati hali kelmagan):"]
        for cnt, name in zaxira:
            lines.append(f"   {name} — {cnt} ta")
        lines.append(f"   Jami: {sum(c for c, _ in zaxira)} ta")
    return lines


def spinka_hammasi_lines():
    """Nodir sanab tekshirishi uchun: har model bo'yicha jami bosh tomon (qotirilgan + alohida)."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, quantity FROM spinka_stock WHERE quantity > 0")
    raw_all = {(m.lower(), i.lower()): q for m, i, q in cur.fetchall()}
    cur.execute("SELECT model, item, quantity FROM products WHERE item IN ('krovat', 'krovat110')")
    stock = {(m.lower(), i.lower()): q for m, i, q in cur.fetchall()}
    conn.close()
    if not raw_all:
        return ["📋 Hamma spinkalar: hozircha bosh tomon yo'q."]
    lines = ["📋 HAMMA SPINKALAR (sanab tekshiring)", ""]
    total = 0
    for (m, it) in sorted(raw_all, key=lambda k: (k[0], k[1])):
        raw = raw_all[(m, it)]
        on_hand = max(stock.get((m, it), 0), 0)
        attached = min(raw, on_hand)
        loose = raw - attached
        total += raw
        name = m.capitalize() + (" 110 lik" if it == "krovat110" else "")
        lines.append(f"{name} — {raw} ta")
        lines.append(f"   krovatga qotirilgan: {attached} · alohida: {loose}")
    lines += ["", f"Jami: {total} ta bosh tomon",
              "Omborda sanang. Mos kelmasa, egaga ayting."]
    return lines


async def spinkaqoldiq(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return
    await send_chunked(update.effective_message, spinka_qoldiq_lines())


def spinka_models_keyboard():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT DISTINCT model FROM products WHERE item IN ('krovat', 'krovat110') ORDER BY model"
    )
    rows = cur.fetchall()
    conn.close()
    if not rows:
        return None
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton(model.capitalize(), callback_data=f"sp:model:{model}")] for (model,) in rows]
    )


async def spinka_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return
    await update.message.reply_text(
        "🔨 Spinka — nima qilamiz?",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("🔨 Spinka qoqish", callback_data="sp:menu:qoqish")],
            [InlineKeyboardButton("📦 Spinka qoldig'i", callback_data="sp:menu:qoldiq")],
            [InlineKeyboardButton("📋 Hamma spinkalar", callback_data="sp:menu:hammasi")],
        ]),
    )


def spinka_label(sp):
    name = (sp.get("model") or "").capitalize()
    return f"{name} 110 lik" if sp.get("item") == "krovat110" else name


def sp_qty_keyboard():
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("➖", callback_data="sp:qty:-1"),
                InlineKeyboardButton("➕", callback_data="sp:qty:+1"),
            ],
            [InlineKeyboardButton("✅ Tasdiqlash", callback_data="sp:qty:confirm")],
            [InlineKeyboardButton("⬅️ Bekor qilish", callback_data="sp:qty:cancel")],
        ]
    )


async def spinka_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.callback_query.data == "sp:menu:hammasi":
        query = update.callback_query
        if not is_member(update):
            await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
            return
        await query.answer()
        lines = spinka_hammasi_lines()
        text = "\n".join(lines)
        if len(text) <= 3800:
            await query.edit_message_text(text)
        else:
            await query.edit_message_text("📋 Hamma spinkalar:")
            await send_chunked(query.message, lines)
        return

    if update.callback_query.data == "sp:menu:qoldiq":
        query = update.callback_query
        if not is_member(update):
            await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
            return
        await query.answer()
        lines = spinka_qoldiq_lines()
        text = "\n".join(lines)
        if len(text) <= 3800:
            await query.edit_message_text(text)
        else:
            await query.edit_message_text("📦 Spinka qoldig'i:")
            await send_chunked(query.message, lines)
        return

    if update.callback_query.data == "sp:menu:qoqish":
        query = update.callback_query
        if not can_spinka(update):
            await query.answer("Sizda spinka yozish huquqi yo'q.", show_alert=True)
            return
        await query.answer()
        kb = spinka_models_keyboard()
        if kb is None:
            await query.edit_message_text("Hozircha hech qanday model ro'yxatga olinmagan.")
            return
        await query.edit_message_text("🔨 Spinka qoqish — qaysi model?", reply_markup=kb)
        return

    if not can_spinka(update):
        await update.callback_query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return

    query = update.callback_query
    await query.answer()
    data = query.data
    sp = context.user_data.setdefault("sp", {})

    if data.startswith("sp:model:"):
        model = data.split(":", 2)[2]
        sp["model"] = model
        sp["item"] = "krovat"
        sp["qty"] = 1
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT 1 FROM products WHERE model = ? COLLATE NOCASE AND item = 'krovat110' LIMIT 1", (model,)
        )
        has_110 = cur.fetchone() is not None
        conn.close()
        if has_110:
            name = model.capitalize()
            await query.edit_message_text(
                f"🔨 {name} — qaysi krovat?",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton(f"🛏 {name}", callback_data="sp:kind:krovat")],
                    [InlineKeyboardButton(f"🛏 {name} 110 lik", callback_data="sp:kind:krovat110")],
                ]),
            )
            return
        await query.edit_message_text(
            f"🔨 {spinka_label(sp)} — nechta spinka?\n\nHozirgi son: {sp['qty']} ta",
            reply_markup=sp_qty_keyboard(),
        )
        return

    if data.startswith("sp:kind:"):
        sp["item"] = "krovat110" if data.endswith("krovat110") else "krovat"
        sp["qty"] = 1
        await query.edit_message_text(
            f"🔨 {spinka_label(sp)} — nechta spinka?\n\nHozirgi son: {sp['qty']} ta",
            reply_markup=sp_qty_keyboard(),
        )
        return

    if data.startswith("sp:qty:"):
        action = data.split(":", 2)[2]
        if action == "cancel":
            context.user_data.pop("sp", None)
            await query.edit_message_text("Bekor qilindi.")
            return
        if action == "confirm":
            model = sp.get("model")
            amount = sp.get("qty", 1)
            if not model:
                await query.edit_message_text("Xatolik: model tanlanmagan. Qaytadan /spinka deb yozing.")
                return
            linked_worker = get_linked_worker(update)
            if linked_worker:
                item = sp.get("item", "krovat")
                context.user_data.pop("sp", None)

                async def send(text, markup):
                    await query.edit_message_text(text, reply_markup=markup)

                await spinka_record(send, context, linked_worker, model, amount, item)
                return
            # Egasi — ishchini tanlashi kerak
            conn = get_conn()
            cur = conn.cursor()
            cur.execute("SELECT name FROM workers ORDER BY name")
            worker_names = [row[0] for row in cur.fetchall()]
            conn.close()
            if not worker_names:
                await query.edit_message_text(
                    "Hozircha hech qanday ishchi ro'yxatga olinmagan. /ishchiqoshish bilan qo'shing."
                )
                return
            buttons = [
                [InlineKeyboardButton(w, callback_data=f"sp:worker:{w}")] for w in worker_names
            ]
            await query.edit_message_text(
                f"🔨 {spinka_label(sp)} ({amount} ta) — kim qoqdi?", reply_markup=InlineKeyboardMarkup(buttons)
            )
            return
        step = 1 if action == "+1" else -1
        sp["qty"] = max(1, sp.get("qty", 1) + step)
        model = sp.get("model", "")
        await query.edit_message_text(
            f"🔨 {spinka_label(sp)} — nechta spinka?\n\nHozirgi son: {sp['qty']} ta",
            reply_markup=sp_qty_keyboard(),
        )
        return

    if data.startswith("sp:worker:"):
        worker = data.split(":", 2)[2]
        model = sp.get("model")
        amount = sp.get("qty", 1)
        item = sp.get("item", "krovat")
        context.user_data.pop("sp", None)
        if not model:
            await query.edit_message_text("Xatolik: model tanlanmagan. Qaytadan /spinka deb yozing.")
            return
        async def send(text, markup):
            await query.edit_message_text(text, reply_markup=markup)

        await spinka_record(send, context, worker, model, amount, item)
        return


async def _spinka_narx_set(update: Update, context: ContextTypes.DEFAULT_TYPE, item: str = "spinka"):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    cmd = "/spinkanarxlar110" if item == "spinka110" else "/spinkanarxlar"
    what = "110 lik krovat spinkasi" if item == "spinka110" else "oddiy krovat spinkasi"
    usage = (
        f"Har modelga {what} narxini BITTA buyruqda belgilaydi.\n\n"
        f"Foydalanish: {cmd} <model1> <narx1> <model2> <narx2> ...\n"
        f"Misol: {cmd} vena 45000 laura 70000"
    )
    if len(args) < 2:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))

    lowered_args = [a.lower() for a in args]
    pairs = []
    unmatched = []
    i = 0
    while i < len(lowered_args):
        matched_model = None
        for candidate in all_models:
            tokens = candidate.split()
            if lowered_args[i : i + len(tokens)] == tokens:
                matched_model = candidate
                i += len(tokens)
                break
        if matched_model is None:
            unmatched.append(args[i])
            i += 1
            continue
        if i >= len(lowered_args) or not lowered_args[i].isdigit():
            unmatched.append(f"{matched_model} (narxi topilmadi)")
            continue
        price = int(lowered_args[i])
        i += 1
        pairs.append((matched_model, price))

    if not pairs:
        conn.close()
        await update.message.reply_text(
            f"Hech qanday model-narx juftligi aniqlanmadi.\nMavjud modellar: {', '.join(sorted(set(all_models)))}\n\n"
            + usage
        )
        return

    for model, price in pairs:
        cur.execute(
            "INSERT INTO narxlar (turi, model, item, rate) VALUES ('spinka', ?, ?, ?) "
            "ON CONFLICT(turi, model, item) DO UPDATE SET rate = excluded.rate",
            (model, item, price),
        )
    conn.commit()
    conn.close()

    lines = [f"✅ {what.capitalize()} narxlari belgilandi:"]
    for model, price in pairs:
        lines.append(f"• {model}: {format_money(price, 'som')}")
    if unmatched:
        lines.append(f"\n⚠️ Tushunilmadi: {', '.join(unmatched)}")
    await update.message.reply_text("\n".join(lines))


async def spinkanarxlar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _spinka_narx_set(update, context, "spinka")


async def spinkanarxlar110(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _spinka_narx_set(update, context, "spinka110")


async def spinkaqoqildi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_spinka(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Krovat spinkasini qoqish xizmatini qayd etadi (buyurtmadan mustaqil, alohida xizmat).\n\n"
        "Foydalanish: /spinkaqoqildi <model> [krovat110] <miqdor> [ishchi ismi]\n"
        "Misol (o'zingiz ishchi bo'lsangiz): /spinkaqoqildi vena 3\n"
        "Misol (egasi, ishchi nomi bilan): /spinkaqoqildi vena 3 Hojiakbar\n"
        "Krovat110 uchun: /spinkaqoqildi vena krovat110 2"
    )
    if len(args) < 2:
        await update.message.reply_text(usage)
        return

    linked_worker = get_linked_worker(update)

    if args[-1].isdigit():
        amount_raw = args[-1]
        model_display = " ".join(args[:-1]).lower()
        worker = linked_worker
    else:
        worker = args[-1]
        if len(args) < 3 or not args[-2].isdigit():
            await update.message.reply_text(usage)
            return
        amount_raw = args[-2]
        model_display = " ".join(args[:-2]).lower()

    if not worker:
        await update.message.reply_text(
            "Ishchi ismini ko'rsating (siz bog'langan ishchi emassiz).\n\n" + usage
        )
        return

    try:
        amount = int(amount_raw)
        if amount <= 0:
            raise ValueError
    except ValueError:
        await update.message.reply_text("Miqdor musbat butun son bo'lishi kerak.")
        return

    spinka_item = "krovat"
    model_words = model_display.split()
    if model_words and model_words[-1] in SPINKA_ITEMS:
        spinka_item = model_words[-1]
        model_display = " ".join(model_words[:-1])

    if not model_display:
        await update.message.reply_text(usage)
        return

    async def send(text, markup):
        await update.message.reply_text(text, reply_markup=markup)

    await spinka_record(send, context, worker, model_display, amount, spinka_item)


async def buyurtmatarix(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    customer_filter = None
    limit = 20
    date_filter = None
    date_label = None

    lowered = [a.lower() for a in args]
    if lowered and lowered[0] in ("kecha", "bugun"):
        target_date = date.today() - timedelta(days=1) if lowered[0] == "kecha" else date.today()
        date_filter = target_date.isoformat()
        date_label = "kecha" if lowered[0] == "kecha" else "bugun"
        args = args[1:]
    elif len(lowered) >= 2 and lowered[0].isdigit() and lowered[1] in MONTH_NAMES:
        day = int(lowered[0])
        month = MONTH_NAMES[lowered[1]]
        try:
            target_date = date(date.today().year, month, day)
            date_filter = target_date.isoformat()
            date_label = f"{day} {lowered[1]}"
            args = args[2:]
        except ValueError:
            pass

    model_filter = None
    if args:
        if args[-1].isdigit():
            limit = int(args[-1])
            rest_args = args[:-1]
        else:
            rest_args = args
        rest_text = " ".join(rest_args).strip()
        if rest_text:
            # Agar matn mavjud modellardan biriga aniq mos kelsa - model bo'yicha filtrlaymiz,
            # aks holda mijoz nomi deb qabul qilamiz.
            conn = get_conn()
            cur = conn.cursor()
            cur.execute("SELECT DISTINCT model FROM products")
            known_models = {row[0].lower(): row[0] for row in cur.fetchall()}
            conn.close()
            if rest_text.lower() in known_models:
                model_filter = known_models[rest_text.lower()]
            else:
                customer_filter = rest_text

    groups = fetch_fulfilled_order_groups(
        customer_filter=customer_filter, limit=limit, date_filter=date_filter, model_filter=model_filter
    )
    if not groups:
        await update.message.reply_text("Bajarilgan buyurtmalar topilmadi.")
        return

    header = f"📜 Bajarilgan buyurtmalar tarixi (oxirgi {len(groups)} ta)"
    if date_label:
        header += f" — {date_label}"
    if model_filter:
        header += f" — model: {model_filter}"
    if customer_filter:
        header += f" — mijoz: {customer_filter}"
    await update.message.reply_text(header)
    for group in groups:
        await update.message.reply_text(format_fulfilled_group_text(group))


async def modelstatistika(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args:
        await update.message.reply_text(
            "Model bo'yicha bot ishlay boshlaganidan buguncha to'liq statistikani ko'rsatadi "
            "(nechta sotilgan, jami tushum, buyurtmalar soni).\n\n"
            "Foydalanish: /modelstatistika <model>\n"
            "Misol: /modelstatistika aven"
        )
        return

    model_query = " ".join(args).lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT item, amount, mod_type, dastavka, guruh_id, bajarildi_at "
        "FROM orders WHERE model = ? COLLATE NOCASE AND status = 'bajarildi'",
        (model_query,),
    )
    rows = cur.fetchall()

    if not rows:
        conn.close()
        await update.message.reply_text(f"'{model_query}' modeli bo'yicha bajarilgan buyurtmalar topilmadi.")
        return

    item_totals = {}
    total_revenue = 0
    order_ids = set()
    dates = []
    for item, amount, mod_type, dastavka, guruh_id, bajarildi_at in rows:
        rate_key = item if item is not None else "komplekt"
        label = "komplekt (barchasi)" if item is None else item
        order_ids.add(guruh_id)
        if bajarildi_at:
            dates.append(bajarildi_at)

        if mod_type == "-":
            rate = get_rate(cur, "sotishayirish", model_query, rate_key)
            total_revenue -= rate * amount
            item_totals.setdefault(f"{label} (ayirilgan)", 0)
            item_totals[f"{label} (ayirilgan)"] -= amount
        else:
            if dastavka:
                rate = viloyat_narx(cur, model_query, rate_key)
            else:
                rate = get_rate(cur, "sotish", model_query, rate_key)
            total_revenue += rate * amount
            item_totals.setdefault(label, 0)
            item_totals[label] += amount

    conn.close()

    lines = [f"📊 {model_query.capitalize()} — bot ishlay boshlaganidan buguncha statistika:\n"]
    lines.append("🛒 Sotilgan:")
    for label, qty in sorted(item_totals.items(), key=lambda x: -x[1]):
        lines.append(f"• {label}: {qty} ta")
    lines.append(f"\n💰 Jami tushum (taxminiy): {format_money(total_revenue, 'usd')}")
    lines.append(f"📦 Jami buyurtmalar soni: {len(order_ids)} ta")
    if dates:
        lines.append(f"🕐 Birinchi bajarilgan: {min(dates).split('T')[0]}")
        lines.append(f"🕐 Oxirgi bajarilgan: {max(dates).split('T')[0]}")

    await update.message.reply_text("\n".join(lines))


async def komplektqilish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Buyurtmada bitta modeldan bir nechta alohida detal yozilgan bo'lsa-yu, aslida bu "
        "TO'LIQ KOMPLEKT (faqat bitta detal yo'q) ekan — shuni to'g'irlaydi: alohida "
        "detallarni o'chirib, o'rniga 'komplekt narxi minus shu detal' qilib qo'yadi "
        "(mijozga arzonroq, to'g'ri narx bo'ladi).\n\n"
        "Foydalanish: /komplektqilish <buyurtma raqami> <model> <yo'q detal>\n"
        "Misol: /komplektqilish 112 kafino krovat"
    )
    if len(args) < 3 or not args[0].isdigit():
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    model_query = args[1].lower()
    missing_item = " ".join(args[2:]).lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, item, amount, mod_type, status FROM orders WHERE guruh_id = ? AND model = ? COLLATE NOCASE",
        (guruh_id, model_query),
    )
    rows = cur.fetchall()
    if not rows:
        conn.close()
        await update.message.reply_text(f"№{guruh_id}da '{model_query}' modeli topilmadi.")
        return

    if rows[0][4] != "kutilmoqda":
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id} hozir 'kutilmoqda' holatida emas — bu buyruq faqat hali topshirilmagan "
            "buyurtmalar uchun ishlaydi."
        )
        return

    individual_rows = [r for r in rows if r[1] is not None and r[3] is None]
    if not individual_rows:
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id}dagi '{model_query}' bo'yicha o'zgartiriladigan alohida detallar topilmadi "
            "(balki allaqachon komplekt shaklida)."
        )
        return

    amounts = {a for (_, _, a, _, _) in individual_rows}
    if len(amounts) != 1:
        conn.close()
        await update.message.reply_text(
            f"'{model_query}' detallarining miqdori bir xil emas — qo'lda tekshirib ko'ring, "
            "avtomatik to'g'irlab bo'lmadi."
        )
        return
    set_amount = amounts.pop()

    cur.execute(
        "SELECT deadline, deadline_display, customer FROM orders WHERE guruh_id = ? LIMIT 1",
        (guruh_id,),
    )
    deadline, deadline_display, customer = cur.fetchone()

    ids_to_delete = [r[0] for r in individual_rows]
    cur.execute(
        f"DELETE FROM orders WHERE id IN ({','.join('?' for _ in ids_to_delete)})",
        ids_to_delete,
    )
    now = datetime.now(TASHKENT_TZ).isoformat()
    cur.execute(
        """INSERT INTO orders (guruh_id, model, item, amount, mod_type, deadline, deadline_display,
                                customer, status, created_at)
           VALUES (?, ?, NULL, ?, NULL, ?, ?, ?, 'kutilmoqda', ?)""",
        (guruh_id, model_query, set_amount, deadline, deadline_display, customer, now),
    )
    cur.execute(
        """INSERT INTO orders (guruh_id, model, item, amount, mod_type, deadline, deadline_display,
                                customer, status, created_at)
           VALUES (?, ?, ?, ?, '-', ?, ?, ?, 'kutilmoqda', ?)""",
        (guruh_id, model_query, missing_item, set_amount, deadline, deadline_display, customer, now),
    )
    conn.commit()

    new_value = compute_order_sale_value(guruh_id)
    cur.execute("SELECT customer FROM mijoz_tolovlar WHERE guruh_id = ?", (guruh_id,))
    mt_row = cur.fetchone()
    conn.close()

    lines = [
        f"✅ №{guruh_id} — '{model_query}' to'g'irlandi: endi "
        f"'{model_query} komplekt ({set_amount} ta) − {missing_item}' sifatida hisoblanadi."
    ]
    if mt_row:
        lines.append(
            f"💰 Yangi buyurtma qiymati: {format_money(new_value, 'usd')} "
            f"(agar to'lov yozuvi bo'lsa, /hisobtuzatish {guruh_id} bilan yangilang)"
        )
    await update.message.reply_text("\n".join(lines))


async def buyurtmaqoshish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    if await shipped_guard(update, context, "buyurtmaqoshish"):
        return

    args = context.args
    usage = (
        "Hali 'kutilmoqda' holatidagi buyurtmaga yangi detal qo'shadi "
        "(masalan mijoz keyinroq yana biror narsa qo'shsa, yoki dastlab yozib "
        "ulgurilmagan bo'lsa).\n\n"
        "Foydalanish: /buyurtmaqoshish <buyurtma raqami> <model> <detal> <miqdor>\n"
        "Misol: /buyurtmaqoshish 112 kafino tumba 2\n"
        "Misol (butun komplekt): /buyurtmaqoshish 112 laura komplekt 1\n"
        "Misol (ayirish/qo'shish): /buyurtmaqoshish 112 bella -parta 1"
    )
    if len(args) < 4 or not args[0].isdigit() or not args[-1].isdigit():
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    new_amount = int(args[-1])
    middle = args[1:-1]
    if not middle:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))

    lowered = [a.lower() for a in middle]
    model_display = None
    remaining_tokens = lowered
    for candidate in all_models:
        tokens = candidate.split()
        if lowered[: len(tokens)] == tokens:
            model_display = candidate
            remaining_tokens = lowered[len(tokens):]
            break
    if model_display is None:
        # Mos model topilmadi - eski xatti-harakat bilan orqaga qaytamiz (birinchi so'z model)
        model_display = lowered[0]
        remaining_tokens = lowered[1:]

    item_display = " ".join(remaining_tokens) if remaining_tokens else "komplekt"
    mod_type = None
    if item_display.startswith("+") and len(item_display) > 1:
        mod_type = "+"
        item_display = item_display[1:].strip()
    elif item_display.startswith("-") and len(item_display) > 1:
        mod_type = "-"
        item_display = item_display[1:].strip()

    cur.execute(
        "SELECT deadline, deadline_display, customer, status, dastavka FROM orders WHERE guruh_id = ? LIMIT 1",
        (guruh_id,),
    )
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    deadline, deadline_display, customer, status, dastavka = row
    if status != "kutilmoqda":
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id} hozir 'kutilmoqda' holatida emas — bu buyruq faqat hali topshirilmagan "
            "buyurtmalar uchun ishlaydi. Agar u allaqachon 'bajarildi' bo'lsa, avval "
            "/topshirilganibekor bilan qaytaring."
        )
        return

    item_value = None if item_display == "komplekt" else item_display
    now = datetime.now(TASHKENT_TZ).isoformat()
    cur.execute(
        """INSERT INTO orders (guruh_id, model, item, amount, mod_type, deadline, deadline_display,
                                customer, status, created_at, dastavka)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'kutilmoqda', ?, ?)""",
        (guruh_id, model_display, item_value, new_amount, mod_type, deadline, deadline_display, customer, now, dastavka),
    )
    conn.commit()
    conn.close()

    mark = "➕ " if mod_type == "+" else ("➖ " if mod_type == "-" else "")
    await update.message.reply_text(
        f"✅ №{guruh_id} buyurtmasiga qo'shildi: {mark}{model_display} {item_display} ({new_amount} ta)"
    )


async def buyurtmamodel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Kutilayotgan buyurtmadagi modelni (butunlay yoki bitta detalni) boshqa modelga o'tkazadi."""
    if not is_owner(update):
        await deny_access(update)
        return
    if await shipped_guard(update, context, "buyurtmamodel"):
        return

    args = context.args
    usage = (
        "Kutilayotgan buyurtmadagi modelni almashtiradi (model xato yozilgan bo'lsa).\n\n"
        "Foydalanish: /buyurtmamodel <buyurtma raqami> <eski model> <yangi model> [detal]\n"
        "Misol (butun buyurtma): /buyurtmamodel 317 anna laura\n"
        "Misol (faqat krovat): /buyurtmamodel 317 anna laura krovat\n\n"
        "Buyurtma raqami - botdagi raqam (masalan 'bot raqami: 317')."
    )
    if len(args) < 3 or not args[0].isdigit():
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT status FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return
    if row[0] != "kutilmoqda":
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id} hozir 'kutilmoqda' holatida emas. Bajarilgan buyurtma uchun avval "
            "/topshirilganibekor bilan qaytaring."
        )
        return

    cur.execute("SELECT DISTINCT model FROM products")
    known_models = {r[0].lower() for r in cur.fetchall()}
    cur.execute("SELECT DISTINCT model FROM orders WHERE guruh_id = ?", (guruh_id,))
    group_models = {r[0].lower() for r in cur.fetchall()}
    all_names = sorted(known_models | group_models, key=lambda m: -len(m.split()))

    def take_model(tokens):
        for cand in all_names:
            ct = cand.split()
            if tokens[: len(ct)] == ct:
                return cand, tokens[len(ct):]
        return None, tokens

    lowered = [a.lower() for a in args[1:]]
    old_model, rest = take_model(lowered)
    if old_model is None or not rest:
        conn.close()
        await update.message.reply_text(usage)
        return
    new_model, rest = take_model(rest)
    if new_model is None:
        conn.close()
        await update.message.reply_text(f"Yangi model topilmadi. Mavjud modellar: {', '.join(sorted(known_models))}")
        return
    if new_model not in known_models:
        conn.close()
        await update.message.reply_text(
            f"'{new_model}' ro'yxatda yo'q model. Mavjud modellar: {', '.join(sorted(known_models))}"
        )
        return
    if old_model not in group_models:
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id} buyurtmada '{old_model}' modeli yo'q. Buyurtmadagi modellar: {', '.join(sorted(group_models))}"
        )
        return
    if old_model == new_model:
        conn.close()
        await update.message.reply_text("Eski va yangi model bir xil.")
        return

    item_filter = " ".join(rest).strip() or None
    cur.execute(
        "SELECT id, item, amount, mod_type FROM orders WHERE guruh_id = ? AND model = ? COLLATE NOCASE",
        (guruh_id, old_model),
    )
    rows = cur.fetchall()
    if item_filter:
        want_null = item_filter == "komplekt"
        rows = [r for r in rows if (r[1] is None and want_null) or (r[1] and r[1].lower() == item_filter)]
        if not rows:
            conn.close()
            await update.message.reply_text(f"№{guruh_id} buyurtmada {old_model} {item_filter} topilmadi.")
            return

    ids = [r[0] for r in rows]
    cur.execute(
        f"UPDATE orders SET model = ? WHERE id IN ({','.join('?' for _ in ids)})",
        [new_model] + ids,
    )
    entries = [(new_model, r[1], r[2], r[3]) for r in rows]
    shortage_text = shortage_warning_for_new_order(cur, entries) or ""
    conn.commit()
    conn.close()

    parts = []
    for _, item, amount, mod_type in rows:
        mark = "➕" if mod_type == "+" else ("➖" if mod_type == "-" else "")
        parts.append(f"{mark}{item or 'komplekt'} {amount} ta")
    await update.message.reply_text(
        f"✅ №{guruh_id}: {old_model} → {new_model} ({len(rows)} qator)\n• " + "\n• ".join(parts) + shortage_text
    )


async def buyurtmasana(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or not args[0].isdigit():
        await update.message.reply_text(
            "Buyurtma botga qachon yozilganini (created_at) ko'rsatadi.\n\n"
            "Foydalanish: /buyurtmasana <buyurtma raqami>\n"
            "Misol: /buyurtmasana 216"
        )
        return

    guruh_id = int(args[0])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT created_at FROM orders WHERE guruh_id = ? ORDER BY id ASC LIMIT 1",
        (guruh_id,),
    )
    row = cur.fetchone()
    conn.close()

    if row is None:
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    created_at = row[0]
    date_part = created_at.split("T")[0] if created_at else "noma'lum"
    time_part = created_at.split("T")[1] if created_at and "T" in created_at else ""
    await update.message.reply_text(
        f"🕐 №{guruh_id} botga yozilgan sana: {date_part}" + (f", soat {time_part}" if time_part else "")
    )


async def zaxiranusxa(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    import tempfile

    fd, tmp_path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    try:
        # sqlite backup API: baza ishlab turgan paytda ham butun, buzilmagan nusxa beradi.
        src_conn = sqlite3.connect(DB_PATH)
        dst_conn = sqlite3.connect(tmp_path)
        src_conn.backup(dst_conn)
        dst_conn.close()
        src_conn.close()

        size = os.path.getsize(tmp_path)
        if size > 49 * 1024 * 1024:
            await update.message.reply_text(
                f"⚠️ Baza juda katta ({size // (1024 * 1024)} MB), Telegram orqali yuborib bo'lmaydi (50 MB chegara)."
            )
            return

        today = datetime.now(TASHKENT_TZ).strftime("%Y-%m-%d")
        with open(tmp_path, "rb") as f:
            await update.message.reply_document(
                document=f,
                filename=f"zaxira_{today}.db",
                caption=(
                    f"💾 Bazaning nusxasi ({today}, {size // 1024} KB).\n"
                    "Buni telefoningizda yoki kompyuteringizda saqlab qo'ying."
                ),
            )
    finally:
        try:
            os.remove(tmp_path)
        except OSError:
            pass


async def job_kunlik_zaxira(context: ContextTypes.DEFAULT_TYPE):
    """Har kuni kechqurun bazaning nusxasini egaga (shaxsiy chatga) yuboradi."""
    if OWNER_ID is None:
        return
    import tempfile

    fd, tmp_path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    try:
        src_conn = sqlite3.connect(DB_PATH)
        dst_conn = sqlite3.connect(tmp_path)
        src_conn.backup(dst_conn)
        dst_conn.close()
        src_conn.close()
        size = os.path.getsize(tmp_path)
        if size > 49 * 1024 * 1024:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=f"⚠️ Kunlik zaxira: baza juda katta ({size // (1024 * 1024)} MB), yuborib bo'lmadi.",
            )
            return
        today = datetime.now(TASHKENT_TZ).strftime("%Y-%m-%d")
        with open(tmp_path, "rb") as f:
            await context.bot.send_document(
                chat_id=OWNER_ID,
                document=f,
                filename=f"zaxira_{today}.db",
                caption=f"💾 Kunlik zaxira nusxa ({today}, {size // 1024} KB). Saqlab qo'yish shart emas - shu chatda turadi.",
                disable_notification=True,
            )
    except Exception as e:
        logger.warning("Kunlik zaxira yuborilmadi: %s", e)
    finally:
        try:
            os.remove(tmp_path)
        except OSError:
            pass


def build_holat_hisobot():
    """Kunlik holat hisoboti matni (muammolar ro'yxati)."""
    today = datetime.now(TASHKENT_TZ).date()
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, quantity FROM products WHERE quantity < 0 ORDER BY quantity, model")
    negatives = cur.fetchall()
    cur.execute("SELECT MAX(created_at) FROM transactions WHERE change_type = 'kirim'")
    last_kirim = cur.fetchone()[0]
    conn.close()

    conn = get_conn()
    cur = conn.cursor()
    since = (today - timedelta(days=30)).isoformat()
    cur.execute(
        "SELECT t.guruh_id, t.expected_value, (SELECT tashqi_raqam FROM orders o WHERE o.guruh_id = t.guruh_id LIMIT 1) "
        "FROM mijoz_tolovlar t WHERE t.guruh_id > 0 AND t.received_amount = 0 AND t.expected_value > 0 AND t.created_at >= ? "
        "ORDER BY t.created_at",
        (since,),
    )
    unpaid_orders = cur.fetchall()
    cur.execute(
        "SELECT MIN(customer), SUM(expected_value) - SUM(received_amount) FROM mijoz_tolovlar "
        "GROUP BY LOWER(customer) HAVING SUM(expected_value) - SUM(received_amount) > 0 ORDER BY 2 DESC"
    )
    debts = cur.fetchall()
    conn.close()

    close_already_written_pendings()
    fresh, _ = unwritten_pendings()

    overdue, yolda = [], []
    for g in fetch_pending_order_groups():
        label = order_label(g["guruh_id"], g.get("tashqi_raqam"))
        if g.get("chiqdi_at"):
            try:
                shipped = datetime.fromisoformat(g["chiqdi_at"])
                if shipped.tzinfo is None:
                    shipped = shipped.replace(tzinfo=TASHKENT_TZ)
                days = (datetime.now(TASHKENT_TZ) - shipped).days
            except ValueError:
                days = 0
            if days >= 2:
                yolda.append(f"   {label} — {days} kundan beri")
            continue
        try:
            dl = date.fromisoformat(g["deadline"][:10])
        except (TypeError, ValueError):
            continue
        if dl < today:
            overdue.append(f"   {label} — {g['deadline_display']} ({(today - dl).days} kun o'tgan)")

    kirim_days = None
    if last_kirim:
        try:
            kirim_days = (today - date.fromisoformat(last_kirim[:10])).days
        except ValueError:
            kirim_days = None

    lines = ["📋 Bugungi holat"]
    problems = 0
    if negatives:
        problems += 1
        lines += ["", f"⚠️ Manfiy qoldiq ({len(negatives)} ta):"]
        lines.append("   " + ", ".join(f"{m} {i} {q}" for m, i, q in negatives))
    if kirim_days is not None and kirim_days >= 3:
        problems += 1
        lines += ["", f"📭 {kirim_days} kundan beri birorta kirim yozilmagan! Upakovkachilar kirim qilyaptimi?"]
    if overdue:
        problems += 1
        lines += ["", f"⏰ Muddati o'tgan buyurtmalar ({len(overdue)} ta):"] + overdue
    if yolda:
        problems += 1
        lines += ["", f"🚚 Uzoq yo'lda, topshirilmagan ({len(yolda)} ta):"] + yolda
    if fresh:
        problems += 1
        lines += ["", f"📋 Guruhdan kelgan, botga yozilmagan zakaz: {len(fresh)} ta (/yozilmagan)"]
    if unpaid_orders:
        problems += 1
        lines += ["", f"💵 Pul olinmay topshirilgan ({len(unpaid_orders)} ta):"]
        for gid, expected, tashqi in unpaid_orders:
            lines.append(f"   {order_label(gid, tashqi)} — {format_money(expected, 'usd')} (tuzatish: /tolovtuzatish {gid} <summa>)")
    conn = get_conn()
    kassa_lines = kassa_summary_lines(conn.cursor())
    conn.close()
    if kassa_lines:
        lines += ["", "💰 Ishchilardagi mijoz puli (/kassa):"] + kassa_lines
    if debts:
        lines += ["", "🏪 Do'konlar qarzi:"]
        for cust, qarz in debts:
            lines.append(f"   {cust} — {format_money(qarz, 'usd')}")
    if not problems:
        lines += ["", "✅ Hammasi joyida."]
    return "\n".join(lines)


async def job_holat_hisobot(context: ContextTypes.DEFAULT_TYPE):
    if OWNER_ID is None:
        return
    lines = build_holat_hisobot().split("\n")
    chunk = []
    for ln in lines:
        if sum(len(x) + 1 for x in chunk) + len(ln) > 3500:
            await context.bot.send_message(chat_id=OWNER_ID, text="\n".join(chunk))
            chunk = []
        chunk.append(ln)
    if chunk:
        await context.bot.send_message(chat_id=OWNER_ID, text="\n".join(chunk))
    kb = kassa_olindi_keyboard()
    if kb:
        await context.bot.send_message(chat_id=OWNER_ID, text="💰 Ishchidan mijoz pulini oldingizmi?", reply_markup=kb)


def order_needs_by_item():
    """Kutilayotgan (ombordan chiqmagan) buyurtmalar bo'yicha har bir (model, detal) ga
    kerak bo'lgan miqdor va shu detalni kutayotgan buyurtmalar ro'yxati (eng yaqin muddat birinchi)."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT guruh_id, model, item, amount, mod_type, tashqi_raqam, deadline, deadline_display FROM orders "
        "WHERE status = 'kutilmoqda' AND chiqdi_at IS NULL ORDER BY deadline, guruh_id"
    )
    groups = {}
    meta = {}
    for gid, model, item, amount, mod_type, tashqi, deadline, dd in cur.fetchall():
        groups.setdefault(gid, []).append((model, item, amount, mod_type))
        meta[gid] = (tashqi, deadline or "", dd or "")
    need, who = {}, {}
    for gid, entries in groups.items():
        for key, qty in explode_entries_to_items(cur, entries).items():
            need[key] = need.get(key, 0) + qty
            who.setdefault(key, []).append(gid)
    cur.execute("SELECT model, item, quantity FROM products")
    stock = {(m, i): q for m, i, q in cur.fetchall()}
    conn.close()
    return need, who, meta, stock


def _order_short(gid, meta):
    tashqi, _, dd = meta.get(gid, (None, "", ""))
    return f"№{tashqi or gid}" + (f" · {dd}" if dd else "")


def upakovka_eslatma_text(worker):
    need, who, meta, stock = order_needs_by_item()
    rows = []
    for key, q in need.items():
        miss = q - stock.get(key, 0)
        if miss > 0:
            first_deadline = min(meta[g][1] for g in who[key])
            rows.append((first_deadline, key, miss, who[key]))
    rows.sort()
    lines = [f"🌅 Xayrli tong, {worker}!"]
    if rows:
        lines += ["", "📦 Buyurtmalar uchun yetishmayapti (tayyorlash kerak):"]
        for n, (_, (m, it), miss, gids) in enumerate(rows[:12], 1):
            orders = ", ".join(_order_short(g, meta) for g in gids[:3])
            lines.append(f"{n}. {m.capitalize()} {it} — {miss} ta  ({orders})")
        if len(rows) > 12:
            lines.append(f"... yana {len(rows) - 12} ta")
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT MAX(created_at) FROM work_log WHERE turi = 'upakovka' AND LOWER(worker) = LOWER(?)", (worker,)
    )
    last = cur.fetchone()[0]
    conn.close()
    days = None
    if last:
        try:
            days = (datetime.now(TASHKENT_TZ).date() - date.fromisoformat(last[:10])).days
        except ValueError:
            days = None
    if days is not None and days >= 2:
        lines += ["", f"⏰ Siz {days} kundan beri kirim yozmadingiz. Yasagan mebellaringizni kirim qiling - "
                  "kirim yozilmasa, pulingiz ham yozilmaydi."]
    if len(lines) == 1:
        return None
    return "\n".join(lines)


def spinka_eslatma_text(worker):
    need, who, meta, _ = order_needs_by_item()
    conn = get_conn()
    cur = conn.cursor()
    rows = []
    for (m, it), q in need.items():
        if it not in SPINKA_ITEMS:
            continue
        miss = q - spinka_get(cur, m, it)
        if miss > 0:
            rows.append((min(meta[g][1] for g in who[(m, it)]), m, it, miss, who[(m, it)]))
    conn.close()
    if not rows:
        return None
    rows.sort()
    lines = [f"🌅 Xayrli tong, {worker}!", "", "🔨 Buyurtmalar uchun spinka kerak:"]
    for n, (_, m, it, miss, gids) in enumerate(rows[:12], 1):
        kind = " 110 lik" if it == "krovat110" else ""
        orders = ", ".join(_order_short(g, meta) for g in gids[:3])
        lines.append(f"{n}. {m.capitalize()}{kind} krovat — {miss} ta  ({orders})")
    lines += ["", "Qoqqaningizni 🔨 Spinka tugmasi orqali yozing."]
    return "\n".join(lines)


async def job_ishchi_eslatma(context: ContextTypes.DEFAULT_TYPE):
    """Har kuni 8:20 da upakovkachi va spinkachilarga shaxsiy chatda ish eslatmasi."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT worker_name, telegram_id, kirim_huquqi FROM worker_accounts")
    accounts = cur.fetchall()
    cur.execute("SELECT name FROM upakovkachilar")
    upak = {r[0].lower() for r in cur.fetchall()}
    since = (datetime.now(TASHKENT_TZ) - timedelta(days=30)).isoformat()
    cur.execute("SELECT DISTINCT LOWER(worker) FROM work_log WHERE turi = 'spinka' AND created_at >= ?", (since,))
    spinkachi = {r[0] for r in cur.fetchall()}
    conn.close()
    for name, tg_id, huquq in accounts:
        if not tg_id or (OWNER_ID and tg_id == OWNER_ID):
            continue
        texts = []
        if name.lower() in upak and huquq == 1:
            t = upakovka_eslatma_text(name)
            if t:
                texts.append(t)
        if huquq == 2 or name.lower() in spinkachi:
            t = spinka_eslatma_text(name)
            if t:
                if texts:
                    t = t.split("\n", 2)[2]  # salomni takrorlamaslik
                texts.append(t)
        mine = [r for r in chala_rows() if r[5] and r[5].lower() == name.lower()]
        if mine:
            note = "⏳ Bitirilmagan ishlaringiz:\n" + "\n".join("   " + chala_line(r) for r in mine) + \
                   "\nBitirganda: /chala → ✅ Endi bitdi"
            texts.append(note if texts else f"🌅 Xayrli tong, {name}!\n\n" + note)
        conn = get_conn()
        cur = conn.cursor()
        bal = kassa_balance(cur, name)
        kdays = kassa_oldest_days(cur, name)
        conn.close()
        if (bal["usd"] or bal["som"]) and kdays is not None and kdays >= 2:
            note = (f"💰 Sizda {kassa_balance_text(bal)} mijoz puli turibdi ({kdays} kundan beri). "
                    "Egaga berganingizda /kassa → 💵 Pulni egaga berdim.")
            texts.append(note if texts else f"🌅 Xayrli tong, {name}!\n\n" + note)
        if not texts:
            continue
        try:
            await context.bot.send_message(
                chat_id=tg_id, text="\n\n".join(texts), reply_markup=chala_buttons(mine) if mine else None
            )
        except Exception as e:
            logger.warning("Ishchi eslatmasi yuborilmadi (%s): %s", name, e)


async def eslatmasinov(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Ega uchun: ishchilarga ertalab nima borishini oldindan ko'rish."""
    if not is_owner(update):
        await deny_access(update)
        return
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT name FROM upakovkachilar ORDER BY name")
    upak = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT worker_name FROM worker_accounts WHERE kirim_huquqi = 2 ORDER BY worker_name")
    spk = [r[0] for r in cur.fetchall()]
    conn.close()
    out = []
    for w in upak:
        out.append(f"=== {w} (upakovka) ===\n" + (upakovka_eslatma_text(w) or "(xabar yuborilmaydi - ish yo'q)"))
    for w in spk:
        out.append(f"=== {w} (spinka) ===\n" + (spinka_eslatma_text(w) or "(xabar yuborilmaydi - ish yo'q)"))
    await send_chunked(update.message, ("\n\n".join(out) or "Ishchilar topilmadi.").split("\n"))


async def holat(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    await send_chunked(update.message, build_holat_hisobot().split("\n"))
    kb = kassa_olindi_keyboard()
    if kb:
        await update.message.reply_text("💰 Ishchidan mijoz pulini oldingizmi?", reply_markup=kb)


def _wrap_commands_for_logging(app):
    """Har bir buyruq handlerini o'raydi: ishga tushganini va tugaganini logga yozadi (diagnostika)."""
    import functools

    def make(cb, name):
        @functools.wraps(cb)
        async def wrapper(update, context):
            logger.info("BUYRUQ boshlandi: /%s", name)
            try:
                return await cb(update, context)
            finally:
                logger.info("BUYRUQ tugadi: /%s", name)
        return wrapper

    for group in app.handlers.values():
        for h in group:
            if isinstance(h, CommandHandler):
                name = sorted(h.commands)[0] if h.commands else "?"
                h.callback = make(h.callback, name)


async def fix_pasted_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Telegram'da buyruqni boshqa joydan (masalan kod bloki) nusxalab yuborilsa, u 'buyruq' emas,
    'kod' (monospace) deb belgilanib qoladi va bot javob bermaydi. Matn '/' bilan boshlansa,
    uni buyruq sifatida belgilab qo'yamiz."""
    try:
        msg = update.effective_message
        if msg is None or not msg.text or not msg.text.startswith("/"):
            return
        m = re.match(r"/[A-Za-z0-9_]+(?:@\w+)?", msg.text)
        if not m:
            return
        entities = list(msg.entities or ())
        if any(e.type == MessageEntity.BOT_COMMAND and e.offset == 0 for e in entities):
            return
        entities = [e for e in entities if e.offset >= m.end() or e.offset + e.length <= 0 or e.offset != 0]
        entities.insert(0, MessageEntity(type=MessageEntity.BOT_COMMAND, offset=0, length=m.end()))
        with msg._unfrozen():
            msg.entities = tuple(entities)
    except Exception:
        logger.exception("fix_pasted_command xatosi")


async def log_incoming_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Diagnostika: botga kelgan har bir xabar/tugma haqida qisqa log (kim, nima). Hech narsani to'smaydi."""
    try:
        user = update.effective_user
        if update.callback_query is not None:
            what = f"tugma: {update.callback_query.data}"
        elif update.effective_message is not None:
            msg = update.effective_message
            text = msg.text or ""
            ents = [(e.type, e.offset, e.length) for e in (msg.entities or [])]
            lat = "lotin" if text.isascii() else "LOTIN-EMAS"
            what = f"xabar: {text[:40]!r} [{lat}; entity={ents}]"
        else:
            what = "boshqa update"
        logger.info("KELDI user_id=%s %s", user.id if user else None, what)
    except Exception:
        pass


async def versiya(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    await update.message.reply_text(f"🤖 Bot versiyasi: {BOT_VERSION}")


async def buyurtmaizoh(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Buyurtmaning izohini yozadi yoki o'zgartiradi.\n\n"
        "Foydalanish: /buyurtmaizoh <botdagi raqam> <izoh matni>\n"
        "Misol: /buyurtmaizoh 235 krovat 110 lik, ruchkasi anta ruchkasidan\n"
        "Izohni o'chirish: /buyurtmaizoh 235 -"
    )
    if len(args) < 2 or not args[0].isdigit():
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    text = " ".join(args[1:]).strip()
    new_izoh = None if text == "-" else text

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT tashqi_raqam FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    cur.execute("UPDATE orders SET izoh = ? WHERE guruh_id = ?", (new_izoh, guruh_id))
    conn.commit()
    conn.close()

    label = order_label(guruh_id, row[0])
    if new_izoh:
        await update.message.reply_text(f"✅ {label} izohi yozildi:\n📝 {new_izoh}")
    else:
        await update.message.reply_text(f"✅ {label} izohi o'chirildi.")


async def buyurtmaraqam(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Buyurtmaga mijoz/guruh bergan TASHQI raqamni yozib qo'yadi (botning ichki "
        "raqamidan alohida, qidirish/solishtirish uchun).\n\n"
        "Foydalanish: /buyurtmaraqam <ichki raqam> <tashqi raqam>\n"
        "Misol: /buyurtmaraqam 214 45"
    )
    if len(args) != 2 or not args[0].isdigit():
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    tashqi_raqam = args[1]

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM orders WHERE guruh_id = ?", (guruh_id,))
    if cur.fetchone()[0] == 0:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    cur.execute(
        "SELECT DISTINCT guruh_id FROM orders WHERE tashqi_raqam = ? AND status = 'kutilmoqda' AND guruh_id != ?",
        (tashqi_raqam, guruh_id),
    )
    dup = cur.fetchone()
    if dup:
        conn.close()
        await update.message.reply_text(
            f"⚠️ №{tashqi_raqam} raqamli buyurtma allaqachon kutilmoqda (bot raqami: {dup[0]}). "
            "O'zgartirilmadi. Avval shu buyurtmaning raqamini tekshiring."
        )
        return

    cur.execute("UPDATE orders SET tashqi_raqam = ? WHERE guruh_id = ?", (tashqi_raqam, guruh_id))
    conn.commit()
    conn.close()

    await update.message.reply_text(f"✅ №{guruh_id} — raqami endi №{tashqi_raqam} deb yozildi.")


async def muddattuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Hali 'kutilmoqda' holatidagi buyurtmaning MUDDATINI o'zgartiradi "
        "(mijoz muddatni ko'chirganda, yoki unutilib qolgan buyurtmani to'g'ri sana bilan "
        "kiritishda ishlatiladi).\n\n"
        "Foydalanish: /muddattuzatish <buyurtma raqami> <kun> <oy>\n"
        "Misol: /muddattuzatish 112 20 oktyabr\n\n"
        "Agar sana O'TIB KETGAN bo'lsa-yu (masalan unutilib qolgan eski buyurtma), "
        "bot uni avtomatik KEYINGI YILGA surib yubormasin desangiz, oxiriga 'otgan' deb qo'shing:\n"
        "Misol: /muddattuzatish 112 20 sentyabr otgan"
    )
    if len(args) not in (3, 4) or not args[0].isdigit() or not args[1].isdigit():
        await update.message.reply_text(usage)
        return

    force_past = len(args) == 4 and args[3].lower() in ("otgan", "o'tgan", "utgan")
    if len(args) == 4 and not force_past:
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    day = int(args[1])
    month_word = args[2].lower()
    if month_word not in MONTH_NAMES:
        await update.message.reply_text(
            f"Oy nomi tushunarsiz: '{month_word}'.\n\n" + usage
        )
        return
    month = MONTH_NAMES[month_word]

    if force_past:
        try:
            new_deadline = date(date.today().year, month, day)
        except ValueError:
            await update.message.reply_text("Sana noto'g'ri (masalan 32 kun yoki noto'g'ri oy).")
            return
    else:
        new_deadline = compute_deadline(day, month)
        if new_deadline is None:
            await update.message.reply_text("Sana noto'g'ri (masalan 32 kun yoki noto'g'ri oy).")
            return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT status, deadline_display FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    status, old_display = row
    if status != "kutilmoqda":
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id} hozir 'kutilmoqda' holatida emas — bu buyruq faqat hali topshirilmagan "
            "buyurtmalar uchun ishlaydi."
        )
        return

    new_display = f"{day} {month_word}"
    cur.execute(
        "UPDATE orders SET deadline = ?, deadline_display = ? WHERE guruh_id = ?",
        (new_deadline.isoformat(), new_display, guruh_id),
    )
    conn.commit()
    conn.close()

    await update.message.reply_text(
        f"✅ №{guruh_id} muddati tuzatildi: {old_display} → {new_display}"
    )


async def buyurtmatuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    if await shipped_guard(update, context, "buyurtmatuzatish"):
        return

    args = context.args
    usage = (
        "Hali 'kutilmoqda' holatidagi buyurtmaning bitta detali miqdorini o'zgartiradi "
        "(mijoz qisman bekor qilganda ishlatiladi). Agar 0 qilsangiz, o'sha detal butunlay "
        "buyurtmadan olib tashlanadi.\n\n"
        "Foydalanish: /buyurtmatuzatish <buyurtma raqami> <detal> <yangi miqdor>\n"
        "Misol: /buyurtmatuzatish 72 krovat 1\n"
        "Misol (butunlay olib tashlash): /buyurtmatuzatish 72 krovat 0"
    )
    if len(args) < 3 or not args[0].isdigit() or not args[-1].isdigit():
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    new_amount = int(args[-1])
    item_query = " ".join(args[1:-1]).lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, model, item, amount, status FROM orders WHERE guruh_id = ?",
        (guruh_id,),
    )
    rows = cur.fetchall()
    if not rows:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    if rows[0][4] != "kutilmoqda":
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id} hozir 'kutilmoqda' holatida emas — bu buyruq faqat hali topshirilmagan "
            "buyurtmalar uchun ishlaydi. Agar u allaqachon 'bajarildi' bo'lsa, avval "
            "/topshirilganibekor bilan qaytaring."
        )
        return

    target = None
    for oid, model, item, amount, status in rows:
        item_display = item if item is not None else "komplekt"
        if item_display.lower() == item_query:
            target = (oid, model, item_display, amount)
            break

    if target is None:
        conn.close()
        available = ", ".join(
            (r[2] if r[2] is not None else "komplekt") for r in rows
        )
        await update.message.reply_text(
            f"'{item_query}' bu buyurtmada topilmadi.\nBu buyurtmadagi detallar: {available}"
        )
        return

    oid, model, item_display, old_amount = target

    if new_amount == 0:
        cur.execute("DELETE FROM orders WHERE id = ?", (oid,))
        cur.execute("SELECT COUNT(*) FROM orders WHERE guruh_id = ?", (guruh_id,))
        remaining = cur.fetchone()[0]
        conn.commit()
        conn.close()
        note = ""
        if remaining == 0:
            note = "\n⚠️ Bu buyurtmada endi hech qanday detal qolmadi (butunlay bo'shab qoldi)."
        await update.message.reply_text(
            f"✅ №{guruh_id}dan '{model} {item_display}' butunlay olib tashlandi "
            f"(avval {old_amount} ta edi).{note}"
        )
        return

    cur.execute("UPDATE orders SET amount = ? WHERE id = ?", (new_amount, oid))
    conn.commit()
    conn.close()
    await update.message.reply_text(
        f"✅ №{guruh_id} — '{model} {item_display}': {old_amount} ta → {new_amount} ta deb tuzatildi."
    )


async def dastavka_toggle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or not args[0].isdigit():
        await update.message.reply_text(
            "Buyurtmani 'faqat jo'natiladi, o'rnatilmaydi' (masalan viloyatga) deb "
            "belgilaydi/bekor qiladi. Bunday holda 'sotish' narxi o'rniga to'g'ridan-to'g'ri "
            "'dastavkanarxi' (alohida belgilangan, kamroq narx) ishlatiladi, "
            "ishchiga yig'ish puli yozilmaydi.\n\n"
            "Narxni belgilash: /narx dastavkanarxi komplekt 440\n"
            "Yoki modelga maxsus: /modelnarx dastavkanarxi kafino komplekt 440\n\n"
            "Foydalanish: /dastavka <buyurtma raqami>\n"
            "Misol: /dastavka 80"
        )
        return

    guruh_id = int(args[0])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT dastavka, status FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    current, status = row
    new_value = 0 if current else 1
    cur.execute("UPDATE orders SET dastavka = ? WHERE guruh_id = ?", (new_value, guruh_id))
    conn.commit()
    conn.close()

    if new_value:
        await update.message.reply_text(
            f"🚚 №{guruh_id} endi 'dastavka' (faqat jo'natiladi, o'rnatilmaydi) deb belgilandi."
        )
    else:
        await update.message.reply_text(f"↩️ №{guruh_id} uchun 'dastavka' belgisi olib tashlandi.")


async def kurs_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args

    if args and args[0].lower() in ("online", "cbu", "yangila"):
        rate = fetch_cbu_usd_rate()
        if rate is None:
            await update.message.reply_text(
                "Markaziy Bank saytidan kursni olib bo'lmadi (internet yoki sayt muammosi). "
                "Birozdan keyin qayta urinib ko'ring, yoki qo'lda kiriting: /kurs <raqam>"
            )
            return
        set_setting("kurs", str(rate))
        await update.message.reply_text(
            f"✅ Markaziy Bank kursi olindi: {rate:,} so'm / 1$".replace(",", " ")
        )
        return

    if not args:
        await update.message.reply_text(
            f"Joriy dollar kursi: {get_exchange_rate():,} so'm / 1$\n\n".replace(",", " ") +
            "Qo'lda o'zgartirish: /kurs <raqam>\n"
            "Markaziy Bankdan olish: /kurs online\n\n"
            "Eslatma: kurs har kuni ertalab avtomatik Markaziy Bankdan yangilanib turadi."
        )
        return

    if not args[0].isdigit():
        await update.message.reply_text("Faqat butun son kiriting. Misol: /kurs 12800")
        return

    set_setting("kurs", args[0])
    await update.message.reply_text(f"✅ Dollar kursi {int(args[0]):,} so'm / 1$ deb belgilandi.".replace(",", " "))


async def tolovtuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Xato kiritilgan 'mijozdan olingan summa'ni to'g'irlaydi.\n\n"
        "Foydalanish: /tolovtuzatish <buyurtma raqami> <to'g'ri summa>\n"
        "Misol (dollarda): /tolovtuzatish 55 315\n"
        "Misol (so'mda): /tolovtuzatish 55 4000000som"
    )
    if len(args) < 2:
        await update.message.reply_text(usage)
        return

    if not args[0].isdigit():
        await update.message.reply_text(usage)
        return
    guruh_id = int(args[0])

    parsed = parse_money_amount(args[1])
    if parsed is None:
        await update.message.reply_text(usage)
        return
    new_received, was_som = parsed

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT expected_value, received_amount, customer FROM mijoz_tolovlar WHERE guruh_id = ?", (guruh_id,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} uchun to'lov yozuvi topilmadi.")
        return

    expected_value, old_received, customer = row
    cur.execute("UPDATE mijoz_tolovlar SET received_amount = ? WHERE guruh_id = ?", (new_received, guruh_id))
    _cash = parse_cash(args[1]) or ("usd", new_received)
    cur.execute(
        "UPDATE kassa SET currency = ?, amount = ? WHERE guruh_id = ? AND turi = 'olindi'",
        (_cash[0], _cash[1], guruh_id),
    )
    conn.commit()
    conn.close()

    lines = [f"✅ №{guruh_id} to'lovi tuzatildi: {format_money(old_received, 'usd')} → {format_money(new_received, 'usd')}"]
    if was_som:
        lines.append(f"(kursga ko'ra {args[1]} dan hisoblandi)")
    if customer:
        total_expected, total_received = get_customer_totals(customer)
        qarz = total_expected - total_received
        if qarz > 0:
            lines.append(f"🏪 {customer} — yangi umumiy qarzi: {format_money(qarz, 'usd')}")
        elif qarz < 0:
            lines.append(f"🏪 {customer} — sizga {format_money(abs(qarz), 'usd')} ortiqcha to'lagan")
        else:
            lines.append(f"🏪 {customer} — hisob teng (qarzi yo'q)")
    await update.message.reply_text("\n".join(lines))


async def mijoztuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or not args[0].isdigit() or len(args) < 2:
        await update.message.reply_text(
            "Buyurtmaning mijoz nomini to'g'irlaydi (masalan xato ism yoki shaxsning "
            "ismi yozilib qolgan bo'lsa, to'g'ri do'kon nomiga o'zgartirish uchun).\n\n"
            "Foydalanish: /mijoztuzatish <buyurtma raqami> <yangi mijoz nomi>\n"
            "Misol: /mijoztuzatish 80 Mebel For Home"
        )
        return

    guruh_id = int(args[0])
    new_customer = " ".join(args[1:]).strip()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT customer FROM orders WHERE guruh_id = ?", (guruh_id,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} raqamli buyurtma topilmadi.")
        return
    old_customer = row[0]

    cur.execute("UPDATE orders SET customer = ? WHERE guruh_id = ?", (new_customer, guruh_id))
    cur.execute("UPDATE mijoz_tolovlar SET customer = ? WHERE guruh_id = ?", (new_customer, guruh_id))
    conn.commit()
    conn.close()

    await update.message.reply_text(
        f"✅ №{guruh_id} — mijoz nomi tuzatildi: '{old_customer}' → '{new_customer}'"
    )


async def hisobtuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or not args[0].isdigit():
        await update.message.reply_text(
            "Buyurtma qiymatini HOZIRGI narxlar asosida qayta hisoblab, to'g'irlaydi "
            "(masalan narx keyinroq to'g'irlangan bo'lsa).\n\n"
            "Foydalanish: /hisobtuzatish <buyurtma raqami>\n"
            "Misol: /hisobtuzatish 77"
        )
        return

    guruh_id = int(args[0])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT expected_value, received_amount, customer FROM mijoz_tolovlar WHERE guruh_id = ?", (guruh_id,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} uchun to'lov yozuvi topilmadi.")
        return

    old_expected, received, customer = row
    new_expected = compute_order_sale_value(guruh_id)
    cur.execute("UPDATE mijoz_tolovlar SET expected_value = ? WHERE guruh_id = ?", (new_expected, guruh_id))
    conn.commit()
    conn.close()

    lines = [
        f"✅ №{guruh_id} qiymati tuzatildi: {format_money(old_expected, 'usd')} → {format_money(new_expected, 'usd')}"
    ]
    if customer:
        total_expected, total_received = get_customer_totals(customer)
        qarz = total_expected - total_received
        if qarz > 0:
            lines.append(f"🏪 {customer} — yangi umumiy qarzi: {format_money(qarz, 'usd')}")
        elif qarz < 0:
            lines.append(f"🏪 {customer} — sizga {format_money(abs(qarz), 'usd')} ortiqcha to'lagan")
        else:
            lines.append(f"🏪 {customer} — hisob teng (qarzi yo'q)")
    await update.message.reply_text("\n".join(lines))


async def buyurtmaishchisi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Allaqachon 'bajarildi' bo'lgan buyurtmaning yig'ish puli yozuvlarini BOSHQA "
        "ishchiga o'tkazadi (masalan noto'g'ri ishchi nomi yozilib qolgan bo'lsa) — faqat "
        "shu bitta buyurtmaga tegishli, boshqa ishlariga tegmaydi.\n\n"
        "Foydalanish: /buyurtmaishchisi <buyurtma raqami> <to'g'ri ishchi ismi>\n"
        "Misol: /buyurtmaishchisi 57 Hojiakbar"
    )
    if len(args) < 2 or not args[0].isdigit():
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    new_worker = " ".join(args[1:])

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT id FROM orders WHERE guruh_id = ?", (guruh_id,))
    order_ids = [r[0] for r in cur.fetchall()]
    if not order_ids:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    placeholders = ",".join("?" for _ in order_ids)
    cur.execute(
        f"SELECT id, worker, item, total FROM work_log WHERE turi = 'yigish' AND order_id IN ({placeholders})",
        order_ids,
    )
    rows = cur.fetchall()
    if not rows:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} uchun yig'ish puli yozuvi topilmadi.")
        return

    old_workers = {r[1] for r in rows}
    cur.execute(
        "INSERT OR IGNORE INTO workers (name, created_at) VALUES (?, ?)",
        (new_worker, datetime.now(TASHKENT_TZ).isoformat()),
    )
    log_ids = [r[0] for r in rows]
    cur.execute(
        f"UPDATE work_log SET worker = ? WHERE id IN ({','.join('?' for _ in log_ids)})",
        [new_worker] + log_ids,
    )
    conn.commit()
    conn.close()

    total_moved = sum(r[3] for r in rows)
    old_label = ", ".join(old_workers)
    await update.message.reply_text(
        f"✅ №{guruh_id} — yig'ish puli ({format_money(total_moved, 'som')}, {len(rows)} ta yozuv) "
        f"'{old_label}' dan '{new_worker}' ga o'tkazildi."
    )


async def ishchibuyurtmalari(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Ishchi biror modelni qaysi buyurtmalarda yig'ganini (to'langan yoki yo'q, "
        "farqi yo'q) qidiradi.\n\n"
        "Foydalanish: /ishchibuyurtmalari <ishchi ismi> <model>\n"
        "Misol: /ishchibuyurtmalari \"Olim aka\" aven"
    )
    if len(args) < 2:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))

    lowered = [a.lower() for a in args]
    model = None
    worker_tokens = None
    for candidate in all_models:
        tokens = candidate.split()
        if lowered[-len(tokens):] == tokens:
            model = candidate
            worker_tokens = args[: len(args) - len(tokens)]
            break

    if model is None or not worker_tokens:
        conn.close()
        await update.message.reply_text(
            f"Model aniqlanmadi.\nMavjud modellar: {', '.join(sorted(set(all_models)))}\n\n" + usage
        )
        return

    worker = " ".join(worker_tokens)

    cur.execute(
        """
        SELECT DISTINCT wl.order_id, o.guruh_id, o.deadline_display, o.bajarildi_at, wl.paid
        FROM work_log wl
        JOIN orders o ON wl.order_id = o.id
        WHERE wl.worker = ? COLLATE NOCASE AND wl.turi = 'yigish' AND o.model = ? COLLATE NOCASE
        ORDER BY o.bajarildi_at DESC
        """,
        (worker, model),
    )
    rows = cur.fetchall()
    conn.close()

    if not rows:
        await update.message.reply_text(f"{worker} — '{model}' modeli bo'yicha hech qanday yig'ish topilmadi.")
        return

    seen_guruh = set()
    lines = [f"🔍 {worker} — '{model}' yig'gan buyurtmalar:\n"]
    for order_id, guruh_id, deadline_display, bajarildi_at, paid in rows:
        gid = guruh_id if guruh_id is not None else order_id
        if gid in seen_guruh:
            continue
        seen_guruh.add(gid)
        date_part = bajarildi_at.split("T")[0] if bajarildi_at else "?"
        paid_note = "to'langan" if paid else "to'lanmagan"
        lines.append(f"• №{gid} — muddat: {deadline_display}, bajarildi: {date_part} ({paid_note})")

    await send_chunked(update.message, lines)


async def yigishtuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Allaqachon 'bajarildi' bo'lgan buyurtmaning bitta detaliga noto'g'ri hisoblangan "
        "yig'ish pulini to'g'irlaydi (masalan avval noto'g'ri narx bilan hisoblangan bo'lsa).\n\n"
        "Foydalanish: /yigishtuzatish <buyurtma raqami> <detal> <to'g'ri summa>\n"
        "Misol: /yigishtuzatish 173 shkaf4eshik 35000"
    )
    if len(args) < 3 or not args[0].isdigit() or not args[-1].isdigit():
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])
    new_total = int(args[-1])
    item_query = " ".join(args[1:-1]).lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id FROM orders WHERE guruh_id = ?",
        (guruh_id,),
    )
    order_ids = [r[0] for r in cur.fetchall()]
    if not order_ids:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    placeholders = ",".join("?" for _ in order_ids)
    cur.execute(
        f"""
        SELECT id, worker, amount, rate, total FROM work_log
        WHERE turi = 'yigish' AND item = ? COLLATE NOCASE AND order_id IN ({placeholders})
        ORDER BY created_at DESC LIMIT 1
        """,
        [item_query] + order_ids,
    )
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id} uchun '{item_query}' bo'yicha yig'ish puli yozuvi topilmadi."
        )
        return

    log_id, worker, amount, old_rate, old_total = row
    new_rate = round(new_total / amount) if amount else new_total
    cur.execute("UPDATE work_log SET rate = ?, total = ? WHERE id = ?", (new_rate, new_total, log_id))
    conn.commit()
    conn.close()

    await update.message.reply_text(
        f"✅ №{guruh_id} — {worker}ning '{item_query}' uchun yig'ish puli tuzatildi: "
        f"{format_money(old_total, 'som')} → {format_money(new_total, 'som')}"
    )


async def nolniytuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args:
        await update.message.reply_text(
            "Eski xato tufayli (ko'p so'zli model noto'g'ri bo'lingan, masalan "
            "model='bella', detal='spalniy kamod') 0 so'm bo'lib qolgan ish "
            "yozuvlarini avtomatik tuzatadi.\n\n"
            "Foydalanish: /nolniytuzatish <ishchi ismi>\n"
            "Misol: /nolniytuzatish Hojiakbar"
        )
        return

    worker = " ".join(args)
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))

    cur.execute(
        "SELECT id, turi, model, item, amount FROM work_log WHERE worker = ? AND paid = 0 AND rate = 0",
        (worker,),
    )
    rows = cur.fetchall()

    if not rows:
        conn.close()
        await update.message.reply_text(f"👷 {worker} — 0 so'mlik yozuv topilmadi, tuzatishning hojati yo'q.")
        return

    fixed_lines = []
    unresolved_lines = []
    for wid, turi, model, item, amount in rows:
        combined_tokens = f"{model} {item}".split()
        lowered_tokens = [t.lower() for t in combined_tokens]

        matched_model = None
        matched_item = None
        for candidate in all_models:
            candidate_tokens = candidate.lower().split()
            if lowered_tokens[: len(candidate_tokens)] == candidate_tokens:
                matched_model = candidate.lower()
                matched_item = " ".join(combined_tokens[len(candidate_tokens):]).strip().lower()
                break

        if matched_model is None or not matched_item:
            unresolved_lines.append(f"• [{turi}] {model} {item} (id={wid}) — model aniqlanmadi")
            continue

        new_rate = get_rate(cur, turi, matched_model, matched_item)
        if new_rate == 0:
            unresolved_lines.append(
                f"• [{turi}] {matched_model} {matched_item} — hali ham narx belgilanmagan"
            )
            continue

        new_total = amount * new_rate
        cur.execute(
            "UPDATE work_log SET model = ?, item = ?, rate = ?, total = ? WHERE id = ?",
            (matched_model, matched_item, new_rate, new_total, wid),
        )
        fixed_lines.append(
            f"• {model} {item} → {matched_model} {matched_item}: 0 → {format_money(new_total, 'som')}"
        )

    conn.commit()
    conn.close()

    lines = [f"👷 {worker} — natija:\n"]
    if fixed_lines:
        lines.append(f"✅ Tuzatildi ({len(fixed_lines)} ta):")
        lines.extend(fixed_lines)
    if unresolved_lines:
        lines.append(f"\n⚠️ Tuzatib bo'lmadi ({len(unresolved_lines)} ta):")
        lines.extend(unresolved_lines)
    await update.message.reply_text("\n".join(lines))


async def ishchiochirish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) != 1:
        await update.message.reply_text(
            "Ishchilar ro'yxatidan bittasini o'chiradi (faqat unga bog'liq to'lanmagan ish "
            "yozuvi bo'lmasa — masalan xato kiritilib qolgan nomni tozalash uchun).\n\n"
            "Foydalanish: /ishchiochirish <ism>\n"
            "Misol: /ishchiochirish 350"
        )
        return

    name = args[0]
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM work_log WHERE worker = ? COLLATE NOCASE AND paid = 0", (name,))
    unpaid_count = cur.fetchone()[0]
    if unpaid_count > 0:
        conn.close()
        await update.message.reply_text(
            f"'{name}' nomiga {unpaid_count} ta to'lanmagan ish yozuvi bor — avval ularni "
            f"/ishchinomitolash {name} <to'g'ri ism> bilan boshqa ismga ko'chiring, keyin o'chiring."
        )
        return

    cur.execute("DELETE FROM workers WHERE name = ? COLLATE NOCASE", (name,))
    deleted = cur.rowcount
    conn.commit()
    conn.close()

    if deleted:
        await update.message.reply_text(f"✅ '{name}' ishchilar ro'yxatidan o'chirildi.")
    else:
        await update.message.reply_text(f"'{name}' ishchilar ro'yxatida topilmadi.")


async def ishchinomitolash(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) != 2:
        await update.message.reply_text(
            "Xato kiritilgan ishchi ismini to'g'irlaydi (barcha yozuvlarda).\n\n"
            "Foydalanish: /ishchinomitolash <eski ism> <yangi ism>\n"
            "Misol: /ishchinomitolash 350 Hojiakbar"
        )
        return

    old_name, new_name = args[0], args[1]
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("UPDATE work_log SET worker = ? WHERE worker = ?", (new_name, old_name))
    work_log_count = cur.rowcount
    cur.execute("UPDATE workers SET name = ? WHERE name = ?", (new_name, old_name))
    cur.execute("INSERT OR IGNORE INTO workers (name, created_at) VALUES (?, ?)", (new_name, datetime.now().isoformat(timespec="seconds")))
    conn.commit()
    conn.close()

    await update.message.reply_text(
        f"✅ '{old_name}' → '{new_name}' deb to'g'irlandi ({work_log_count} ta ish yozuvida)."
    )


async def kirimtuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_kirim(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Xato ko'p kiritilgan /kirim ni to'g'irlaydi - zaxirani, ishchi puli hisobini va "
        "xomashyo ayirilishini HAMMASINI birdek tuzatadi.\n\n"
        "Foydalanish: /kirimtuzatish <model> <detal> <ortiqcha miqdor>\n"
        "Misol: 4 ta kiritilgan, aslida 2 ta bo'lishi kerak edi (ortiqcha 2 ta):\n"
        "/kirimtuzatish bella spalniy kamod 2"
    )
    if len(args) < 3 or not args[-1].isdigit():
        await update.message.reply_text(usage)
        return

    excess = int(args[-1])
    middle = args[:-1]

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))

    matched_model = None
    item = None
    for candidate in all_models:
        candidate_tokens = candidate.lower().split()
        lowered_middle = [t.lower() for t in middle]
        if lowered_middle[: len(candidate_tokens)] == candidate_tokens:
            matched_model = candidate.lower()
            item = " ".join(middle[len(candidate_tokens):]).lower()
            break

    if matched_model is None or not item:
        conn.close()
        await update.message.reply_text(
            f"Model yoki detal aniqlanmadi.\n\n{usage}\n\nMavjud modellar: {', '.join(sorted(set(all_models)))}"
        )
        return

    product_key = normalize_product_name(f"{matched_model} {item}")
    cur.execute("SELECT quantity FROM products WHERE name = ?", (product_key,))
    prow = cur.fetchone()
    if prow is None:
        conn.close()
        await update.message.reply_text(f"'{matched_model} {item}' topilmadi.")
        return

    current_qty = prow[0]
    new_qty = max(0, current_qty - excess)
    actual_removed = current_qty - new_qty
    cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (new_qty, product_key))

    user = update.effective_user
    now = datetime.now().isoformat(timespec="seconds")
    cur.execute(
        "INSERT INTO transactions (product, change_type, amount, user_name, user_id, created_at) "
        "VALUES (?, 'chiqim', ?, ?, ?, ?)",
        (product_key, actual_removed, user.full_name if user else "noma'lum", user.id if user else None, now),
    )

    lines = [
        f"↩️ Tuzatildi: '{matched_model} {item}' dan {actual_removed} ta ayirildi. "
        f"Yangi qoldiq: {new_qty} ta."
    ]

    cur.execute(
        """
        SELECT id, worker, amount, rate FROM work_log
        WHERE turi = 'upakovka' AND model = ? AND item = ? AND paid = 0
        ORDER BY created_at DESC LIMIT 1
        """,
        (matched_model, item),
    )
    wrow = cur.fetchone()
    if wrow:
        wid, worker, wamount, rate = wrow
        reduce_by = min(excess, wamount)
        new_wamount = wamount - reduce_by
        new_wtotal = new_wamount * rate
        if new_wamount > 0:
            cur.execute("UPDATE work_log SET amount = ?, total = ? WHERE id = ?", (new_wamount, new_wtotal, wid))
            lines.append(
                f"👷 {worker} — upakovka puli tuzatildi: {wamount} ta → {new_wamount} ta "
                f"({format_money(new_wtotal, 'som')})"
            )
        else:
            cur.execute("DELETE FROM work_log WHERE id = ?", (wid,))
            lines.append(f"👷 {worker} — bu ishga hisoblangan upakovka puli butunlay bekor qilindi.")

    xom_needs = get_xom_requirements(cur, matched_model, item)
    rec = latest_xom_record(cur, matched_model, item)
    if rec is not None:
        left = rec[1] - excess
        if left > 0:
            cur.execute("UPDATE xom_kutish SET amount = ? WHERE id = ?", (left, rec[0]))
        else:
            cur.execute("UPDATE xom_kutish SET status = 'bekor' WHERE id = ?", (rec[0],))
        if rec[2] != "tasdiqlandi":
            # Oyna hali ayirilmagan (tasdiq kutilmoqda yoki "Yo'q" bosilgan) - qaytaradigan narsa yo'q.
            xom_needs = {}
    if xom_needs:
        xom_lines = []
        for xomashyo, per_unit in xom_needs.items():
            restore = per_unit * excess
            cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (xomashyo,))
            xrow = cur.fetchone()
            current_xom = xrow[0] if xrow else 0
            new_xom = current_xom + restore
            cur.execute(
                "INSERT INTO xomashyo (name, quantity) VALUES (?, ?) "
                "ON CONFLICT(name) DO UPDATE SET quantity = excluded.quantity",
                (xomashyo, new_xom),
            )
            xom_lines.append(f"• {xomashyo}: +{restore}")
        lines.append("🧵 Xomashyoga qaytarildi:\n" + "\n".join(xom_lines))

    conn.commit()
    conn.close()
    await update.message.reply_text("\n".join(lines))


async def xomtarkiblar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    usage = (
        "Bir nechta model/detal uchun xomashyo tarkibini, BITTA xabarda, har birini "
        "ALOHIDA QATORDA yozib, bittada belgilaydi.\n\n"
        "Foydalanish:\n"
        "/xomtarkiblar\n"
        "<model> <detal> <xomashyo> <miqdor>\n"
        "<model> <detal> <xomashyo> <miqdor>\n"
        "...\n\n"
        "Misol:\n"
        "/xomtarkiblar\n"
        "vena kamod kamod-oyna 1\n"
        "bella shkaf bella-oyna 1\n"
        "bella shkaf4eshik bella-oyna 2"
    )
    text = update.message.text or ""
    lines = [ln.strip() for ln in text.split("\n")]
    # Birinchi qator - buyruqning o'zi (/xomtarkiblar), uni tashlab ketamiz
    lines = lines[1:] if lines else []
    lines = [ln for ln in lines if ln]

    if not lines:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    ok_lines = []
    bad_lines = []
    for ln in lines:
        tokens = ln.split()
        if len(tokens) != 4 or not tokens[3].isdigit():
            bad_lines.append(ln)
            continue
        model, item, xomashyo, miqdor = tokens[0].lower(), tokens[1].lower(), tokens[2].lower(), int(tokens[3])
        cur.execute(
            "INSERT INTO xomashyo_tarkibi (model, item, xomashyo, miqdor) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(model, item, xomashyo) DO UPDATE SET miqdor = excluded.miqdor",
            (model, item, xomashyo, miqdor),
        )
        ok_lines.append((model, item, xomashyo, miqdor))
    conn.commit()
    conn.close()

    reply = [f"✅ {len(ok_lines)} ta tarkib belgilandi:"]
    for model, item, xomashyo, miqdor in ok_lines:
        reply.append(f"• {model} {item}: 1 tasiga {miqdor} ta '{xomashyo}'")
    if bad_lines:
        reply.append(f"\n⚠️ Tushunilmadi ({len(bad_lines)} qator):")
        for ln in bad_lines:
            reply.append(f"  {ln}")
        reply.append("\nFormat: <model> <detal> <xomashyo> <miqdor>")
    await update.message.reply_text("\n".join(reply))


def _bulk_or_single_lines(update, context):
    """Xabar bir nechta qatordan iborat bo'lsa - birinchi qatordan keyingi qatorlarni,
    aks holda buyruqdan keyingi argumentlarni bitta qator sifatida qaytaradi."""
    text = update.message.text or ""
    raw_lines = [ln.strip() for ln in text.split("\n") if ln.strip()]
    if len(raw_lines) > 1:
        return raw_lines[1:]
    if context.args:
        return [" ".join(context.args)]
    return []


async def xomtarkibiochirish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    usage = (
        "Xomashyo tarkibidagi (qaysi detalga qaysi oyna bog'langan) yozuvni butunlay o'chiradi.\n\n"
        "Foydalanish: /xomtarkibiochirish <model> <detal> <xomashyo>\n"
        "Misol: /xomtarkibiochirish maya kamod maya-oyna\n\n"
        "Bir nechtasini birdan:\n"
        "/xomtarkibiochirish\n"
        "maya kamod maya-oyna\n"
        "bella kamod bella-oyna"
    )
    lines = _bulk_or_single_lines(update, context)
    if not lines:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    done, missing, bad = [], [], []
    for ln in lines:
        tokens = ln.split()
        if len(tokens) != 3:
            bad.append(ln)
            continue
        model, item, xomashyo = (t.lower() for t in tokens)
        cur.execute(
            "DELETE FROM xomashyo_tarkibi WHERE model = ? AND item = ? AND xomashyo = ?",
            (model, item, xomashyo),
        )
        if cur.rowcount:
            done.append(f"• {model} {item} → {xomashyo}")
        else:
            missing.append(f"• {model} {item} → {xomashyo}")
    conn.commit()
    conn.close()

    out = []
    if done:
        out.append(f"✅ O'chirildi ({len(done)} ta):")
        out.extend(done)
    if missing:
        out.append(f"\n⚠️ Bunday bog'lanish topilmadi ({len(missing)} ta):")
        out.extend(missing)
    if bad:
        out.append(f"\n⚠️ Tushunilmadi ({len(bad)} ta): format <model> <detal> <xomashyo>")
        out.extend(f"  {b}" for b in bad)
    await update.message.reply_text("\n".join(out))


async def xomnomi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    usage = (
        "Xomashyo (oyna) nomini o'zgartiradi. Qoldiq va detallarga bog'lanishlar yangi nomga "
        "ko'chadi, hech narsa yo'qolmaydi.\n\n"
        "Foydalanish: /xomnomi <eski nom> <yangi nom>\n"
        "Misol: /xomnomi maya-oyna maya-shkaf-oyna\n\n"
        "Bir nechtasini birdan:\n"
        "/xomnomi\n"
        "maya-oyna maya-shkaf-oyna\n"
        "bella-oyna bella-shkaf-oyna"
    )
    lines = _bulk_or_single_lines(update, context)
    if not lines:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    done, errors = [], []
    for ln in lines:
        tokens = ln.split()
        if len(tokens) != 2:
            errors.append(f"• '{ln}' — format: <eski nom> <yangi nom>")
            continue
        old, new = tokens[0].lower(), tokens[1].lower()
        cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (old,))
        row = cur.fetchone()
        if row is None:
            errors.append(f"• '{old}' topilmadi")
            continue
        cur.execute("SELECT 1 FROM xomashyo WHERE name = ?", (new,))
        if cur.fetchone() is not None:
            errors.append(f"• '{new}' nomi allaqachon bor, '{old}' o'zgartirilmadi")
            continue
        cur.execute("UPDATE xomashyo SET name = ? WHERE name = ?", (new, old))
        cur.execute("UPDATE xomashyo_tarkibi SET xomashyo = ? WHERE xomashyo = ?", (new, old))
        done.append(f"• {old} → {new} (qoldiq: {row[0]} ta saqlandi)")
    conn.commit()
    conn.close()

    out = []
    if done:
        out.append(f"✅ Nomi o'zgartirildi ({len(done)} ta):")
        out.extend(done)
    if errors:
        out.append(f"\n⚠️ O'zgartirilmadi ({len(errors)} ta):")
        out.extend(errors)
    await update.message.reply_text("\n".join(out))


async def xommodeltarkibi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Foydalanish: /xommodeltarkibi <model> <detal> <xomashyo> <miqdor>\n"
        "Misol: /xommodeltarkibi neo shkaf ilgak 12"
    )
    if len(args) != 4 or not args[-1].isdigit():
        await update.message.reply_text(usage)
        return

    model, item, xomashyo, miqdor = args[0].lower(), args[1].lower(), args[2].lower(), int(args[3])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO xomashyo_tarkibi (model, item, xomashyo, miqdor) VALUES (?, ?, ?, ?) "
        "ON CONFLICT(model, item, xomashyo) DO UPDATE SET miqdor = excluded.miqdor",
        (model, item, xomashyo, miqdor),
    )
    conn.commit()
    conn.close()
    await update.message.reply_text(
        f"✅ '{model} {item}' uchun (maxsus): 1 tasiga {miqdor} ta '{xomashyo}' kerak deb belgilandi."
    )


async def komplekttarkibi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = [a.lower() for a in context.args]
    usage = (
        "Foydalanish:\n"
        "/komplekttarkibi <model> - hozirgi tarkibni ko'rsatadi\n"
        "/komplekttarkibi <model> <detal> <soni> - tarkibni sozlaydi\n\n"
        "Misol:\n"
        "/komplekttarkibi bella spalniy\n"
        "/komplekttarkibi bella spalniy tumba 2"
    )

    if not args:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    # Ko'p so'zli modellarni to'g'ri aniqlash uchun avval uzunlarini tekshiramiz.
    all_models.sort(key=lambda m: -len(m.split()))

    matched_model = None
    remaining = None
    for candidate in all_models:
        candidate_tokens = candidate.split()
        if args[: len(candidate_tokens)] == candidate_tokens:
            matched_model = candidate
            remaining = args[len(candidate_tokens) :]
            break

    if matched_model is None:
        conn.close()
        await update.message.reply_text(
            f"Model topilmadi. Mavjud modellar: {', '.join(sorted(set(all_models)))}"
        )
        return

    if not remaining:
        cur.execute("SELECT item FROM products WHERE model = ? ORDER BY item", (matched_model,))
        items = [row[0] for row in cur.fetchall()]
        cur.execute("SELECT item, soni FROM komplekt_tarkibi WHERE model = ?", (matched_model,))
        overrides = dict(cur.fetchall())
        conn.close()

        lines = [f"📐 '{matched_model}' komplekt tarkibi (1 komplekt uchun):\n"]
        for item in items:
            soni = overrides.get(item, 1)
            standart = "" if item in overrides else " (standart)"
            lines.append(f"• {item}: {soni} ta{standart}")
        lines.append(
            "\nO'zgartirish uchun: /komplekttarkibi <model> <detal> <soni>\n"
            f"Misol: /komplekttarkibi {matched_model} tumba 2"
        )
        await update.message.reply_text("\n".join(lines))
        return

    if len(remaining) == 2 and remaining[1].isdigit():
        item, soni = remaining[0], int(remaining[1])
        if soni <= 0:
            conn.close()
            await update.message.reply_text("Soni musbat butun son bo'lishi kerak.")
            return

        product_key = normalize_product_name(f"{matched_model} {item}")
        cur.execute("SELECT 1 FROM products WHERE name = ?", (product_key,))
        if cur.fetchone() is None:
            conn.close()
            await update.message.reply_text(f"'{product_key}' ro'yxatda topilmadi.")
            return

        cur.execute(
            "INSERT INTO komplekt_tarkibi (model, item, soni) VALUES (?, ?, ?) "
            "ON CONFLICT(model, item) DO UPDATE SET soni = excluded.soni",
            (matched_model, item, soni),
        )
        conn.commit()
        conn.close()

        await update.message.reply_text(
            f"✅ Endi 1 '{matched_model}' komplektida '{item}' dan {soni} ta bo'ladi.\n"
            "Bu keyingi /bajarildi buyurtmalarida shu bo'yicha hisoblanadi."
        )
        return

    conn.close()
    await update.message.reply_text(usage)


async def detalochirish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Bitta model ichidan bitta detalni ro'yxatdan o'chiradi (faqat 0 bo'lsa ishlaydi).\n\n"
        "Foydalanish: /detalochirish <model> <detal>\n"
        "Misol: /detalochirish neo krovat110"
    )
    if len(args) < 2:
        await update.message.reply_text(usage)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))
    lowered = [a.lower() for a in args]

    model = None
    item = None
    for candidate in all_models:
        candidate_tokens = candidate.split()
        if lowered[: len(candidate_tokens)] == candidate_tokens:
            model = candidate
            item = " ".join(args[len(candidate_tokens):]).strip().lower()
            break

    if model is None or not item:
        conn.close()
        await update.message.reply_text(f"Model yoki detal aniqlanmadi.\n\n{usage}")
        return

    product_key = normalize_product_name(f"{model} {item}")
    cur.execute("SELECT quantity FROM products WHERE name = ?", (product_key,))
    row = cur.fetchone()
    if row is None:
        conn.close()
        await update.message.reply_text(f"'{model} {item}' topilmadi.")
        return

    if row[0] != 0:
        conn.close()
        await update.message.reply_text(
            f"⚠️ '{model} {item}' da hali {row[0]} ta bor, o'chirib bo'lmaydi.\n"
            "Avval boshqa modelga ko'chiring yoki 0 ga tushiring."
        )
        return

    cur.execute("DELETE FROM products WHERE name = ?", (product_key,))
    conn.commit()
    conn.close()
    await update.message.reply_text(f"🗑 '{model} {item}' ro'yxatdan o'chirildi.")


async def modelochirish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = [a for a in context.args]
    force = False
    if args and args[-1].lower() in ("ha", "majburan"):
        force = True
        args = args[:-1]
    if not args:
        await update.message.reply_text(
            "Modelni RO'YXATDAN butunlay o'chiradi.\n\n"
            "Foydalanish: /modelochirish <model>\n"
            "Misol: /modelochirish kafini\n"
            "Ikki so'zli: /modelochirish bella spalniy\n"
            "Qoldig'i bor bo'lsa ham o'chirish: oxiriga 'ha' qo'shing\n"
            "Misol: /modelochirish bella spalniy ha"
        )
        return

    model = " ".join(args).lower()
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT item, quantity FROM products WHERE model = ?", (model,))
    rows = cur.fetchall()

    if not rows:
        conn.close()
        await update.message.reply_text(f"'{model}' nomli model topilmadi.")
        return

    nonzero = [(item, qty) for item, qty in rows if qty != 0]
    if nonzero and not force:
        conn.close()
        lines = [f"⚠️ '{model}' modelida hali miqdor bor:"]
        lines.extend(f"• {item}: {qty} ta" for item, qty in nonzero)
        lines.append(
            "\nBaribir ro'yxatdan o'chirish (bu qoldiqlar ko'rinmay qoladi) uchun:\n"
            f"/modelochirish {model} ha"
        )
        await update.message.reply_text("\n".join(lines))
        return

    cur.execute("DELETE FROM products WHERE model = ?", (model,))
    conn.commit()
    conn.close()

    if nonzero:
        left = ", ".join(f"{item} {qty}" for item, qty in nonzero)
        await update.message.reply_text(
            f"🗑 '{model}' modeli ro'yxatdan o'chirildi ({len(rows)} ta detal).\n"
            f"Qoldiqlari bilan birga ketdi: {left}"
        )
    else:
        await update.message.reply_text(
            f"🗑 '{model}' modeli ro'yxatdan butunlay o'chirildi ({len(rows)} ta detal, barchasi 0 edi)."
        )


async def modelnomi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) != 2:
        await update.message.reply_text(
            "Foydalanish: /modelnomi <eski nom> <yangi nom>\n"
            "Misol: /modelnomi laura sofia\n\n"
            "Bu butun modelning (barcha detallari, sonlari va tarixi bilan) "
            "nomini o'zgartiradi."
        )
        return

    old_model = args[0].lower()
    new_model = args[1].lower()

    if old_model == new_model:
        await update.message.reply_text("Eski va yangi nom bir xil.")
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT name, item FROM products WHERE model = ?", (old_model,))
    rows = cur.fetchall()

    if not rows:
        conn.close()
        await update.message.reply_text(f"'{old_model}' nomli model topilmadi.")
        return

    renamed = []
    conflicts = []
    for old_name, item in rows:
        new_name = normalize_product_name(f"{new_model} {item}")
        cur.execute("SELECT 1 FROM products WHERE name = ?", (new_name,))
        if cur.fetchone() is not None:
            conflicts.append(item)
            continue
        cur.execute(
            "UPDATE products SET name = ?, model = ? WHERE name = ?",
            (new_name, new_model, old_name),
        )
        cur.execute(
            "UPDATE transactions SET product = ? WHERE product = ?",
            (new_name, old_name),
        )
        renamed.append(item)

    if renamed:
        cur.execute(
            "UPDATE orders SET model = ? WHERE model = ? AND item IN (%s)"
            % ",".join("?" for _ in renamed),
            [new_model, old_model, *renamed],
        )

    conn.commit()
    conn.close()

    lines = []
    if renamed:
        lines.append(
            f"✅ '{old_model}' → '{new_model}' deb o'zgartirildi ({len(renamed)} ta detal):"
        )
        lines.extend(f"• {new_model} {item}" for item in renamed)
    if conflicts:
        lines.append(
            f"\n⚠️ Quyidagilar o'tkazib yuborildi, chunki '{new_model}' modelida "
            "shu nomli detal allaqachon bor edi:"
        )
        lines.extend(f"• {item}" for item in conflicts)

    await update.message.reply_text("\n".join(lines))


async def detalnomi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) < 3:
        await update.message.reply_text(
            "Foydalanish: /detalnomi <model> <eski detal> <yangi detal>\n"
            "Misol: /detalnomi neo shkaf shkaf oq"
        )
        return

    model = args[0].lower()
    old_item = args[1].lower()
    new_item = " ".join(args[2:]).lower()

    old_name = normalize_product_name(f"{model} {old_item}")
    new_name = normalize_product_name(f"{model} {new_item}")

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM products WHERE name = ?", (old_name,))
    if cur.fetchone() is None:
        conn.close()
        await update.message.reply_text(f"'{old_name}' ro'yxatda topilmadi.")
        return

    cur.execute("SELECT 1 FROM products WHERE name = ?", (new_name,))
    if cur.fetchone() is not None:
        conn.close()
        await update.message.reply_text(f"'{new_name}' allaqachon mavjud, boshqa nom tanlang.")
        return

    cur.execute(
        "UPDATE products SET name = ?, item = ? WHERE name = ?",
        (new_name, new_item, old_name),
    )
    cur.execute(
        "UPDATE transactions SET product = ? WHERE product = ?",
        (new_name, old_name),
    )
    cur.execute(
        "UPDATE orders SET item = ? WHERE model = ? AND item = ?",
        (new_item, model, old_item),
    )
    conn.commit()
    conn.close()

    await update.message.reply_text(f"✅ '{old_name}' → '{new_name}' deb o'zgartirildi.")


async def royxatga(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    full_text = update.message.text or ""
    # Birinchi qatordan buyruq nomini olib tashlaymiz (masalan "/royxatga").
    lines = full_text.split("\n")
    first_line = lines[0]
    after_command = first_line.split(None, 1)
    remaining_first_line = after_command[1] if len(after_command) > 1 else ""
    body_lines = ([remaining_first_line] if remaining_first_line else []) + lines[1:]

    entries = []  # (model, item)
    errors = []
    for raw_line in body_lines:
        line = raw_line.strip()
        if not line:
            continue
        if ":" not in line:
            errors.append(f"'{line}' - qator 'model: detal1, detal2' ko'rinishida bo'lishi kerak")
            continue
        model_part, items_part = line.split(":", 1)
        model = model_part.strip().lower()
        items = [item.strip().lower() for item in items_part.split(",") if item.strip()]
        if not model or not items:
            errors.append(f"'{line}' - model yoki detallar bo'sh")
            continue
        for item in items:
            entries.append((model, item))

    if not entries:
        await update.message.reply_text(
            "Foydalanish:\n"
            "/royxatga\n"
            "laura: shkaf, tumba, krovat, kamod, parta\n"
            "vena: shkaf, tumba, krovat, kamod, parta"
        )
        return

    conn = get_conn()
    cur = conn.cursor()
    added = []
    skipped = []
    for model, item in entries:
        product_display = f"{model} {item}"
        product_key = normalize_product_name(product_display)
        cur.execute("SELECT 1 FROM products WHERE name = ?", (product_key,))
        if cur.fetchone() is not None:
            skipped.append(product_display)
            continue
        cur.execute(
            "INSERT INTO products (name, model, item, quantity) VALUES (?, ?, ?, 0)",
            (product_key, model, item),
        )
        added.append(product_display)
    conn.commit()
    conn.close()

    lines_out = []
    if added:
        lines_out.append(f"✅ Qo'shildi ({len(added)} ta, hammasi 0 ta bilan):")
        lines_out.extend(f"• {name}" for name in added)
    if skipped:
        lines_out.append(f"\n⏭ Allaqachon bor edi, o'tkazib yuborildi ({len(skipped)} ta):")
        lines_out.extend(f"• {name}" for name in skipped)
    if errors:
        lines_out.append("\n⚠️ Xato qatorlar:")
        lines_out.extend(f"• {err}" for err in errors)

    await update.message.reply_text("\n".join(lines_out))


def find_month_index(tokens):
    """Ro'yxatdan oy nomi va undan oldingi kun raqamini topadi.
    Qaytaradi: (oy_indeksi, kun) yoki None agar topilmasa."""
    for i, tok in enumerate(tokens):
        if tok.lower() in MONTH_NAMES and i > 0 and tokens[i - 1].isdigit():
            return i, int(tokens[i - 1])
    return None


def compute_deadline(day: int, month: int):
    """Bugundan keyingi eng yaqin shu kun/oyni topadi (o'tib ketgan bo'lsa - keyingi yil)."""
    today = date.today()
    year = today.year
    try:
        deadline = date(year, month, day)
    except ValueError:
        return None
    # Yaqinda (60 kundan kam) o'tgan sana - kechikib yozilgan zakaz, shu yilda qoladi.
    # Undan uzoqroq o'tgan sana - keyingi yilga tegishli (masalan dekabrda "5 yanvar").
    if deadline < today and (today - deadline).days > 60:
        try:
            deadline = date(year + 1, month, day)
        except ValueError:
            return None
    return deadline


UZ_MONTH_BY_NUM = {v: k for k, v in MONTH_NAMES.items()}


GENERIC_ITEM_WORDS = ["shkaf", "tumba", "krovat", "kamod", "parta"]


def parse_external_number_from_text(text: str):
    """Guruh xabari boshida '14)', '№14', '#14' kabi tashqi raqamni topadi (agar bo'lsa)."""
    m = re.match(r"^\s*(?:№|#)?(\d{1,5})\s*[)\.\-:]", text)
    if m:
        return m.group(1)
    return None


MONTH_STOPWORDS = {"marta", "martaba", "may", "mayda", "mayin"}  # oy nomiga o'xshash oddiy so'zlar


def month_from_word(word):
    """Oy nomini xatolarga chidamli taniydi: 'dekabir' -> 12, 'noyabir' -> 11. Topilmasa None."""
    w = (word or "").lower().strip("ʻʼ'.,")
    if w in MONTH_NAMES:
        return MONTH_NAMES[w]
    if w in MONTH_STOPWORDS or len(w) < 3:
        return None
    if w.startswith("iyun"):
        return 6
    if w.startswith("iyul"):
        return 7
    prefixes = {"yan": 1, "fev": 2, "mart": 3, "apr": 4, "avg": 8, "sen": 9, "okt": 10, "noy": 11, "dek": 12}
    for pre, num in prefixes.items():
        if w.startswith(pre) and len(w) <= len(pre) + 7:
            return num
    return None


def parse_deadline_from_text(text: str):
    """Matndan 'Muddat: 21-22 avgust', '29-Avgust', '5 avgust' kabi sanalarni topadi.
    Avval 'Muddat'/'Mudati' qatoridan qidiradi. Oy nomidagi kichik xatolarni ('dekabir') ham taniydi.
    Qaytaradi: (day, month_num, deadline_display) yoki None."""
    for line in text.splitlines():
        if re.match(r"\s*mudd?ati?\b", line.lower()):
            found = _parse_deadline_plain(line)
            if found:
                return found
    return _parse_deadline_plain(text)


def _parse_deadline_plain(text: str):
    lowered = text.lower()

    # 1) Oraliq: "21-22 avgust" - oxirgi kunni muddat deb olamiz.
    m = re.search(r"(\d{1,2})\s*[-–]\s*(\d{1,2})\s+([a-zʻʼ']+)", lowered)
    if m:
        day = int(m.group(2))
        month_word = m.group(3)
        num = month_from_word(month_word)
        if num and 1 <= day <= 31:
            return day, num, f"{day} {UZ_MONTH_BY_NUM.get(num, month_word)}"

    # 2) Chiziqcha bilan qo'shilgan: "29-Avgust"
    m = re.search(r"(\d{1,2})\s*[-–]\s*([a-zʻʼ']+)", lowered)
    if m:
        day = int(m.group(1))
        month_word = m.group(2)
        num = month_from_word(month_word)
        if num and 1 <= day <= 31:
            return day, num, f"{day} {UZ_MONTH_BY_NUM.get(num, month_word)}"

    # 3) Oddiy bo'shliq bilan: "5 avgust"
    m = re.search(r"(\d{1,2})\s+([a-zʻʼ']+)", lowered)
    if m:
        day = int(m.group(1))
        month_word = m.group(2)
        num = month_from_word(month_word)
        if num and 1 <= day <= 31:
            return day, num, f"{day} {UZ_MONTH_BY_NUM.get(num, month_word)}"

    return None


def parse_model_from_text(text: str, all_models):
    """Matn ichidan (istalgan joyidan) bazadagi modellardan birini qidiradi.
    Ko'p so'zli modellarni ustuvor qiladi (masalan 'bella spalniy' > 'bella')."""
    tokens = re.findall(r"[a-zA-Zʻʼ'\u0400-\u04FF]+", text.lower())
    candidates = sorted(set(all_models), key=lambda m: -len(m.split()))
    for candidate in candidates:
        cand_tokens = candidate.split()
        n = len(cand_tokens)
        for i in range(len(tokens) - n + 1):
            if tokens[i : i + n] == cand_tokens:
                return candidate
    return None


def parse_entries_from_text(text: str, model: str):
    """Modeldan keyin komplekt yoki BIR NECHTA aniq detalni (masalan
    '1 ta shkaf 1 ta parta') aniqlashga harakat qiladi. Shuningdek, '+krovat'/'-krovat'
    yoki 'krovat qo'shiladi' / 'krovat ayiriladi' kabi qo'shimcha/ayirma ko'rsatmalarini ham taniydi.
    Qaytaradi: (entries, komplekt_aniq) - entries ro'yxati [(item_or_None, amount, mod_type), ...]
    mod_type: None (oddiy), '+' (qo'shimcha), '-' (ayirilgan, mijozga berilmaydi)."""
    lowered = text.lower()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT item FROM products WHERE model = ?", (model,))
    model_items = [row[0] for row in cur.fetchall()]
    conn.close()

    candidate_items = set(model_items or GENERIC_ITEM_WORDS)

    entries = []
    seen_items = set()
    consumed_spans = []

    def is_consumed(pos):
        return any(s <= pos < e for s, e in consumed_spans)

    # 1) Ochiq "+item" / "-item" belgisi (ixtiyoriy son bilan): "+krovat", "-1 ta krovat"
    for m in re.finditer(r"([+\-])\s*(\d+)?\s*(?:ta\s+)?([a-zʻʼ']+)", lowered):
        if is_consumed(m.start()):
            continue
        sign, qty_str, item_word = m.groups()
        for cand in candidate_items:
            if cand.lower() == item_word and cand not in seen_items:
                amount = int(qty_str) if qty_str else 1
                mod_type = "+" if sign == "+" else "-"
                entries.append((cand, amount, mod_type))
                seen_items.add(cand)
                consumed_spans.append(m.span())
                break

    # 2) So'z bilan ko'rsatilgan qo'shish/ayirish: "krovat qo'shiladi", "krovat ayiriladi/kerak emas"
    for cand in sorted(candidate_items - seen_items, key=lambda x: -len(x)):
        cand_l = cand.lower()
        m_add = re.search(
            rf"(\d+)?\s*ta?\s*\b{re.escape(cand_l)}\b[^.\n]{{0,15}}?(qo['ʻ]?shiladi|qoshiladi)", lowered
        )
        if m_add and not is_consumed(m_add.start()):
            qty = int(m_add.group(1)) if m_add.group(1) else 1
            entries.append((cand, qty, "+"))
            seen_items.add(cand)
            consumed_spans.append(m_add.span())
            continue
        m_sub = re.search(
            rf"(\d+)?\s*ta?\s*\b{re.escape(cand_l)}\b[^.\n]{{0,20}}?"
            rf"(ayiriladi|kerak emas|chiqarilsin|olib tashlanadi)",
            lowered,
        )
        if m_sub and not is_consumed(m_sub.start()):
            qty = int(m_sub.group(1)) if m_sub.group(1) else 1
            entries.append((cand, qty, "-"))
            seen_items.add(cand)
            consumed_spans.append(m_sub.span())

    # 3) "N ta <item>" yoki "<item> N ta" ko'rinishidagi oddiy (mod'siz) uchrashuvlar.
    for m in re.finditer(r"(\d+)\s*ta\s+([a-zʻʼ']+)", lowered):
        if is_consumed(m.start()):
            continue
        item_word = m.group(2)
        for cand in candidate_items:
            if cand.lower() == item_word and cand not in seen_items:
                entries.append((cand, int(m.group(1)), None))
                seen_items.add(cand)
                break
    for m in re.finditer(r"([a-zʻʼ']+)\s+(\d+)\s*ta\b", lowered):
        if is_consumed(m.start()):
            continue
        item_word = m.group(1)
        for cand in candidate_items:
            if cand.lower() == item_word and cand not in seen_items:
                entries.append((cand, int(m.group(2)), None))
                seen_items.add(cand)
                break

    if entries:
        has_mod = any(mt in ("+", "-") for _, _, mt in entries)
        has_komplekt_entry = any(it is None for it, _, _ in entries)
        if has_mod and "komplekt" in lowered and not has_komplekt_entry:
            entries.insert(0, (None, 1, None))
        return entries, False

    if "komplekt" in lowered:
        return [(None, 1, None)], True

    # Miqdorsiz, lekin nomi tilga olingan detallarni ham tekshiramiz (masalan faqat "shkaf").
    for item in sorted(candidate_items, key=lambda x: -len(x)):
        if re.search(rf"\b{re.escape(item.lower())}\b", lowered):
            entries.append((item, 1, None))
    if entries:
        return entries, False

    # Hech narsa aniqlanmadi - komplekt deb taxmin qilamiz, lekin noaniq deb belgilaymiz.
    return [(None, 1, None)], False


def generate_buyurtma_command(model, entries, deadline_display, customer, tashqi_raqam=None):
    parts = [model]
    if len(entries) == 1 and entries[0][0] is None and entries[0][2] is None:
        parts.append("komplekt")
    else:
        for item, amount, mod_type in entries:
            if item is None:
                parts.append("komplekt")
                parts.append(str(amount))
            elif mod_type in ("+", "-"):
                parts.append(f"{mod_type}{item}")
                parts.append(str(amount))
            else:
                parts.append(item)
                parts.append(str(amount))
    if tashqi_raqam:
        parts.append(f"#{tashqi_raqam}")
    parts.append(deadline_display.replace(" ", " "))
    if customer:
        parts.append(customer)
    return "/buyurtma " + " ".join(parts)


# ---------------------------------------------------------------------------
# AI yordamida guruhdagi zakazlarni tushunish (Anthropic Claude API)
# ---------------------------------------------------------------------------

AI_ITEM_TUR = {"oddiy": None, "almashtir": "+", "ayir": "-"}


def ai_enabled() -> bool:
    return bool(ANTHROPIC_API_KEY) and (get_setting("ai_yoqilgan") or "ha") == "ha"


def ai_catalog():
    """{model: [detallar]} - botdagi mavjud modellar va detallar."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item FROM products ORDER BY model, item")
    catalog = {}
    for model, item in cur.fetchall():
        catalog.setdefault(model.lower(), []).append(item.lower())
    conn.close()
    return catalog


def ai_extra_prompt():
    parts = []
    aks = aksessuar_list()
    if aks:
        parts.append(
            "ACCESSORIES (priced extras, NOT furniture, not in the catalog). If the message mentions one, "
            "do NOT treat it as a catalog item and do NOT ask about it; put it in \"aksessuar\" as "
            "{name: count}, e.g. \"aksessuar\": {\"truba\": 1}:\n"
            + "\n".join(f"- {n}: {iz}" for n, _, iz in aks)
        )
    try:
        rules = json.loads(get_setting("ai_qoidalar") or "[]")
    except ValueError:
        rules = []
    if rules:
        parts.append("EXTRA RULES FROM THE OWNER (follow them):\n" + "\n".join(f"- {r}" for r in rules))
    return ("\n\n" + "\n\n".join(parts)) if parts else ""


def ai_system_prompt(catalog):
    cat_lines = "\n".join(f"- {m}: {', '.join(items)}" for m, items in sorted(catalog.items()))
    return (
        "You read furniture order messages posted in a Telegram group of a small Uzbek furniture "
        "workshop and convert each message into JSON. Messages are informal Uzbek with typos.\n\n"
        "CATALOG (model: items). Use ONLY these model and item names, lowercase:\n"
        f"{cat_lines}\n\n"
        "RULES:\n"
        "- 'komplekt', 'mini komplekt', 'miniy komplekt', 'miniy' = a full set -> item \"komplekt\". "
        "A full set is kamod, krovat, parta, shkaf, tumba (1 each).\n"
        "- Synonyms: tryumo/tyumo/trumo = kamod; kravat/karavat/krvat/karavt = krovat.\n"
        "- 'ozi'/'o'zi' after an item means only that item, not a set.\n"
        "- Krovat '1.10', '110', '1.10 liy' = krovat110. Shkaf '4 eshik', '4 eshikli' = shkaf4eshik.\n"
        "- Inside a set: 'bez X' / 'X siz' / 'X kerak emas' = remove X -> extra row {item: X, tur: \"ayir\"}. "
        "If the set's krovat must be 110 -> row {item: \"krovat110\", tur: \"almashtir\"}; "
        "if the set's shkaf must have 4 doors -> row {item: \"shkaf4eshik\", tur: \"almashtir\"}.\n"
        "- Extra items ('+ 1 ta kravat', 'qoshimcha kravat 1ta') -> separate row with tur \"oddiy\".\n"
        "- If a removal applies to only some of several sets (e.g. '2 ta komplekt, 1 tasi bez tryumo'), "
        "do NOT use komplekt: list every item with exact counts, tur \"oddiy\".\n"
        "- One message may hold several models; every row carries its own model.\n"
        "- A word that is not in the catalog (e.g. veshilka, vitrina): never invent an item; mention it in "
        "'savol' and 'izoh'.\n"
        "- Deadline after 'Muddat'/'Muddati'/'Mudati': day and month (1-12). A range '3-4 sentyabr' -> last day.\n"
        "- Order number: a number at the very start like '49)' or '№49' -> raqam \"49\"; else null.\n"
        "- izoh: extra instructions (size, colour, 'viloyatga ketadi', 'bez zborka', 'olib kirib berish', "
        "'shu kunga chiqish shart') as short Uzbek text, else null.\n"
        "- dastavka: true if it goes to a region / is shipped ('viloyat', 'dastavka', 'pochta', 'jo'natiladi').\n"
        "- buyurtma: false if the message is not an order (chat, question, greeting, report).\n"
        "- savol: a short Uzbek note on anything unclear, else null.\n\n"
        + ai_extra_prompt() + "\n\n"
        "Reply with JSON only, no other text:\n"
        '{"buyurtma": true, "qatorlar": [{"model": "kafino", "item": "komplekt", "soni": 1, "tur": "oddiy"}, '
        '{"model": "kafino", "item": "kamod", "soni": 1, "tur": "ayir"}], "kun": 28, "oy": 10, '
        '"raqam": "49", "izoh": null, "dastavka": false, "aksessuar": {}, "savol": null}'
    )


def ai_record_usage(input_tokens=0, output_tokens=0, error=False):
    try:
        stats = json.loads(get_setting("ai_stats") or "{}")
    except ValueError:
        stats = {}
    stats["calls"] = stats.get("calls", 0) + (0 if error else 1)
    stats["in"] = stats.get("in", 0) + int(input_tokens or 0)
    stats["out"] = stats.get("out", 0) + int(output_tokens or 0)
    if error:
        stats["err"] = stats.get("err", 0) + 1
    stats.setdefault("since", datetime.now(TASHKENT_TZ).strftime("%Y-%m-%d"))
    set_setting("ai_stats", json.dumps(stats))


def ai_note_error(text):
    try:
        set_setting("ai_last_error", datetime.now(TASHKENT_TZ).strftime("%d.%m %H:%M") + " — " + text)
    except Exception:
        pass


async def ai_call(system_prompt, user_text):
    """Claude API ga so'rov. Qaytaradi: javob matni yoki None (xato bo'lsa)."""
    import httpx

    payload = {
        "model": AI_MODEL,
        "max_tokens": 800,
        "system": system_prompt,
        "messages": [{"role": "user", "content": user_text}],
    }
    headers = {
        "x-api-key": ANTHROPIC_API_KEY,
        "anthropic-version": "2023-06-01",
        "content-type": "application/json",
    }
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post("https://api.anthropic.com/v1/messages", json=payload, headers=headers)
        if resp.status_code != 200:
            logger.warning("AI so'rovi xato: %s %s", resp.status_code, resp.text[:300])
            ai_record_usage(error=True)
            ai_note_error(f"HTTP {resp.status_code}: {resp.text[:300]}")
            return None
        data = resp.json()
        usage = data.get("usage") or {}
        ai_record_usage(usage.get("input_tokens", 0), usage.get("output_tokens", 0))
        return "".join(b.get("text", "") for b in data.get("content", []) if b.get("type") == "text")
    except Exception as e:  # tarmoq xatosi va h.k. - bot ishlashda davom etadi
        logger.warning("AI so'rovi bajarilmadi: %s", e)
        ai_record_usage(error=True)
        ai_note_error(f"{type(e).__name__}: {str(e)[:200]}")
        return None


def ai_extract_json(text):
    if not text:
        return None
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end <= start:
        return None
    try:
        return json.loads(text[start:end + 1])
    except ValueError:
        return None


def ai_norm_aksessuar(raw):
    known = {n.lower() for n, _, _ in aksessuar_list()}
    out = {}
    if isinstance(raw, dict):
        for n, q in raw.items():
            n = str(n).strip().lower()
            try:
                q = int(q)
            except (TypeError, ValueError):
                q = 1
            if n in known and q > 0:
                out[n] = out.get(n, 0) + q
    return out


def ai_normalize(result, catalog):
    """AI javobini bot formatiga o'tkazadi va tekshiradi.
    Qaytaradi: dict(not_order, entries[(model,item,amount,mod)], kun, oy, raqam, izoh, dastavka, problems)."""
    if not isinstance(result, dict):
        return None
    if result.get("buyurtma") is False:
        return {"not_order": True}
    problems = []
    entries = []
    for row in result.get("qatorlar") or []:
        if not isinstance(row, dict):
            continue
        model = str(row.get("model") or "").strip().lower()
        item = str(row.get("item") or "").strip().lower()
        try:
            amount = max(1, int(row.get("soni") or 1))
        except (TypeError, ValueError):
            amount = 1
        mod = AI_ITEM_TUR.get(str(row.get("tur") or "oddiy").lower())
        if model not in catalog:
            problems.append(f"'{model}' modeli botda yo'q")
            continue
        if item in ("komplekt", ""):
            entries.append((model, None, amount, None))
            continue
        if item not in catalog[model]:
            problems.append(f"'{model} {item}' botda yo'q")
            continue
        entries.append((model, item, amount, mod))
    # 'almashtir'/'ayir' faqat shu modelning komplekti bilan ma'noli
    komplekt_models = {m for m, it, _, _ in entries if it is None}
    fixed = []
    for model, item, amount, mod in entries:
        if mod == "-" and model not in komplekt_models:
            problems.append(f"{model} {item}: 'bez' komplektsiz yozilgan")
            continue
        if mod == "+" and model not in komplekt_models:
            mod = None
        fixed.append((model, item, amount, mod))
    if not fixed and not problems:
        problems.append("zakaz tarkibi topilmadi")
    kun, oy = result.get("kun"), result.get("oy")
    try:
        kun = int(kun) if kun is not None else None
        oy = int(oy) if oy is not None else None
    except (TypeError, ValueError):
        kun = oy = None
    if oy is not None and not 1 <= oy <= 12:
        kun = oy = None
    raqam = result.get("raqam")
    raqam = str(raqam).strip().lstrip("№#") if raqam not in (None, "", "null") else None
    savol = result.get("savol")
    if savol:
        problems.append(str(savol))
    return {
        "not_order": False,
        "entries": fixed,
        "kun": kun,
        "oy": oy,
        "raqam": raqam,
        "izoh": (str(result.get("izoh")).strip() or None) if result.get("izoh") else None,
        "dastavka": bool(result.get("dastavka")),
        "aksessuar": ai_norm_aksessuar(result.get("aksessuar")),
        "problems": problems,
    }


async def ai_parse_group_text(text):
    catalog = ai_catalog()
    if not catalog:
        return None
    parsed = None
    for attempt in range(2):  # xato yoki tushunarsiz javob bo'lsa - bir marta qayta urinadi
        raw = await ai_call(ai_system_prompt(catalog), text)
        parsed = ai_extract_json(raw)
        if parsed is not None:
            break
        if attempt == 0:
            await asyncio.sleep(3)
    if parsed is None:
        return None
    norm = ai_normalize(parsed, catalog)
    if norm is not None:
        norm["ai_json"] = json.dumps(parsed, ensure_ascii=False)
    return norm


def rules_parse_group_text(text):
    """Eski (qoidalarga asoslangan) tushunish - AI bo'lmasa yoki ishlamasa."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    conn.close()
    model = parse_model_from_text(text, all_models)
    if model is None:
        return None
    entries, komplekt_aniq = parse_entries_from_text(text, model)
    deadline_info = parse_deadline_from_text(text)
    problems = []
    if len(entries) == 1 and entries[0][0] is None and not komplekt_aniq:
        problems.append("komplekt ekani aniq topilmadi, tekshiring")
    lowered = text.lower()
    return {
        "not_order": False,
        "entries": [(model, it, am, mt) for it, am, mt in entries],
        "kun": deadline_info[0] if deadline_info else None,
        "oy": deadline_info[1] if deadline_info else None,
        "raqam": parse_external_number_from_text(text),
        "izoh": None,
        "dastavka": any(kw in lowered for kw in ("viloyat", "dastavka", "pochta", "jo'natiladi", "jonatiladi")),
        "problems": problems,
        "ai_json": None,
    }


def pending_entries(model, entries_json):
    """pending_group_orders.entries_json -> [(model, item, amount, mod_type)] (eski 3-li format ham)."""
    out = []
    for e in json.loads(entries_json or "[]"):
        if len(e) >= 4:
            out.append((e[3], e[0], e[1], e[2]))
        else:
            out.append((model, e[0], e[1], e[2]))
    return out


def existing_order_by_number(cur, raqam):
    if not raqam:
        return None
    since = (date.today() - timedelta(days=60)).isoformat()
    cur.execute(
        "SELECT guruh_id, status FROM orders WHERE tashqi_raqam = ? AND status != 'bekor qilindi' "
        "AND substr(created_at, 1, 10) >= ? ORDER BY id DESC LIMIT 1",
        (raqam, since),
    )
    return cur.fetchone()


def describe_entry(model, item, amount, mod_type):
    mark = "➕ " if mod_type == "+" else ("➖ " if mod_type == "-" else "")
    if item is None:
        return f"{mark}{model} komplekt ({amount} ta)"
    if mod_type == "-":
        return f"{mark}{model} {item} (komplektdan olib tashlanadi)"
    if mod_type == "+":
        return f"{mark}{model} {item} (komplektdagi o'rniga)"
    return f"{mark}{model} {item} ({amount} ta)"


def pending_card(pid):
    """Tasdiqlash kartasi: (matn, tugmalar) yoki (None, None)."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT model, entries_json, deadline_display, customer, raw_text, tashqi_raqam, izoh, dastavka, "
        "ai_json, savol, deadline FROM pending_group_orders WHERE id = ?",
        (pid,),
    )
    row = cur.fetchone()
    conn.close()
    if row is None:
        return None, None
    model, entries_json, deadline_display, customer, raw_text, raqam, izoh, dastavka, ai_json, savol, deadline = row
    entries = pending_entries(model, entries_json)
    lines = [f"🔔 Guruhda yangi zakaz{' · 🤖 AI tushundi' if ai_json else ''}", ""]
    head = []
    if raqam:
        head.append(f"№{raqam}")
    if customer:
        head.append(f"Mijoz: {customer}")
    if head:
        lines.append(" · ".join(head))
    for e in entries:
        lines.append("• " + describe_entry(*e))
    lines.append(f"Muddat: {deadline_display}" if deadline else "Muddat: ❗ topilmadi")
    aks = []
    try:
        aconn = get_conn()
        acur = aconn.cursor()
        acur.execute("SELECT aksessuar_json FROM pending_group_orders WHERE id = ?", (pid,))
        ar = acur.fetchone()
        aconn.close()
        aks = aks_from_json(ar[0] if ar else None)
    except Exception:
        aks = []
    lines += aksessuar_lines(aks)
    if entries:
        try:
            pconn = get_conn()
            total, missing = compute_rows_sale(
                pconn.cursor(), [(m, i, a, mt, 1 if dastavka else 0) for m, i, a, mt in entries]
            )
            total += sum(q * p for _, q, p in aks)
            pconn.close()
            lines.append(f"💰 Narxi: {format_money(total, 'usd')}" + (" (🚛 viloyat narxi)" if dastavka else ""))
            if missing:
                lines.append(f"⚠️ {missing} ta qatorga narx belgilanmagan (0 deb olindi)")
        except Exception as e:
            logger.warning("Karta narxi hisoblanmadi: %s", e)
    if izoh:
        lines.append(f"📝 Izoh: {izoh}")
    if dastavka:
        lines.append("🚚 Viloyatga / dastavka")
    if savol:
        lines.append(f"❓ Tekshiring: {savol}")
    lines += ["", "Asl xabar:", (raw_text or "").strip()]
    buttons = []
    if deadline and entries:
        buttons.append(InlineKeyboardButton("✅ Yozish", callback_data=f"gord:{pid}:yes"))
    buttons.append(InlineKeyboardButton("✏️ Tuzatish", callback_data=f"gord:{pid}:edit"))
    if not deadline:
        lines.append("\n⚠️ Muddat topilmadi - '✏️ Tuzatish' orqali qo'lda kiriting.")
    dup = pending_duplicate_note(pid)
    if dup:
        lines.append("\n" + dup)
    rows = [buttons]
    if ai_enabled() and (not ai_json or savol or not deadline):
        rows.append([InlineKeyboardButton("🤖 AI qayta o'qisin", callback_data=f"gord:{pid}:ai")])
    rows.append([InlineKeyboardButton("✍️ Qo'lda yozdim", callback_data=f"gord:{pid}:qolda")])
    rows.append([InlineKeyboardButton("❌ Kerak emas", callback_data=f"gord:{pid}:no")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def _norm_order_text(t):
    t = (t or "").lower()
    t = re.sub(r"^\s*№?\s*\d+\s*[).:-]?", "", t)
    t = re.sub(r"[^a-zа-я0-9ʻʼ']+", " ", t)
    return " ".join(t.split())


def pending_duplicate_note(pid):
    """Shu matn oldin ham kelib, yozilgan bo'lsa - ogohlantirish matni."""
    try:
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT raw_text, created_at FROM pending_group_orders WHERE id = ?", (pid,))
        r = cur.fetchone()
        if not r or not r[0]:
            conn.close()
            return None
        me = _norm_order_text(r[0])
        since = (date.today() - timedelta(days=14)).isoformat()
        cur.execute(
            "SELECT id, raw_text, substr(created_at, 1, 10), tashqi_raqam FROM pending_group_orders "
            "WHERE id != ? AND status IN ('tasdiqlandi', 'yozilgan') AND substr(created_at, 1, 10) >= ? ORDER BY id DESC",
            (pid, since),
        )
        for oid, raw, d, raq in cur.fetchall():
            other = _norm_order_text(raw)
            if me and other and (me == other or (len(me) > 20 and (me in other or other in me))):
                conn.close()
                p = d.split("-")
                dd = f"{p[2]}.{p[1]}" if len(p) == 3 else d
                return (f"♻️ Bu xabar {dd} da ham kelgan va o'shanda yozilgan"
                        + (f" (№{raq})" if raq else "") + ". Takror bo'lsa — '✍️ Qo'lda yozdim' bosing.")
        conn.close()
    except Exception as e:
        logger.warning("Takror tekshiruvi xato: %s", e)
    return None


async def ai_reread_pending(pid):
    """Chala kartani AI'ga qayta o'qitadi. True - yangilandi."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT raw_text, tashqi_raqam FROM pending_group_orders WHERE id = ?", (pid,))
    r = cur.fetchone()
    conn.close()
    if not r or not r[0] or not ai_enabled():
        return False
    parsed = await ai_parse_group_text(r[0])
    if not parsed or parsed.get("not_order"):
        return False
    deadline = deadline_display = None
    if parsed.get("kun") and parsed.get("oy"):
        deadline = compute_deadline(parsed["kun"], parsed["oy"])
        if deadline is not None:
            deadline_display = f"{parsed['kun']} {UZ_MONTH_BY_NUM.get(parsed['oy'], '')}".strip()
    entries = parsed["entries"]
    conn = get_conn()
    conn.execute(
        "UPDATE pending_group_orders SET model = ?, entries_json = ?, deadline = ?, deadline_display = ?, "
        "tashqi_raqam = COALESCE(?, tashqi_raqam), izoh = ?, dastavka = ?, ai_json = ?, savol = ?, aksessuar_json = ? "
        "WHERE id = ?",
        (
            entries[0][0] if entries else None,
            json.dumps([[it, am, mt, m] for m, it, am, mt in entries]),
            deadline.isoformat() if deadline else None,
            deadline_display,
            parsed.get("raqam"),
            parsed.get("izoh"),
            1 if parsed.get("dastavka") else 0,
            parsed.get("ai_json"),
            "; ".join(parsed.get("problems") or []) or None,
            json.dumps(parsed.get("aksessuar") or {}),
            pid,
        ),
    )
    conn.commit()
    conn.close()
    return True


async def set_group_reaction(context, chat_id, message_id, emoji):
    if not chat_id or not message_id:
        return
    try:
        await context.bot.set_message_reaction(
            chat_id=chat_id,
            message_id=message_id,
            reaction=[ReactionTypeEmoji(emoji)] if emoji else [],
        )
    except Exception:
        pass  # reaksiya qo'yib bo'lmasa ham asosiy ish davom etadi


async def send_group_order_confirmation(context: ContextTypes.DEFAULT_TYPE, chat_id, message_id, text, sender_name):
    if OWNER_ID is None:
        return

    parsed = None
    if ai_enabled():
        parsed = await ai_parse_group_text(text)
        if parsed and parsed.get("not_order"):
            # AI "zakaz emas" dedi. Qoidalar ham model topmasa - jim o'tamiz.
            parsed = rules_parse_group_text(text)
            if parsed is None:
                return
            parsed["problems"].append("AI buni zakaz emas deb hisobladi")
    if parsed is None:
        parsed = rules_parse_group_text(text)
        if parsed is None:
            return  # model topilmadi - bu xabar zakaz emas bo'lishi mumkin

    entries = parsed["entries"]
    deadline = None
    deadline_display = None
    if parsed["kun"] and parsed["oy"]:
        deadline = compute_deadline(parsed["kun"], parsed["oy"])
        if deadline is not None:
            deadline_display = f"{parsed['kun']} {UZ_MONTH_BY_NUM.get(parsed['oy'], '')}".strip()

    conn = get_conn()
    cur = conn.cursor()
    existing = existing_order_by_number(cur, parsed["raqam"])
    now = datetime.now().isoformat(timespec="seconds")
    status = "yozilgan" if existing else "kutilmoqda"
    main_model = entries[0][0] if entries else None
    cur.execute(
        """
        INSERT INTO pending_group_orders
            (model, entries_json, deadline, deadline_display, customer, raw_text, source_chat_id,
             source_message_id, status, created_at, tashqi_raqam, izoh, dastavka, ai_json, savol, aksessuar_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            main_model,
            json.dumps([[it, am, mt, m] for m, it, am, mt in entries]),
            deadline.isoformat() if deadline else None,
            deadline_display,
            sender_name,
            text,
            chat_id,
            message_id,
            status,
            now,
            parsed["raqam"],
            parsed["izoh"],
            1 if parsed["dastavka"] else 0,
            parsed.get("ai_json"),
            "; ".join(parsed["problems"]) or None,
            json.dumps(parsed.get("aksessuar") or {}),
        ),
    )
    pending_id = cur.lastrowid
    conn.commit()
    conn.close()

    if existing:
        await set_group_reaction(context, chat_id, message_id, "👍")
        await context.bot.send_message(
            chat_id=OWNER_ID,
            text=f"ℹ️ Guruhdagi №{parsed['raqam']} zakaz botda allaqachon bor (bot raqami: {existing[0]}). Qayta yozilmadi.",
        )
        return

    await set_group_reaction(context, chat_id, message_id, "👀")
    card_text, keyboard = pending_card(pending_id)
    await context.bot.send_message(chat_id=OWNER_ID, text=card_text, reply_markup=keyboard)


async def group_order_intake(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat is None or chat.type not in ("group", "supergroup"):
        return

    intake_id_raw = get_setting("order_intake_group_id")
    if intake_id_raw is None or str(chat.id) != intake_id_raw:
        return

    user = update.effective_user
    if user and user.is_bot:
        return

    message = update.message
    if message is None:
        return  # bu yangilanish oddiy yangi xabar emas (masalan tahrirlangan xabar) - e'tiborsiz qoldiramiz

    text = message.text or message.caption
    if not text:
        return

    fixed_customer = get_setting("order_intake_customer")
    if fixed_customer:
        sender_name = fixed_customer
    else:
        sender_name = user.full_name if user else (chat.title or "Nomalum")

    await send_group_order_confirmation(context, chat.id, message.message_id, text, sender_name)


async def gord_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Faqat ega tasdiqlay oladi.", show_alert=True)
        return

    _, pending_id_str, action = query.data.split(":")
    pending_id = int(pending_id_str)

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT model, entries_json, deadline, deadline_display, customer, status, source_chat_id, "
        "source_message_id, raw_text, tashqi_raqam, izoh, dastavka FROM pending_group_orders WHERE id = ?",
        (pending_id,),
    )
    row = cur.fetchone()
    if row is None:
        conn.close()
        await query.answer()
        await query.edit_message_text("Bu taklif topilmadi (eskirgan bo'lishi mumkin).")
        return

    (model, entries_json, deadline, deadline_display, customer, status, source_chat_id,
     source_message_id, raw_text, tashqi_raqam, izoh, dastavka) = row
    entries = pending_entries(model, entries_json)
    if not tashqi_raqam and raw_text:
        tashqi_raqam = parse_external_number_from_text(raw_text)

    if status not in ("kutilmoqda", "tahrirga yuborildi"):
        conn.close()
        await query.answer()
        await query.edit_message_text(query.message.text + "\n\n(Bu allaqachon ko'rib chiqilgan)")
        return

    if action == "no":
        cur.execute("UPDATE pending_group_orders SET status = 'rad etildi' WHERE id = ?", (pending_id,))
        conn.commit()
        conn.close()
        await query.answer()
        await query.edit_message_text(query.message.text + "\n\n❌ Kerak emas deb belgilandi.")
        await set_group_reaction(context, source_chat_id, source_message_id, None)
        return

    if action == "ai":
        conn.close()
        await query.answer("🤖 AI qayta o'qiyapti...")
        ok = await ai_reread_pending(pending_id)
        text, kb = pending_card(pending_id)
        if not ok:
            text += "\n\n⚠️ AI qayta o'qiy olmadi (/ai da sababini ko'ring)."
        try:
            await query.edit_message_text(text, reply_markup=kb)
        except BadRequest:
            pass
        return

    if action == "qolda":
        found = existing_order_by_number(cur, tashqi_raqam)
        cur.execute("UPDATE pending_group_orders SET status = 'yozilgan' WHERE id = ?", (pending_id,))
        conn.commit()
        conn.close()
        await query.answer()
        if found:
            note = f"✍️ Qo'lda yozilgan. ✅ №{tashqi_raqam} botda bor (bot raqami: {found[0]})."
        elif tashqi_raqam:
            note = (f"✍️ Qo'lda yozildi deb belgilandi.\n⚠️ Lekin №{tashqi_raqam} raqamli buyurtma botda topilmadi — "
                    "raqamsiz yozgan bo'lsangiz mayli, yozishni unutgan bo'lsangiz /buyurtmalar dan tekshiring.")
        else:
            note = "✍️ Qo'lda yozildi deb belgilandi (xabarda raqam yo'q, tekshirib bo'lmadi)."
        try:
            await query.edit_message_text(query.message.text + "\n\n" + note)
        except BadRequest:
            pass
        await set_group_reaction(context, source_chat_id, source_message_id, "👍")
        return

    if action == "edit":
        cur.execute("UPDATE pending_group_orders SET status = 'tahrirga yuborildi' WHERE id = ?", (pending_id,))
        conn.commit()
        conn.close()
        await query.answer()
        by_model = {}
        for m, it, am, mt in entries:
            by_model.setdefault(m, []).append((it, am, mt))
        if not by_model:
            by_model = {model or "<model>": [(None, 1, None)]}
        commands = []
        for i, (m, ents) in enumerate(by_model.items()):
            commands.append(
                generate_buyurtma_command(
                    m, ents, deadline_display or "<kun> <oy>", customer, tashqi_raqam if i == 0 else None
                )
            )
        await query.edit_message_text(query.message.text + "\n\n✏️ Qo'lda kiritish uchun yuborildi.")
        note = ""
        if len(commands) > 1:
            note = (
                "\n\nBir nechta model bor: birinchisini yuboring, keyingilarini "
                "/buyurtmaqoshish bilan o'sha buyurtmaga qo'shing."
            )
        await context.bot.send_message(
            chat_id=OWNER_ID,
            text="Buyruqni nusxalab, kerakli joyini to'g'rilab, keyin yuboring:\n\n"
            + "\n".join(f"`{c}`" for c in commands)
            + note,
            parse_mode="Markdown",
        )
        return

    # action == "yes"
    if not deadline or not entries:
        conn.close()
        await query.answer("Muddat yoki tarkib yo'q - '✏️ Tuzatish' ni bosing.", show_alert=True)
        return
    await query.answer()
    existing = existing_order_by_number(cur, tashqi_raqam)
    if existing:
        cur.execute("UPDATE pending_group_orders SET status = 'yozilgan' WHERE id = ?", (pending_id,))
        conn.commit()
        conn.close()
        await query.edit_message_text(
            query.message.text
            + f"\n\n⚠️ №{tashqi_raqam} raqamli buyurtma botda allaqachon bor (bot raqami: {existing[0]}). "
            "Yangi buyurtma yaratilmadi."
        )
        await set_group_reaction(context, source_chat_id, source_message_id, "👍")
        return

    now = datetime.now().isoformat(timespec="seconds")
    created_ids = []
    for m, item, amount, mod_type in entries:
        cur.execute(
            """
            INSERT INTO orders (model, item, amount, mod_type, deadline, deadline_display, customer, status,
                                created_at, dastavka)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'kutilmoqda', ?, ?)
            """,
            (m, item, amount, mod_type, deadline, deadline_display, customer, now, 1 if dastavka else 0),
        )
        created_ids.append(cur.lastrowid)

    guruh_id = created_ids[0]
    cur.execute(
        f"UPDATE orders SET guruh_id = ? WHERE id IN ({','.join('?' for _ in created_ids)})",
        [guruh_id] + created_ids,
    )
    if tashqi_raqam:
        cur.execute("UPDATE orders SET tashqi_raqam = ? WHERE guruh_id = ?", (tashqi_raqam, guruh_id))
    if izoh:
        cur.execute("UPDATE orders SET izoh = ? WHERE guruh_id = ?", (izoh, guruh_id))
    cur.execute("SELECT aksessuar_json FROM pending_group_orders WHERE id = ?", (pending_id,))
    ar = cur.fetchone()
    for n, q, p in aks_from_json(ar[0] if ar else None):
        cur.execute("INSERT INTO order_aksessuar (guruh_id, nomi, soni, narx) VALUES (?, ?, ?, ?)", (guruh_id, n, q, p))
    cur.execute("UPDATE pending_group_orders SET status = 'tasdiqlandi' WHERE id = ?", (pending_id,))

    shortage_text = shortage_warning_for_new_order(cur, entries)

    conn.commit()
    conn.close()

    what_all = ", ".join(describe_entry(*e) for e in entries)
    final_text = (
        query.message.text
        + f"\n\n✅ Yozildi! Buyurtma {order_label(guruh_id, tashqi_raqam)}: {what_all}, muddat {deadline_display}."
    )
    if shortage_text:
        final_text += shortage_text
    await query.edit_message_text(final_text)
    await set_group_reaction(context, source_chat_id, source_message_id, "👍")


# ---------------------------------------------------------------------------
# 🆕 DO'KON ZAKAZI: guruhdagi tugma -> shaxsiy chatda tugmalar bilan zakaz -> guruhga matn + egaga tasdiq
# ---------------------------------------------------------------------------
ZK_WEEKDAYS = ["Du", "Se", "Ch", "Pa", "Ju", "Sh", "Ya"]
ZK_SWAP_LABEL = {"krovat110": "110 lik krovat", "shkaf4eshik": "4 eshikli shkaf"}
ZK_SWAP_Q = {
    "krovat110": ("🛏 Krovati qanday?", "Oddiy krovat", "110 lik krovat"),
    "shkaf4eshik": ("🚪 Shkafi qanday?", "Oddiy shkaf", "4 eshikli shkaf"),
}
ZK_PRETTY = {"krovat110": "krovat 110 lik", "shkaf4eshik": "shkaf 4 eshikli"}
ZK_OYLAR = {v: k for k, v in MONTH_NAMES.items()}


def zk_store_name():
    return (get_setting("order_intake_customer") or "").strip() or "Mebel For Home"


def zk_group_id():
    raw = get_setting("order_intake_group_id")
    if raw and raw.lstrip("-").isdigit():
        return int(raw)
    return GROUP_CHAT_ID


def _zk_num(raqam):
    r = (raqam or "").strip()
    if r.isdigit() and not r.startswith("0") and len(r) <= 5:
        return int(r)
    return None


def zk_next_number(cur, reserve=False):
    """Do'kon zakazlarining navbatdagi raqami (0 bilan boshlanadigan shaxsiy raqamlar hisobga olinmaydi)."""
    store = zk_store_name()
    nums = []
    cur.execute(
        "SELECT DISTINCT tashqi_raqam FROM orders WHERE tashqi_raqam IS NOT NULL AND LOWER(customer) = LOWER(?)",
        (store,),
    )
    nums += [n for n in (_zk_num(r[0]) for r in cur.fetchall()) if n]
    cur.execute(
        "SELECT DISTINCT tashqi_raqam FROM pending_group_orders WHERE tashqi_raqam IS NOT NULL "
        "AND (customer IS NULL OR customer = '' OR LOWER(customer) = LOWER(?))",
        (store,),
    )
    nums += [n for n in (_zk_num(r[0]) for r in cur.fetchall()) if n]
    cur.execute("SELECT value FROM settings WHERE key = 'zakaz_raqam_keyingi'")
    row = cur.fetchone()
    forced = int(row[0]) if row and str(row[0]).isdigit() else 0
    nxt = max((max(nums) + 1) if nums else 1, forced)
    if reserve:
        cur.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('zakaz_raqam_keyingi', ?)", (str(nxt + 1),)
        )
    return nxt


def tayyor_counts():
    """{model: tayyor komplekt soni} - faqat to'liq komplekt detallari bor modellar uchun."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, quantity FROM products")
    stock = {}
    for m, i, q in cur.fetchall():
        stock[(m.lower(), i.lower())] = q
    demand = {(m.lower(), i.lower()): q for (m, i), q in compute_all_pending_demand(cur).items()}
    out = {}
    for model in sorted({m for m, _ in stock}):
        if any((model, it) not in stock for it in KOMPLEKT_ITEMS):
            continue
        cur.execute("SELECT item, soni FROM komplekt_tarkibi WHERE model = ? COLLATE NOCASE", (model,))
        per_item = {i.lower(): (s or 1) for i, s in cur.fetchall()}
        counts = []
        for it in KOMPLEKT_ITEMS:
            have = max(stock.get((model, it), 0), 0)
            if it == "krovat":
                have = min(have, spinka_get(cur, model, "krovat"))
            free = have - demand.get((model, it), 0)
            counts.append(max(free, 0) // max(per_item.get(it, 1), 1))
        out[model] = min(counts)
    conn.close()
    return out


async def zk_allowed(update, context) -> bool:
    if is_member(update):
        return True
    gid = zk_group_id()
    user = update.effective_user
    if not gid or not user:
        return False
    try:
        member = await context.bot.get_chat_member(gid, user.id)
        return member.status in ("member", "administrator", "creator", "restricted")
    except Exception as e:
        logger.warning("Zakaz huquqini tekshirib bo'lmadi: %s", e)
        return False


def zk_cart_lines(zk):
    lines = []
    for model, c in zk["cart"].items():
        name = model.capitalize()
        if c["k"]:
            full = [ZK_SWAP_LABEL.get(v, v) for v, q in c["sw"].items() if q and q == c["k"]]
            lines.append(f"• {name} komplekt — {c['k']} ta" + (f" ({', '.join(full)} bilan)" if full else ""))
            for r in c.get("rm", []):
                lines.append(f"   ➖ {r}siz")
            for v, q in c["sw"].items():
                if q and q != c["k"]:
                    lines.append(f"   ↳ shundan {q} tasi {ZK_SWAP_LABEL.get(v, v)} bilan")
        for it, q in c["it"].items():
            if q:
                lines.append(f"• {name} {ZK_PRETTY.get(it, it)} — {q} ta")
    for n, q, p in zk_aks_rows(zk):
        lines.append(f"🔧 {n} — {q} ta")
    return lines


def zk_entries(zk):
    out = []
    for model, c in zk["cart"].items():
        if c["k"]:
            out.append((model, None, c["k"], None))
            for v, q in c["sw"].items():
                if q:
                    out.append((model, v, q, "+"))
            for r in c.get("rm", []):
                out.append((model, r, c["k"], "-"))
        for it, q in c["it"].items():
            if q:
                out.append((model, it, q, None))
    return out


def zk_aks_rows(zk):
    return [(n, q, aksessuar_narx(n) or 0) for n, q in zk.get("aks", {}).items() if q]


def zk_price(zk):
    entries = zk_entries(zk)
    if not entries:
        return 0, 0
    conn = get_conn()
    try:
        total, missing = compute_rows_sale(conn.cursor(), [(m, i, a, mt, 1 if zk.get("dastavka") else 0) for m, i, a, mt in entries])
        return total + sum(q * p for _, q, p in zk_aks_rows(zk)), missing
    finally:
        conn.close()


def zk_models_view(zk):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM products ORDER BY model")
    models = [r[0] for r in cur.fetchall()]
    conn.close()
    counts = tayyor_counts()
    lines = ["🆕 Zakaz — modelni tanlang", "(✅ — hozir tayyor turgan komplektlar soni)"]
    cart = zk_cart_lines(zk)
    if cart:
        lines += ["", "🛒 Tanlanganlar:"] + cart
    buttons = []
    for m in models:
        n = counts.get(m.lower())
        label = m.capitalize() if n is None else (f"{m.capitalize()} ✅ {n}" if n > 0 else f"{m.capitalize()} ⏳ 0")
        buttons.append(InlineKeyboardButton(label, callback_data=f"zk:m:{m}"[:64]))
    rows = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
    if cart:
        rows.append([InlineKeyboardButton("➡️ Tayyor, davom etish", callback_data="zk:next")])
    rows.append([InlineKeyboardButton("❌ Bekor qilish", callback_data="zk:cancel")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def zk_has_komplekt(zk, model):
    low = {i.lower() for i in zk["items"].get(model, [])}
    return all(it in low for it in KOMPLEKT_ITEMS)


def zk_variants(zk, model):
    low = {i.lower() for i in zk["items"].get(model, [])}
    return [v for v, base in UPGRADE_BASE_ITEM.items() if v in low and base in low]


def zk_cart_block(zk):
    cart = zk_cart_lines(zk)
    if not cart:
        return []
    total, missing = zk_price(zk)
    price = f"💰 Hozircha: {format_money(total, 'usd')}" + (" (viloyat narxi)" if zk.get("dastavka") else "")
    if missing:
        price += " ⚠️ ba'zi narxlar yo'q"
    return ["", "🛒 Hozircha tanlandi:"] + cart + [price]


ZK_KVAR = {
    "o": ([], "📦 Komplekt"),
    "k": (["krovat110"], "📦 Komplekt — 110 lik krovat bilan"),
    "s": (["shkaf4eshik"], "📦 Komplekt — 4 eshikli shkaf bilan"),
    "ks": (["krovat110", "shkaf4eshik"], "📦 Komplekt — 110 lik krovat + 4 eshikli shkaf"),
}


ZK_ITEM_ORDER = ["shkaf", "krovat", "parta", "kamod", "tumba", "shkaf4eshik", "krovat110"]


def zk_grid_view(zk, note=None):
    model = zk["model"]
    c = zk["cart"].setdefault(model, {"k": 0, "sw": {}, "it": {}})
    n = tayyor_counts().get(model.lower())
    lines = [f"🛏 {model.capitalize()}" + (f" (✅ {n} ta tayyor)" if n else ""),
             "➕ bosgan sari 1 ta qo'shiladi."]
    block = zk_cart_block(zk)
    lines += block if block else ["", "🛒 Hali hech narsa tanlanmadi."]
    if note:
        lines += ["", note]
    rows = []
    if zk_has_komplekt(zk, model):
        have = set(zk_variants(zk, model))
        sk, ss = c["sw"].get("krovat110", 0), c["sw"].get("shkaf4eshik", 0)
        rows.append([InlineKeyboardButton(f"📦 Komplekt — {max(c['k'] - sk - ss, 0)} ta  ➕", callback_data="zk:a:k:o")])
        if "krovat110" in have:
            rows.append([InlineKeyboardButton(f"📦 Komplekt (110 lik krovat bilan) — {sk} ta  ➕", callback_data="zk:a:k:k")])
        if "shkaf4eshik" in have:
            rows.append([InlineKeyboardButton(f"📦 Komplekt (4 eshikli shkaf bilan) — {ss} ta  ➕", callback_data="zk:a:k:s")])
        if c["k"]:
            rows.append([InlineKeyboardButton("➖ Komplektdan olib tashlash", callback_data="zk:rm")])
    items = zk["items"][model]
    order = sorted(range(len(items)), key=lambda i: (ZK_ITEM_ORDER.index(items[i]) if items[i] in ZK_ITEM_ORDER else 99, items[i]))
    for idx in order:
        it = items[idx]
        rows.append([InlineKeyboardButton(f"{ZK_PRETTY.get(it, it)} — {c['it'].get(it, 0)} ta  ➕", callback_data=f"zk:a:i:{idx}")])
    for n, p, _ in aksessuar_list():
        q = zk.get("aks", {}).get(n, 0)
        rows.append([InlineKeyboardButton(f"🔧 {n} (+{p}$) — {q} ta  ➕", callback_data=f"zk:x:{n}"[:64])])
    rows.append([
        InlineKeyboardButton("↩️ Oxirgisini o'chirish", callback_data="zk:undo"),
        InlineKeyboardButton("🗑 Tozalash", callback_data="zk:clear"),
    ])
    rows.append([
        InlineKeyboardButton("🛏 Boshqa model", callback_data="zk:models"),
        InlineKeyboardButton("➡️ Tayyor", callback_data="zk:next"),
    ])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def zk_rm_view(zk):
    model = zk["model"]
    c = zk["cart"][model]
    rm = c.setdefault("rm", [])
    lines = [f"➖ {model.capitalize()} komplektidan qaysi detal kerak emas?",
             f"({c['k']} ta komplektning hammasidan olib tashlanadi; bosish — yoqish/o'chirish)"]
    lines += zk_cart_block(zk)
    rows = []
    for it in KOMPLEKT_ITEMS:
        rows.append([InlineKeyboardButton(("✅ " if it in rm else "") + f"{it}siz", callback_data=f"zk:r:{it}")])
    rows.append([InlineKeyboardButton("✅ Tayyor", callback_data="zk:more")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def zk_type_view(zk):
    model = zk["model"]
    n = tayyor_counts().get(model.lower())
    lines = [f"🛏 {model.capitalize()}" + (f" — ✅ {n} ta tayyor komplekt" if n else ""), "", "Nima kerak?"]
    lines += zk_cart_block(zk)
    have = set(zk_variants(zk, model))
    rows = []
    for code, (vs, label) in ZK_KVAR.items():
        if all(v in have for v in vs):
            rows.append([InlineKeyboardButton(label, callback_data=f"zk:tk:{code}")])
    rows.append([InlineKeyboardButton("🧩 Alohida detal", callback_data="zk:t:d")])
    rows.append([InlineKeyboardButton("⬅️ Boshqa model", callback_data="zk:models")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def zk_qty_view(zk, title):
    lines = [title, "", "Nechta?"] + zk_cart_block(zk)
    nums = [InlineKeyboardButton(str(i), callback_data=f"zk:q:{i}") for i in range(1, 11)]
    return "\n".join(lines), InlineKeyboardMarkup([
        nums[:5], nums[5:],
        [InlineKeyboardButton("✍️ Boshqa son (yozaman)", callback_data="zk:q:other")],
        [InlineKeyboardButton("⬅️ Orqaga", callback_data="zk:back")],
    ])


def zk_detail_pick_view(zk):
    model = zk["model"]
    items = zk["items"][model]
    lines = [f"🧩 {model.capitalize()} — qaysi detal?"] + zk_cart_block(zk)
    btns = [InlineKeyboardButton(ZK_PRETTY.get(it, it), callback_data=f"zk:dp:{idx}") for idx, it in enumerate(items)]
    rows = [btns[i:i + 2] for i in range(0, len(btns), 2)]
    rows.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="zk:back")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def zk_more_view(zk):
    lines = zk_cart_block(zk)[1:] + ["", "Yana nima qo'shasiz?"]
    model = zk.get("model")
    rows = []
    if model:
        rows.append([InlineKeyboardButton(f"🧩 {model.capitalize()}dan alohida detal", callback_data="zk:t:d")])
        if zk_has_komplekt(zk, model):
            rows.append([InlineKeyboardButton(f"📦 {model.capitalize()}dan komplekt", callback_data="zk:t:k")])
    rows.append([InlineKeyboardButton("🛏 Boshqa model", callback_data="zk:models")])
    if zk.get("hist"):
        rows.append([InlineKeyboardButton("↩️ Oxirgisini o'chirish", callback_data="zk:undo")])
    rows.append([InlineKeyboardButton("➡️ Yo'q, tayyor", callback_data="zk:next")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def zk_apply_qty(zk, n):
    """Tanlangan sonni savatga qo'shadi va 'Yana nima?' ko'rinishini qaytaradi."""
    model = zk["model"]
    c = zk["cart"].setdefault(model, {"k": 0, "sw": {}, "it": {}})
    if zk.get("qmode") == "k":
        c["k"] += n
        added = {}
        for v in zk.get("kvar", []):
            c["sw"][v] = c["sw"].get(v, 0) + n
            added[v] = n
        zk.setdefault("hist", []).append(("k", model, n, added))
        return zk_more_view(zk)
    it = zk["qitem"]
    c["it"][it] = c["it"].get(it, 0) + n
    zk.setdefault("hist", []).append(("d", model, n, it))
    return zk_more_view(zk)


def zk_loc_view():
    return (
        "🆕 Zakaz\n\n📍 Qayerga?",
        InlineKeyboardMarkup([
            [InlineKeyboardButton("🏙 Toshkent (o'rnatib beriladi)", callback_data="zk:loc:t")],
            [InlineKeyboardButton("🚛 Viloyatga (o'rnatishsiz)", callback_data="zk:loc:v")],
            [InlineKeyboardButton("❌ Bekor qilish", callback_data="zk:cancel")],
        ]),
    )


def zk_date_view(zk):
    today = datetime.now(TASHKENT_TZ).date()
    opts = [(0, "Bugun"), (1, "Ertaga"), (2, "2 kundan keyin"), (3, "3 kundan keyin"), (7, "1 haftadan keyin")]
    rows = []
    for add, label in opts:
        d = today + timedelta(days=add)
        rows.append([InlineKeyboardButton(f"{label} ({d.day:02d}.{d.month:02d})", callback_data=f"zk:d:{d.isoformat()}")])
    rows.append([InlineKeyboardButton("📅 Boshqa sana", callback_data="zk:dm")])
    rows.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="zk:more")])
    lines = ["📅 Qachonga kerak?"] + zk_cart_block(zk)
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def zk_month_view():
    today = datetime.now(TASHKENT_TZ).date()
    rows = []
    y, m = today.year, today.month
    for _ in range(3):
        rows.append([InlineKeyboardButton(ZK_OYLAR[m].capitalize(), callback_data=f"zk:dmo:{y}-{m:02d}")])
        m += 1
        if m > 12:
            m, y = 1, y + 1
    rows.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="zk:date")])
    return "📅 Qaysi oy?", InlineKeyboardMarkup(rows)


def zk_day_view(ym):
    y, m = map(int, ym.split("-"))
    today = datetime.now(TASHKENT_TZ).date()
    first = date(y, m, 1)
    nxt = date(y + (m == 12), m % 12 + 1, 1)
    btns = []
    d = first
    while d < nxt:
        if d >= today:
            btns.append(InlineKeyboardButton(str(d.day), callback_data=f"zk:d:{d.isoformat()}"))
        d += timedelta(days=1)
    rows = [btns[i:i + 7] for i in range(0, len(btns), 7)]
    rows.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="zk:dm")])
    return f"📅 {ZK_OYLAR[m].capitalize()} — qaysi kun?", InlineKeyboardMarkup(rows)


def zk_izoh_view():
    return (
        "📝 Izoh bormi? (masalan: rangi, o'lchami, polka qo'shish)\n"
        "Yozib yuboring yoki tugmani bosing.",
        InlineKeyboardMarkup([[InlineKeyboardButton("🚫 Izohsiz", callback_data="zk:izoh:none")]]),
    )


def zk_deadline_display(d):
    return f"{d.day} {ZK_OYLAR[d.month]}"


def zk_summary_view(zk):
    d = date.fromisoformat(zk["deadline"])
    total, missing = zk_price(zk)
    lines = ["📝 Zakazingizni tekshiring:", "", f"🏪 {zk_store_name()}"] + zk_cart_lines(zk)
    lines.append(f"📅 Muddat: {zk_deadline_display(d)}")
    lines.append("🚛 Viloyatga (o'rnatishsiz)" if zk.get("dastavka") else "🏙 Toshkent (o'rnatib beriladi)")
    if zk.get("izoh"):
        lines.append(f"📝 Izoh: {zk['izoh']}")
    lines.append(f"💰 Narxi: {format_money(total, 'usd')}" + (" (viloyat narxi)" if zk.get("dastavka") else ""))
    if missing:
        lines.append("⚠️ Ba'zi detallarga narx belgilanmagan — narx keyin aniqlashtiriladi.")
    return "\n".join(lines), InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Yuborish", callback_data="zk:send")],
        [InlineKeyboardButton("✏️ O'zgartirish", callback_data="zk:more"),
         InlineKeyboardButton("❌ Bekor", callback_data="zk:cancel")],
    ])


async def zk_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat and chat.type != "private":
        await zk_group_button(update, context)
        return
    if not await zk_allowed(update, context):
        await update.message.reply_text(
            "Kechirasiz, zakaz berish faqat do'kon guruhi a'zolari uchun. Guruh egasiga murojaat qiling."
        )
        return
    context.user_data["awaiting"] = None
    context.user_data["zk"] = {"cart": {}, "items": {}, "model": None}
    text, kb = zk_loc_view()
    await update.message.reply_text(text, reply_markup=kb)


async def zk_group_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Guruhda /zakaz - shaxsiy chatga olib o'tadigan tugma."""
    username = context.bot.username
    sent = await update.effective_message.reply_text(
        "🆕 Zakaz berish uchun tugmani bosing 👇\n(bu xabar 1 daqiqada o'chadi)",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(
            "🆕 Zakaz berish", url=f"https://t.me/{username}?start=zakaz")]]),
    )
    chat = update.effective_chat
    if chat and chat.type != "private" and context.job_queue is not None:
        ids = [sent.message_id]
        if update.effective_message:
            ids.append(update.effective_message.message_id)
        context.job_queue.run_once(zk_delete_job, 60, data=(chat.id, ids))


async def zk_delete_job(context: ContextTypes.DEFAULT_TYPE):
    chat_id, ids = context.job.data
    for mid in ids:
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=mid)
        except Exception as e:
            logger.info("Xabar o'chirilmadi (%s): %s", mid, e)


async def zakaztugma(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Ega: do'kon guruhiga '🆕 Zakaz berish' tugmali xabar yuboradi va qadab qo'yishga urinadi."""
    if not is_owner(update):
        await deny_access(update)
        return
    gid = zk_group_id()
    if not gid:
        await update.message.reply_text("Zakaz guruhi belgilanmagan. Guruh ichida /buyurtmaguruhi yuboring.")
        return
    username = context.bot.username
    old = get_setting("zakaz_tugma_msg")
    old_deleted = None
    if old and old.isdigit():
        try:
            await context.bot.delete_message(chat_id=gid, message_id=int(old))
            old_deleted = True
        except Exception as e:
            logger.info("Eski zakaz tugmasi o'chirilmadi: %s", e)
            old_deleted = False
    msg = await context.bot.send_message(
        chat_id=gid,
        text="🆕 Zakaz berish uchun tugmani bosing 👇",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(
            "🆕 Zakaz berish", url=f"https://t.me/{username}?start=zakaz")]]),
    )
    set_setting("zakaz_tugma_msg", str(msg.message_id))
    pinned = False
    try:
        await context.bot.pin_chat_message(chat_id=gid, message_id=msg.message_id, disable_notification=True)
        pinned = True
    except Exception as e:
        logger.warning("Zakaz tugmasi qadalmadi: %s", e)
    await update.message.reply_text(
        "✅ Guruhga '🆕 Zakaz berish' tugmasi yuborildi"
        + (" va qadab qo'yildi." if pinned else ".\n⚠️ Qadab qo'yolmadim (bot guruhda admin emas) — xabarni o'zingiz qadang.")
        + ("\n🗑 Eski tugmali xabar o'chirildi." if old_deleted else "")
        + ("\n⚠️ Eski tugmali xabarni o'chirolmadim — uni o'zingiz o'chiring." if old_deleted is False else "")
        + ("\nℹ️ Oldingi uzun '🆕 ZAKAZ BERISH' xabari bo'lsa, uni qo'lda o'chiring." if old is None else "")
    )


async def aksessuar_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    args = context.args or []
    if len(args) >= 2 and args[1].isdigit():
        nomi = args[0].lower()
        narx = int(args[1])
        izoh = " ".join(args[2:]).strip()
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT OR REPLACE INTO narxlar (turi, model, item, rate) VALUES ('aksessuar', '', ?, ?)", (nomi, narx)
        )
        if izoh:
            cur.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (f"aksessuar_izoh:{nomi}", izoh))
        conn.commit()
        conn.close()
        await update.message.reply_text(f"✅ Aksessuar: {nomi} — {narx}$" + (f"\n📝 {izoh}" if izoh else ""))
        return
    rows = aksessuar_list()
    lines = ["🔧 Aksessuarlar (narxga qo'shiladi, omborda sanalmaydi):", ""]
    lines += [f"• {n} — {p}$" + (f"  ({iz})" if iz else "") for n, p, iz in rows] or ["(hali yo'q)"]
    lines += [
        "",
        "Qo'shish/o'zgartirish: /aksessuar <nomi> <narx$> [AI uchun tushuntirish]",
        "Misol: /aksessuar bortik 10 krovatga bortik (bortik, bortiq)",
        "O'chirish: /aksessuarochir <nomi>",
        "Buyurtmaga qo'shish: /aksessuarqoshish <bot raqami> <nomi> [soni]",
    ]
    await update.message.reply_text("\n".join(lines))


async def aksessuarochir(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    if not context.args:
        await update.message.reply_text("Foydalanish: /aksessuarochir <nomi>")
        return
    nomi = context.args[0].lower()
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM narxlar WHERE turi = 'aksessuar' AND model = '' AND item = ?", (nomi,))
    n = cur.rowcount
    cur.execute("DELETE FROM settings WHERE key = ?", (f"aksessuar_izoh:{nomi}",))
    conn.commit()
    conn.close()
    await update.message.reply_text(f"🗑 {nomi} o'chirildi." if n else f"'{nomi}' topilmadi.")


async def aksessuarqoshish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    args = context.args or []
    if len(args) < 2 or not args[0].isdigit():
        await update.message.reply_text(
            "Foydalanish: /aksessuarqoshish <bot raqami> <nomi> [soni]\nMisol: /aksessuarqoshish 352 truba 1\n"
            "Olib tashlash: soni 0 deb yozing."
        )
        return
    gid = int(args[0])
    nomi = args[1].lower()
    soni = int(args[2]) if len(args) > 2 and args[2].isdigit() else 1
    narx = aksessuar_narx(nomi)
    if narx is None:
        await update.message.reply_text(f"'{nomi}' aksessuari yo'q. Ro'yxat: /aksessuar")
        return
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT status FROM orders WHERE guruh_id = ? LIMIT 1", (gid,))
    r = cur.fetchone()
    if not r:
        conn.close()
        await update.message.reply_text(f"№{gid} buyurtma topilmadi.")
        return
    cur.execute("DELETE FROM order_aksessuar WHERE guruh_id = ? AND nomi = ?", (gid, nomi))
    if soni > 0:
        cur.execute("INSERT INTO order_aksessuar (guruh_id, nomi, soni, narx) VALUES (?, ?, ?, ?)", (gid, nomi, soni, narx))
    conn.commit()
    conn.close()
    note = "" if r[0] == "kutilmoqda" else "\n⚠️ Buyurtma allaqachon topshirilgan — to'lov hisobi o'zgarmaydi, kerak bo'lsa /tolovtuzatish."
    await update.message.reply_text(
        (f"✅ №{gid}: 🔧 {nomi} ×{soni} (+{narx * soni}$)" if soni > 0 else f"🗑 №{gid}: {nomi} olib tashlandi")
        + order_price_line(gid) + note
    )


async def aiqoida(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    try:
        rules = json.loads(get_setting("ai_qoidalar") or "[]")
    except ValueError:
        rules = []
    text = " ".join(context.args or []).strip()
    if text:
        rules.append(text[:300])
        set_setting("ai_qoidalar", json.dumps(rules, ensure_ascii=False))
        await update.message.reply_text(f"✅ AI qoidasi qo'shildi (№{len(rules)}):\n{text}")
        return
    lines = ["🤖 AI uchun qoidalar:", ""]
    lines += [f"{i}. {r}" for i, r in enumerate(rules, 1)] or ["(hali yo'q)"]
    lines += ["", "Qo'shish: /aiqoida <qoida>",
              "Misol: /aiqoida 'bortik' so'zi krovatga bortik degani, izohga yoz",
              "O'chirish: /aiqoidaochir <raqam>"]
    await update.message.reply_text("\n".join(lines))


async def aiqoidaochir(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    try:
        rules = json.loads(get_setting("ai_qoidalar") or "[]")
    except ValueError:
        rules = []
    if not context.args or not context.args[0].isdigit() or not 1 <= int(context.args[0]) <= len(rules):
        await update.message.reply_text("Foydalanish: /aiqoidaochir <raqam>  (ro'yxat: /aiqoida)")
        return
    r = rules.pop(int(context.args[0]) - 1)
    set_setting("ai_qoidalar", json.dumps(rules, ensure_ascii=False))
    await update.message.reply_text(f"🗑 O'chirildi: {r}")


async def zakazraqam(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    args = context.args or []
    if args and args[0].isdigit() and int(args[0]) > 0:
        set_setting("zakaz_raqam_keyingi", str(int(args[0])))
    conn = get_conn()
    nxt = zk_next_number(conn.cursor())
    conn.close()
    await update.message.reply_text(
        f"🔢 Keyingi do'kon zakazi raqami: №{nxt}\n\n"
        "O'zgartirish: /zakazraqam <raqam>  (masalan /zakazraqam 75)\n"
        "(0 bilan boshlanadigan shaxsiy mijoz raqamlari hisobga olinmaydi.)"
    )


async def zk_edit(query, view):
    text, kb = view
    try:
        await query.edit_message_text(text, reply_markup=kb)
    except BadRequest as e:
        if "not modified" not in str(e).lower():
            raise


async def zk_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    zk = context.user_data.get("zk")
    data = query.data
    if zk is None:
        if data == "zk:new":
            if not await zk_allowed(update, context):
                await query.edit_message_text("Kechirasiz, zakaz berish faqat do'kon guruhi a'zolari uchun.")
                return
            context.user_data["zk"] = {"cart": {}, "items": {}, "model": None}
            text, kb = zk_loc_view()
            await query.message.reply_text(text, reply_markup=kb)
            return
        await query.edit_message_text("Bu zakaz oynasi eskirgan. Guruhdagi '🆕 Zakaz berish' tugmasini qayta bosing.")
        return

    if data == "zk:cancel":
        context.user_data["zk"] = None
        context.user_data["awaiting"] = None
        await query.edit_message_text("❌ Zakaz bekor qilindi.")
        return
    if data == "zk:models":
        context.user_data["awaiting"] = None
        await zk_edit(query, zk_models_view(zk))
        return
    if data.startswith("zk:m:"):
        model = data[5:]
        if model not in zk["items"]:
            conn = get_conn()
            cur = conn.cursor()
            cur.execute("SELECT item FROM products WHERE model = ? ORDER BY item", (model,))
            zk["items"][model] = [r[0] for r in cur.fetchall()]
            conn.close()
        zk["model"] = model
        await zk_edit(query, zk_grid_view(zk))
        return
    if data.startswith("zk:a:") and zk.get("model"):
        model = zk["model"]
        c = zk["cart"].setdefault(model, {"k": 0, "sw": {}, "it": {}})
        _, _, kind, arg = data.split(":", 3)
        if kind == "k":
            vs = ZK_KVAR.get(arg, ([], ""))[0]
            c["k"] += 1
            added = {}
            for v in vs:
                c["sw"][v] = c["sw"].get(v, 0) + 1
                added[v] = 1
            zk.setdefault("hist", []).append(("k", model, 1, added))
        else:
            it = zk["items"][model][int(arg)]
            c["it"][it] = c["it"].get(it, 0) + 1
            zk.setdefault("hist", []).append(("d", model, 1, it))
        await zk_edit(query, zk_grid_view(zk))
        return
    if data.startswith("zk:x:") and zk.get("model"):
        n = data[5:]
        aks = zk.setdefault("aks", {})
        aks[n] = aks.get(n, 0) + 1
        zk.setdefault("hist", []).append(("x", zk["model"], 1, n))
        await zk_edit(query, zk_grid_view(zk))
        return
    if data == "zk:rm" and zk.get("model"):
        await zk_edit(query, zk_rm_view(zk))
        return
    if data.startswith("zk:r:") and zk.get("model"):
        it = data[5:]
        c = zk["cart"].setdefault(zk["model"], {"k": 0, "sw": {}, "it": {}})
        rm = c.setdefault("rm", [])
        if it in rm:
            rm.remove(it)
        elif it in KOMPLEKT_ITEMS:
            rm.append(it)
        await zk_edit(query, zk_rm_view(zk))
        return
    if data == "zk:clear":
        zk["cart"] = {}
        zk["aks"] = {}
        zk["hist"] = []
        await zk_edit(query, zk_grid_view(zk, "🗑 Hammasi tozalandi.") if zk.get("model") else zk_models_view(zk))
        return
    if data.startswith("zk:loc:"):
        zk["dastavka"] = data.endswith(":v")
        await zk_edit(query, zk_models_view(zk))
        return
    if data == "zk:t:k" and zk.get("model"):
        zk["back"] = "type"
        await zk_edit(query, zk_type_view(zk))
        return
    if data.startswith("zk:tk:") and zk.get("model"):
        vs, label = ZK_KVAR.get(data[6:], ([], "📦 Komplekt"))
        zk["qmode"] = "k"
        zk["kvar"] = vs
        zk["back"] = "type"
        await zk_edit(query, zk_qty_view(zk, f"{label.replace('📦 Komplekt', '📦 ' + zk['model'].capitalize() + ' komplekt')}"))
        return
    if data == "zk:t:d" and zk.get("model"):
        zk["back"] = "type" if zk_has_komplekt(zk, zk["model"]) else "models"
        await zk_edit(query, zk_detail_pick_view(zk))
        return
    if data.startswith("zk:dp:") and zk.get("model"):
        zk["qmode"] = "d"
        zk["qitem"] = zk["items"][zk["model"]][int(data[6:])]
        zk["back"] = "detail"
        await zk_edit(query, zk_qty_view(zk, f"🧩 {zk['model'].capitalize()} {ZK_PRETTY.get(zk['qitem'], zk['qitem'])}"))
        return
    if data == "zk:q:other":
        context.user_data["awaiting"] = "zk_son"
        await query.edit_message_text("✍️ Sonini yozing (masalan 12):")
        return
    if data.startswith("zk:q:") and zk.get("model"):
        await zk_edit(query, zk_apply_qty(zk, int(data[5:])))
        return
    if data == "zk:more":
        await zk_edit(query, zk_grid_view(zk) if zk.get("model") else zk_models_view(zk))
        return
    if data == "zk:undo":
        if zk.get("hist"):
            kind, model, n, extra = zk["hist"].pop()
            c = zk["cart"].get(model)
            if c:
                if kind == "k":
                    c["k"] = max(0, c["k"] - n)
                    if not c["k"]:
                        c["rm"] = []
                    for v, q in extra.items():
                        c["sw"][v] = max(0, c["sw"].get(v, 0) - q)
                elif kind == "x":
                    zk.setdefault("aks", {})[extra] = max(0, zk.get("aks", {}).get(extra, 0) - n)
                else:
                    c["it"][extra] = max(0, c["it"].get(extra, 0) - n)
            elif kind == "x":
                zk.setdefault("aks", {})[extra] = max(0, zk.get("aks", {}).get(extra, 0) - n)
        await zk_edit(query, zk_grid_view(zk) if zk.get("model") else zk_models_view(zk))
        return
    if data == "zk:next":
        if not zk_entries(zk):
            if zk.get("model"):
                await zk_edit(query, zk_grid_view(zk, "⚠️ Avval ➕ bilan biror narsa tanlang."))
            else:
                text, kb = zk_models_view(zk)
                await zk_edit(query, (text + "\n\n⚠️ Hali hech narsa tanlanmadi.", kb))
            return
        await zk_edit(query, zk_date_view(zk))
        return
    if data == "zk:date":
        await zk_edit(query, zk_date_view(zk))
        return
    if data == "zk:dm":
        await zk_edit(query, zk_month_view())
        return
    if data.startswith("zk:dmo:"):
        await zk_edit(query, zk_day_view(data[7:]))
        return
    if data == "zk:back":
        back = zk.get("back")
        if back == "type" and zk.get("model"):
            await zk_edit(query, zk_type_view(zk))
        elif back == "detail" and zk.get("model"):
            zk["back"] = "type" if zk_has_komplekt(zk, zk["model"]) else "models"
            await zk_edit(query, zk_detail_pick_view(zk))
        else:
            await zk_edit(query, zk_models_view(zk))
        return
    if data.startswith("zk:d:"):
        zk["deadline"] = data[5:]
        context.user_data["awaiting"] = "zk_izoh"
        await zk_edit(query, zk_izoh_view())
        return
    if data == "zk:izoh:none":
        zk["izoh"] = None
        context.user_data["awaiting"] = None
        await zk_edit(query, zk_summary_view(zk))
        return
    if data == "zk:send":
        await zk_send(update, context, query, zk)
        return


async def zk_text(update: Update, context: ContextTypes.DEFAULT_TYPE, awaiting: str, text: str):
    zk = context.user_data.get("zk")
    if zk is None:
        context.user_data["awaiting"] = None
        return
    if awaiting == "zk_son":
        if not text.isdigit() or not (0 < int(text) <= 500):
            await update.message.reply_text("Faqat son yozing, masalan 12")
            return
        context.user_data["awaiting"] = None
        text_, kb = zk_apply_qty(zk, int(text))
        await update.message.reply_text(text_, reply_markup=kb)
        return
    if awaiting == "zk_sana":
        try:
            d = parse_kun_oy(text)
            today = datetime.now(TASHKENT_TZ).date()
            if d < today:
                d = d.replace(year=d.year + 1)
        except (ValueError, IndexError):
            await update.message.reply_text("Sanani tushunmadim. Masalan: 05.12")
            return
        zk["deadline"] = d.isoformat()
        context.user_data["awaiting"] = "zk_izoh"
        text_, kb = zk_izoh_view()
        await update.message.reply_text(f"📅 Muddat: {zk_deadline_display(d)}\n\n" + text_, reply_markup=kb)
        return
    if awaiting == "zk_izoh":
        zk["izoh"] = text[:300]
        context.user_data["awaiting"] = None
        text_, kb = zk_summary_view(zk)
        await update.message.reply_text(text_, reply_markup=kb)


async def zk_send(update, context, query, zk):
    entries = zk_entries(zk)
    if not entries or not zk.get("deadline"):
        await query.edit_message_text("Zakaz to'liq emas. Guruhdagi tugmani qayta bosing.")
        context.user_data["zk"] = None
        return
    d = date.fromisoformat(zk["deadline"])
    display = zk_deadline_display(d)
    store = zk_store_name()
    seller = update.effective_user.full_name if update.effective_user else "?"
    gid = zk_group_id()

    conn = get_conn()
    cur = conn.cursor()
    raqam = str(zk_next_number(cur, reserve=True))
    group_lines = [f"🆕 Zakaz №{raqam}", f"🏪 {store} · ✍️ {seller}", ""] + zk_cart_lines(zk)
    group_lines.append(f"📅 Muddat: {display}")
    if zk.get("dastavka"):
        group_lines.append("🚛 Viloyatga")
    if zk.get("izoh"):
        group_lines.append(f"📝 Izoh: {zk['izoh']}")
    group_text = "\n".join(group_lines)
    main_model = entries[0][0]
    cur.execute(
        """
        INSERT INTO pending_group_orders
            (model, entries_json, deadline, deadline_display, customer, raw_text, source_chat_id,
             source_message_id, status, created_at, tashqi_raqam, izoh, dastavka, ai_json, savol, aksessuar_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'kutilmoqda', ?, ?, ?, ?, NULL, NULL, ?)
        """,
        (
            main_model,
            json.dumps([[it, am, mt, m] for m, it, am, mt in entries]),
            d.isoformat(), display, store, group_text, gid,
            datetime.now(TASHKENT_TZ).isoformat(timespec="seconds"),
            raqam, zk.get("izoh"), 1 if zk.get("dastavka") else 0,
            json.dumps({n: q for n, q, _ in zk_aks_rows(zk)}),
        ),
    )
    pid = cur.lastrowid
    conn.commit()
    conn.close()

    posted_ok = False
    if gid:
        try:
            msg = await context.bot.send_message(chat_id=gid, text=group_text)
            posted_ok = True
            conn = get_conn()
            conn.execute("UPDATE pending_group_orders SET source_message_id = ? WHERE id = ?", (msg.message_id, pid))
            conn.commit()
            conn.close()
            await set_group_reaction(context, gid, msg.message_id, "👀")
        except Exception as e:
            logger.warning("Zakaz guruhga yuborilmadi: %s", e)

    if OWNER_ID is not None:
        try:
            card_text, kb = pending_card(pid)
            card_text = card_text.replace("🔔 Guruhda yangi zakaz", f"🔔 Yangi zakaz (tugma orqali, {seller})", 1)
            await context.bot.send_message(chat_id=OWNER_ID, text=card_text, reply_markup=kb)
        except Exception as e:
            logger.warning("Zakaz kartasi egaga yuborilmadi: %s", e)

    context.user_data["zk"] = None
    context.user_data["awaiting"] = None
    await query.edit_message_text(
        f"✅ Zakaz №{raqam} yuborildi!\n\n" + "\n".join(zk_cart_lines(zk)) + f"\n📅 Muddat: {display}\n\n"
        + ("Guruhga chiqdi. " if posted_ok else "")
        + "Tasdiqlangach ishga tushadi.",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🆕 Yana zakaz", callback_data="zk:new")]]),
    )


def close_already_written_pendings():
    """Raqami botda allaqachon bor kutilayotgan guruh xabarlarini 'yozilgan' deb yopadi."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, raw_text, tashqi_raqam FROM pending_group_orders WHERE status IN ('kutilmoqda', 'tahrirga yuborildi')"
    )
    closed = 0
    for pid, raw_text, raqam in cur.fetchall():
        raqam = raqam or (parse_external_number_from_text(raw_text) if raw_text else None)
        if existing_order_by_number(cur, raqam):
            cur.execute("UPDATE pending_group_orders SET status = 'yozilgan' WHERE id = ?", (pid,))
            closed += 1
    conn.commit()
    conn.close()
    return closed


def unwritten_pendings():
    """(yangi, eski) - kutilayotgan guruh xabarlari id lari. Eski = muddati 3 kundan ko'p o'tgan
    yoki muddatsiz va 10 kundan eski."""
    today = date.today()
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, deadline, created_at FROM pending_group_orders WHERE status IN ('kutilmoqda', 'tahrirga yuborildi') ORDER BY id"
    )
    fresh, old = [], []
    for pid, deadline, created_at in cur.fetchall():
        is_old = False
        try:
            if deadline:
                is_old = date.fromisoformat(deadline[:10]) < today - timedelta(days=3)
            elif created_at:
                is_old = date.fromisoformat(created_at[:10]) < today - timedelta(days=10)
        except ValueError:
            pass
        (old if is_old else fresh).append(pid)
    conn.close()
    return fresh, old


async def send_unwritten_list(context, chat_id, quiet_if_empty=False):
    closed = close_already_written_pendings()
    fresh, old = unwritten_pendings()
    if not fresh and not old:
        if not quiet_if_empty:
            msg = "✅ Guruhdagi hamma zakaz botga yozilgan."
            if closed:
                msg += f"\n({closed} tasi botda allaqachon bor ekan, yopildi.)"
            await context.bot.send_message(chat_id=chat_id, text=msg)
        return
    header = f"📋 Guruhdan kelgan, lekin botga yozilmagan zakazlar: {len(fresh)} ta"
    if closed:
        header += f"\n({closed} tasi botda allaqachon bor ekan - avtomatik yopildi.)"
    await context.bot.send_message(chat_id=chat_id, text=header)
    for pid in fresh[:15]:
        text, kb = pending_card(pid)
        if text:
            await context.bot.send_message(chat_id=chat_id, text=text, reply_markup=kb)
    if len(fresh) > 15:
        await context.bot.send_message(chat_id=chat_id, text=f"... yana {len(fresh) - 15} ta. /yozilmagan ni qayta yozing.")
    if old:
        await context.bot.send_message(
            chat_id=chat_id,
            text=(
                f"🗂 Yana {len(old)} ta ESKI xabar bor (muddati o'tib ketgan). Ko'pchiligi odatda "
                "qo'lda kiritilgan bo'ladi."
            ),
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("📋 Ko'rsatish", callback_data="gold:show"),
                InlineKeyboardButton("🧹 Hammasini yopish", callback_data="gold:close"),
            ]]),
        )


async def yozilmagan(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    if update.effective_chat and update.effective_chat.type != "private":
        await update.message.reply_text("📋 Ro'yxatni shaxsiy chatga yubordim (unda narxlar bor).")
    await send_unwritten_list(context, update.effective_user.id)


async def gold_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Faqat ega uchun.", show_alert=True)
        return
    await query.answer()
    _, old = unwritten_pendings()
    if query.data == "gold:close":
        if old:
            conn = get_conn()
            cur = conn.cursor()
            cur.execute(
                f"UPDATE pending_group_orders SET status = 'eskirgan' WHERE id IN ({','.join('?' for _ in old)})",
                old,
            )
            conn.commit()
            conn.close()
        await query.edit_message_text(f"🧹 {len(old)} ta eski xabar yopildi.")
        return
    await query.edit_message_text(f"🗂 Eski xabarlar: {len(old)} ta")
    for pid in old[:20]:
        text, kb = pending_card(pid)
        if text:
            await context.bot.send_message(chat_id=query.message.chat_id, text=text, reply_markup=kb)


async def build_nazorat():
    """Kechki nazorat: chala kartalarni AI qayta o'qiydi, keyin muammolar ro'yxati."""
    today = datetime.now(TASHKENT_TZ).date()
    close_already_written_pendings()
    fresh, _ = unwritten_pendings()
    reread = 0
    if ai_enabled():
        conn = get_conn()
        cur = conn.cursor()
        todo = []
        for pid in fresh[:10]:
            cur.execute("SELECT ai_json, savol, deadline FROM pending_group_orders WHERE id = ?", (pid,))
            r = cur.fetchone()
            if r and (not r[0] or r[1] or not r[2]):
                todo.append(pid)
        conn.close()
        for pid in todo:
            try:
                if await ai_reread_pending(pid):
                    reread += 1
            except Exception as e:
                logger.warning("AI qayta o'qish xato (%s): %s", pid, e)
        close_already_written_pendings()
        fresh, _ = unwritten_pendings()

    lines = [f"🔍 Kunlik nazorat ({today:%d.%m})"]
    problems = 0

    conn = get_conn()
    cur = conn.cursor()
    if fresh:
        problems += 1
        lines += ["", f"📋 Botga yozilmagan zakazlar: {len(fresh)} ta" + (f" (🤖 {reread} tasini AI qayta o'qidi)" if reread else "")]
        for pid in fresh[:10]:
            cur.execute(
                "SELECT entries_json, model, deadline_display, tashqi_raqam, savol FROM pending_group_orders WHERE id = ?",
                (pid,),
            )
            ej, model, dd, raq, savol = cur.fetchone()
            what = ", ".join(describe_entry(*e) for e in pending_entries(model, ej)) or "tarkib topilmadi"
            mark = "♻️ takror? " if pending_duplicate_note(pid) else ("❓ " if savol else "")
            lines.append(f"   {mark}{'№' + raq + ' ' if raq else ''}{what} — {dd or 'muddat yo`q'}")
        lines.append("   (kartalar quyida)")

    cur.execute("SELECT model, item, quantity FROM products WHERE quantity < 0 ORDER BY quantity")
    neg = cur.fetchall()
    cur.execute("SELECT model, item, kutilgan, haqiqiy FROM sanoq WHERE status = 'farq'")
    farq = cur.fetchall()
    since7 = (today - timedelta(days=7)).isoformat()
    cur.execute(
        "SELECT t.guruh_id, t.expected_value, (SELECT tashqi_raqam FROM orders o WHERE o.guruh_id = t.guruh_id LIMIT 1) "
        "FROM mijoz_tolovlar t WHERE t.guruh_id > 0 AND t.received_amount = 0 AND t.expected_value > 0 AND t.created_at >= ?",
        (since7,),
    )
    unpaid = cur.fetchall()
    cur.execute(
        "SELECT COUNT(DISTINCT guruh_id) FROM orders WHERE status = 'bajarildi' AND substr(bajarildi_at, 1, 10) = ?",
        (today.isoformat(),),
    )
    done_today = cur.fetchone()[0]
    kassa_old = []
    for w in kassa_workers(cur):
        bal = kassa_balance(cur, w)
        if not any(bal.values()):
            continue
        days = kassa_oldest_days(cur, w)
        if days is not None and days >= 3:
            kassa_old.append(f"   {w} — {kassa_balance_text(bal)} ({days} kundan beri)")
    conn.close()

    overdue, yolda = [], []
    for g in fetch_pending_order_groups():
        label = order_label(g["guruh_id"], g.get("tashqi_raqam"))
        if g.get("chiqdi_at"):
            try:
                shipped = datetime.fromisoformat(g["chiqdi_at"])
                if shipped.tzinfo is None:
                    shipped = shipped.replace(tzinfo=TASHKENT_TZ)
                days = (datetime.now(TASHKENT_TZ) - shipped).days
            except ValueError:
                days = 0
            if days >= 3:
                yolda.append(f"   {label} — {days} kundan beri")
            continue
        try:
            dl = date.fromisoformat(g["deadline"][:10])
        except (TypeError, ValueError):
            continue
        if dl < today:
            overdue.append(f"   {label} — {g['deadline_display']} ({(today - dl).days} kun o'tgan)")

    chala = chala_rows()
    chala_ids = {r[0] for r in chala}
    unpaid = [u for u in unpaid if u[0] not in chala_ids]
    if chala:
        problems += 1
        lines += ["", f"⏳ Chala qolgan buyurtmalar ({len(chala)} ta) — /chala:"]
        lines += ["   " + chala_line(r) for r in chala[:10]]
    if overdue:
        problems += 1
        lines += ["", f"⏰ Muddati o'tgan, topshirilmagan ({len(overdue)} ta):"] + overdue[:10]
    if yolda:
        problems += 1
        lines += ["", f"🚚 3 kundan ko'p yo'lda ({len(yolda)} ta):"] + yolda[:10]
    if unpaid:
        problems += 1
        lines += ["", f"💵 Oxirgi 7 kunda pul olinmay topshirilgan ({len(unpaid)} ta):"]
        lines += [f"   {order_label(g, t)} — {format_money(e, 'usd')}" for g, e, t in unpaid[:10]]
    if kassa_old:
        problems += 1
        lines += ["", "💰 Ishchida uzoq turgan mijoz puli:"] + kassa_old
    if farq:
        problems += 1
        lines += ["", "🔢 Sanoqda hal qilinmagan farq:"]
        lines += [f"   {m} {i}: botda {k}, omborda {h}" for m, i, k, h in farq[:10]]
    if neg:
        problems += 1
        lines += ["", f"📦 Minusda qolgan detallar ({len(neg)} ta):", "   " + ", ".join(f"{m} {i} {q}" for m, i, q in neg[:15])]
    conn = get_conn()
    cur = conn.cursor()
    but_warn = butlovchi_nazorat_lines(cur)
    if but_warn:
        problems += 1
        lines += ["", "🔩 Furnitura:"] + but_warn
    cur.execute(
        "SELECT worker, model, item, SUM(amount), SUM(total) FROM work_log WHERE turi = 'upakovka' "
        "AND substr(created_at, 1, 10) = ? GROUP BY worker, model, item ORDER BY worker",
        (datetime.now().date().isoformat(),),
    )
    kir = cur.fetchall()
    conn.close()
    if kir:
        by_w = {}
        for w, m, it, a, t in kir:
            d = by_w.setdefault(w, [[], 0])
            d[0].append(f"{m} {it} {a}")
            d[1] += t or 0
        lines += ["", "📥 Bugungi kirimlar (upakovka):"]
        lines += [f"   {w}: {', '.join(v[0])} — {format_money(v[1], 'som')}" for w, v in by_w.items()]
    lines += ["", f"✅ Bugun topshirilgan buyurtmalar: {done_today} ta"]
    if not problems:
        lines += ["", "👍 Bugun hammasi joyida."]
    return "\n".join(lines), bool(fresh)


def chala_buttons(rows):
    if not rows:
        return None
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"✅ {r[1].split(' (')[0]} bitdi — {r[3] or ''}"[:60], callback_data=f"ch:ask:{r[0]}")]
        for r in rows[:10]
    ])


async def send_nazorat(context, chat_id):
    text, has_fresh = await build_nazorat()
    chunks = [text[i:i + 3800] for i in range(0, len(text), 3800)]
    kb = chala_buttons(chala_rows())
    for idx, chunk in enumerate(chunks):
        await context.bot.send_message(
            chat_id=chat_id, text=chunk, reply_markup=kb if idx == len(chunks) - 1 else None
        )
    if has_fresh:
        await send_unwritten_list(context, chat_id, quiet_if_empty=True)


async def job_yozilmagan_eslatma(context: ContextTypes.DEFAULT_TYPE):
    """Har kuni 18:00 - kunlik nazorat (yozilmagan zakazlar AI qayta o'qib, muammolar ro'yxati)."""
    if OWNER_ID is None:
        return
    await send_nazorat(context, OWNER_ID)


async def nazorat_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    await update.message.reply_text("🔍 Tekshiryapman...")
    await send_nazorat(context, update.effective_user.id)


async def ai_buyruq(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    args = [a.lower() for a in context.args]
    if args and args[0] in ("ha", "yoq", "yo'q"):
        set_setting("ai_yoqilgan", "ha" if args[0] == "ha" else "yoq")
    if args and args[0] == "test":
        await update.message.reply_text("🧪 AI sinab ko'rilmoqda...")
        catalog = ai_catalog()
        raw = await ai_call(ai_system_prompt(catalog), "Yangi zakaz\nAnta mini Kravat 1ta ozi\nMuddat; 7-Dekabr")
        if raw is None:
            await update.message.reply_text("❌ AI javob bermadi.\nSabab: " + (get_setting("ai_last_error") or "noma'lum"))
        else:
            parsed = ai_extract_json(raw)
            await update.message.reply_text(
                ("✅ AI ishlayapti.\n\n" if parsed is not None else "⚠️ AI javob berdi, lekin JSON emas:\n\n")
                + raw[:800]
            )
        return
    try:
        stats = json.loads(get_setting("ai_stats") or "{}")
    except ValueError:
        stats = {}
    cost = stats.get("in", 0) * 0.10 / 1_000_000 + stats.get("out", 0) * 0.50 / 1_000_000
    lines = ["🤖 AI (guruhdagi zakazlarni tushunish)", ""]
    lines.append("Kalit: " + ("✅ qo'yilgan" if ANTHROPIC_API_KEY else "❌ yo'q (Railway'da ANTHROPIC_API_KEY qo'ying)"))
    lines.append("Holat: " + ("✅ yoqilgan" if ai_enabled() else "⛔ o'chirilgan"))
    lines.append(f"Model: {AI_MODEL}")
    if stats:
        lines.append("")
        lines.append(f"{stats.get('since', '?')} dan beri: {stats.get('calls', 0)} ta so'rov, xato: {stats.get('err', 0)}")
        lines.append(f"Taxminiy xarajat: ${cost:.3f}")
    last = get_setting("ai_last_error")
    if last:
        lines += ["", f"⚠️ Oxirgi xato: {last}"]
    lines += ["", "Sinash: /ai test", "O'chirish: /ai yoq   ·   Yoqish: /ai ha"]
    await update.message.reply_text("\n".join(lines))


async def buyurtma(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    await buyurtma_core(update, context, context.args)


async def buyurtma_core(update: Update, context: ContextTypes.DEFAULT_TYPE, raw_args):
    # "izoh:" so'zidan keyingi HAMMA narsa buyurtma izohi bo'ladi (qolgan tahlilga aralashmasin).
    raw_args = list(raw_args)
    izoh = None
    for idx, tok in enumerate(raw_args):
        if tok.lower().startswith("izoh:"):
            first = tok[5:]
            izoh_tokens = ([first] if first else []) + raw_args[idx + 1:]
            izoh = " ".join(izoh_tokens).strip() or None
            raw_args = raw_args[:idx]
            break

    # "12-avgust" kabi chiziqcha bilan yozilgan sanalarni ham qabul qilamiz.
    fixed_args = []
    for tok in raw_args:
        m = re.match(r"^(\d{1,2})-([a-zA-Z']+)$", tok)
        if m:
            fixed_args.append(m.group(1))
            fixed_args.append(m.group(2))
        else:
            fixed_args.append(tok)

    # "#123" kabi tashqi (mijoz/guruh) buyurtma raqamini, agar bo'lsa, ajratib olamiz
    # (qolgan qatorlarni tahlil qilishga xalaqit bermasin deb, boshqa argumentlardan chetlatamiz).
    tashqi_raqam = None
    without_ref = []
    for tok in fixed_args:
        if tok.startswith("#") and len(tok) > 1 and tashqi_raqam is None:
            tashqi_raqam = tok[1:]
        else:
            without_ref.append(tok)
    fixed_args = without_ref

    args = [a.lower() for a in fixed_args]

    usage = (
        "Foydalanish:\n"
        "/buyurtma <model> komplekt <kun> <oy> [mijoz]\n"
        "/buyurtma <model> <detal> <miqdor> <kun> <oy> [mijoz]\n"
        "/buyurtma <model> <detal1> <miqdor1> <detal2> <miqdor2> ... <kun> <oy> [mijoz]\n\n"
        "Komplektga qo'shimcha yoki ayirma uchun '+' yoki '-' belgisini detal oldiga yozing:\n"
        "/buyurtma <model> komplekt +krovat 1 <kun> <oy> [mijoz]   (qo'shimcha krovat)\n"
        "/buyurtma <model> komplekt -krovat 1 <kun> <oy> [mijoz]   (krovatsiz, chegirma bilan)\n\n"
        "Boshqa modeldan bitta detal qo'shish uchun 'model:detal miqdor' yozing:\n"
        "/buyurtma <asosiy model> komplekt <boshqa_model>:<detal> <miqdor> <kun> <oy> [mijoz]\n\n"
        "Misol:\n"
        "/buyurtma vena komplekt 5 avgust\n"
        "/buyurtma laura shkaf 2 5 avgust Mavaviy dokon\n"
        "/buyurtma maya shkaf 1 tumba 1 krovat 1 kamod 1 14 avgust\n"
        "/buyurtma neo komplekt +krovat 1 25 avgust Mebel For Home\n"
        "/buyurtma aven komplekt anta:shkaf 1 25 avgust Mebel For Home\n\n"
        "Guruhdagi buyurtma raqamini '#raqam' ko'rinishida yozish MAJBURIY (istalgan joyga):\n"
        "/buyurtma vena komplekt #45 5 avgust\n\n"
        "Qo'shimcha izoh bo'lsa, oxiriga 'izoh:' deb yozing (undan keyingi hammasi izoh bo'ladi):\n"
        "/buyurtma vena komplekt #45 5 avgust Mebel For Home izoh: krovat 110 lik"
    )
    if len(args) < 3:
        await update.message.reply_text(usage)
        return

    if not tashqi_raqam:
        await update.message.reply_text(
            "❗ Guruhdagi buyurtma raqami kiritilmagan.\n"
            "Buyruqning istalgan joyiga '#raqam' qo'shing, masalan:\n"
            "/buyurtma vena komplekt #45 5 avgust Mebel For Home\n\n"
            "Guruhda bu buyurtma qaysi raqam bilan yozilgan bo'lsa, shuni yozing."
        )
        return

    found = find_month_index(args)
    if found is None:
        await update.message.reply_text(
            "Sanani tushunolmadim. Oy nomini to'g'ri yozing (masalan: avgust) "
            "va undan oldin kunni yozing (masalan: 5 avgust).\n\n" + usage
        )
        return

    month_idx, day = found
    month = MONTH_NAMES[args[month_idx]]
    deadline = compute_deadline(day, month)
    if deadline is None:
        await update.message.reply_text("Sana noto'g'ri (masalan 32 kun yoki noto'g'ri oy).")
        return

    before = args[: month_idx - 1]
    customer_tokens = args[month_idx + 1 :]
    customer = " ".join(customer_tokens).strip() or None

    if not before:
        await update.message.reply_text(usage)
        return

    # Modelni bazadagi haqiqiy modellar bilan solishtirib topamiz
    # (ko'p so'zli modellarni ham, masalan "bella spalniy", to'g'ri aniqlash uchun).
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT DISTINCT guruh_id FROM orders WHERE tashqi_raqam = ? AND status = 'kutilmoqda'",
        (tashqi_raqam,),
    )
    dup = cur.fetchone()
    if dup:
        conn.close()
        await update.message.reply_text(
            f"⚠️ №{tashqi_raqam} raqamli buyurtma allaqachon kutilmoqda (bot raqami: {dup[0]}).\n"
            "Takror yozilmadi. Agar bu boshqa buyurtma bo'lsa, raqamini tekshiring; "
            "eskisini o'zgartirish uchun /buyurtmaraqam ishlating."
        )
        return
    cur.execute("SELECT DISTINCT model FROM products")
    all_models = [row[0] for row in cur.fetchall()]
    all_models.sort(key=lambda m: -len(m.split()))

    model = None
    rest = None
    for candidate in all_models:
        candidate_tokens = candidate.split()
        if before[: len(candidate_tokens)] == candidate_tokens:
            model = candidate
            rest = before[len(candidate_tokens) :]
            break

    if model is None:
        conn.close()
        await update.message.reply_text(
            f"Model topilmadi. Mavjud modellar: {', '.join(sorted(set(all_models)))}"
        )
        return

    if not rest:
        conn.close()
        await update.message.reply_text(usage)
        return

    # Buyurtma turlari: komplekt, bitta detal, bir nechta detal-miqdor jufti,
    # ixtiyoriy '+detal'/'​-detal' (komplektga qo'shimcha/ayirma), va boshqa modeldan
    # bitta detal qo'shish uchun 'model:detal' yozuvi (masalan 'anta:shkaf').
    entries = []  # (model, item_or_None, amount, mod_type)
    idx = 0

    if rest[idx] == "komplekt":
        idx += 1
        amount = 1
        if idx < len(rest) and rest[idx].isdigit():
            amount = int(rest[idx])
            idx += 1
        entries.append((model, None, amount, None))

    malformed = False
    while idx < len(rest):
        tok = rest[idx]
        if tok[0] in "+-" and len(tok) > 1:
            mod_type = tok[0]
            item_word = tok[1:]
            idx += 1
            amount = 1
            if idx < len(rest) and rest[idx].isdigit():
                amount = int(rest[idx])
                idx += 1
            entries.append((model, item_word, amount, mod_type))
        elif ":" in tok and not tok.startswith(":") and not tok.endswith(":"):
            other_model, item_word = tok.split(":", 1)
            idx += 1
            amount = 1
            if idx < len(rest) and rest[idx].isdigit():
                amount = int(rest[idx])
                idx += 1
            entries.append((other_model.lower(), item_word.lower(), amount, None))
        elif idx + 1 < len(rest) and rest[idx + 1].isdigit():
            entries.append((model, tok, int(rest[idx + 1]), None))
            idx += 2
        else:
            malformed = True
            break

    if malformed or not entries:
        conn.close()
        await update.message.reply_text(
            "Detal va miqdorni juft-juft yozing (masalan: shkaf 1 tumba 2), "
            "'komplekt' deb yozing, '+detal'/'​-detal' bilan qo'shimcha/ayirma qiling, "
            "yoki boshqa modeldan detal qo'shish uchun 'model:detal miqdor' yozing "
            "(masalan: anta:shkaf 1).\n\n" + usage
        )
        return

    deadline_display = f"{day} {UZ_MONTH_BY_NUM[month]}"
    created = []
    now = datetime.now().isoformat(timespec="seconds")
    for entry_model, item, amount, mod_type in entries:
        cur.execute(
            """
            INSERT INTO orders (model, item, amount, mod_type, deadline, deadline_display, customer, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'kutilmoqda', ?)
            """,
            (entry_model, item, amount, mod_type, deadline.isoformat(), deadline_display, customer, now),
        )
        created.append((cur.lastrowid, entry_model, item, amount, mod_type))

    guruh_id = created[0][0]
    cur.execute(
        f"UPDATE orders SET guruh_id = ? WHERE id IN ({','.join('?' for _ in created)})",
        [guruh_id] + [oid for oid, _, _, _, _ in created],
    )
    if tashqi_raqam:
        cur.execute("UPDATE orders SET tashqi_raqam = ? WHERE guruh_id = ?", (tashqi_raqam, guruh_id))
    if izoh:
        cur.execute("UPDATE orders SET izoh = ? WHERE guruh_id = ?", (izoh, guruh_id))

    shortage_text = shortage_warning_for_new_order(cur, entries)

    conn.commit()
    conn.close()

    def describe(entry_model, item, amount, mod_type):
        base = f"{entry_model} komplekt" if item is None else f"{entry_model} {item}"
        prefix = "➕ " if mod_type == "+" else ("➖ " if mod_type == "-" else "")
        return f"{prefix}{base} ({amount} ta)" if item is not None else base

    what_all = ", ".join(
        describe(entry_model, item, amount, mod_type) for _, entry_model, item, amount, mod_type in created
    )
    lines = [f"📝 Yangi buyurtma qabul qilindi — {order_label(guruh_id, tashqi_raqam)}:", what_all]
    lines.append(f"Muddat: {deadline_display}")
    if customer:
        lines.append(f"Kimdan: {customer}")
    if izoh:
        lines.append(f"📝 Izoh: {izoh}")
    lines.append("Holati: Kutilmoqda")
    if shortage_text:
        lines.append(shortage_text)
    await update.message.reply_text("\n".join(lines))


async def topshirilganibekor(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or not args[0].isdigit():
        await update.message.reply_text(
            "Tasodifan 'topshirildi' deb belgilangan buyurtmani qaytadan 'kutilmoqda' holatiga "
            "o'tkazadi (zaxirani, ishchi pulini, mijoz hisobini qaytaradi, lekin buyurtmaning "
            "o'zini O'CHIRMAYDI).\n\n"
            "Foydalanish: /topshirilganibekor <buyurtma raqami>\n"
            "Misol: /topshirilganibekor 58"
        )
        return

    guruh_id = int(args[0])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, model, item, amount, mod_type, status FROM orders WHERE guruh_id = ?",
        (guruh_id,),
    )
    rows = cur.fetchall()
    if not rows:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    status = rows[0][5]
    if status != "bajarildi":
        conn.close()
        await update.message.reply_text(f"№{guruh_id} hozir 'bajarildi' holatida emas ({status}), tegilmadi.")
        return

    order_ids = [r[0] for r in rows]
    placeholders = ",".join("?" for _ in order_ids)

    excluded_by_model = {}
    for _, model, item, amount, mod_type, _ in rows:
        if mod_type == "-" and item is not None:
            excluded_by_model.setdefault(model, set()).add(item)
    for extra_model, extra_items in upgrade_auto_exclusions(
        [(model, item, amount, mod_type) for _, model, item, amount, mod_type, _ in rows]
    ).items():
        excluded_by_model.setdefault(extra_model, set()).update(extra_items)

    stock_restored_lines = []
    for _, model, item, amount, mod_type, _ in rows:
        if mod_type == "-":
            continue

        if item is not None:
            targets = [(model, item, amount)]
        else:
            cur.execute("SELECT item, soni FROM komplekt_tarkibi WHERE model = ?", (model,))
            per_item_qty = dict(cur.fetchall())
            cur.execute("SELECT item FROM products WHERE model = ?", (model,))
            all_items = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT item FROM qoshimcha_detallar WHERE model IN ('', ?)", (model,))
            addon_only = {r[0] for r in cur.fetchall()}
            excluded = excluded_by_model.get(model, set())
            targets = [
                (model, it, amount * per_item_qty.get(it, 1))
                for it in all_items
                if it not in excluded and it not in addon_only
            ]

        for m, it, qty in targets:
            product_key = normalize_product_name(f"{m} {it}")
            cur.execute("SELECT quantity FROM products WHERE name = ?", (product_key,))
            prow = cur.fetchone()
            if prow is None:
                continue
            new_qty = prow[0] + qty
            cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (new_qty, product_key))
            stock_restored_lines.append(f"• {it}: +{qty}")

    spinka_restored = spinka_restore_orders(cur, order_ids)
    but_back = butlovchi_restore(cur, guruh_id, "bekor/o'chirish")
    cur.execute(
        f"SELECT worker, total, paid FROM work_log WHERE order_id IN ({placeholders}) AND turi = 'yigish'",
        order_ids,
    )
    work_rows = cur.fetchall()
    cur.execute(
        f"DELETE FROM work_log WHERE order_id IN ({placeholders}) AND turi = 'yigish'", order_ids
    )
    cur.execute("DELETE FROM mijoz_tolovlar WHERE guruh_id = ?", (guruh_id,))
    cur.execute("DELETE FROM kassa WHERE guruh_id = ? AND turi = 'olindi'", (guruh_id,))
    cur.execute(
        f"UPDATE orders SET status = 'kutilmoqda', bajarildi_at = NULL, chiqdi_at = NULL WHERE id IN ({placeholders})",
        order_ids,
    )

    conn.commit()
    conn.close()

    lines = [f"↩️ №{guruh_id} qaytadan 'kutilmoqda' holatiga o'tkazildi."]
    if stock_restored_lines:
        lines.append("\nZaxiradan ayirildi (qaytarildi):")
        lines.extend(stock_restored_lines)
    if spinka_restored:
        lines.append("🔨 Spinkali son qaytarildi: " + ", ".join(f"{m} {i} +{a}" for m, i, a in spinka_restored))
    if but_back:
        lines.append("🔩 Furnitura qaytdi: " + ", ".join(but_back))
    if work_rows:
        lines.append("\n⚠️ Ishchi puli yozuvlari bekor qilindi:")
        for worker, total, paid in work_rows:
            paid_note = " (diqqat: bu to'langan deb belgilangan edi!)" if paid else ""
            lines.append(f"• {worker}: {format_money(total, 'som')}{paid_note}")
    lines.append("\nMijoz hisobidagi tegishli yozuv ham olib tashlandi.")
    await update.message.reply_text("\n".join(lines))


async def buyurtmaochirish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or not args[0].isdigit():
        await update.message.reply_text(
            "Buyurtmani BUTUNLAY o'chiradi (zaxirani, ishchi pulini, mijoz hisobini ham qaytaradi).\n\n"
            "Foydalanish: /buyurtmaochirish <buyurtma raqami>\n"
            "Misol: /buyurtmaochirish 42"
        )
        return

    guruh_id = int(args[0])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, model, item, amount, mod_type, status FROM orders WHERE guruh_id = ?",
        (guruh_id,),
    )
    rows = cur.fetchall()
    if not rows:
        conn.close()
        await update.message.reply_text(f"№{guruh_id} buyurtma topilmadi.")
        return

    status = rows[0][5]
    order_ids = [r[0] for r in rows]
    placeholders = ",".join("?" for _ in order_ids)

    stock_restored_lines = []
    cur.execute("SELECT 1 FROM orders WHERE guruh_id = ? AND chiqdi_at IS NOT NULL LIMIT 1", (guruh_id,))
    was_shipped = cur.fetchone() is not None
    if status == "bajarildi" or was_shipped:
        # Qaysi detallar '-' bilan ayirilgan edi (ular hech qachon zaxiradan chiqmagan edi)
        excluded_by_model = {}
        for _, model, item, amount, mod_type, _ in rows:
            if mod_type == "-" and item is not None:
                excluded_by_model.setdefault(model, set()).add(item)
        for extra_model, extra_items in upgrade_auto_exclusions(
            [(model, item, amount, mod_type) for _, model, item, amount, mod_type, _ in rows]
        ).items():
            excluded_by_model.setdefault(extra_model, set()).update(extra_items)

        for _, model, item, amount, mod_type, _ in rows:
            if mod_type == "-":
                continue  # bu qator hech narsa chiqarmagan edi, qaytarish ham shart emas

            if item is not None:
                targets = [(model, item, amount)]
            else:
                cur.execute("SELECT item, soni FROM komplekt_tarkibi WHERE model = ?", (model,))
                per_item_qty = dict(cur.fetchall())
                cur.execute("SELECT item FROM products WHERE model = ?", (model,))
                all_items = [r[0] for r in cur.fetchall()]
                cur.execute("SELECT item FROM qoshimcha_detallar WHERE model IN ('', ?)", (model,))
                addon_only = {r[0] for r in cur.fetchall()}
                excluded = excluded_by_model.get(model, set())
                targets = [
                    (model, it, amount * per_item_qty.get(it, 1))
                    for it in all_items
                    if it not in excluded and it not in addon_only
                ]

            for m, it, qty in targets:
                product_key = normalize_product_name(f"{m} {it}")
                cur.execute("SELECT quantity FROM products WHERE name = ?", (product_key,))
                prow = cur.fetchone()
                if prow is None:
                    continue
                new_qty = prow[0] + qty
                cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (new_qty, product_key))
                stock_restored_lines.append(f"• {it}: +{qty}")

    spinka_restored = spinka_restore_orders(cur, order_ids)
    but_back = butlovchi_restore(cur, guruh_id, "bekor/o'chirish")
    cur.execute(
        f"SELECT worker, total, paid FROM work_log WHERE order_id IN ({placeholders}) AND turi = 'yigish'",
        order_ids,
    )
    work_rows = cur.fetchall()
    cur.execute(
        f"DELETE FROM work_log WHERE order_id IN ({placeholders}) AND turi = 'yigish'", order_ids
    )

    cur.execute("DELETE FROM mijoz_tolovlar WHERE guruh_id = ?", (guruh_id,))
    cur.execute("DELETE FROM kassa WHERE guruh_id = ? AND turi = 'olindi'", (guruh_id,))
    cur.execute(f"DELETE FROM orders WHERE id IN ({placeholders})", order_ids)

    conn.commit()
    conn.close()

    lines = [f"🗑 №{guruh_id} butunlay o'chirildi."]
    if stock_restored_lines:
        lines.append("\nZaxiraga qaytarildi:")
        lines.extend(stock_restored_lines)
    if spinka_restored:
        lines.append("🔨 Spinkali son qaytarildi: " + ", ".join(f"{m} {i} +{a}" for m, i, a in spinka_restored))
    if but_back:
        lines.append("🔩 Furnitura qaytdi: " + ", ".join(but_back))
    if work_rows:
        lines.append("\n⚠️ Ishchi puli yozuvlari ham o'chirildi:")
        for worker, total, paid in work_rows:
            paid_note = " (diqqat: bu to'langan deb belgilangan edi!)" if paid else ""
            lines.append(f"• {worker}: {format_money(total, 'som')}{paid_note}")
    lines.append("\nMijoz hisobidagi tegishli yozuv ham tozalandi (agar mavjud bo'lsa).")
    await update.message.reply_text("\n".join(lines))


async def guruhlash(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) < 2 or not all(a.isdigit() for a in args):
        await update.message.reply_text(
            "Eski (alohida) buyurtmalarni bitta guruhga birlashtiradi.\n\n"
            "Foydalanish: /guruhlash <yangi_raqam> <eski_raqam1> <eski_raqam2> ...\n"
            "Misol: /guruhlash 25 25 26 27 28 29"
        )
        return

    new_guruh_id = int(args[0])
    order_ids = [int(a) for a in args]

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        f"SELECT id, model, item FROM orders WHERE id IN ({','.join('?' for _ in order_ids)})",
        order_ids,
    )
    found = cur.fetchall()
    if not found:
        conn.close()
        await update.message.reply_text("Bu raqamlar bilan hech qanday buyurtma topilmadi.")
        return

    cur.execute(
        f"UPDATE orders SET guruh_id = ? WHERE id IN ({','.join('?' for _ in order_ids)})",
        [new_guruh_id] + order_ids,
    )
    conn.commit()
    conn.close()

    lines = [f"✅ {len(found)} ta buyurtma №{new_guruh_id} guruhiga birlashtirildi:"]
    for oid, model, item in found:
        what = f"{model} komplekt" if item is None else f"{model} {item}"
        lines.append(f"• №{oid} — {what}")
    await update.message.reply_text("\n".join(lines))


async def bekor(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args or not args[0].isdigit():
        await update.message.reply_text("Foydalanish: /bekor <buyurtma raqami>\nMisol: /bekor 14")
        return

    guruh_id = int(args[0])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT model, item FROM orders WHERE guruh_id = ? AND status = 'kutilmoqda'", (guruh_id,)
    )
    rows = cur.fetchall()
    if not rows:
        conn.close()
        await update.message.reply_text(
            f"№{guruh_id} buyurtma topilmadi yoki allaqachon bajarilgan/bekor qilingan."
        )
        return

    cur.execute("UPDATE orders SET status = 'bekor qilindi' WHERE guruh_id = ?", (guruh_id,))
    conn.commit()
    conn.close()

    what_all = ", ".join(
        (f"{model} komplekt" if item is None else f"{model} {item}") for model, item in rows
    )
    await update.message.reply_text(
        f"🗑 №{guruh_id} ({what_all}) bekor qilindi. Zaxiraga hech qanday ta'sir qilmadi."
    )


def format_group_text(group):
    today = date.today()
    deadline_date = date.fromisoformat(group["deadline"])
    days_left = (deadline_date - today).days
    if days_left > 1:
        days_text = f"{days_left} kun qoldi"
        urgency = "🟢"
    elif days_left == 1:
        days_text = "ertaga"
        urgency = "🟡"
    elif days_left == 0:
        days_text = "bugun"
        urgency = "🟡"
    else:
        days_text = f"muddati {abs(days_left)} kun o'tgan"
        urgency = "🔴"

    lines = [
        f"{urgency} Buyurtma {order_label(group['guruh_id'], group.get('tashqi_raqam'))} — "
        f"{group['deadline_display']} ({days_text})"
    ]
    if group["customer"]:
        lines.append(f"Mijoz: {group['customer']}")
    if group.get("izoh"):  # kutilayotgan karta
        lines.append(f"📝 Izoh: {group['izoh']}")
    if group.get("chiqdi_at"):
        try:
            shipped = datetime.fromisoformat(group["chiqdi_at"]).strftime("%d.%m %H:%M")
        except ValueError:
            shipped = group["chiqdi_at"][:16]
        extra = " (qisman)" if group.get("not_shipped") else ""
        lines.append(f"🚚 Yo'lda: ombordan chiqdi {shipped}{extra}")
    lines.append("")
    for _, model, item, amount, mod_type in group["items"]:
        what = f"{model} komplekt" if item is None else f"{model} {item}"
        mark = "➕ " if mod_type == "+" else ("➖ " if mod_type == "-" else "")
        lines.append(f"• {mark}{what}: {amount} ta")
    try:
        conn = get_conn()
        aks = order_aksessuar_rows(conn.cursor(), group["guruh_id"])
        conn.close()
        lines += aksessuar_lines(aks, with_price=False)
    except Exception:
        pass
    return "\n".join(lines)


def fetch_pending_order_groups(model_filter=None, customer_filter=None):
    conn = get_conn()
    cur = conn.cursor()
    conditions = ["status = 'kutilmoqda'"]
    params = []
    if model_filter:
        conditions.append(
            "guruh_id IN (SELECT guruh_id FROM orders WHERE status = 'kutilmoqda' "
            "AND model = ? COLLATE NOCASE)"
        )
        params.append(model_filter)
    if customer_filter:
        conditions.append("LOWER(customer) = LOWER(?)")
        params.append(customer_filter)
    cur.execute(
        "SELECT id, guruh_id, model, item, amount, deadline, deadline_display, customer, mod_type, tashqi_raqam, izoh, chiqdi_at "
        "FROM orders WHERE " + " AND ".join(conditions) +
        " ORDER BY deadline ASC, guruh_id ASC, id ASC",
        params,
    )
    rows = cur.fetchall()
    conn.close()

    groups = {}
    order_of_groups = []
    for oid, guruh_id, model, item, amount, deadline_iso, deadline_display, customer, mod_type, tashqi_raqam, izoh, chiqdi_at in rows:
        gid = guruh_id if guruh_id is not None else oid
        if gid not in groups:
            groups[gid] = {
                "guruh_id": gid,
                "deadline": deadline_iso,
                "deadline_display": deadline_display,
                "customer": customer,
                "tashqi_raqam": tashqi_raqam,
                "izoh": izoh,
                "items": [],
                "chiqdi_at": None,
                "not_shipped": False,
            }
            order_of_groups.append(gid)
        groups[gid]["items"].append((oid, model, item, amount, mod_type))
        if chiqdi_at:
            groups[gid]["chiqdi_at"] = max(groups[gid]["chiqdi_at"] or "", chiqdi_at)
        else:
            groups[gid]["not_shipped"] = True
    return [groups[gid] for gid in order_of_groups]


async def buyurtmalar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    args = context.args or []
    model_filter = None
    customer_filter = None
    if args:
        rest_text = " ".join(args).strip()
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT model FROM products")
        known_models = {row[0].lower(): row[0] for row in cur.fetchall()}
        conn.close()
        if rest_text.lower() in known_models:
            model_filter = known_models[rest_text.lower()]
        else:
            customer_filter = rest_text

    groups = fetch_pending_order_groups(model_filter=model_filter, customer_filter=customer_filter)
    if not groups:
        await update.message.reply_text("Hozircha bajarilmagan buyurtma yo'q.")
        return

    header = f"📋 Bajarilmagan buyurtmalar ({len(groups)} ta)"
    if model_filter:
        header += f" — model: {model_filter}"
    if customer_filter:
        header += f" — mijoz: {customer_filter}"
    await update.message.reply_text(header)
    show_price = owner_private(update)
    for group in groups:
        text = format_group_text(group)
        if show_price:
            text += order_price_line(group["guruh_id"])
        await update.message.reply_text(text, reply_markup=order_group_keyboard(group))


def get_order_customer(guruh_id: int):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT customer FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
    row = cur.fetchone()
    conn.close()
    return row[0] if row else None


def get_customer_totals(customer: str):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT COALESCE(SUM(expected_value),0), COALESCE(SUM(received_amount),0) "
        "FROM mijoz_tolovlar WHERE LOWER(customer) = LOWER(?)",
        (customer,),
    )
    row = cur.fetchone()
    conn.close()
    return row[0], row[1]


def start_payment_prompt(context: ContextTypes.DEFAULT_TYPE, guruh_id: int, worker: str) -> str:
    customer = get_order_customer(guruh_id)
    expected_value = compute_order_sale_value(guruh_id)
    context.user_data["awaiting"] = "amount_received_for_order"
    context.user_data["pending_payment"] = {
        "guruh_id": guruh_id,
        "worker": worker,
        "customer": customer,
        "expected_value": expected_value,
    }
    lines = [f"👷 Ishchi: {worker}"] if worker else ["🚚 Dastavka (o'rnatishsiz jo'natish)"]
    if expected_value > 0:
        lines.append(f"💰 Kutilayotgan summa (sotish narxiga ko'ra): {format_money(expected_value, 'usd')}")
    lines.append(
        "\nMijozdan qancha pul olindi? ($ da yozing, masalan 350 — "
        "yoki so'mda bo'lsa oxiriga 'som' qo'shing, masalan 4000000som)"
    )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# KASSA: ustanovchi qo'lidagi mijoz puli (olindi -> egaga berdi / maoshiga oldi)
# ---------------------------------------------------------------------------

def parse_cash(text: str):
    """'500' -> ('usd', 500); '3000000som' -> ('som', 3000000). Tushunarsiz bo'lsa None."""
    cleaned = (text or "").strip().lower().replace(" ", "").replace("$", "")
    for marker in ("so'm", "so‘m", "som", "sum"):
        if cleaned.endswith(marker):
            num = cleaned[: -len(marker)]
            return ("som", int(num)) if num.isdigit() else None
    return ("usd", int(cleaned)) if cleaned.isdigit() else None


def fmt_cash(currency, amount):
    return format_money(amount, "usd" if currency == "usd" else "som")


def kassa_balance(cur, worker):
    """{'usd': x, 'som': y} - ishchi qo'lidagi tasdiqlangan qoldiq."""
    out = {"usd": 0, "som": 0}
    cur.execute(
        "SELECT currency, turi, SUM(amount) FROM kassa WHERE LOWER(worker) = LOWER(?) AND status = 'tasdiqlandi' "
        "GROUP BY currency, turi",
        (worker,),
    )
    for currency, turi, total in cur.fetchall():
        sign = 1 if turi == "olindi" else -1
        out[currency] = out.get(currency, 0) + sign * (total or 0)
    return out


def kassa_balance_text(bal):
    parts = [fmt_cash(c, a) for c, a in (("usd", bal.get("usd", 0)), ("som", bal.get("som", 0))) if a]
    return " + ".join(parts) if parts else "0"


def kassa_oldest_days(cur, worker):
    """Qo'lidagi pul necha kundan beri turibdi (oxirgi topshirishdan keyingi birinchi olindi)."""
    cur.execute(
        "SELECT MAX(created_at) FROM kassa WHERE LOWER(worker) = LOWER(?) AND turi != 'olindi' AND status = 'tasdiqlandi'",
        (worker,),
    )
    last_out = cur.fetchone()[0] or ""
    cur.execute(
        "SELECT MIN(created_at) FROM kassa WHERE LOWER(worker) = LOWER(?) AND turi = 'olindi' "
        "AND status = 'tasdiqlandi' AND created_at > ?",
        (worker, last_out),
    )
    first_in = cur.fetchone()[0]
    if not first_in:
        return None
    try:
        return (datetime.now(TASHKENT_TZ).date() - date.fromisoformat(first_in[:10])).days
    except ValueError:
        return None


def kassa_add_olindi(worker, currency, amount, guruh_id):
    if not worker or amount <= 0:
        return None
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO kassa (worker, currency, amount, turi, guruh_id, status, created_at, confirmed_at) "
        "VALUES (?, ?, ?, 'olindi', ?, 'tasdiqlandi', ?, ?)",
        (worker, currency, amount, guruh_id, now, now),
    )
    bal = kassa_balance(cur, worker)
    conn.commit()
    conn.close()
    return bal


def kassa_workers(cur):
    cur.execute("SELECT DISTINCT worker FROM kassa ORDER BY worker")
    return [r[0] for r in cur.fetchall()]


def kassa_summary_lines(cur):
    """Hisobot va /kassa (ega) uchun: qo'lida puli bor ishchilar."""
    lines = []
    for w in kassa_workers(cur):
        bal = kassa_balance(cur, w)
        if not (bal["usd"] or bal["som"]):
            continue
        days = kassa_oldest_days(cur, w)
        tail = ""
        if days is not None:
            tail = f" ({days} kundan beri)" + (" ⚠️" if days >= 3 else "")
        lines.append(f"   {w} — {kassa_balance_text(bal)}{tail}")
    return lines


def worker_telegram_id(cur, worker):
    cur.execute("SELECT telegram_id FROM worker_accounts WHERE LOWER(worker_name) = LOWER(?)", (worker,))
    row = cur.fetchone()
    return row[0] if row else None


def order_short_desc(cur, guruh_id):
    """Buyurtma tarkibi bir qatorda: 'Maya komplekt ×2 (110 lik krovat), Maya krovat 110 lik ×2'."""
    if guruh_id is None:
        return ""
    cur.execute(
        "SELECT model, item, amount, mod_type, customer FROM orders WHERE guruh_id = ? ORDER BY id", (guruh_id,)
    )
    rows = cur.fetchall()
    if not rows:
        return ""
    parts, extras = [], {}
    for model, item, amount, mod_type, _ in rows:
        if mod_type == "+":
            extras.setdefault(model, []).append(ZK_SWAP_LABEL.get(item, item))
        elif mod_type == "-":
            extras.setdefault(model, []).append(f"{item}siz")
    for model, item, amount, mod_type, _ in rows:
        if mod_type in ("+", "-"):
            continue
        name = model.capitalize()
        if item is None:
            ex = extras.get(model)
            parts.append(f"{name} komplekt ×{amount}" + (f" ({', '.join(ex)})" if ex else ""))
        else:
            parts.append(f"{name} {ZK_PRETTY.get(item, item)} ×{amount}")
    for n, q, _ in order_aksessuar_rows(cur, guruh_id):
        parts.append(f"🔧 {n} ×{q}")
    cust = rows[0][4]
    return ("🏪 " + cust + ": " if cust else "") + ", ".join(parts)


def kassa_open_orders(cur, worker):
    """Ishchida hali turgan (egaga berilmagan) buyurtma pullari:
    [(kassa_id, guruh_id, currency, qolgan, sana, tashqi_raqam)].
    Buyurtmaga bog'langan 'berdi' - o'sha buyurtmadan, umumiy berdi/maosh - eng eskisidan yopadi."""
    cur.execute(
        "SELECT k.id, k.guruh_id, k.currency, k.amount, substr(k.created_at, 1, 10), "
        "(SELECT tashqi_raqam FROM orders o WHERE o.guruh_id = k.guruh_id LIMIT 1) "
        "FROM kassa k WHERE LOWER(k.worker) = LOWER(?) AND k.turi = 'olindi' AND k.status = 'tasdiqlandi' ORDER BY k.id",
        (worker,),
    )
    rows = [list(r) for r in cur.fetchall()]
    cur.execute(
        "SELECT guruh_id, currency, amount FROM kassa WHERE LOWER(worker) = LOWER(?) "
        "AND turi IN ('berdi', 'maosh') AND status = 'tasdiqlandi' ORDER BY id",
        (worker,),
    )
    deds = cur.fetchall()
    pool = {}
    for gid, currency, amount in deds:
        left = amount or 0
        if gid is not None:
            for r in rows:
                if left <= 0:
                    break
                if r[1] == gid and r[2] == currency and r[3] > 0:
                    t = min(r[3], left)
                    r[3] -= t
                    left -= t
        if left > 0:
            pool[currency] = pool.get(currency, 0) + left
    for r in rows:
        left = pool.get(r[2], 0)
        if left > 0 and r[3] > 0:
            t = min(r[3], left)
            r[3] -= t
            pool[r[2]] = left - t
    return [tuple(r) for r in rows if r[3] > 0]


def mijoz_puli_keyboard(cur, worker, back_wid=None):
    rows = []
    open_rows = kassa_open_orders(cur, worker)
    for kid, gid, currency, rem, d, tashqi in open_rows[-15:][::-1]:
        rows.append([InlineKeyboardButton(f"✅ №{tashqi or gid} — {fmt_cash(currency, rem)} olindi", callback_data=f"ko:o:{kid}")])
    if open_rows:
        rows.append([InlineKeyboardButton(f"✅ Hammasi olindi — {kassa_balance_text(kassa_balance(cur, worker))}",
                                          callback_data=f"ko:all:{worker}"[:64])])
        rows.append([InlineKeyboardButton("✏️ Boshqa summa", callback_data=f"ko:sum:{worker}"[:64])])
    if back_wid is not None:
        rows.append([InlineKeyboardButton(f"⬅️ {worker}", callback_data=f"wk:w:{back_wid}")])
    return InlineKeyboardMarkup(rows) if rows else None


def mijoz_puli_lines(cur, worker, header):
    """Ishchi qo'lidagi mijoz puli va oxirgi olingan pullar ro'yxati."""
    bal = kassa_balance(cur, worker)
    cur.execute(
        "SELECT k.guruh_id, k.currency, k.amount, substr(k.created_at, 1, 10), "
        "(SELECT tashqi_raqam FROM orders o WHERE o.guruh_id = k.guruh_id LIMIT 1) "
        "FROM kassa k WHERE LOWER(k.worker) = LOWER(?) AND k.turi = 'olindi' AND k.status = 'tasdiqlandi' "
        "ORDER BY k.id DESC LIMIT 10",
        (worker,),
    )
    recent = cur.fetchall()
    cur.execute(
        "SELECT turi, currency, amount, substr(created_at, 1, 10) FROM kassa WHERE LOWER(worker) = LOWER(?) "
        "AND turi IN ('berdi', 'maosh') AND status = 'tasdiqlandi' ORDER BY id DESC LIMIT 5",
        (worker,),
    )
    given = cur.fetchall()
    cur.execute(
        "SELECT turi, currency, amount FROM kassa WHERE LOWER(worker) = LOWER(?) AND status = 'kutilmoqda'",
        (worker,),
    )
    pend = cur.fetchall()

    def dm(d):
        p = (d or "").split("-")
        return f"{p[2]}.{p[1]}" if len(p) == 3 else d

    lines = [f"{header} {kassa_balance_text(bal)}"]
    open_rows = kassa_open_orders(cur, worker)
    if open_rows:
        lines += ["", "📥 Hali egaga berilmagan:"]
        for kid, gid, c, a, d, tashqi in open_rows[-15:][::-1]:
            lines.append(f"   №{tashqi or gid} — {fmt_cash(c, a)} ({dm(d)})")
            what = order_short_desc(cur, gid)
            if what:
                lines.append(f"      {what}")
        if len(open_rows) > 15:
            lines.append(f"   ... yana {len(open_rows) - 15} ta eskiroq")
    elif recent:
        lines += ["", "✅ Hamma buyurtma pullari egaga berilgan."]
    if given:
        lines += ["", "📤 Berilgan (oxirgilari):"]
        for t, c, a, d in given:
            what = "egaga berdi" if t == "berdi" else "maoshiga oldi"
            lines.append(f"   {fmt_cash(c, a)} — {what} ({dm(d)})")
    if pend:
        lines += ["", "⏳ Tasdiq kutilmoqda:"]
        for t, c, a in pend:
            what = "egaga berdim" if t == "berdi" else "maoshimga oldim"
            lines.append(f"   {fmt_cash(c, a)} — {what}")
    if not recent and not given:
        lines += ["", "Hali mijozdan pul olinmagan."]
    return lines


async def mijoz_puli_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data["awaiting"] = None
    await kassa(update, context)


async def kassa(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return
    conn = get_conn()
    cur = conn.cursor()
    if is_owner(update):
        lines = ["💰 Ishchilardagi mijoz puli:"]
        summary = kassa_summary_lines(cur)
        lines += summary if summary else ["   Hech kimda pul yo'q ✅"]
        cur.execute(
            "SELECT k.id, k.worker, k.currency, k.amount, k.turi, k.guruh_id, "
            "(SELECT tashqi_raqam FROM orders o WHERE o.guruh_id = k.guruh_id LIMIT 1) "
            "FROM kassa k WHERE k.status = 'kutilmoqda' ORDER BY k.id"
        )
        pend = [(pid, w, c, a, t + (f" (№{tq or g})" if g else "")) for pid, w, c, a, t, g, tq in cur.fetchall()]
        conn.close()
        if pend:
            lines += ["", "⏳ Tasdiqlashingizni kutayotganlar:"]
            for _, w, c, a, t in pend:
                what = ("berdim" + t[5:]) if t.startswith("berdi") else "maoshimga oldim"
                lines.append(f"   {w}: {fmt_cash(c, a)} {what}")
        lines += ["", "Pulni o'zingiz olganingizni yozish: /kassaoldim <ism> <summa>",
                  "Misol: /kassaoldim Hojiakbar 500   yoki   /kassaoldim Hojiakbar 3000000som"]
        await update.message.reply_text("\n".join(lines), reply_markup=kassa_olindi_keyboard())
        if pend:
            for pid, w, c, a, t in pend:
                what = ("berdim" + t[5:]) if t.startswith("berdi") else "maoshimga oldim (avans)"
                await update.message.reply_text(
                    f"💵 {w}: \"{fmt_cash(c, a)} {what}\"",
                    reply_markup=InlineKeyboardMarkup([[
                        InlineKeyboardButton("✅ Oldim / tasdiqlayman", callback_data=f"kas:ok:{pid}"),
                        InlineKeyboardButton("❌ Yo'q", callback_data=f"kas:no:{pid}"),
                    ]]),
                )
        return

    worker = get_linked_worker(update)
    if not worker:
        conn.close()
        await update.message.reply_text("Siz botga ishchi sifatida bog'lanmagansiz.")
        return
    lines = mijoz_puli_lines(cur, worker, f"💰 {worker}, sizdagi mijoz puli:")
    conn.close()
    await update.message.reply_text(
        "\n".join(lines),
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("💵 Pulni egaga berdim", callback_data="kas:berdi")],
            [InlineKeyboardButton("🧾 Maoshimga oldim", callback_data="kas:maosh")],
        ]),
    )


async def kassa_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data
    if data == "kas:berdi" or data.startswith("kas:bo:") or data == "kas:bsum" or data == "kas:bx":
        worker = get_linked_worker(update)
        if not worker:
            await query.answer("Siz ishchi sifatida bog'lanmagansiz.", show_alert=True)
            return
        await query.answer()
        if data == "kas:bx":
            await query.edit_message_text("Bekor qilindi.")
            return
        if data == "kas:bsum":
            context.user_data["awaiting"] = "kassa_berdi"
            await query.edit_message_text(
                "✍️ Qancha egaga bergan pulni yozing.\nDollar bo'lsa: 500\nSo'm bo'lsa oxiriga som qo'shing: 3000000som"
            )
            return
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT guruh_id FROM kassa WHERE LOWER(worker) = LOWER(?) AND turi = 'berdi' AND status = 'kutilmoqda' "
            "AND guruh_id IS NOT NULL",
            (worker,),
        )
        pending_g = {r[0] for r in cur.fetchall()}
        open_rows = [r for r in kassa_open_orders(cur, worker) if r[1] not in pending_g]
        if data == "kas:berdi":
            conn.close()
            if not open_rows:
                await query.message.reply_text(
                    "✅ Sizda egaga berilmagan buyurtma puli yo'q"
                    + (" (yoki hammasi tasdiq kutyapti)." if pending_g else ".")
                )
                return
            rows = [[InlineKeyboardButton(f"№{t or g} — {fmt_cash(c, a)}", callback_data=f"kas:bo:{kid}")]
                    for kid, g, c, a, d, t in open_rows[-15:][::-1]]
            rows.append([InlineKeyboardButton("✏️ Boshqa summa", callback_data="kas:bsum")])
            rows.append([InlineKeyboardButton("❌ Bekor", callback_data="kas:bx")])
            await query.message.reply_text(
                "💵 Qaysi buyurtma pulini egaga berdingiz? (har birini alohida bosing)",
                reply_markup=InlineKeyboardMarkup(rows),
            )
            return
        kid = int(data.split(":")[2])
        row = next((r for r in open_rows if r[0] == kid), None)
        if row is None:
            conn.close()
            await query.edit_message_text("Bu buyurtma puli allaqachon berilgan yoki tasdiq kutmoqda.")
            return
        _, gid, currency, amount, _, tashqi = row
        now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
        cur.execute(
            "INSERT INTO kassa (worker, currency, amount, turi, guruh_id, status, created_at) "
            "VALUES (?, ?, ?, 'berdi', ?, 'kutilmoqda', ?)",
            (worker, currency, amount, gid, now),
        )
        pid = cur.lastrowid
        desc = order_short_desc(cur, gid)
        bal = kassa_balance(cur, worker)
        conn.commit()
        conn.close()
        label = f"№{tashqi or gid}"
        await query.edit_message_text(f"⏳ Yuborildi: {label} — {fmt_cash(currency, amount)} egaga berdim. Egasi tasdiqlashini kuting.")
        if OWNER_ID:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=f"💵 {worker}: {label} — {fmt_cash(currency, amount)} berdim\n{desc}\nHozir unda: {kassa_balance_text(bal)}",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ Oldim / tasdiqlayman", callback_data=f"kas:ok:{pid}"),
                    InlineKeyboardButton("❌ Yo'q", callback_data=f"kas:no:{pid}"),
                ]]),
            )
        return
    if data == "kas:maosh":
        worker = get_linked_worker(update)
        if not worker:
            await query.answer("Siz ishchi sifatida bog'lanmagansiz.", show_alert=True)
            return
        await query.answer()
        context.user_data["awaiting"] = "kassa_berdi" if data == "kas:berdi" else "kassa_maosh"
        what = "egaga bergan" if data == "kas:berdi" else "maoshingizga olgan"
        await query.message.reply_text(
            f"✍️ Qancha {what} pulni yozing.\n"
            "Dollar bo'lsa: 500\n"
            "So'm bo'lsa oxiriga som qo'shing: 3000000som"
        )
        return

    if not is_owner(update):
        await query.answer("Faqat ega tasdiqlay oladi.", show_alert=True)
        return
    _, action, pid_str = data.split(":", 2)
    pid = int(pid_str)
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT worker, currency, amount, turi, status FROM kassa WHERE id = ?", (pid,))
    row = cur.fetchone()
    if row is None or row[4] != "kutilmoqda":
        conn.close()
        await query.answer("Bu so'rov allaqachon ko'rib chiqilgan.", show_alert=True)
        return
    await query.answer()
    worker, currency, amount, turi, _ = row
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    if action == "no":
        cur.execute("UPDATE kassa SET status = 'rad', confirmed_at = ? WHERE id = ?", (now, pid))
        conn.commit()
        tg = worker_telegram_id(cur, worker)
        conn.close()
        await query.edit_message_text(f"❌ Rad etildi: {worker} — {fmt_cash(currency, amount)}")
        if tg:
            try:
                await context.bot.send_message(
                    chat_id=tg,
                    text=f"↩️ So'rovingiz qaytarildi: {fmt_cash(currency, amount)}.\n"
                    "Egasi buni boshqa usulda yozadi yoki siz bilan gaplashadi.",
                )
            except Exception:
                pass
        return
    cur.execute("UPDATE kassa SET status = 'tasdiqlandi', confirmed_at = ? WHERE id = ?", (now, pid))
    extra = ""
    if turi == "maosh":
        som = amount if currency == "som" else amount * get_exchange_rate()
        cur.execute(
            "INSERT INTO avanslar (worker, amount, settled, created_at) VALUES (?, ?, 0, ?)",
            (worker, som, datetime.now().isoformat(timespec="seconds")),
        )
        extra = f"\n🧾 Maoshiga avans yozildi: {format_money(som, 'som')}"
    bal = kassa_balance(cur, worker)
    tg = worker_telegram_id(cur, worker)
    conn.commit()
    conn.close()
    what = "berdi" if turi == "berdi" else "maoshiga oldi"
    await query.edit_message_text(
        f"✅ Tasdiqlandi: {worker} {fmt_cash(currency, amount)} {what}.{extra}\n"
        f"💰 {worker}da qoldi: {kassa_balance_text(bal)}"
    )
    if tg:
        try:
            await context.bot.send_message(
                chat_id=tg,
                text=f"✅ Egasi tasdiqladi: {fmt_cash(currency, amount)} {what}.{extra}\n"
                f"💰 Sizda qoldi: {kassa_balance_text(bal)}",
            )
        except Exception:
            pass


async def kassa_request(update: Update, context: ContextTypes.DEFAULT_TYPE, turi: str, text: str):
    """Ishchi yozgan summani egaga tasdiqlashga yuboradi."""
    worker = get_linked_worker(update)
    context.user_data["awaiting"] = None
    if not worker:
        await update.message.reply_text("Siz ishchi sifatida bog'lanmagansiz.")
        return
    parsed = parse_cash(text)
    if parsed is None or parsed[1] <= 0:
        context.user_data["awaiting"] = "kassa_berdi" if turi == "berdi" else "kassa_maosh"
        await update.message.reply_text("Faqat son yozing: 500 yoki 3000000som")
        return
    currency, amount = parsed
    conn = get_conn()
    cur = conn.cursor()
    bal = kassa_balance(cur, worker)
    if amount > bal.get(currency, 0):
        conn.close()
        await update.message.reply_text(
            f"⚠️ Sizda bu valyutada faqat {fmt_cash(currency, bal.get(currency, 0))} bor. "
            "Summani tekshirib, qaytadan 💰 /kassa orqali yuboring."
        )
        return
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    cur.execute(
        "INSERT INTO kassa (worker, currency, amount, turi, guruh_id, status, created_at) "
        "VALUES (?, ?, ?, ?, NULL, 'kutilmoqda', ?)",
        (worker, currency, amount, turi, now),
    )
    pid = cur.lastrowid
    conn.commit()
    conn.close()
    what = "berdim" if turi == "berdi" else "maoshimga oldim (avans)"
    await update.message.reply_text(f"⏳ Yuborildi: \"{fmt_cash(currency, amount)} {what}\". Egasi tasdiqlashini kuting.")
    if OWNER_ID:
        await context.bot.send_message(
            chat_id=OWNER_ID,
            text=f"💵 {worker}: \"{fmt_cash(currency, amount)} {what}\"\n"
            f"Hozir unda: {kassa_balance_text(bal)}",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ Oldim / tasdiqlayman", callback_data=f"kas:ok:{pid}"),
                InlineKeyboardButton("❌ Yo'q", callback_data=f"kas:no:{pid}"),
            ]]),
        )


def kassa_olindi_keyboard():
    """Qo'lida mijoz puli bor har bir ishchi uchun '✅ ...dan olindi' tugmasi (yo'q bo'lsa None)."""
    conn = get_conn()
    cur = conn.cursor()
    names = [w for w in kassa_workers(cur) if any(kassa_balance(cur, w).values())]
    conn.close()
    rows = [[InlineKeyboardButton(f"✅ {w}dan olindi", callback_data=f"ko:w:{w}"[:64])] for w in names]
    return InlineKeyboardMarkup(rows) if rows else None


def kassa_owner_take(worker, currency, amount, guruh_id=None):
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO kassa (worker, currency, amount, turi, guruh_id, status, created_at, confirmed_at) "
        "VALUES (?, ?, ?, 'berdi', ?, 'tasdiqlandi', ?, ?)",
        (worker, currency, amount, guruh_id, now, now),
    )
    bal = kassa_balance(cur, worker)
    tg = worker_telegram_id(cur, worker)
    conn.commit()
    conn.close()
    return bal, tg


async def kassa_take_done(bot, worker, taken, bal, tg):
    """taken: [(currency, amount)]. Ishchiga ham xabar beradi."""
    taken_txt = " + ".join(fmt_cash(c, a) for c, a in taken)
    text = f"✅ {worker}dan {taken_txt} olindi\n💰 Hozir {worker}da: {kassa_balance_text(bal)}"
    if tg:
        try:
            await bot.send_message(
                chat_id=tg,
                text=f"💵 Ega sizdan {taken_txt} mijoz pulini oldi deb yozdi.\n💰 Sizda qoldi: {kassa_balance_text(bal)}",
            )
        except Exception as e:
            logger.warning("Ishchiga kassa xabari yuborilmadi: %s", e)
    return text


async def kassa_order_taken(update, context, query, kid):
    """Bitta buyurtma pulini egaga berildi deb yozadi va ro'yxatni yangilaydi."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT worker FROM kassa WHERE id = ?", (kid,))
    r = cur.fetchone()
    if not r:
        conn.close()
        await query.edit_message_text("Bu yozuv topilmadi.")
        return
    worker = r[0]
    row = next((x for x in kassa_open_orders(cur, worker) if x[0] == kid), None)
    cur.execute("SELECT rowid FROM workers WHERE LOWER(name) = LOWER(?)", (worker,))
    w = cur.fetchone()
    wid = w[0] if w else None
    conn.close()
    if row is not None:
        _, gid, currency, rem, _, tashqi = row
        bal, tg = kassa_owner_take(worker, currency, rem, gid)
        if tg:
            try:
                await context.bot.send_message(
                    chat_id=tg,
                    text=f"💵 Ega №{tashqi or gid} uchun {fmt_cash(currency, rem)} mijoz pulini oldi deb yozdi.\n"
                         f"💰 Sizda qoldi: {kassa_balance_text(bal)}",
                )
            except Exception as e:
                logger.warning("Ishchiga kassa xabari yuborilmadi: %s", e)
    conn = get_conn()
    cur = conn.cursor()
    lines = mijoz_puli_lines(cur, worker, f"💰 {worker}dagi mijoz puli:")
    if row is not None:
        lines = [f"✅ №{row[5] or row[1]} — {fmt_cash(row[2], row[3])} olindi", ""] + lines
    else:
        lines = ["ℹ️ Bu buyurtma puli allaqachon olingan.", ""] + lines
    kb = mijoz_puli_keyboard(cur, worker, wid)
    conn.close()
    try:
        await query.edit_message_text("\n".join(lines), reply_markup=kb)
    except BadRequest:
        pass


async def kassa_olindi_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Bu faqat egasi uchun.", show_alert=True)
        return
    await query.answer()
    if query.data.startswith("ko:o:"):
        await kassa_order_taken(update, context, query, int(query.data[5:]))
        return
    _, action, worker = query.data.split(":", 2)
    conn = get_conn()
    cur = conn.cursor()
    bal = kassa_balance(cur, worker)
    cur.execute(
        "SELECT id, currency, amount FROM kassa WHERE LOWER(worker) = LOWER(?) AND turi = 'berdi' AND status = 'kutilmoqda'",
        (worker,),
    )
    pend = cur.fetchall()
    conn.close()
    if action == "w":
        if not any(bal.values()):
            await query.edit_message_text(f"💰 {worker}da hozir mijoz puli yo'q ✅")
            return
        lines = [f"💰 {worker}da: {kassa_balance_text(bal)}", "", "Hammasini oldingizmi?"]
        buttons = [
            [InlineKeyboardButton(f"✅ Hammasi — {kassa_balance_text(bal)}", callback_data=f"ko:all:{worker}"[:64])],
            [InlineKeyboardButton("✏️ Boshqa summa", callback_data=f"ko:sum:{worker}"[:64]),
             InlineKeyboardButton("❌ Bekor", callback_data=f"ko:x:{worker}"[:64])],
        ]
        if pend:
            lines += ["", f"⚠️ {worker} o'zi 'egaga berdim' deb yuborgan, tasdiqingizni kutyapti:"]
            for pid, c, a in pend:
                lines.append(f"   {fmt_cash(c, a)}")
                buttons.insert(0, [InlineKeyboardButton(f"✅ Shu {fmt_cash(c, a)} ni tasdiqlash", callback_data=f"kas:ok:{pid}")])
            lines.append("Shuni olgan bo'lsangiz, tasdiqlash tugmasini bosing (ikki marta yozilmasin).")
        await query.edit_message_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(buttons))
        return
    if action == "x":
        context.user_data["awaiting"] = None
        await query.edit_message_text("Bekor qilindi.")
        return
    if action == "all":
        taken = [(c, a) for c, a in (("usd", bal.get("usd", 0)), ("som", bal.get("som", 0))) if a > 0]
        if not taken:
            await query.edit_message_text(f"💰 {worker}da hozir mijoz puli yo'q ✅")
            return
        new_bal, tg = bal, None
        for c, a in taken:
            new_bal, tg = kassa_owner_take(worker, c, a)
        await query.edit_message_text(await kassa_take_done(context.bot, worker, taken, new_bal, tg))
        return
    if action == "sum":
        context.user_data["awaiting"] = "ko_summa"
        context.user_data["ko_worker"] = worker
        await query.edit_message_text(
            f"💰 {worker}da: {kassa_balance_text(bal)}\n\nQancha oldingiz? Masalan: 200  yoki  3000000som",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Bekor", callback_data=f"ko:x:{worker}"[:64])]]),
        )


async def kassa_olindi_amount(update: Update, context: ContextTypes.DEFAULT_TYPE, text: str):
    worker = context.user_data.get("ko_worker")
    parsed = parse_cash(text)
    if not worker or parsed is None or parsed[1] <= 0:
        await update.message.reply_text("Summani tushunmadim. Masalan: 200  yoki  3000000som")
        return
    context.user_data["awaiting"] = None
    context.user_data["ko_worker"] = None
    bal, tg = kassa_owner_take(worker, parsed[0], parsed[1])
    await update.message.reply_text(await kassa_take_done(context.bot, worker, [parsed], bal, tg))


async def kassaoldim(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Ega o'zi yozadi: ishchidan pulni oldim (darrov tasdiqlangan)."""
    if not is_owner(update):
        await deny_access(update)
        return
    args = context.args
    if len(args) < 2:
        await update.message.reply_text(
            "Foydalanish: /kassaoldim <ishchi ismi> <summa>\n"
            "Misol: /kassaoldim Hojiakbar 500   yoki   /kassaoldim Hojiakbar 3000000som"
        )
        return
    parsed = parse_cash(args[-1])
    worker = " ".join(args[:-1]).strip()
    if parsed is None or parsed[1] <= 0:
        await update.message.reply_text("Summani tushunmadim. Misol: 500 yoki 3000000som")
        return
    currency, amount = parsed
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO kassa (worker, currency, amount, turi, guruh_id, status, created_at, confirmed_at) "
        "VALUES (?, ?, ?, 'berdi', NULL, 'tasdiqlandi', ?, ?)",
        (worker, currency, amount, now, now),
    )
    bal = kassa_balance(cur, worker)
    conn.commit()
    conn.close()
    await update.message.reply_text(
        f"✅ Yozildi: {worker}dan {fmt_cash(currency, amount)} oldingiz.\n💰 {worker}da qoldi: {kassa_balance_text(bal)}"
    )


async def notify_owner_topshirildi(bot, user, guruh_id, worker, cash, received):
    """Ishchi (egadan boshqa) buyurtmani topshirsa - egaga shaxsiy xabar: kim, qaysi buyurtma, qancha pul oldi."""
    if bot is None or OWNER_ID is None or (user and user.id == OWNER_ID):
        return
    try:
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT model, item, amount, mod_type, tashqi_raqam, customer FROM orders WHERE guruh_id = ? ORDER BY id",
            (guruh_id,),
        )
        rows = cur.fetchall()
        bal = kassa_balance(cur, worker) if worker else None
        conn.close()
        tashqi = next((r[4] for r in rows if r[4]), None)
        mijoz = next((r[5] for r in rows if r[5]), None)
        kim = worker or (user.full_name if user else "?")
        nom = "dastavka qildi" if not worker else "topshirdi"
        lines = [f"✅ {kim} {order_label(guruh_id, tashqi)} ni {nom}"]
        if mijoz:
            lines.append(f"👤 Mijoz: {mijoz}")
        for model, item, amount, mod_type, _, _ in rows:
            lines.append("• " + describe_entry(model, item, amount, mod_type))
        if cash[1] > 0:
            shown = fmt_cash(*cash) if cash[0] == "som" else format_money(received, "usd")
            lines.append(f"\n💵 Mijozdan olindi: {shown}")
        else:
            lines.append("\n⚠️ Pul olinmadi (0 yozildi)")
        if bal is not None:
            lines.append(f"💰 Hozir {worker}da: {kassa_balance_text(bal)}")
        await bot.send_message(chat_id=OWNER_ID, text="\n".join(lines))
    except Exception as e:
        logger.warning("Egaga topshirildi xabari yuborilmadi: %s", e)


async def finalize_payment(user, guruh_id: int, worker: str, customer, expected_value: int, received: int, cash=None, bot=None) -> str:
    result_text = await bajarildi_group_core(guruh_id, user, worker)
    record_payment(guruh_id, customer, expected_value, received)

    cash = cash or ("usd", received)
    shown = fmt_cash(*cash) if cash[0] == "som" else format_money(received, "usd")
    lines = [result_text, f"\n💵 Mijozdan olindi: {shown}"]
    if worker and cash[1] > 0:
        bal = kassa_add_olindi(worker, cash[0], cash[1], guruh_id)
        if bal is not None:
            lines.append(f"💰 {worker}da hozir mijoz puli: {kassa_balance_text(bal)} (egaga berganda: /kassa)")
    if customer:
        total_expected, total_received = get_customer_totals(customer)
        qarz = total_expected - total_received
        if qarz > 0:
            lines.append(f"🏪 {customer} — umumiy qarzi: {format_money(qarz, 'usd')}")
        elif qarz < 0:
            lines.append(f"🏪 {customer} — sizga {format_money(abs(qarz), 'usd')} ortiqcha to'lagan")
        else:
            lines.append(f"🏪 {customer} — hisob teng (qarzi yo'q)")
    await notify_owner_topshirildi(bot, user, guruh_id, worker, cash, received)
    return "\n".join(lines)


def order_group_keyboard(group):
    """Buyurtma kartasi tugmalari: topshirildi + ombordan chiqdi / omborga qaytdi."""
    label = group.get("tashqi_raqam") or group["guruh_id"]
    gid = group["guruh_id"]
    rows = [[InlineKeyboardButton(f"✅ №{label} topshirildi", callback_data=f"orddone:{gid}")]]
    second = []
    if group.get("not_shipped", True):
        second.append(InlineKeyboardButton("📦 Ombordan chiqdi", callback_data=f"chiqdi:{gid}"))
    if group.get("chiqdi_at"):
        second.append(InlineKeyboardButton("↩️ Omborga qaytdi", callback_data=f"qaytdi:{gid}"))
    if second:
        rows.append(second)
    return InlineKeyboardMarkup(rows)


def chiqdi_allowed_names():
    raw = get_setting("chiqdi_ruxsat")
    if raw is None:
        raw = "Abdulloh"
    return [n.strip() for n in raw.split(",") if n.strip()]


def can_chiqdi(update: Update) -> bool:
    """'Ombordan chiqdi' / 'Omborga qaytdi' huquqi: egasi va ruxsat berilgan ishchilar (standart: Abdulloh)."""
    if is_owner(update):
        return True
    worker = get_linked_worker(update)
    return bool(worker) and worker.lower() in {n.lower() for n in chiqdi_allowed_names()}


def _group_targets(cur, rows):
    """rows: [(id, model, item, amount, mod_type)] -> [(order_id, model, item, qty)] ombordagi haqiqiy detallar."""
    excluded_by_model = {}
    for _, model, item, amount, mod_type in rows:
        if mod_type == "-" and item is not None:
            excluded_by_model.setdefault(model, set()).add(item)
    for extra_model, extra_items in upgrade_auto_exclusions(
        [(model, item, amount, mod_type) for _, model, item, amount, mod_type in rows]
    ).items():
        excluded_by_model.setdefault(extra_model, set()).update(extra_items)
    out = []
    for oid, model, item, amount, mod_type in rows:
        if mod_type == "-":
            continue
        if item is not None:
            out.append((oid, model, item, amount))
            continue
        cur.execute("SELECT item, soni FROM komplekt_tarkibi WHERE model = ?", (model,))
        per_item_qty = dict(cur.fetchall())
        cur.execute("SELECT item FROM products WHERE model = ?", (model,))
        all_items = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT item FROM qoshimcha_detallar WHERE model IN ('', ?)", (model,))
        addon_only = {r[0] for r in cur.fetchall()}
        excluded = excluded_by_model.get(model, set())
        for it in all_items:
            if it not in excluded and it not in addon_only:
                out.append((oid, model, it, amount * per_item_qty.get(it, 1)))
    return out


# ---------------------------------------------------------------------------
# 🛏 BUTLOVCHILAR: mahsulot bilan birga ketadigan narsalar (poddon, karkas, mexanizm, truba...)
# Buyurtma ombordan chiqqanda (yoki topshirilganda, agar oldin chiqmagan bo'lsa) avtomatik ayiriladi.
# Faqat kamida bir marta kirim qilingan (butlovchi jadvalida bor) narsalar nazorat qilinadi.
# Yetmasa - chiqarish TO'XTATILADI (ega qarori).
# ---------------------------------------------------------------------------

BUT_ALIAS = {"karkaz": "karkas", "podon": "poddon", "poddom": "poddon", "mexanism": "mexanizm",
             "mexanizim": "mexanizm", "mehanizm": "mexanizm"}


def but_norm(name: str) -> str:
    words = [BUT_ALIAS.get(w, w) for w in (name or "").lower().split()]
    return " ".join(words)


def butlovchi_rules(cur):
    """{(model, item): {butlovchi: miqdor}}; model '' - hamma modellar uchun."""
    cur.execute("SELECT model, item, butlovchi, miqdor FROM butlovchi_qoida")
    out = {}
    for model, item, nomi, miqdor in cur.fetchall():
        out.setdefault((model or "", item), {})[nomi] = miqdor
    return out


def butlovchi_needs(cur, targets, rules=None):
    """targets: [(oid, model, item, qty)] -> {butlovchi: jami kerak}. Modelga maxsus qoida bo'lsa - o'shani oladi."""
    rules = butlovchi_rules(cur) if rules is None else rules
    need = {}
    for _, model, item, qty in targets:
        per = dict(rules.get(("", item)) or {})
        per.update(rules.get((model, item)) or {})
        for nomi, m in per.items():
            if m and qty:
                need[nomi] = need.get(nomi, 0) + m * qty
    return need


def butlovchi_stock(cur):
    cur.execute("SELECT nomi, soni FROM butlovchi ORDER BY nomi")
    return dict(cur.fetchall())


def butlovchi_unshipped_rows(cur, guruh_id):
    cur.execute(
        "SELECT id, model, item, amount, mod_type FROM orders "
        "WHERE guruh_id = ? AND status = 'kutilmoqda' AND chiqdi_at IS NULL",
        (guruh_id,),
    )
    return cur.fetchall()


def butlovchi_shortage(cur, rows):
    """rows: [(id, model, item, amount, mod_type)] -> [(nomi, kerak, bor)] - faqat nazoratdagilar."""
    if not rows:
        return []
    need = butlovchi_needs(cur, _group_targets(cur, rows))
    stock = butlovchi_stock(cur)
    return [(n, k, stock[n]) for n, k in sorted(need.items()) if n in stock and stock[n] < k]


def butlovchi_block_text(guruh_id, short):
    lines = [f"⛔ №{guruh_id} ni chiqarib bo'lmaydi — furnitura yetmaydi:"]
    for n, k, b in short:
        lines.append(f"• {n}: kerak {k}, omborda {b}")
    lines.append("\nAgar kelgan bo'lsa, avval kirim qiling, keyin qayta bosing:")
    lines.append("🔩 Furnituralar tugmasi → ➕ Keldi")
    return "\n".join(lines)


def butlovchi_consume(cur, guruh_id, rows, user_name):
    """Nazoratdagi butlovchilarni ayiradi va yozib qo'yadi (qaytarish uchun). Qaytaradi: matn qatorlari."""
    if not rows:
        return []
    need = butlovchi_needs(cur, _group_targets(cur, rows))
    stock = butlovchi_stock(cur)
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    out = []
    for nomi, k in sorted(need.items()):
        if nomi not in stock:
            continue
        bor = stock[nomi]
        olindi = min(k, max(bor, 0))
        cur.execute("UPDATE butlovchi SET soni = ? WHERE nomi = ?", (bor - olindi, nomi))
        fur_check_alert(cur, nomi, bor, bor - olindi)
        cur.execute(
            "INSERT INTO butlovchi_harakat (nomi, soni, turi, guruh_id, user_name, created_at) "
            "VALUES (?, ?, 'sarf', ?, ?, ?)",
            (nomi, olindi, guruh_id, user_name, now),
        )
        warn = f" ⚠️ {k - olindi} ta yetmadi!" if olindi < k else ""
        out.append(f"• {nomi}: -{olindi} (qoldi {bor - olindi}){warn}")
    return out


def butlovchi_restore(cur, guruh_id, user_name):
    """Shu buyurtma uchun ayirilgan butlovchilarni qaytaradi. Qaytaradi: matn qatorlari."""
    cur.execute(
        "SELECT nomi, SUM(CASE WHEN turi = 'sarf' THEN soni WHEN turi = 'qaytdi' THEN -soni ELSE 0 END) "
        "FROM butlovchi_harakat WHERE guruh_id = ? GROUP BY nomi",
        (guruh_id,),
    )
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    out = []
    for nomi, net in cur.fetchall():
        if not net or net <= 0:
            continue
        cur.execute("UPDATE butlovchi SET soni = soni + ? WHERE nomi = ?", (net, nomi))
        cur.execute(
            "INSERT INTO butlovchi_harakat (nomi, soni, turi, guruh_id, user_name, created_at) "
            "VALUES (?, ?, 'qaytdi', ?, ?, ?)",
            (nomi, net, guruh_id, user_name, now),
        )
        out.append(f"{nomi} +{net}")
    return out


def butlovchi_pending_need(cur):
    """Hali ombordan chiqmagan kutilayotgan buyurtmalar uchun kerak bo'ladigan butlovchilar."""
    cur.execute(
        "SELECT guruh_id, id, model, item, amount, mod_type FROM orders "
        "WHERE status = 'kutilmoqda' AND chiqdi_at IS NULL ORDER BY guruh_id"
    )
    by_g = {}
    for g, oid, m, it, a, mt in cur.fetchall():
        by_g.setdefault(g, []).append((oid, m, it, a, mt))
    rules = butlovchi_rules(cur)
    total = {}
    for rows in by_g.values():
        for n, k in butlovchi_needs(cur, _group_targets(cur, rows), rules).items():
            total[n] = total.get(n, 0) + k
    return total


def butlovchi_known_names(cur):
    names = set(butlovchi_stock(cur))
    cur.execute("SELECT DISTINCT butlovchi FROM butlovchi_qoida")
    names |= {r[0] for r in cur.fetchall()}
    return names


def butlovchi_nazorat_lines(cur):
    stock = butlovchi_stock(cur)
    if not stock:
        return []
    need = butlovchi_pending_need(cur)
    out = ["   " + l for l in fur_low_lines(cur)]
    for n, b in sorted(stock.items()):
        k = need.get(n, 0)
        if b < k:
            out.append(f"   {n}: buyurtmalarga {k} kerak, bor {b} — {k - b} ta yetmaydi")
    return out


def _but_parse_line(text):
    """'karkas 90 10' -> ('karkas 90', 10) yoki None."""
    parts = text.replace(",", " ").split()
    if len(parts) < 2 or not parts[-1].lstrip("-").isdigit():
        return None
    return but_norm(" ".join(parts[:-1])), int(parts[-1])


async def butkirim(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not (is_owner(update) or can_kirim(update)):
        await deny_access(update)
        return
    text = (update.message.text or "").strip()
    lines = text.split("\n")
    first = lines[0].split(None, 1)
    items = ([first[1]] if len(first) > 1 else []) + [l for l in lines[1:] if l.strip()]
    if not items:
        conn = get_conn()
        names = sorted(butlovchi_known_names(conn.cursor()))
        conn.close()
        await update.message.reply_text(
            "🔩 Furnitura kirim.\nFoydalanish: /butkirim <nomi> <soni>\nMisol: /butkirim karkas 90 10\n\n"
            "Bir nechtasini birdan:\n/butkirim\npoddon 90 10\nkarkas 90 10\nmexanizm 10\n\n"
            "Nomlar: " + (", ".join(names) or "yo'q")
        )
        return
    conn = get_conn()
    cur = conn.cursor()
    known = butlovchi_known_names(cur)
    user = update.effective_user
    user_name = user.full_name if user else "noma'lum"
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    out, bad = [], []
    for ln in items:
        p = _but_parse_line(ln)
        if p is None or p[1] <= 0:
            bad.append(f"❓ tushunilmadi: {ln}")
            continue
        nomi, soni = p
        if nomi not in known:
            bad.append(f"❓ '{nomi}' degan furnitura yo'q.")
            continue
        fur_ensure(cur, nomi)
        cur.execute(
            "INSERT INTO butlovchi (nomi, soni) VALUES (?, ?) "
            "ON CONFLICT(nomi) DO UPDATE SET soni = soni + excluded.soni",
            (nomi, soni),
        )
        cur.execute(
            "INSERT INTO butlovchi_harakat (nomi, soni, turi, guruh_id, user_name, created_at) "
            "VALUES (?, ?, 'kirim', NULL, ?, ?)",
            (nomi, soni, user_name, now),
        )
        cur.execute("SELECT soni FROM butlovchi WHERE nomi = ?", (nomi,))
        out.append(f"• {nomi}: +{soni} → {cur.fetchone()[0]} ta")
    conn.commit()
    conn.close()
    msg = []
    if out:
        msg += ["📥 Furnitura kirim qilindi:"] + out
    if bad:
        msg += [""] + bad + ["Bor nomlar: " + ", ".join(sorted(known))]
    await update.message.reply_text("\n".join(msg))


async def buttuzatish(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    p = _but_parse_line(" ".join(context.args or []))
    if p is None or p[1] < 0:
        await update.message.reply_text(
            "Furnitura sonini aniq qilib qo'yadi (sanoqdan keyin).\n"
            "Foydalanish: /buttuzatish <nomi> <haqiqiy soni>\nMisol: /buttuzatish karkas 90 7"
        )
        return
    nomi, soni = p
    conn = get_conn()
    cur = conn.cursor()
    if nomi not in butlovchi_known_names(cur):
        conn.close()
        await update.message.reply_text(f"'{nomi}' degan furnitura yo'q.")
        return
    old = butlovchi_stock(cur).get(nomi, 0)
    fur_ensure(cur, nomi)
    cur.execute(
        "INSERT INTO butlovchi (nomi, soni) VALUES (?, ?) ON CONFLICT(nomi) DO UPDATE SET soni = excluded.soni",
        (nomi, soni),
    )
    user = update.effective_user
    cur.execute(
        "INSERT INTO butlovchi_harakat (nomi, soni, turi, guruh_id, user_name, created_at) "
        "VALUES (?, ?, 'tuzatish', NULL, ?, ?)",
        (nomi, soni - old, user.full_name if user else "", datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")),
    )
    conn.commit()
    conn.close()
    await update.message.reply_text(f"✏️ {nomi}: {old} → {soni} ta.")


async def butqoida(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    args = context.args or []
    conn = get_conn()
    cur = conn.cursor()
    if not args:
        rules = butlovchi_rules(cur)
        conn.close()
        lines = ["🔩 Qaysi mahsulotga qanday furnitura ketadi:"]
        for (model, item), per in sorted(rules.items()):
            who = f"{model} {item}" if model else f"{item} (hamma modellar)"
            lines.append(f"• {who}: " + ", ".join(f"{n} {m}" for n, m in sorted(per.items())))
        lines += [
            "",
            "Qo'shish/o'zgartirish: /butqoida <detal> <furnitura nomi> <soni>",
            "Misol: /butqoida shkaf truba 1",
            "Faqat bitta model uchun: /butqoida laura/shkaf truba 2",
            "O'chirish: /butqoida shkaf truba 0",
        ]
        await update.message.reply_text("\n".join(lines))
        return
    if len(args) < 3 or not args[-1].isdigit():
        conn.close()
        await update.message.reply_text("Misol: /butqoida shkaf truba 1")
        return
    target = args[0].lower()
    model, item = (target.split("/", 1) if "/" in target else ("", target))
    nomi = but_norm(" ".join(args[1:-1]))
    soni = int(args[-1])
    cur.execute("SELECT 1 FROM products WHERE item = ? AND (? = '' OR model = ?) LIMIT 1", (item, model, model))
    if cur.fetchone() is None:
        conn.close()
        await update.message.reply_text(f"'{target}' degan detal topilmadi.")
        return
    if soni == 0:
        cur.execute("DELETE FROM butlovchi_qoida WHERE model = ? AND item = ? AND butlovchi = ?", (model, item, nomi))
        msg = f"🗑 {target}: {nomi} olib tashlandi."
    else:
        cur.execute(
            "INSERT INTO butlovchi_qoida (model, item, butlovchi, miqdor) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(model, item, butlovchi) DO UPDATE SET miqdor = excluded.miqdor",
            (model, item, nomi, soni),
        )
        msg = (f"✅ {target}: {nomi} {soni} ta.\n"
               f"Nazorat {nomi} birinchi marta kirim qilingandan keyin boshlanadi: /butkirim {nomi} <soni>")
    conn.commit()
    conn.close()
    await update.message.reply_text(msg)


async def butqoldiq(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not (is_owner(update) or can_kirim(update)):
        await deny_access(update)
        return
    conn = get_conn()
    cur = conn.cursor()
    stock = butlovchi_stock(cur)
    names = sorted(butlovchi_known_names(cur))
    need = butlovchi_pending_need(cur)
    since = (datetime.now(TASHKENT_TZ) - timedelta(days=30)).isoformat(timespec="seconds")
    cur.execute(
        "SELECT nomi, SUM(CASE WHEN turi = 'sarf' THEN soni WHEN turi = 'qaytdi' THEN -soni ELSE 0 END) "
        "FROM butlovchi_harakat WHERE created_at >= ? GROUP BY nomi",
        (since,),
    )
    sarf30 = dict(cur.fetchall())
    month = datetime.now(TASHKENT_TZ).strftime("%Y-%m")
    cur.execute(
        "SELECT nomi, SUM(CASE WHEN turi = 'sarf' THEN soni WHEN turi = 'qaytdi' THEN -soni ELSE 0 END) "
        "FROM butlovchi_harakat WHERE substr(created_at, 1, 7) = ? GROUP BY nomi",
        (month,),
    )
    sarf_oy = dict(cur.fetchall())
    rules = butlovchi_rules(cur)
    cur.execute("SELECT item, COALESCE(SUM(quantity),0) FROM products GROUP BY item")
    tayyor = dict(cur.fetchall())
    conn.close()

    lines = ["🔩 Furnituralar qoldig'i:"]
    for n in names:
        if n not in stock:
            lines.append(f"• {n}: hali kirim qilinmagan (nazorat yo'q)")
            continue
        b, k = stock[n], need.get(n, 0)
        row = f"• {n}: {b} ta"
        if k:
            row += f" | buyurtmalarga {k} kerak → {'yetadi' if b >= k else f'⚠️ {k - b} ta yetmaydi'}"
        lines.append(row)
        s30, so = sarf30.get(n, 0), sarf_oy.get(n, 0)
        if s30 or so:
            extra = f"   bu oy {so} ta ketdi, 30 kunda {s30} ta"
            if s30 > 0:
                extra += f" → taxminan {int(b / (s30 / 30))} kunga yetadi"
            lines.append(extra)

    # Nechta mahsulot to'liq chiqa oladi (faqat umumiy qoidalar bo'yicha)
    cap_lines = []
    for (model, item), per in sorted(rules.items()):
        if model:
            continue
        tracked = {n: m for n, m in per.items() if n in stock and m}
        if not tracked:
            continue
        limit = min(stock[n] // m for n, m in tracked.items())
        bottleneck = min(tracked, key=lambda n: stock[n] // tracked[n])
        have = tayyor.get(item, 0)
        untracked = sorted(n for n, m in per.items() if m and n not in stock)
        cap_lines.append(
            f"• {item}: omborda {have} ta, furnitura {limit} tasiga yetadi"
            + (f" (kam: {bottleneck})" if limit < have else "")
            + (f"\n   ({', '.join(untracked)} hali kirim qilinmagan — hisobga olinmadi)" if untracked else "")
        )
    if cap_lines:
        lines += ["", "📦 Nechta to'liq chiqa oladi:"] + cap_lines
        lines.append("(mexanizm kabi umumiy narsa bir nechta detalga ketsa, har biri alohida hisoblangan)")
    lines += ["", "Kirim: /butkirim <nomi> <soni>   Tarix: /buttarix"]
    await update.message.reply_text("\n".join(lines))


async def buttarix(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not (is_owner(update) or can_kirim(update)):
        await deny_access(update)
        return
    nomi = but_norm(" ".join(context.args or []))
    conn = get_conn()
    cur = conn.cursor()
    if nomi:
        cur.execute(
            "SELECT nomi, soni, turi, guruh_id, user_name, created_at FROM butlovchi_harakat "
            "WHERE nomi = ? ORDER BY id DESC LIMIT 25", (nomi,))
    else:
        cur.execute(
            "SELECT nomi, soni, turi, guruh_id, user_name, created_at FROM butlovchi_harakat ORDER BY id DESC LIMIT 25")
    rows = cur.fetchall()
    conn.close()
    if not rows:
        await update.message.reply_text("Hali harakat yo'q.")
        return
    icon = {"kirim": "📥 +", "sarf": "📤 -", "qaytdi": "↩️ +", "tuzatish": "✏️ "}
    lines = ["🔩 Furnitura harakati (oxirgi 25):"]
    for n, s, t, g, u, ca in rows:
        sign = icon.get(t, t)
        if t == "tuzatish" and s > 0:
            sign += "+"
        lines.append(f"{ca[:16].replace('T', ' ')} {sign}{s} {n}" + (f" (№{g})" if g else "") + (f" — {u}" if u else ""))
    await update.message.reply_text("\n".join(lines))


# ---------------------------------------------------------------------------
# 🔩 FURNITURALAR menyusi (ega va ruxsat berilgan ishchilar, standart: Nodir)
# ---------------------------------------------------------------------------

FUR_ITEM_LABEL = {"krovat": "🛏 Krovat", "krovat110": "🛏 Krovat 110", "shkaf": "🚪 Shkaf",
                  "shkaf4eshik": "🚪 Shkaf 4 eshik", "kamod": "🗄 Kamod", "parta": "📚 Parta", "tumba": "🗃 Tumba"}
FUR_ALERTS = []  # (matn) - har daqiqada egaga va ruxsatli ishchilarga yuboriladi


def fur_allowed_names():
    try:
        return [n.lower() for n in json.loads(get_setting("furnitura_ruxsat") or '["nodir"]')]
    except Exception:
        return ["nodir"]


def can_furnitura(update) -> bool:
    if is_owner(update):
        return True
    w = get_linked_worker(update)
    return bool(w) and w.lower() in fur_allowed_names()


def fur_recipient_ids():
    ids = [OWNER_ID] if OWNER_ID else []
    names = fur_allowed_names()
    if names:
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            f"SELECT telegram_id FROM worker_accounts WHERE LOWER(worker_name) IN ({','.join('?' for _ in names)})",
            names,
        )
        ids += [r[0] for r in cur.fetchall() if r[0] != OWNER_ID]
        conn.close()
    return ids


def fur_min(cur, nomi):
    cur.execute("SELECT min_soni FROM butlovchi WHERE nomi = ?", (nomi,))
    r = cur.fetchone()
    if r and r[0] is not None:
        return r[0]
    cur.execute("SELECT value FROM settings WHERE key = ?", (f"furmin:{nomi}",))
    r = cur.fetchone()
    if r and str(r[0]).isdigit():
        return int(r[0])
    return 30 if "ruchka" in nomi else 10


def fur_ensure(cur, nomi):
    """Furnitura qatori yo'q bo'lsa - to'g'ri chegara bilan yaratadi (soni keyingi buyruqda yoziladi)."""
    cur.execute("SELECT 1 FROM butlovchi WHERE nomi = ?", (nomi,))
    if cur.fetchone() is None:
        cur.execute("INSERT INTO butlovchi (nomi, soni, min_soni) VALUES (?, 0, ?)", (nomi, fur_min(cur, nomi)))


def fur_low_lines(cur):
    cur.execute("SELECT nomi, soni, COALESCE(min_soni, 10) FROM butlovchi ORDER BY nomi")
    out = []
    for n, s, m in cur.fetchall():
        if s <= 0:
            out.append(f"• {n}: TUGADI (0)")
        elif s <= m:
            out.append(f"• {n}: {s} ta qoldi (chegara {m})")
    return out


def fur_check_alert(cur, nomi, old, new):
    """Sarfdan keyin chegaraga yetgan/undan pastga tushgan bo'lsa ogohlantirish navbatga qo'yiladi."""
    m = fur_min(cur, nomi)
    if new < old and new <= m:
        if new <= 0:
            FUR_ALERTS.append(f"⛔ Furnitura tugadi: {nomi} — 0 ta. Kirim qilish kerak!")
        elif new == m:
            FUR_ALERTS.append(f"⚠️ Furnitura: {nomi} — {new} ta qoldi. Kirim qilish kerak.")
        else:
            FUR_ALERTS.append(f"⚠️ Furnitura kam qoldi: {nomi} — {new} ta (chegara {m}). Kirim qilish kerak.")


async def job_fur_alert_flush(context):
    if not FUR_ALERTS:
        return
    text = "\n".join(dict.fromkeys(FUR_ALERTS))
    FUR_ALERTS.clear()
    for cid in fur_recipient_ids():
        try:
            await context.bot.send_message(cid, text + "\n\n🔩 Furnituralar tugmasidan kirim qilasiz.")
        except Exception as e:
            logger.warning("furnitura ogohlantirish yuborilmadi %s: %s", cid, e)


async def job_fur_eslatma(context):
    """Har kuni ertalab: kam qolgan furnituralar (kirim qilinmaguncha)."""
    conn = get_conn()
    low = fur_low_lines(conn.cursor())
    conn.close()
    if not low:
        return
    for cid in fur_recipient_ids():
        try:
            await context.bot.send_message(
                cid, "🔩 Kam qolgan furnituralar:\n" + "\n".join(low) + "\n\nKelgan bo'lsa: 🔩 Furnituralar → ➕ Keldi"
            )
        except Exception as e:
            logger.warning("furnitura eslatma yuborilmadi %s: %s", cid, e)


def fur_items(cur):
    """Furniturasi bor detallar (umumiy qoidalar bo'yicha)."""
    cur.execute("SELECT DISTINCT item FROM butlovchi_qoida WHERE model = '' ORDER BY item")
    order = list(FUR_ITEM_LABEL)
    return sorted((r[0] for r in cur.fetchall()), key=lambda i: (order.index(i) if i in order else 99, i))


def fur_home_view():
    conn = get_conn()
    cur = conn.cursor()
    items = fur_items(cur)
    low = fur_low_lines(cur)
    conn.close()
    rows = [[InlineKeyboardButton(f"{FUR_ITEM_LABEL.get(i, i)} uchun", callback_data=f"fur:g:{i}")] for i in items]
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT model FROM butlovchi_qoida WHERE model != '' ORDER BY model")
    models = [r[0] for r in cur.fetchall()]
    conn.close()
    mrow = []
    for m in models:
        mrow.append(InlineKeyboardButton(f"🏷 {m.capitalize()}", callback_data=f"fur:g:@{m}"))
        if len(mrow) == 3:
            rows.append(mrow)
            mrow = []
    if mrow:
        rows.append(mrow)
    rows.append([InlineKeyboardButton("📊 Hammasining qoldig'i", callback_data="fur:all")])
    rows.append([InlineKeyboardButton("➕ Yangi furnitura qo'shish", callback_data="fur:new")])
    text = "🔩 Furnituralar — qaysi mahsulot uchun?"
    if low:
        text += "\n\n⚠️ Kam qolgan:\n" + "\n".join(low)
    return text, InlineKeyboardMarkup(rows)


def fur_model_view(model):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT butlovchi, item, miqdor FROM butlovchi_qoida WHERE model = ? ORDER BY butlovchi, item", (model,))
    per = {}
    for n, it, m in cur.fetchall():
        per.setdefault(n, []).append(f"{it} {m}")
    cur.execute("SELECT nomi, soni, COALESCE(min_soni, 10) FROM butlovchi")
    st = {n: (s, mn) for n, s, mn in cur.fetchall()}
    conn.close()
    lines = [f"🏷 {model.capitalize()} furniturasi (1 donasiga):"]
    rows = []
    for n, parts in per.items():
        lines.append(f"• {n}: " + ", ".join(parts))
        if n in st:
            s, mn = st[n]
            mark = " ⛔" if s <= 0 else (" ⚠️" if s <= mn else "")
            label = f"{n} — {s} ta{mark}"
        else:
            label = f"{n} — kiritilmagan"
        rows.append([InlineKeyboardButton(label, callback_data=f"fur:n:@{model}:{n}"[:64])])
    rows.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="fur:home")])
    lines.append("\nSonini o'zgartirish uchun bosing.")
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def fur_group_view(item):
    if item.startswith("@"):
        return fur_model_view(item[1:])
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT butlovchi, miqdor FROM butlovchi_qoida WHERE model = '' AND item = ? ORDER BY butlovchi", (item,))
    per = cur.fetchall()
    cur.execute("SELECT nomi, soni, COALESCE(min_soni, 10) FROM butlovchi")
    st = {n: (s, m) for n, s, m in cur.fetchall()}
    conn.close()
    rows = []
    for n, m in per:
        if n in st:
            s, mn = st[n]
            mark = " ⛔" if s <= 0 else (" ⚠️" if s <= mn else "")
            label = f"{n} — {s} ta{mark}"
        else:
            label = f"{n} — kiritilmagan"
        rows.append([InlineKeyboardButton(label, callback_data=f"fur:n:{item}:{n}"[:64])])
    rows.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="fur:home")])
    text = f"{FUR_ITEM_LABEL.get(item, item)} uchun furnituralar (1 donasiga):\n" + "\n".join(
        f"• {n} — {m} ta" for n, m in per
    ) + "\n\nSonini o'zgartirish uchun bosing."
    return text, InlineKeyboardMarkup(rows)


def fur_name_view(item, nomi):
    conn = get_conn()
    cur = conn.cursor()
    st = butlovchi_stock(cur)
    mn = fur_min(cur, nomi)
    conn.close()
    holat = f"hozir {st[nomi]} ta" if nomi in st else "hali kiritilmagan"
    rows = [
        [InlineKeyboardButton("➕ Keldi (qo'shish)", callback_data=f"fur:k:{item}:{nomi}"[:64])],
        [InlineKeyboardButton("✏️ Sanadim (aniq son)", callback_data=f"fur:s:{item}:{nomi}"[:64])],
        [InlineKeyboardButton(f"⚙️ Ogohlantirish chegarasi: {mn}", callback_data=f"fur:m:{item}:{nomi}"[:64])],
        [InlineKeyboardButton("⬅️ Orqaga", callback_data=f"fur:g:{item}")],
    ]
    return f"🔩 {nomi} — {holat}", InlineKeyboardMarkup(rows)


async def furyukla(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Jadvaldan: 'nomi | model | shkaf 3, kamod 4 | ombordagi soni | chegara' qatorlari."""
    if not is_owner(update):
        await deny_access(update)
        return
    lines = [l.strip() for l in (update.message.text or "").split("\n")[1:] if l.strip()]
    if not lines:
        await update.message.reply_text(
            "Ruchka jadvalidagi yashil katak matnini shu yerga yuboring.\n"
            "Qator ko'rinishi: laura ruchka | laura | shkaf 3, kamod 4 | 120 | 30"
        )
        return
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item FROM products")
    prod = {}
    for m, it in cur.fetchall():
        prod.setdefault(m, set()).add(it)
    user = update.effective_user
    uname = user.full_name if user else ""
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    ok, warn = [], []
    for ln in lines:
        parts = [p.strip() for p in ln.split("|")]
        if len(parts) != 5:
            warn.append(f"❓ tushunilmadi: {ln}")
            continue
        nomi, model, items_txt, ombor_txt, min_txt = parts
        nomi, model = but_norm(nomi), model.lower().strip()
        if model not in prod:
            warn.append(f"❓ '{model}' degan model yo'q: {ln}")
            continue
        pairs = []
        for chunk in [c.strip() for c in items_txt.split(",") if c.strip()]:
            w = chunk.split()
            if len(w) < 2 or not w[-1].isdigit():
                warn.append(f"❓ {nomi}: '{chunk}' tushunilmadi")
                continue
            it, n = " ".join(w[:-1]).lower(), int(w[-1])
            targets = [it] if it in prod[model] else sorted(x for x in prod[model] if x.startswith(it + " "))
            if not targets:
                warn.append(f"⚠️ {model}da '{it}' yo'q — o'tkazib yuborildi")
                continue
            pairs += [(t, n) for t in targets]
        if not pairs:
            continue
        cur.execute("DELETE FROM butlovchi_qoida WHERE butlovchi = ? AND model = ?", (nomi, model))
        for it, n in pairs:
            cur.execute(
                "INSERT OR REPLACE INTO butlovchi_qoida (model, item, butlovchi, miqdor) VALUES (?, ?, ?, ?)",
                (model, it, nomi, n),
            )
        mn = int(min_txt) if min_txt.isdigit() else 30
        cur.execute("UPDATE butlovchi SET min_soni = ? WHERE nomi = ?", (mn, nomi))
        if cur.rowcount == 0:
            cur.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (f"furmin:{nomi}", str(mn)))
        ombor = int(ombor_txt) if ombor_txt.isdigit() else 0
        stock_note = "ombor kiritilmagan"
        if ombor > 0:
            old = butlovchi_stock(cur).get(nomi, 0)
            fur_ensure(cur, nomi)
            cur.execute("UPDATE butlovchi SET soni = ? WHERE nomi = ?", (ombor, nomi))
            cur.execute(
                "INSERT INTO butlovchi_harakat (nomi, soni, turi, guruh_id, user_name, created_at) "
                "VALUES (?, ?, 'tuzatish', NULL, ?, ?)",
                (nomi, ombor - old, uname, now),
            )
            stock_note = f"omborda {ombor} ta"
        elif nomi in butlovchi_stock(cur):
            stock_note = f"omborda {butlovchi_stock(cur)[nomi]} ta (o'zgarmadi)"
        ok.append(f"✅ {nomi}: " + ", ".join(f"{it} {n}" for it, n in pairs) + f" | {stock_note} | chegara {mn}")
    conn.commit()
    conn.close()
    msg = ["🔩 Furnitura jadvali yuklandi:"] + ok if ok else ["Hech narsa yuklanmadi."]
    if warn:
        msg += [""] + warn
    if any("ombor kiritilmagan" in x for x in ok):
        msg += ["", "ℹ️ Ombordagi soni kiritilmaganlar hali nazorat qilinmaydi (sotuv to'xtamaydi).",
                "Sonini 🔩 Furnituralar → 🏷 model → ✏️ Sanadim orqali kiritasiz."]
    await update.message.reply_text("\n".join(msg))


async def furnitura_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_furnitura(update):
        await deny_access(update)
        return
    context.user_data["awaiting"] = None
    text, kb = fur_home_view()
    await update.message.reply_text(text, reply_markup=kb)


async def fur_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not can_furnitura(update):
        await query.answer("Bu sizga ruxsat etilmagan.", show_alert=True)
        return
    await query.answer()
    parts = query.data.split(":", 3)
    action = parts[1]
    if action == "home":
        context.user_data["awaiting"] = None
        text, kb = fur_home_view()
        await query.edit_message_text(text, reply_markup=kb)
        return
    if action == "all":
        conn = get_conn()
        cur = conn.cursor()
        st = butlovchi_stock(cur)
        need = butlovchi_pending_need(cur)
        cur.execute("SELECT nomi, COALESCE(min_soni, 10) FROM butlovchi")
        mins = dict(cur.fetchall())
        names = sorted(butlovchi_known_names(cur))
        conn.close()
        lines = ["📊 Furnituralar qoldig'i:"]
        for n in names:
            if n not in st:
                lines.append(f"• {n}: kiritilmagan")
                continue
            s = st[n]
            mark = " ⛔" if s <= 0 else (" ⚠️" if s <= mins.get(n, 10) else "")
            row = f"• {n}: {s} ta{mark}"
            if need.get(n):
                row += f" (buyurtmalarga {need[n]} kerak)"
            lines.append(row)
        lines.append("\nBatafsil statistika: /butqoldiq")
        await query.edit_message_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(
            [[InlineKeyboardButton("⬅️ Orqaga", callback_data="fur:home")]]))
        return
    if action == "g":
        context.user_data["awaiting"] = None
        text, kb = fur_group_view(parts[2])
        await query.edit_message_text(text, reply_markup=kb)
        return
    if action == "n":
        context.user_data["awaiting"] = None
        text, kb = fur_name_view(parts[2], parts[3])
        await query.edit_message_text(text, reply_markup=kb)
        return
    if action in ("k", "s", "m"):
        item, nomi = parts[2], parts[3]
        context.user_data["awaiting"] = {"k": "fur_kirim", "s": "fur_sanoq", "m": "fur_min"}[action]
        context.user_data["fur_item"] = item
        context.user_data["fur_nomi"] = nomi
        savol = {
            "k": f"➕ {nomi} — nechta keldi? Sonini yozing (masalan 10).",
            "s": f"✏️ {nomi} — omborda hozir aniq nechta bor? Sonini yozing.",
            "m": f"⚙️ {nomi} — nechta qolganda ogohlantirsin? Sonini yozing (masalan 10).",
        }[action]
        await query.edit_message_text(savol)
        return
    if action == "new":
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT item FROM products")
        items = {r[0] for r in cur.fetchall()}
        conn.close()
        order = [i for i in FUR_ITEM_LABEL if i in items] + sorted(i for i in items if i not in FUR_ITEM_LABEL and " " not in i)
        rows, row = [], []
        for i in order:
            row.append(InlineKeyboardButton(FUR_ITEM_LABEL.get(i, i), callback_data=f"fur:ni:{i}"))
            if len(row) == 2:
                rows.append(row)
                row = []
        if row:
            rows.append(row)
        rows.append([InlineKeyboardButton("⬅️ Orqaga", callback_data="fur:home")])
        await query.edit_message_text("➕ Yangi furnitura — qaysi mahsulot uchun?", reply_markup=InlineKeyboardMarkup(rows))
        return
    if action == "ni":
        context.user_data["awaiting"] = "fur_newname"
        context.user_data["fur_item"] = parts[2]
        await query.edit_message_text(
            f"➕ {FUR_ITEM_LABEL.get(parts[2], parts[2])} uchun furnitura nomini yozing.\nMasalan: truba, oyna, ruchka"
        )
        return


async def fur_text(update, context, awaiting, text):
    item = context.user_data.get("fur_item")
    nomi = context.user_data.get("fur_nomi")
    t = text.strip()
    if awaiting == "fur_newname":
        nm = but_norm(t)
        if not nm or len(nm) > 30 or ":" in nm:
            await update.message.reply_text("Nomni qisqa yozing (masalan: truba).")
            return
        context.user_data["fur_nomi"] = nm
        context.user_data["awaiting"] = "fur_newqty"
        await update.message.reply_text(f"🔩 {nm} — bitta {item}ga nechta ketadi? Sonini yozing (masalan 1).")
        return
    if not t.isdigit():
        await update.message.reply_text("Faqat son yozing, masalan 10.")
        return
    n = int(t)
    conn = get_conn()
    cur = conn.cursor()
    user = update.effective_user
    uname = user.full_name if user else ""
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    if awaiting == "fur_newqty":
        if n <= 0:
            conn.close()
            await update.message.reply_text("Kamida 1 yozing.")
            return
        cur.execute(
            "INSERT INTO butlovchi_qoida (model, item, butlovchi, miqdor) VALUES ('', ?, ?, ?) "
            "ON CONFLICT(model, item, butlovchi) DO UPDATE SET miqdor = excluded.miqdor",
            (item, nomi, n),
        )
        msg = (f"✅ {FUR_ITEM_LABEL.get(item, item)} uchun yangi furnitura: {nomi} — {n} ta.\n"
               "Endi omborda nechta borligini kiriting (✏️ Sanadim).")
    elif awaiting == "fur_min":
        cur.execute("UPDATE butlovchi SET min_soni = ? WHERE nomi = ?", (n, nomi))
        if cur.rowcount == 0:  # hali kirim qilinmagan - nazoratni boshlamasdan chegarani eslab qolamiz
            cur.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (f"furmin:{nomi}", str(n)))
        msg = f"⚙️ {nomi}: {n} ta qolganda ogohlantiradi."
    else:
        old = butlovchi_stock(cur).get(nomi, 0)
        new = old + n if awaiting == "fur_kirim" else n
        fur_ensure(cur, nomi)
        cur.execute(
            "INSERT INTO butlovchi (nomi, soni) VALUES (?, ?) ON CONFLICT(nomi) DO UPDATE SET soni = excluded.soni",
            (nomi, new),
        )
        cur.execute(
            "INSERT INTO butlovchi_harakat (nomi, soni, turi, guruh_id, user_name, created_at) VALUES (?, ?, ?, NULL, ?, ?)",
            (nomi, n if awaiting == "fur_kirim" else new - old, "kirim" if awaiting == "fur_kirim" else "tuzatish", uname, now),
        )
        msg = (f"✅ {nomi}: {old} + {n} = {new} ta." if awaiting == "fur_kirim" else f"✅ {nomi}: {old} → {new} ta.")
    conn.commit()
    conn.close()
    context.user_data["awaiting"] = None
    gtext, kb = fur_group_view(item)
    await update.message.reply_text(msg + "\n\n" + gtext, reply_markup=kb)


def chiqdi_group_core(guruh_id: int, user) -> str:
    """Buyurtma mebelini ombordan ayiradi (pul yozmaydi) va 'yo'lda' deb belgilaydi."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, model, item, amount, mod_type FROM orders "
        "WHERE guruh_id = ? AND status = 'kutilmoqda' AND chiqdi_at IS NULL",
        (guruh_id,),
    )
    rows = cur.fetchall()
    if not rows:
        cur.execute("SELECT status FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
        st = cur.fetchone()
        conn.close()
        if st is None:
            return f"№{guruh_id} buyurtma topilmadi."
        if st[0] != "kutilmoqda":
            return f"№{guruh_id} allaqachon '{st[0]}' holatida."
        return f"№{guruh_id} allaqachon ombordan chiqqan (🚚 yo'lda)."
    short = butlovchi_shortage(cur, rows)
    if short:
        conn.close()
        return butlovchi_block_text(guruh_id, short)
    user_name = user.full_name if user else "noma'lum"
    user_id = user.id if user else None
    now = datetime.now().isoformat(timespec="seconds")

    excluded_by_model = {}
    for _, model, item, amount, mod_type in rows:
        if mod_type == "-" and item is not None:
            excluded_by_model.setdefault(model, set()).add(item)
    for extra_model, extra_items in upgrade_auto_exclusions(
        [(model, item, amount, mod_type) for _, model, item, amount, mod_type in rows]
    ).items():
        excluded_by_model.setdefault(extra_model, set()).update(extra_items)

    but_lines = butlovchi_consume(cur, guruh_id, rows, user_name)
    lines_out = []
    for oid, model, item, amount, mod_type in rows:
        excluded_items = excluded_by_model.get(model, set()) if item is None else None
        result_lines, _, _ = fulfill_single_order(
            cur, oid, model, item, amount, mod_type, None, user_name, user_id, now, excluded_items
        )
        lines_out.extend(result_lines)
    ids = [r[0] for r in rows]
    cur.execute(
        f"UPDATE orders SET chiqdi_at = ? WHERE id IN ({','.join('?' for _ in ids)})",
        [datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")] + ids,
    )
    cur.execute("SELECT tashqi_raqam FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
    tr = cur.fetchone()
    conn.commit()
    conn.close()
    return (
        f"📦 {order_label(guruh_id, tr[0] if tr else None)} ombordan chiqdi ({user_name}).\n"
        "Zaxiradan ayrildi:\n" + "\n".join(lines_out)
        + ("\n🔩 Furnitura:\n" + "\n".join(but_lines) if but_lines else "")
        + "\n\n🚚 Endi 'yo'lda'. O'rnatilgach ustanovchi '✅ topshirildi' ni bosadi - "
        "ombordan qayta ayrilmaydi, faqat ishchi puli va to'lov yoziladi."
    )


def order_is_shipped(guruh_id) -> bool:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT 1 FROM orders WHERE guruh_id = ? AND status = 'kutilmoqda' AND chiqdi_at IS NOT NULL LIMIT 1",
        (guruh_id,),
    )
    r = cur.fetchone()
    conn.close()
    return bool(r)


async def shipped_guard(update, context, cmd) -> bool:
    """Yo'ldagi buyurtmani o'zgartirishdan oldin to'xtatadi. True - to'xtatildi."""
    if context.user_data.pop("_bq_replay", False):
        return False
    args = context.args or []
    if not args or not args[0].isdigit():
        return False
    gid = int(args[0])
    if not order_is_shipped(gid):
        return False
    context.user_data["bq_pending"] = (cmd, list(args))
    await update.message.reply_text(
        f"⚠️ {sanoq_order_label(gid)} hozir yo'lda (ombordan chiqqan).\n"
        "O'zgartirishdan oldin omborga qaytarish kerak, aks holda ombordan ikki marta ayriladi.",
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("↩️ Omborga qaytar va davom et", callback_data="bq:ok"),
            InlineKeyboardButton("❌ Bekor", callback_data="bq:no"),
        ]]),
    )
    return True


class _ReplayUpdate:
    """Tugma bosilgandan keyin buyruqni qayta bajarish uchun (javob shu chatga yoziladi)."""
    def __init__(self, upd):
        self.effective_user = upd.effective_user
        self.effective_chat = upd.effective_chat
        self.message = upd.callback_query.message
        self.effective_message = self.message
        self.callback_query = None


async def pc_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Topshirishda katta farq ogohlantirishi: yozaver / bekor."""
    query = update.callback_query
    if not is_member(update):
        await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return
    await query.answer()
    pending = context.user_data.get("pending_payment")
    if not pending or "received" not in pending:
        await query.edit_message_text("Bu so'rov eskirgan. Buyurtmani qaytadan '✅ topshirildi' qiling.")
        return
    context.user_data["pending_payment"] = None
    if query.data == "pc:no":
        await query.edit_message_text(
            "❌ Yozilmadi. Buyurtma hali topshirilmagan holatda turibdi.\n"
            "Narx yoki tarkibni tekshirib, keyin qaytadan '✅ topshirildi' bosing."
        )
        return
    result_text = await finalize_payment(
        update.effective_user,
        pending["guruh_id"],
        pending["worker"],
        pending["customer"],
        pending["expected_value"],
        pending["received"],
        cash=pending["cash"],
        bot=context.bot,
    )
    await query.edit_message_text(result_text)
    await ask_chala_question(query.message, pending["guruh_id"])


# ---------------------------------------------------------------------------
# ⏳ CHALA QOLGAN BUYURTMALAR: topshirildi, lekin ishi tugamagan (oyna, truba, rostlash...)
# ---------------------------------------------------------------------------
def chala_question_markup(gid):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Ha, to'liq bitdi", callback_data=f"ch:full:{gid}")],
        [InlineKeyboardButton("🔧 Ish chala qoldi (oyna, truba, rostlash...)", callback_data=f"ch:part:{gid}")],
    ])


async def ask_chala_question(message, gid):
    try:
        await message.reply_text("❓ Buyurtma to'liq bitdimi?", reply_markup=chala_question_markup(gid))
    except Exception as e:
        logger.warning("Chala savoli yuborilmadi: %s", e)


def chala_rows():
    """[(guruh_id, label, customer, izoh, kunlar, worker, qolgan_pul$)] - bitmagan chala buyurtmalar."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT guruh_id, MAX(tashqi_raqam), MAX(customer), MAX(chala_izoh), MAX(chala_at) FROM orders "
        "WHERE chala_at IS NOT NULL AND chala_bitdi_at IS NULL GROUP BY guruh_id ORDER BY MAX(chala_at)"
    )
    rows = cur.fetchall()
    out = []
    now = datetime.now(TASHKENT_TZ)
    for gid, tashqi, cust, izoh, at in rows:
        try:
            t = datetime.fromisoformat(at)
            if t.tzinfo is None:
                t = t.replace(tzinfo=TASHKENT_TZ)
            days = (now - t).days
        except (TypeError, ValueError):
            days = 0
        cur.execute(
            "SELECT worker FROM work_log WHERE turi = 'yigish' AND order_id IN (SELECT id FROM orders WHERE guruh_id = ?) LIMIT 1",
            (gid,),
        )
        w = cur.fetchone()
        cur.execute("SELECT expected_value, received_amount FROM mijoz_tolovlar WHERE guruh_id = ?", (gid,))
        pay = cur.fetchone()
        qolgan = max((pay[0] - pay[1]) if pay else 0, 0)
        out.append((gid, order_label(gid, tashqi), cust, izoh, days, w[0] if w else None, qolgan))
    conn.close()
    return out


def chala_line(r):
    gid, label, cust, izoh, days, worker, qolgan = r
    warn = " ⚠️" if days >= 3 else ""
    return (f"{label} — 🔧 {izoh or '?'} ({days} kundan beri){warn}"
            + (f", 💵 {format_money(qolgan, 'usd')} olinmagan" if qolgan else "")
            + (f" · {worker}" if worker else ""))


async def chala_mark(context, user, gid, izoh, notify=True):
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    conn = get_conn()
    conn.execute(
        "UPDATE orders SET chala_izoh = ?, chala_at = ?, chala_bitdi_at = NULL WHERE guruh_id = ?",
        (izoh, now, gid),
    )
    conn.commit()
    cur = conn.cursor()
    cur.execute("SELECT MAX(tashqi_raqam), MAX(customer) FROM orders WHERE guruh_id = ?", (gid,))
    tashqi, cust = cur.fetchone()
    cur.execute("SELECT expected_value, received_amount FROM mijoz_tolovlar WHERE guruh_id = ?", (gid,))
    pay = cur.fetchone()
    conn.close()
    label = order_label(gid, tashqi)
    pay_txt = ""
    if pay:
        pay_txt = f"\n💵 Olindi: {format_money(pay[1], 'usd')} (narxi {format_money(pay[0], 'usd')}"
        pay_txt += f", qoldi {format_money(pay[0] - pay[1], 'usd')})" if pay[0] > pay[1] else ")"
    if notify and OWNER_ID is not None and user and user.id != OWNER_ID:
        try:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=f"⏳ {user.full_name} {label} ni CHALA topshirdi\n👤 {cust or ''}\n🔧 Qoldi: {izoh}{pay_txt}",
            )
        except Exception as e:
            logger.warning("Chala xabari egaga yuborilmadi: %s", e)
    return label, pay_txt


async def chala_finish(context, user, gid, extra_cash=None):
    """Chala buyurtmani bitdi deb yopadi; extra_cash=(valyuta, summa) bo'lsa qo'shimcha to'lov yoziladi."""
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT MAX(tashqi_raqam), MAX(customer), MAX(chala_izoh) FROM orders WHERE guruh_id = ?", (gid,))
    tashqi, cust, izoh = cur.fetchone()
    usd = 0
    if extra_cash:
        currency, amount = extra_cash
        usd = amount if currency == "usd" else int(round(amount / max(get_exchange_rate(), 1)))
        cur.execute("UPDATE mijoz_tolovlar SET received_amount = received_amount + ? WHERE guruh_id = ?", (usd, gid))
    cur.execute("UPDATE orders SET chala_bitdi_at = ? WHERE guruh_id = ?", (now, gid))
    cur.execute("SELECT expected_value, received_amount FROM mijoz_tolovlar WHERE guruh_id = ?", (gid,))
    pay = cur.fetchone()
    conn.commit()
    conn.close()
    worker = None
    if user and (OWNER_ID is None or user.id != OWNER_ID):
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT worker_name FROM worker_accounts WHERE telegram_id = ?", (user.id,))
        w = cur.fetchone()
        conn.close()
        worker = w[0] if w else None
    bal_txt = ""
    if extra_cash and worker:
        kassa_add_olindi(worker, extra_cash[0], extra_cash[1], gid)
        conn = get_conn()
        bal_txt = f"\n💰 Hozir {worker}da: {kassa_balance_text(kassa_balance(conn.cursor(), worker))}"
        conn.close()
    label = order_label(gid, tashqi)
    lines = [f"✅ {label} endi to'liq bitdi (🔧 {izoh or ''})"]
    if extra_cash:
        lines.append(f"💵 Qo'shimcha olindi: {fmt_cash(*extra_cash)}")
    if pay:
        q = pay[0] - pay[1]
        lines.append(f"🏪 {cust}: " + (f"bu buyurtmadan hali {format_money(q, 'usd')} olinmagan" if q > 0 else "bu buyurtma puli to'liq"))
    text = "\n".join(lines)
    if OWNER_ID is not None and user and user.id != OWNER_ID:
        try:
            await context.bot.send_message(chat_id=OWNER_ID, text=f"{user.full_name}: " + text + bal_txt)
        except Exception as e:
            logger.warning("Bitdi xabari egaga yuborilmadi: %s", e)
    return text + bal_txt


async def chala_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not (is_owner(update) or get_linked_worker(update)):
        await query.answer("Sizda bu amal uchun huquq yo'q.", show_alert=True)
        return
    await query.answer()
    _, action, gid = query.data.split(":", 2)
    gid = int(gid)
    if action == "full":
        await query.edit_message_text("✅ To'liq bitdi.")
        return
    if action == "part":
        context.user_data["awaiting"] = "chala_izoh"
        context.user_data["chala_gid"] = gid
        await query.edit_message_text(
            "🔧 Nima qoldi? Qisqa yozing.\nMasalan: kamod oynasi qo'yilmadi / shkafga truba / eshik rostlanmagan"
        )
        return
    if action == "ask":
        r = next((x for x in chala_rows() if x[0] == gid), None)
        if r is None:
            await query.message.reply_text("✅ Bu buyurtma allaqachon bitdi deb belgilangan.")
            return
        await query.message.reply_text(
            chala_line(r) + "\n\n💵 Qo'shimcha pul olindimi?",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("💵 Ha, summani yozaman", callback_data=f"ch:pay:{gid}")],
                [InlineKeyboardButton("🏪 Yo'q (pul yo'q yoki do'kon o'zi beradi)", callback_data=f"ch:nopay:{gid}")],
            ]),
        )
        return
    if action == "done":
        await query.edit_message_text(
            query.message.text + "\n\n💵 Qo'shimcha pul olindimi?",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("💵 Ha, summani yozaman", callback_data=f"ch:pay:{gid}")],
                [InlineKeyboardButton("🏪 Yo'q (pul yo'q yoki do'kon o'zi beradi)", callback_data=f"ch:nopay:{gid}")],
            ]),
        )
        return
    if action == "pay":
        context.user_data["awaiting"] = "chala_pul"
        context.user_data["chala_gid"] = gid
        await query.edit_message_text("💵 Qancha olindi? Masalan: 200  yoki  2500000som")
        return
    if action == "nopay":
        text = await chala_finish(context, update.effective_user, gid)
        await query.edit_message_text(text)
        return


async def chala_text(update, context, awaiting, text):
    gid = context.user_data.get("chala_gid")
    if not gid:
        context.user_data["awaiting"] = None
        return
    if awaiting == "chala_izoh":
        izoh = text.strip()[:200]
        if not izoh:
            await update.message.reply_text("Nima qolganini qisqa yozing.")
            return
        context.user_data["awaiting"] = None
        label, pay_txt = await chala_mark(context, update.effective_user, gid, izoh)
        await update.message.reply_text(
            f"⏳ {label} — CHALA deb belgilandi.\n🔧 Qoldi: {izoh}{pay_txt}\n\n"
            "Bitirganda: /chala → shu buyurtma → ✅ Endi bitdi"
        )
        return
    if awaiting == "chala_pul":
        parsed = parse_cash(text)
        if parsed is None or parsed[1] <= 0:
            await update.message.reply_text("Summani tushunmadim. Masalan: 200  yoki  2500000som")
            return
        context.user_data["awaiting"] = None
        await update.message.reply_text(await chala_finish(context, update.effective_user, gid, parsed))


async def chala_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/chala - bitmagan chala buyurtmalar. Ega: /chala <bot raqami> <izoh> - qo'lda chala qilish."""
    if not (is_owner(update) or get_linked_worker(update)):
        await deny_access(update)
        return
    args = context.args or []
    if args and args[0].isdigit() and is_owner(update):
        gid = int(args[0])
        izoh = " ".join(args[1:]).strip()
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("SELECT status FROM orders WHERE guruh_id = ? LIMIT 1", (gid,))
        r = cur.fetchone()
        conn.close()
        if not r:
            await update.message.reply_text(f"№{gid} topilmadi.")
            return
        if not izoh:
            await update.message.reply_text("Nima qolganini ham yozing: /chala 380 kamod oynasi qo'yilmadi")
            return
        label, pay_txt = await chala_mark(context, update.effective_user, gid, izoh, notify=False)
        await update.message.reply_text(f"⏳ {label} — CHALA deb belgilandi.\n🔧 Qoldi: {izoh}{pay_txt}")
        return
    rows = chala_rows()
    if not rows:
        await update.message.reply_text(
            "✅ Chala qolgan buyurtma yo'q."
            + ("\n\nQo'lda belgilash: /chala <bot raqami> <nima qoldi>" if is_owner(update) else "")
        )
        return
    await update.message.reply_text(f"⏳ Chala qolgan buyurtmalar: {len(rows)} ta")
    for r in rows:
        await update.message.reply_text(
            chala_line(r) + (f"\n👤 {r[2]}" if r[2] else ""),
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("✅ Endi bitdi", callback_data=f"ch:done:{r[0]}")]]),
        )


async def bq_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Bu faqat egasi uchun.", show_alert=True)
        return
    await query.answer()
    pending = context.user_data.pop("bq_pending", None)
    if query.data == "bq:no" or not pending:
        await query.edit_message_text("Bekor qilindi." if query.data == "bq:no" else "Bu so'rov eskirgan, buyruqni qayta yozing.")
        return
    cmd, args = pending
    gid = int(args[0])
    text = qaytdi_group_core(gid, update.effective_user)
    await query.edit_message_text(text)
    handlers = {"buyurtmaqoshish": buyurtmaqoshish, "buyurtmamodel": buyurtmamodel, "buyurtmatuzatish": buyurtmatuzatish}
    context.args = args
    context.user_data["_bq_replay"] = True
    await handlers[cmd](_ReplayUpdate(update), context)
    context.user_data.pop("_bq_replay", None)
    await query.message.reply_text(
        "✅ O'zgartirildi. Yana boshqa o'zgarish bo'lsa, buyruqni yozavering.\n"
        "Mebel jo'natilganda pastdagi tugmani bosing:",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("📦 Ombordan chiqdi", callback_data=f"chiqdi:{gid}")]]),
    )


def qaytdi_group_core(guruh_id: int, user) -> str:
    """'Ombordan chiqdi' ni bekor qiladi: mebelni omborga qaytaradi."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, model, item, amount, mod_type FROM orders "
        "WHERE guruh_id = ? AND status = 'kutilmoqda' AND chiqdi_at IS NOT NULL",
        (guruh_id,),
    )
    rows = cur.fetchall()
    if not rows:
        conn.close()
        return f"№{guruh_id} ombordan chiqqan (yo'ldagi) buyurtma emas - hech narsa o'zgarmadi."
    user_name = (user.full_name if user else "noma'lum") + " (omborga qaytdi)"
    user_id = user.id if user else None
    now = datetime.now().isoformat(timespec="seconds")
    restored = []
    for _, m, it, qty in _group_targets(cur, rows):
        key = normalize_product_name(f"{m} {it}")
        cur.execute("SELECT quantity FROM products WHERE name = ?", (key,))
        prow = cur.fetchone()
        if prow is None:
            continue
        cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (prow[0] + qty, key))
        cur.execute(
            "INSERT INTO transactions (product, change_type, amount, user_name, user_id, created_at) "
            "VALUES (?, 'kirim', ?, ?, ?, ?)",
            (key, qty, user_name, user_id, now),
        )
        restored.append(f"• {m} {it}: +{qty}")
    ids = [r[0] for r in rows]
    spinka_back = spinka_restore_orders(cur, ids)
    but_back = butlovchi_restore(cur, guruh_id, user_name)
    cur.execute(f"UPDATE orders SET chiqdi_at = NULL WHERE id IN ({','.join('?' for _ in ids)})", ids)
    conn.commit()
    conn.close()
    lines = [f"↩️ №{guruh_id} omborga qaytarildi, yana 'kutilmoqda'."]
    if restored:
        lines.append("Zaxiraga qaytdi:")
        lines.extend(restored)
    if spinka_back:
        lines.append("🔨 Spinkali son qaytarildi: " + ", ".join(f"{m} {i} +{a}" for m, i, a in spinka_back))
    if but_back:
        lines.append("🔩 Furnitura qaytdi: " + ", ".join(but_back))
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# SANOQ: 'Ombordan chiqdi' bosilganda 1-2 ta detal omborda haqiqatan qancha qolganini so'raydi
# ---------------------------------------------------------------------------
SANOQ_PER_ORDER = 2


def sanoq_pick(guruh_id):
    """Shu buyurtmada chiqqan detallardan eng uzoq tekshirilmagan 1-2 tasini tanlaydi -> [(model, item, qty)]."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT id, model, item, amount, mod_type FROM orders WHERE guruh_id = ?", (guruh_id,))
    rows = cur.fetchall()
    seen = []
    for _, model, item, _ in _group_targets(cur, rows):
        key = (model.lower(), item.lower())
        if key not in [(m.lower(), i.lower()) for m, i in seen]:
            seen.append((model, item))
    scored = []
    for model, item in seen:
        cur.execute(
            "SELECT quantity FROM products WHERE model = ? COLLATE NOCASE AND item = ? COLLATE NOCASE",
            (model, item),
        )
        q = cur.fetchone()
        if q is None:
            continue
        cur.execute(
            "SELECT MAX(answered_at) FROM sanoq WHERE model = ? AND item = ? AND status != 'kutilmoqda'",
            (model, item),
        )
        last = cur.fetchone()[0] or ""
        scored.append((last, model, item, q[0]))
    conn.close()
    scored.sort(key=lambda x: x[0])
    return [(m, i, q) for _, m, i, q in scored[:SANOQ_PER_ORDER]]


def sanoq_keyboard(sid, expected):
    nums = list(range(max(0, expected - 5), expected + 3))
    buttons = [
        InlineKeyboardButton(f"✅ {n}" if n == expected else str(n), callback_data=f"sq:{sid}:{n}") for n in nums
    ]
    return InlineKeyboardMarkup([buttons[i:i + 4] for i in range(0, len(buttons), 4)])


async def sanoq_ask(message, guruh_id, user):
    try:
        picks = sanoq_pick(guruh_id)
    except Exception as e:
        logger.warning("sanoq_pick xato: %s", e)
        return
    for model, item, qty in picks:
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO sanoq (model, item, kutilgan, guruh_id, user_name, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (model, item, qty, guruh_id, user.full_name if user else None, datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")),
        )
        sid = cur.lastrowid
        conn.commit()
        conn.close()
        await message.reply_text(
            f"🔢 Tekshiruv: {model.capitalize()} {item}\n"
            f"Botda hozir omborda {qty} ta qolgan bo'lishi kerak.\n"
            f"Omborda haqiqatan nechta turibdi? (sanab, raqamni bosing)",
            reply_markup=sanoq_keyboard(sid, qty),
        )


def sanoq_order_label(guruh_id):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT tashqi_raqam FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
    r = cur.fetchone()
    conn.close()
    return order_label(guruh_id, r[0] if r else None)


async def sanoq_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not can_chiqdi(update):
        await query.answer("Buni faqat ega va ombordan chiqaruvchi ishchi belgilaydi.", show_alert=True)
        return
    await query.answer()
    _, sid, n = query.data.split(":")
    sid, n = int(sid), int(n)
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, kutilgan, status, guruh_id FROM sanoq WHERE id = ?", (sid,))
    row = cur.fetchone()
    if not row or row[3] != "kutilmoqda":
        conn.close()
        await query.edit_message_text("Bu tekshiruv allaqachon belgilangan.")
        return
    model, item, kutilgan, _, guruh_id = row
    status = "togri" if n == kutilgan else "farq"
    cur.execute(
        "UPDATE sanoq SET haqiqiy = ?, status = ?, answered_at = ? WHERE id = ?",
        (n, status, datetime.now(TASHKENT_TZ).isoformat(timespec="seconds"), sid),
    )
    conn.commit()
    conn.close()
    name = f"{model.capitalize()} {item}"
    if status == "togri":
        await query.edit_message_text(f"✅ {name}: {n} ta — bot bilan to'g'ri keldi. Rahmat!")
        return
    farq = n - kutilgan
    farq_text = f"{abs(farq)} ta {'kam' if farq < 0 else 'ortiqcha'}"
    await query.edit_message_text(f"⚠️ {name}: omborda {n} ta, botda {kutilgan} ta ({farq_text}). Egaga xabar berildi.")
    if OWNER_ID is not None:
        who = update.effective_user.full_name if update.effective_user else "?"
        try:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=(
                    f"⚠️ Sanoqda farq chiqdi ({who}, {sanoq_order_label(guruh_id)} chiqqanda):\n"
                    f"{name}: botda {kutilgan} ta, omborda {n} ta — {farq_text}.\n\n"
                    "Botdagi sonni ombordagiga tenglashtiraymi?"
                ),
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton(f"🔧 Ha, botda {n} ta qil", callback_data=f"sqf:fix:{sid}"),
                    InlineKeyboardButton("⏸ Yo'q, o'zim tekshiraman", callback_data=f"sqf:keep:{sid}"),
                ]]),
            )
        except Exception as e:
            logger.warning("Sanoq farqi egaga yuborilmadi: %s", e)


async def sanoq_fix_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Bu faqat egasi uchun.", show_alert=True)
        return
    await query.answer()
    _, action, sid = query.data.split(":")
    sid = int(sid)
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, kutilgan, haqiqiy, status FROM sanoq WHERE id = ?", (sid,))
    row = cur.fetchone()
    if not row or row[4] != "farq":
        conn.close()
        await query.edit_message_text("Bu farq allaqachon hal qilingan.")
        return
    model, item, kutilgan, haqiqiy, _ = row
    name = f"{model.capitalize()} {item}"
    now = datetime.now(TASHKENT_TZ).isoformat(timespec="seconds")
    if action == "keep":
        cur.execute("UPDATE sanoq SET status = 'qoldirildi' WHERE id = ?", (sid,))
        conn.commit()
        conn.close()
        await query.edit_message_text(f"⏸ {name}: botdagi son o'zgartirilmadi (botda {kutilgan}, omborda {haqiqiy} deyilgan).")
        return
    farq = haqiqiy - kutilgan
    cur.execute(
        "SELECT name, quantity FROM products WHERE model = ? COLLATE NOCASE AND item = ? COLLATE NOCASE",
        (model, item),
    )
    prod = cur.fetchone()
    if not prod:
        conn.close()
        await query.edit_message_text(f"{name} mahsuloti topilmadi.")
        return
    new_qty = max(0, prod[1] + farq)
    cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (new_qty, prod[0]))
    cur.execute(
        "INSERT INTO transactions (product, change_type, amount, user_name, user_id, created_at) VALUES (?, ?, ?, ?, ?, ?)",
        (prod[0], "kirim" if farq > 0 else "chiqim", abs(farq), "sanoq tuzatish", update.effective_user.id, datetime.now().isoformat(timespec="seconds")),
    )
    cur.execute("UPDATE sanoq SET status = 'tuzatildi' WHERE id = ?", (sid,))
    conn.commit()
    conn.close()
    await query.edit_message_text(f"🔧 {name}: botda {prod[1]} → {new_qty} ta qilindi (sanoq bo'yicha).")


async def sanoq_tarix(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT model, item, kutilgan, haqiqiy, status, substr(created_at, 1, 10), guruh_id FROM sanoq "
        "ORDER BY id DESC LIMIT 20"
    )
    rows = cur.fetchall()
    conn.close()
    if not rows:
        await update.message.reply_text("🔢 Hali sanoq tekshiruvi bo'lmagan.")
        return
    icon = {"togri": "✅", "farq": "⚠️", "tuzatildi": "🔧", "qoldirildi": "⏸", "kutilmoqda": "⏳"}
    lines = ["🔢 Oxirgi sanoq tekshiruvlari:", ""]
    for model, item, k, h, st, d, gid in rows:
        p = d.split("-")
        dd = f"{p[2]}.{p[1]}" if len(p) == 3 else d
        h_txt = "javob yo'q" if h is None else f"omborda {h}"
        lines.append(f"{icon.get(st, '•')} {dd} {model} {item}: botda {k}, {h_txt}")
    await update.message.reply_text("\n".join(lines))


async def chiqdi_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not can_chiqdi(update):
        await query.answer("'Ombordan chiqdi' ni faqat ega va ruxsat berilgan ishchi bosa oladi.", show_alert=True)
        return
    await query.answer()
    guruh_id = int(query.data.split(":", 1)[1])
    text = chiqdi_group_core(guruh_id, update.effective_user)
    groups = [g for g in fetch_pending_order_groups() if g["guruh_id"] == guruh_id]
    markup = order_group_keyboard(groups[0]) if groups else None
    await query.edit_message_text(text, reply_markup=markup)
    if text.startswith("📦"):
        await sanoq_ask(query.message, guruh_id, update.effective_user)


async def qaytdi_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not can_chiqdi(update):
        await query.answer("'Omborga qaytdi' ni faqat ega va ruxsat berilgan ishchi bosa oladi.", show_alert=True)
        return
    await query.answer()
    guruh_id = int(query.data.split(":", 1)[1])
    text = qaytdi_group_core(guruh_id, update.effective_user)
    groups = [g for g in fetch_pending_order_groups() if g["guruh_id"] == guruh_id]
    markup = order_group_keyboard(groups[0]) if groups else None
    await query.edit_message_text(text, reply_markup=markup)


async def yolda(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return
    groups = [g for g in fetch_pending_order_groups() if g.get("chiqdi_at")]
    if not groups:
        await update.message.reply_text("🚚 Yo'lda (ombordan chiqqan, topshirilmagan) buyurtma yo'q.")
        return
    await update.message.reply_text(f"🚚 Yo'ldagi buyurtmalar: {len(groups)} ta")
    for group in groups:
        text = format_group_text(group)
        if owner_private(update):
            text += order_price_line(group["guruh_id"])
        await update.message.reply_text(text, reply_markup=order_group_keyboard(group))


async def chiqdihuquqi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    args = context.args
    names = chiqdi_allowed_names()
    if len(args) >= 2 and args[-1].lower() in ("ha", "yoq", "yo'q"):
        name = " ".join(args[:-1]).strip()
        lowered = [n.lower() for n in names]
        if args[-1].lower() == "ha" and name.lower() not in lowered:
            names.append(name)
        if args[-1].lower() != "ha":
            names = [n for n in names if n.lower() != name.lower()]
        set_setting("chiqdi_ruxsat", ",".join(names))
    shown = ", ".join(names) if names else "hech kim"
    await update.message.reply_text(
        "📦 'Ombordan chiqdi' / 'Omborga qaytdi' ni bosa oladi: siz (ega) va " + shown + ".\n\n"
        "O'zgartirish: /chiqdihuquqi <ism> ha  yoki  /chiqdihuquqi <ism> yoq"
    )


async def job_yolda_eslatma(context: ContextTypes.DEFAULT_TYPE):
    if OWNER_ID is None:
        return
    now = datetime.now(TASHKENT_TZ)
    old = []
    for g in fetch_pending_order_groups():
        if not g.get("chiqdi_at"):
            continue
        try:
            shipped = datetime.fromisoformat(g["chiqdi_at"])
            if shipped.tzinfo is None:
                shipped = shipped.replace(tzinfo=TASHKENT_TZ)
        except ValueError:
            continue
        days = (now - shipped).days
        if days >= 2:
            old.append((days, g))
    if not old:
        return
    lines = [f"🚚 Eslatma: {len(old)} ta buyurtma ombordan chiqqan, lekin hali 'topshirildi' qilinmagan:"]
    for days, g in sorted(old, key=lambda x: -x[0]):
        what = ", ".join(
            (f"{m} komplekt" if it is None else f"{m} {it}") for _, m, it, _, mt in g["items"] if mt != "-"
        )
        lines.append(f"• {order_label(g['guruh_id'], g.get('tashqi_raqam'))} — {what} · {days} kundan beri")
    lines.append("\nRo'yxat tugmalar bilan: /yolda")
    await context.bot.send_message(chat_id=OWNER_ID, text="\n".join(lines))


async def orddone_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_member(update):
        await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return
    await query.answer()

    guruh_id = int(query.data.split(":", 1)[1])

    conn = get_conn()
    cur = conn.cursor()
    short = butlovchi_shortage(cur, butlovchi_unshipped_rows(cur, guruh_id))
    if short:
        conn.close()
        await query.edit_message_text(butlovchi_block_text(guruh_id, short))
        return
    cur.execute("SELECT dastavka FROM orders WHERE guruh_id = ? LIMIT 1", (guruh_id,))
    row = cur.fetchone()
    is_dastavka = bool(row and row[0])

    if is_dastavka:
        conn.close()
        prompt = start_payment_prompt(context, guruh_id, None)
        await query.edit_message_text(prompt, reply_markup=None)
        return

    cur.execute("SELECT name FROM workers ORDER BY name")
    workers = [row[0] for row in cur.fetchall()]
    conn.close()

    buttons = [
        [InlineKeyboardButton(w, callback_data=f"workerdone:{guruh_id}:{w}")] for w in workers
    ]
    buttons.append([InlineKeyboardButton("➕ Yangi ishchi", callback_data=f"workerdone:{guruh_id}:__new__")])
    buttons.append([InlineKeyboardButton("🚚 Bez ustanovka (dastavka)", callback_data=f"markdastavka:{guruh_id}")])
    await query.edit_message_text("👷 Buyurtmani kim topshirdi?", reply_markup=InlineKeyboardMarkup(buttons))


async def neww_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_member(update):
        await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return
    await query.answer()

    pending = context.user_data.get("pending_new_worker")
    if pending is None:
        await query.edit_message_text("Bu so'rov eskirgan, qaytadan urinib ko'ring.")
        return

    if query.data == "neww:retry":
        context.user_data["pending_new_worker"] = None
        context.user_data["awaiting"] = "worker_name_for_order"
        context.user_data["pending_order_id"] = pending["guruh_id"]
        await query.edit_message_text("✍️ Yangi ishchining ismini qayta yozing:")
        return

    context.user_data["pending_new_worker"] = None
    prompt = start_payment_prompt(context, pending["guruh_id"], pending["name"])
    await query.edit_message_text(prompt)


async def markdastavka_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_member(update):
        await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return
    await query.answer()

    guruh_id = int(query.data.split(":", 1)[1])

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("UPDATE orders SET dastavka = 1 WHERE guruh_id = ?", (guruh_id,))
    conn.commit()
    conn.close()

    prompt = start_payment_prompt(context, guruh_id, None)
    await query.edit_message_text(prompt, reply_markup=None)


async def workerdone_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_member(update):
        await query.answer("Sizda bu amalni bajarish huquqi yo'q.", show_alert=True)
        return
    await query.answer()

    _, guruh_id_str, worker = query.data.split(":", 2)
    guruh_id = int(guruh_id_str)

    if worker == "__new__":
        context.user_data["awaiting"] = "worker_name_for_order"
        context.user_data["pending_order_id"] = guruh_id
        await query.edit_message_text("✍️ Yangi ishchining ismini yozing:")
        return

    prompt = start_payment_prompt(context, guruh_id, worker)
    await query.edit_message_text(prompt, reply_markup=None)


async def bajarildi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    args = context.args
    usage = (
        "Foydalanish: /bajarildi <buyurtma raqami> <ishchi ismi> [olingan summa]\n"
        "Misol: /bajarildi 12 Hojiakbar\n"
        "Yoki summani bir martada: /bajarildi 12 Hojiakbar 1500000"
    )
    if not args or not args[0].isdigit() or len(args) < 2:
        await update.message.reply_text(usage)
        return

    guruh_id = int(args[0])

    if len(args) >= 3 and args[-1].isdigit():
        worker = " ".join(args[1:-1])
        received = int(args[-1])
        customer = get_order_customer(guruh_id)
        expected_value = compute_order_sale_value(guruh_id)
        text = await finalize_payment(update.effective_user, guruh_id, worker, customer, expected_value, received, bot=context.bot)
        await update.message.reply_text(text)
        return

    worker = " ".join(args[1:])
    prompt = start_payment_prompt(context, guruh_id, worker)
    await update.message.reply_text(prompt)


def explode_entries_to_items(cur, entries):
    """entries - [(model, item_or_None, amount, mod_type), ...].
    Har bir qatorni haqiqatda qaysi (model, detal) larga va qancha miqdorga
    ta'sir qilishini hisoblaydi (komplektni yoyib, ayirilganlarni chetlab).
    Qaytaradi: {(model, item): miqdor}."""
    need = {}

    excluded_by_model = {}
    for entry_model, item, amount, mod_type in entries:
        if mod_type == "-" and item is not None:
            excluded_by_model.setdefault(entry_model, set()).add(item)
    for extra_model, extra_items in upgrade_auto_exclusions(entries).items():
        excluded_by_model.setdefault(extra_model, set()).update(extra_items)

    for entry_model, item, amount, mod_type in entries:
        if mod_type == "-":
            continue
        if item is not None:
            need[(entry_model, item)] = need.get((entry_model, item), 0) + amount
        else:
            cur.execute("SELECT item, soni FROM komplekt_tarkibi WHERE model = ?", (entry_model,))
            per_item_qty = dict(cur.fetchall())
            cur.execute("SELECT item FROM products WHERE model = ?", (entry_model,))
            all_items = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT item FROM qoshimcha_detallar WHERE model IN ('', ?)", (entry_model,))
            addon_only = {r[0] for r in cur.fetchall()}
            excluded = excluded_by_model.get(entry_model, set())
            for it in all_items:
                if it in excluded or it in addon_only:
                    continue
                qty = amount * per_item_qty.get(it, 1)
                need[(entry_model, it)] = need.get((entry_model, it), 0) + qty
    return need


def compute_all_pending_demand(cur):
    """Barcha 'kutilmoqda' buyurtmalar bo'yicha har bir (model, detal) uchun
    zarur bo'lgan JAMI miqdorni hisoblaydi."""
    cur.execute(
        "SELECT id, guruh_id, model, item, amount, mod_type FROM orders "
        "WHERE status = 'kutilmoqda' AND chiqdi_at IS NULL"
    )
    rows = cur.fetchall()

    by_guruh = {}
    for oid, guruh_id, model, item, amount, mod_type in rows:
        by_guruh.setdefault(guruh_id, []).append((model, item, amount, mod_type))

    total_demand = {}
    for guruh_id, entries in by_guruh.items():
        need = explode_entries_to_items(cur, entries)
        for key, qty in need.items():
            total_demand[key] = total_demand.get(key, 0) + qty
    return total_demand


def compute_xom_commitments(cur):
    """Har bir xomashyo (oyna) uchun BAND miqdorni hisoblaydi: {nom: band}.
    Oyna mahsulot ishlab chiqarilganda (kirimda) ketadi, shuning uchun band =
    (1) kutilayotgan buyurtmalarga va qarzlarga hali yetmayotgan mahsulotlarni ishlab
    chiqarishga kerak bo'ladigan xomashyo + (2) tasdig'i kutilayotgan kirimlarga ketadigan xomashyo."""
    demand = compute_all_pending_demand(cur)
    cur.execute("SELECT model, item, quantity FROM products")
    stock = {(m, i): q for m, i, q in cur.fetchall()}
    keys = set(demand) | {k for k, q in stock.items() if q < 0}
    band = {}
    for key in keys:
        shortage = max(0, demand.get(key, 0) - stock.get(key, 0))
        if shortage:
            for xomashyo, per in get_xom_requirements(cur, key[0], key[1]).items():
                band[xomashyo] = band.get(xomashyo, 0) + per * shortage
    cur.execute("SELECT model, item, amount FROM xom_kutish WHERE status = 'kutilmoqda'")
    for model, item, amount in cur.fetchall():
        for xomashyo, per in get_xom_requirements(cur, model, item).items():
            band[xomashyo] = band.get(xomashyo, 0) + per * amount
    return band


def xom_stock_line(name, qty, band, label=""):
    if band:
        free = qty - band
        return f"{stock_indicator(free)} {name}{label}: {qty} ta (band: {band}, erkin: {free})"
    return f"{stock_indicator(qty)} {name}{label}: {qty} ta"


XOM_BAND_FOOTER = (
    "\n📝 \"Band\" - kutilayotgan buyurtmalar va tasdig'i kutilayotgan kirimlar uchun "
    "kerak bo'ladigan miqdor. Erkin manfiy bo'lsa - xomashyo buyurtma qilish kerak."
)


async def yetmaydi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Kutilayotgan buyurtmalarga hozir yetmayotgan detallar va oynalarni ko'rsatadi."""
    if not is_member(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, quantity FROM products")
    stock = {(m, i): q for m, i, q in cur.fetchall()}
    demand = compute_all_pending_demand(cur)

    shortage = {}
    for key in set(demand) | {k for k, q in stock.items() if q < 0}:
        miss = demand.get(key, 0) - stock.get(key, 0)
        if miss > 0:
            shortage[key] = miss

    # Qaysi buyurtmalar shu detalga muhtoj
    cur.execute(
        "SELECT guruh_id, model, item, amount, mod_type, tashqi_raqam FROM orders WHERE status = 'kutilmoqda' ORDER BY id"
    )
    by_guruh = {}
    labels = {}
    for guruh_id, model, item, amount, mod_type, tashqi in cur.fetchall():
        by_guruh.setdefault(guruh_id, []).append((model, item, amount, mod_type))
        labels[guruh_id] = tashqi or guruh_id
    orders_for = {}
    for guruh_id, entries in by_guruh.items():
        for key in explode_entries_to_items(cur, entries):
            if key in shortage:
                lab = f"№{labels[guruh_id]}"
                if lab not in orders_for.setdefault(key, []):
                    orders_for[key].append(lab)

    # Spinka: har bir kutilayotgan krovat uchun spinka kerak (zapas ham hisobga olinadi)
    spinka_short = {}
    for (model, item), need in demand.items():
        if item in SPINKA_ITEMS:
            miss = need - spinka_get(cur, model, item)
            if miss > 0:
                spinka_short[(model, item)] = (need, spinka_get(cur, model, item), miss)
    spinka_orders = {}
    for guruh_id, entries in by_guruh.items():
        for key in explode_entries_to_items(cur, entries):
            if key in spinka_short:
                lab = f"№{labels[guruh_id]}"
                if lab not in spinka_orders.setdefault(key, []):
                    spinka_orders[key].append(lab)

    # Oynalar
    band = compute_xom_commitments(cur)
    cur.execute("SELECT name, quantity FROM xomashyo")
    xom_stock = {n: q for n, q in cur.fetchall()}
    oyna_lines = []
    for name in sorted(band, key=str.lower):
        miss = band[name] - xom_stock.get(name, 0)
        if miss > 0:
            oyna_lines.append(
                f"  🔴 {name}{oyna_usage_label(cur, name)}: {miss} ta yetmaydi "
                f"(kerak {band[name]}, omborda {xom_stock.get(name, 0)})"
            )
    conn.close()

    if not shortage and not oyna_lines and not spinka_short:
        await update.message.reply_text("✅ Kutilayotgan buyurtmalarga hamma narsa yetarli.")
        return

    lines = ["⚠️ Buyurtmalarga yetmayotganlar:", ""]
    totals = {}
    by_model = {}
    for (model, item), miss in shortage.items():
        by_model.setdefault(model, []).append((item, miss))
        totals[item] = totals.get(item, 0) + miss
    for model in sorted(by_model, key=str.lower):
        lines.append(f"📦 {model.capitalize()}")
        for item, miss in sorted(by_model[model]):
            have = stock.get((model, item), 0)
            need = demand.get((model, item), 0)
            nums = ", ".join(orders_for.get((model, item), []))
            tail = f" — {nums}" if nums else ""
            lines.append(f"  {item}: {miss} ta yetmaydi (kerak {need}, bor {have}){tail}")
        lines.append("")
    if totals:
        lines.append("📊 Jami kesishga: " + ", ".join(f"{i} {q}" for i, q in sorted(totals.items())))
    if spinka_short:
        lines.append("")
        lines.append("🔨 Spinka yetishmasligi (krovat uchun):")
        for (model, item) in sorted(spinka_short, key=lambda k: (k[0].lower(), k[1])):
            need, have, miss = spinka_short[(model, item)]
            nums = ", ".join(spinka_orders.get((model, item), []))
            tail = f" — {nums}" if nums else ""
            lines.append(f"  {model.capitalize()} {item}: {miss} ta spinka yetmaydi (kerak {need}, spinkali {have}){tail}")
    if oyna_lines:
        lines.append("")
        lines.append("🪟 Oyna yetishmasligi:")
        lines.extend(oyna_lines)
        lines.append("(oyna sonlari 0 bo'lsa, avval /xomkirimlar bilan kiriting)")
    await send_chunked(update.message, lines)


def shortage_warning_for_new_order(cur, entries):
    """Yangi yaratilgan buyurtma tarkibidagi detallar bo'yicha, agar BARCHA
    kutilayotgan buyurtmalar hisobga olinganda zaxira (yoki oyna) yetarli bo'lmasa,
    ogohlantirish matnini qaytaradi (aks holda None)."""
    my_items = set(explode_entries_to_items(cur, entries).keys())
    if not my_items:
        return None

    total_demand = compute_all_pending_demand(cur)
    lines = []
    for model, item in sorted(my_items):
        needed = total_demand.get((model, item), 0)
        product_key = normalize_product_name(f"{model} {item}")
        cur.execute("SELECT quantity FROM products WHERE name = ?", (product_key,))
        row = cur.fetchone()
        available = row[0] if row else 0
        if available < needed:
            lines.append(
                f"• {model} {item}: kerak {needed} ta, hozir bor {available} ta "
                f"(yetishmaydi: {needed - available} ta)"
            )

    # Oyna (xomashyo) yetarlimi: band bu buyurtmani ham o'z ichiga oladi (u allaqachon yozilgan).
    band = compute_xom_commitments(cur)
    xom_names = set()
    for model, item in my_items:
        xom_names |= {x for x, per in get_xom_requirements(cur, model, item).items() if per}
    xom_lines = []
    for xomashyo in sorted(xom_names):
        cur.execute("SELECT quantity FROM xomashyo WHERE name = ?", (xomashyo,))
        xrow = cur.fetchone()
        have = xrow[0] if xrow else 0
        need = band.get(xomashyo, 0)
        if have < need:
            xom_lines.append(
                f"• {xomashyo}: kerak {need} ta, hozir bor {have} ta (yetishmaydi: {need - have} ta)"
            )

    # Spinka yetarlimi (faqat krovat/krovat110): kerak bo'lgan krovat soni va spinkali (zapas bilan) son
    spinka_lines = []
    for model, item in sorted(my_items):
        if item in SPINKA_ITEMS:
            needed = total_demand.get((model, item), 0)
            have = spinka_get(cur, model, item)
            if have < needed:
                spinka_lines.append(
                    f"• {model} {item}: kerak {needed} ta, spinkali {have} ta "
                    f"(spinka yetmaydi: {needed - have} ta)"
                )

    text = ""
    if spinka_lines:
        text += (
            "\n\n🔨 SPINKA OGOHLANTIRISHI — quyidagi krovatlar uchun spinka yetmaydi "
            "(spinkachiga ayting):\n" + "\n".join(spinka_lines)
        )
    if lines:
        text += (
            "\n\n⚠️ ZAXIRA OGOHLANTIRISHI — bu va boshqa kutilayotgan buyurtmalarni "
            "hisobga olganda quyidagilar yetarli emas (kesim/usluga buyurtma qiling):\n"
            + "\n".join(lines)
        )
    if xom_lines:
        text += (
            "\n\n🪟 OYNA OGOHLANTIRISHI — ishlab chiqarilishi kerak bo'lgan mahsulotlar uchun "
            "quyidagi oynalar yetmaydi (oyna buyurtma qiling):\n" + "\n".join(xom_lines)
        )
    return text or None


def compute_order_sale_value(guruh_id: int) -> int:
    return compute_order_sale_detail(guruh_id)[0]


def compute_order_sale_detail(guruh_id: int):
    """(jami, narxi belgilanmagan qatorlar soni)."""
    """Guruhdagi barcha qatorlar uchun kutilayotgan umumiy summani hisoblaydi
    (mijozga qancha sotilishi kerak).
    mod_type == '+' (qo'shilgan) - avval 'farqnarxi' (agar belgilangan bo'lsa, masalan
    krovat110 kabi komplektga kiritilgan standart detalni almashtirish farqi uchun,
    dastavka holatidan qat'iy nazar bir xil) tekshiriladi; bo'lmasa dastavka bo'lsa
    'dastavkanarxi', aks holda 'sotish' narxi qo'shiladi.
    mod_type == '-' (ayirilgan) - 'sotishayirish' narxi ayiriladi.
    mod_type == None va item bor - oddiy 'sotish' narxi (mustaqil sotilgan detal).
    dastavka == 1 bo'lsa (mod_type yo'q qatorlar uchun) - 'sotish' o'rniga
    to'g'ridan-to'g'ri 'dastavkanarxi' (alohida, kamroq belgilangan tayyor narx) ishlatiladi."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, amount, mod_type, dastavka FROM orders WHERE guruh_id = ?", (guruh_id,))
    rows = cur.fetchall()
    total, missing = compute_rows_sale(cur, rows)
    total += sum(q * p for _, q, p in order_aksessuar_rows(cur, guruh_id))
    conn.close()
    return total, missing


def aksessuar_list():
    """[(nomi, narx$, izoh)] - mebel emas, faqat narxga qo'shiladigan qo'shimchalar (omborda sanalmaydi)."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT item, rate FROM narxlar WHERE turi = 'aksessuar' AND model = '' ORDER BY item")
    rows = cur.fetchall()
    out = []
    for nomi, narx in rows:
        cur.execute("SELECT value FROM settings WHERE key = ?", (f"aksessuar_izoh:{nomi}",))
        r = cur.fetchone()
        out.append((nomi, narx, r[0] if r else ""))
    conn.close()
    return out


def aksessuar_narx(nomi):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT rate FROM narxlar WHERE turi = 'aksessuar' AND model = '' AND item = ?", (nomi,))
    r = cur.fetchone()
    conn.close()
    return r[0] if r else None


def order_aksessuar_rows(cur, guruh_id):
    cur.execute("SELECT nomi, soni, narx FROM order_aksessuar WHERE guruh_id = ? ORDER BY id", (guruh_id,))
    return cur.fetchall()


def aksessuar_lines(aks_rows, with_price=True):
    """aks_rows: [(nomi, soni, narx)]"""
    return [f"🔧 {n} ×{q}" + (f" (+{format_money(p * q, 'usd')})" if with_price else "") for n, q, p in aks_rows]


def aks_from_json(js):
    """{"truba": 1} -> [(nomi, soni, narx)] joriy narxlar bilan."""
    try:
        d = json.loads(js or "{}")
    except ValueError:
        return []
    out = []
    for n, q in d.items():
        p = aksessuar_narx(n)
        if p is not None and int(q) > 0:
            out.append((n, int(q), p))
    return out


def viloyat_chegirma(cur, model, rate_key):
    """Viloyatga ketganda ayriladigan $: 'viloyat' narxi, yo'q bo'lsa yig'ish narxi / 12 000."""
    v = get_rate(cur, "viloyat", model, rate_key)
    if v:
        return v
    yig = get_rate(cur, "yigish", model, rate_key)
    return int(round(yig / 12000)) if yig else 0


def viloyat_narx(cur, model, rate_key):
    """Viloyat narxi = sotish − chegirma. Sotish yo'q bo'lsa eski 'dastavkanarxi'."""
    sotish = get_rate(cur, "sotish", model, rate_key)
    if sotish:
        return max(0, sotish - viloyat_chegirma(cur, model, rate_key))
    return get_rate(cur, "dastavkanarxi", model, rate_key)


def compute_rows_sale(cur, rows):
    """rows: [(model, item_or_None, amount, mod_type, dastavka)] -> (jami, narxsiz qatorlar soni)."""
    total = 0
    missing = 0
    for model, item, amount, mod_type, dastavka in rows:
        rate_key = item if item is not None else "komplekt"
        if mod_type == "-":
            rate = get_rate(cur, "sotishayirish", model, rate_key)
            if dastavka:
                rate = max(0, rate - viloyat_chegirma(cur, model, rate_key))
            total -= rate * amount
            continue
        elif mod_type == "+":
            farq_rate = get_rate(cur, "farqnarxi", model, rate_key)
            if farq_rate:
                rate = farq_rate
            elif dastavka:
                rate = viloyat_narx(cur, model, rate_key)
            else:
                rate = get_rate(cur, "sotish", model, rate_key)
            total += rate * amount
        elif dastavka:
            rate = viloyat_narx(cur, model, rate_key)
            total += rate * amount
        else:
            rate = get_rate(cur, "sotish", model, rate_key)
            total += rate * amount
        if not rate and mod_type != "+":
            missing += 1
    return total, missing


def order_price_line(guruh_id):
    """Egaga ko'rsatiladigan narx qatori."""
    try:
        total, missing = compute_order_sale_detail(guruh_id)
    except Exception:
        return ""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT MAX(dastavka) FROM orders WHERE guruh_id = ?", (guruh_id,))
    dr = cur.fetchone()
    conn.close()
    line = f"\n💰 Narxi: {format_money(total, 'usd')}" + (" (🚛 viloyat narxi)" if dr and dr[0] else "")
    if missing:
        line += f"\n⚠️ {missing} ta qatorga sotish narxi belgilanmagan (0 deb olindi)"
    return line


def owner_private(update) -> bool:
    return is_owner(update) and bool(update.effective_chat and update.effective_chat.type == "private")


def record_payment(guruh_id: int, customer: str, expected_value: int, received_amount: int):
    conn = get_conn()
    cur = conn.cursor()
    now = datetime.now().isoformat(timespec="seconds")
    cur.execute(
        "INSERT INTO mijoz_tolovlar (guruh_id, customer, expected_value, received_amount, created_at) "
        "VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(guruh_id) DO UPDATE SET expected_value = excluded.expected_value, "
        "received_amount = excluded.received_amount, created_at = excluded.created_at",
        (guruh_id, customer or "Nomalum", expected_value, received_amount, now),
    )
    conn.commit()
    conn.close()


def fulfill_single_order(cur, order_id, model, item, amount, mod_type, worker, user_name, user_id, now, excluded_items=None, skip_stock=False):
    """Bitta buyurtma qatorini zaxiradan chiqaradi va (agar worker berilgan bo'lsa)
    to'lovni hisoblab work_log ga yozadi. Natijani (result_lines, payment_total, payment_note) qaytaradi.
    mod_type == '-' bo'lsa (komplektdan ayirilgan detal) - zaxiradan hech narsa chiqarilmaydi,
    ishchiga ham pul hisoblanmaydi, chunki bu detal mijozga berilmayapti.
    excluded_items - komplekt (item=None) yoyilganda o'tkazib yuborilishi kerak bo'lgan detallar
    to'plami (o'sha guruhda '-' bilan ayirilgan detallar, ular komplekt tarkibidan ham chiqarilmasligi kerak).
    Tranzaksiyani boshqarish (commit/close) chaqiruvchiga qoladi."""
    excluded_items = excluded_items or set()

    if mod_type == "-":
        what = f"{model} {item}" if item else model
        return [f"• {what}: ayirildi (mijozga berilmadi, zaxiraga tegilmadi)"], 0, None

    if item is not None:
        targets = [(model, item)]
    else:
        cur.execute("SELECT item FROM products WHERE model = ?", (model,))
        all_items = [row_item for (row_item,) in cur.fetchall()]
        cur.execute("SELECT item FROM qoshimcha_detallar WHERE model IN ('', ?)", (model,))
        addon_only = {row[0] for row in cur.fetchall()}
        targets = [
            (model, row_item) for row_item in all_items
            if row_item not in excluded_items and row_item not in addon_only
        ]

    if not targets:
        return [f"'{model}' modeli uchun hech qanday detal ro'yxatda topilmadi, chiqim qilinmadi."], 0, None

    per_item_qty = {}
    if item is None:
        cur.execute("SELECT item, soni FROM komplekt_tarkibi WHERE model = ?", (model,))
        per_item_qty = dict(cur.fetchall())

    result_lines = []
    if skip_stock:
        what = f"{model} komplekt" if item is None else f"{model} {item}"
        result_lines.append(f"• {what}: ombordan oldin chiqarilgan (qayta ayrilmadi)")
        targets = []
    for target_model, target_item in targets:
        deduct = amount * per_item_qty.get(target_item, 1) if item is None else amount

        product_key = normalize_product_name(f"{target_model} {target_item}")
        cur.execute("SELECT quantity FROM products WHERE name = ?", (product_key,))
        prow = cur.fetchone()
        current_qty = prow[0] if prow else 0
        new_qty = current_qty - deduct
        shortage = new_qty < 0

        cur.execute("UPDATE products SET quantity = ? WHERE name = ?", (new_qty, product_key))
        cur.execute(
            """
            INSERT INTO transactions (product, change_type, amount, user_name, user_id, created_at)
            VALUES (?, 'chiqim', ?, ?, ?, ?)
            """,
            (product_key, deduct, user_name, user_id, now),
        )
        warn = " ⚠️ yetarli emas edi!" if shortage else ""
        if target_item in SPINKA_ITEMS:
            unready = spinka_consume(cur, order_id, target_model, target_item, deduct, current_qty)
            if unready:
                warn += f" ⚠️ shundan {unready} tasi spinkasiz!"
        what = f"{model} komplekt" if item is None else f"{model} {item}"
        mod_note = " (➕ qo'shimcha)" if mod_type == "+" else ""
        result_lines.append(
            f"• {model} {target_item}: -{deduct}{warn}" if item is None else f"• {what}: -{deduct}{mod_note}{warn}"
        )

    payment_total = 0
    payment_note = None
    if worker:
        rate_key = "komplekt" if item is None else item
        if mod_type == "+" and item in UPGRADE_BASE_ITEM:
            # Krovat110/shkaf4eshik kabi "yangilangan variant" uchun, ishchiga TO'LIQ yig'ish
            # narxi emas, balki standart detalga nisbatan FARQ to'lanadi (chunki asosiy
            # komplekt yig'ish narxi allaqachon standart detalni yig'ishni o'z ichiga oladi).
            base_item = UPGRADE_BASE_ITEM[item]
            variant_rate = get_rate(cur, "yigish", model, item)
            base_rate = get_rate(cur, "yigish", model, base_item)
            rate = max(0, variant_rate - base_rate)
            # Variant narxi bor, faqat farq 0 bo'lsa - bu xato emas, ogohlantirish kerak emas.
            rate_missing = variant_rate == 0
        else:
            rate = get_rate(cur, "yigish", model, rate_key)
            rate_missing = rate == 0
        payment_total = amount * rate

        cur.execute("INSERT OR IGNORE INTO workers (name, created_at) VALUES (?, ?)", (worker, now))
        cur.execute(
            """
            INSERT INTO work_log (worker, turi, order_id, model, item, amount, rate, total, paid, created_at)
            VALUES (?, 'yigish', ?, ?, ?, ?, ?, ?, 0, ?)
            """,
            (worker, order_id, model, rate_key, amount, rate, payment_total, now),
        )
        if rate_missing:
            payment_note = f"'{model} {rate_key}' uchun narx belgilanmagan"

    return result_lines, payment_total, payment_note


async def bajarildi_group_core(guruh_id: int, user, worker: str = None) -> str:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, model, item, amount, mod_type, dastavka FROM orders WHERE guruh_id = ? AND status = 'kutilmoqda'",
        (guruh_id,),
    )
    rows = cur.fetchall()
    if not rows:
        conn.close()
        return f"№{guruh_id} buyurtma topilmadi yoki allaqachon bajarilgan."

    user_name = user.full_name if user else "noma'lum"
    user_id = user.id if user else None
    now = datetime.now().isoformat(timespec="seconds")
    is_dastavka = any(d for _, _, _, _, _, d in rows)
    cur.execute("SELECT id, chiqdi_at FROM orders WHERE guruh_id = ?", (guruh_id,))
    chiqdi_map = {oid: ca for oid, ca in cur.fetchall()}

    # Ayirilgan ('-') detallarni model bo'yicha yig'amiz - komplekt (item=None) yoyilganda
    # bu detallar zaxiradan chiqarilmasligi kerak (mijoz ularni olmayapti).
    excluded_by_model = {}
    for _, model, item, _, mod_type, _ in rows:
        if mod_type == "-" and item is not None:
            excluded_by_model.setdefault(model, set()).add(item)
    for extra_model, extra_items in upgrade_auto_exclusions(
        [(model, item, amount, mod_type) for _, model, item, amount, mod_type, _ in rows]
    ).items():
        excluded_by_model.setdefault(extra_model, set()).update(extra_items)

    unshipped = [(oid, m, it, a, mt) for oid, m, it, a, mt, _ in rows if not chiqdi_map.get(oid)]
    but_lines = butlovchi_consume(cur, guruh_id, unshipped, user_name)
    all_result_lines = []
    total_payment = 0
    missing_rates = []
    for order_id, model, item, amount, mod_type, dastavka in rows:
        excluded_items = excluded_by_model.get(model, set()) if item is None else None
        effective_worker = None if dastavka else worker
        result_lines, payment_total, payment_note = fulfill_single_order(
            cur, order_id, model, item, amount, mod_type, effective_worker, user_name, user_id, now, excluded_items,
            skip_stock=bool(chiqdi_map.get(order_id)),
        )
        all_result_lines.extend(result_lines)
        total_payment += payment_total
        if payment_note:
            missing_rates.append(payment_note)

    used_xom = set()
    info_entries = [(m, i, a, mt) for _, m, i, a, mt, _ in rows]
    for m, it in explode_entries_to_items(cur, info_entries):
        used_xom |= {x for x, per in get_xom_requirements(cur, m, it).items() if per}

    cur.execute(
        "UPDATE orders SET status = 'bajarildi', bajarildi_at = ? WHERE guruh_id = ?",
        (now, guruh_id),
    )
    conn.commit()
    conn.close()

    lines = [f"✅ №{guruh_id} buyurtma bajarildi deb belgilandi.", "Zaxiradan chiqarildi:"]
    lines.extend(all_result_lines)
    if but_lines:
        lines.append("🔩 Furnitura:")
        lines.extend(but_lines)
    if used_xom:
        lines.append(
            "\n🧵 Oyna/xomashyo: " + ", ".join(sorted(used_xom))
            + " - kirim paytida allaqachon ayrilgan, bu yerda ayrilmadi."
        )
    if is_dastavka:
        lines.append(
            "\n🚚 Dastavka (o'rnatishsiz jo'natish) - ishchiga yig'ish puli yozilmadi, "
            "'dastavkanarxi' bo'yicha hisoblandi."
        )
    elif worker:
        if total_payment > 0:
            lines.append(f"\n👷 {worker} — yig'ish: {total_payment:,} so'm hisoblandi.".replace(",", " "))
        if missing_rates:
            lines.append("\n⚠️ Narx belgilanmagan: " + ", ".join(missing_rates))
    return "\n".join(lines)


def build_mijoz_hisob_text(customer_query: str):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT guruh_id, expected_value, received_amount, created_at FROM mijoz_tolovlar "
        "WHERE LOWER(customer) = LOWER(?) ORDER BY created_at",
        (customer_query,),
    )
    rows = cur.fetchall()

    if not rows:
        conn.close()
        return (
            f"'{customer_query}' bo'yicha hech qanday yozuv topilmadi.\n"
            "Eslatma: nomi aniq mos kelishi kerak (masalan buyurtmadagi 'Kimdan' nomi bilan bir xil)."
        )

    lines = [f"🏪 {customer_query} — hisob:"]
    total_expected = sum(r[1] for r in rows)
    total_received = sum(r[2] for r in rows)
    SHOW = 15
    if len(rows) > SHOW:
        lines.append(f"(oxirgi {SHOW} ta yozuv; oldingi {len(rows) - SHOW} tasi jami hisobga kirgan)")
        rows = rows[-SHOW:]
    for guruh_id, expected, received, payment_created_at in rows:
        if guruh_id < 0:
            cur.execute("SELECT izoh FROM mijoz_tolovlar WHERE guruh_id = ?", (guruh_id,))
            iz = (cur.fetchone() or [None])[0] or ""
            d = payment_created_at[:10]
            if iz.startswith("tolov"):
                lines.append(f"\n💵 {d} — to'lov olindi: {format_money(received, 'usd')}")
            else:
                lines.append(f"\n✏️ {d} — hisob to'g'irlandi: {iz.split(':', 1)[-1].strip() or ''}")
            continue

        cur.execute(
            "SELECT id, model, item, amount, mod_type, deadline_display, bajarildi_at "
            "FROM orders WHERE guruh_id = ?",
            (guruh_id,),
        )
        order_rows = cur.fetchall()

        if order_rows:
            deadline_display = order_rows[0][5]
            bajarildi_at = order_rows[0][6]
            order_ids = [r[0] for r in order_rows]

            what_parts = []
            for _, m, item, amount, mod_type, _, _ in order_rows:
                base = f"{m} komplekt" if item is None else f"{m} {item}"
                mark = "➕" if mod_type == "+" else ("➖" if mod_type == "-" else "")
                what_parts.append(f"{mark}{base}" if mark else base)
            what = ", ".join(what_parts)

            placeholders = ",".join("?" for _ in order_ids)
            cur.execute(
                f"SELECT DISTINCT worker FROM work_log WHERE order_id IN ({placeholders}) AND turi = 'yigish'",
                order_ids,
            )
            workers = [w[0] for w in cur.fetchall()]
            worker_str = ", ".join(workers) if workers else "noma'lum"
        else:
            what = "(buyurtma topilmadi, o'chirilgan bo'lishi mumkin)"
            deadline_display = "-"
            bajarildi_at = None
            worker_str = "noma'lum"

        bajarildi_date = bajarildi_at.split("T")[0] if bajarildi_at else payment_created_at.split("T")[0]

        lines.append(f"\n📦 №{guruh_id} — {what}")
        lines.append(f"   Muddat: {deadline_display}  |  O'rnatilgan: {bajarildi_date}  |  Ishchi: {worker_str}")
        lines.append(
            f"   Buyurtma qiymati: {format_money(expected, 'usd')}  →  To'landi: {format_money(received, 'usd')}"
        )

    conn.close()

    qarz = total_expected - total_received
    lines.append(f"\n\nJami buyurtma qiymati: {format_money(total_expected, 'usd')}")
    lines.append(f"Jami to'landi: {format_money(total_received, 'usd')}")
    if qarz > 0:
        lines.append(f"\n❗ Qarzi: {format_money(qarz, 'usd')}")
    elif qarz < 0:
        lines.append(f"\n✅ Ortiqcha to'lagan: {format_money(abs(qarz), 'usd')}")
    else:
        lines.append("\n✅ Hisob teng (qarzi yo'q)")
    return "\n".join(lines)


async def mijozhisob(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args:
        await update.message.reply_text(
            "Foydalanish: /mijozhisob <do'kon nomi>\n"
            "Misol: /mijozhisob Mebel For Home"
        )
        return

    customer_query = " ".join(args)
    text = build_mijoz_hisob_text(customer_query)
    await send_chunked(update.message, text.split("\n"))


async def mijozlar_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT MAX(customer) FROM mijoz_tolovlar GROUP BY LOWER(customer) ORDER BY LOWER(customer)"
    )
    customers = [row[0] for row in cur.fetchall()]

    if not customers:
        conn.close()
        await update.message.reply_text(
            "Hozircha hech qanday do'kon bilan hisob-kitob yozuvi yo'q.\n"
            "Buyurtma 'topshirildi' deb belgilanib, to'lov kiritilgach shu yerda paydo bo'ladi."
        )
        return

    buttons = []
    for customer in customers:
        total_expected, total_received = get_customer_totals(customer)
        qarz = total_expected - total_received
        if qarz > 0:
            tag = f"❗ qarzi {format_money(qarz, 'usd')}"
        elif qarz < 0:
            tag = f"✅ ortiqcha {format_money(abs(qarz), 'usd')}"
        else:
            tag = "✅ teng"
        buttons.append([InlineKeyboardButton(f"{customer} — {tag}", callback_data=f"mij:{customer}")])
    conn.close()

    await update.message.reply_text("🏪 Do'konni tanlang:", reply_markup=InlineKeyboardMarkup(buttons))


def mijoz_balance(customer):
    e, r = get_customer_totals(customer)
    return e - r


def mijoz_balance_text(qarz):
    if qarz > 0:
        return f"❗ Qarzi: {format_money(qarz, 'usd')}"
    if qarz < 0:
        return f"✅ Ortiqcha to'lagan (biz qarzmiz): {format_money(abs(qarz), 'usd')}"
    return "✅ Hisob teng (0)"


def mijoz_adjust(customer, expected, received, izoh):
    """Buyurtmaga bog'lanmagan yozuv (manfiy guruh_id bilan)."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT MIN(guruh_id) FROM mijoz_tolovlar")
    mn = cur.fetchone()[0]
    gid = min(-1, (mn or 0) - 1)
    cur.execute(
        "INSERT INTO mijoz_tolovlar (guruh_id, customer, expected_value, received_amount, created_at, izoh) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (gid, customer, expected, received, datetime.now(TASHKENT_TZ).isoformat(timespec="seconds"), izoh),
    )
    conn.commit()
    conn.close()


def mijoz_set_balance(customer, target):
    cur_q = mijoz_balance(customer)
    delta = target - cur_q
    if delta == 0:
        return cur_q, target
    note = f"tuzatish: {format_money(cur_q, 'usd')} → {format_money(target, 'usd')}"
    if delta > 0:
        mijoz_adjust(customer, delta, 0, note)
    else:
        mijoz_adjust(customer, 0, -delta, note)
    return cur_q, target


def mijoz_keyboard(customer):
    c = customer[:50]
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("💵 To'lov oldim", callback_data=f"mjt:p:{c}")],
        [InlineKeyboardButton("✏️ Qarzni to'g'irlash", callback_data=f"mjt:q:{c}")],
        [InlineKeyboardButton("✅ Hisob teng (0)", callback_data=f"mjt:0:{c}")],
    ])


async def mijoz_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    customer = query.data.split(":", 1)[1]
    text = build_mijoz_hisob_text(customer)
    if len(text) <= 3900:
        await query.edit_message_text(text, reply_markup=mijoz_keyboard(customer))
    else:
        await query.edit_message_text(f"🏪 {customer} — hisob (quyida, bo'laklab yuborildi):")
        await send_chunked(query.message, text.split("\n"))
        await query.message.reply_text(
            f"🏪 {customer}\n{mijoz_balance_text(mijoz_balance(customer))}", reply_markup=mijoz_keyboard(customer)
        )


async def mijoz_tolov_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Bu faqat egasi uchun.", show_alert=True)
        return
    await query.answer()
    _, action, customer = query.data.split(":", 2)
    qarz = mijoz_balance(customer)
    cancel = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Bekor", callback_data=f"mjt:x:{customer[:50]}")]])
    if action == "x":
        context.user_data["awaiting"] = None
        await query.edit_message_text(f"🏪 {customer}\n{mijoz_balance_text(qarz)}", reply_markup=mijoz_keyboard(customer))
        return
    if action == "p":
        context.user_data["awaiting"] = "mij_tolov"
        context.user_data["mij_customer"] = customer
        await query.edit_message_text(
            f"🏪 {customer}\n{mijoz_balance_text(qarz)}\n\n💵 Qancha to'lov oldingiz? Masalan: 500  yoki  6000000som",
            reply_markup=cancel,
        )
        return
    if action == "q":
        context.user_data["awaiting"] = "mij_qarz"
        context.user_data["mij_customer"] = customer
        await query.edit_message_text(
            f"🏪 {customer}\nBotda hozir: {mijoz_balance_text(qarz)}\n\n"
            "✏️ Hozirgi TO'G'RI qarzni yozing ($):\n"
            "• 250 — do'kon bizga 250$ qarz\n• 0 — hisob teng\n• -125 — biz do'konga 125$ qarzmiz",
            reply_markup=cancel,
        )
        return
    if action == "0":
        await query.edit_message_text(
            f"🏪 {customer}\nBotda hozir: {mijoz_balance_text(qarz)}\n\nHisobni 0 (teng) qilaymi?",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ Ha, teng", callback_data=f"mjt:0ok:{customer[:50]}"),
                InlineKeyboardButton("❌ Yo'q", callback_data=f"mjt:x:{customer[:50]}"),
            ]]),
        )
        return
    if action == "0ok":
        old, new = mijoz_set_balance(customer, 0)
        await query.edit_message_text(
            f"✅ {customer} — hisob teng qilindi.\n({format_money(old, 'usd')} → 0)", reply_markup=mijoz_keyboard(customer)
        )
        return


async def mijoz_text(update, context, awaiting, text):
    customer = context.user_data.get("mij_customer")
    if not customer:
        context.user_data["awaiting"] = None
        return
    if awaiting == "mij_tolov":
        parsed = parse_money_amount(text)
        if not parsed or parsed[0] <= 0:
            await update.message.reply_text("Summani tushunmadim. Masalan: 500  yoki  6000000som")
            return
        amount, was_som = parsed
        context.user_data["awaiting"] = None
        mijoz_adjust(customer, 0, amount, f"tolov: {text.strip()}")
        await update.message.reply_text(
            f"✅ {customer} — {format_money(amount, 'usd')} to'lov yozildi"
            + (f" ({text.strip()})" if was_som else "")
            + f"\n{mijoz_balance_text(mijoz_balance(customer))}",
            reply_markup=mijoz_keyboard(customer),
        )
        return
    if awaiting == "mij_qarz":
        t = text.strip().replace(" ", "").replace("$", "")
        neg = t.startswith("-")
        if not t.lstrip("-").isdigit():
            await update.message.reply_text("Faqat son yozing: 250, 0 yoki -125")
            return
        target = int(t.lstrip("-")) * (-1 if neg else 1)
        context.user_data["awaiting"] = None
        old, new = mijoz_set_balance(customer, target)
        await update.message.reply_text(
            f"✅ {customer} — qarz to'g'irlandi: {format_money(old, 'usd')} → {format_money(new, 'usd')}\n"
            f"{mijoz_balance_text(mijoz_balance(customer))}",
            reply_markup=mijoz_keyboard(customer),
        )


async def kopsotilgan(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_member(update):
        await deny_access(update)
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT model, SUM(amount) as jami
        FROM orders
        WHERE status = 'bajarildi' AND (mod_type IS NULL OR mod_type != '-')
        GROUP BY model
        ORDER BY jami DESC
        """
    )
    model_rows = cur.fetchall()

    cur.execute(
        """
        SELECT model, item, SUM(amount) as jami
        FROM orders
        WHERE status = 'bajarildi' AND (mod_type IS NULL OR mod_type != '-') AND item IS NOT NULL
        GROUP BY model, item
        ORDER BY jami DESC
        LIMIT 10
        """
    )
    item_rows = cur.fetchall()
    conn.close()

    if not model_rows:
        await update.message.reply_text("Hozircha hech qanday buyurtma 'bajarildi' deb belgilanmagan.")
        return

    lines = ["🏆 Eng ko'p sotilgan modellar (umumiy, barcha vaqt):\n"]
    medals = ["🥇", "🥈", "🥉"]
    for i, (model, jami) in enumerate(model_rows[:15]):
        prefix = medals[i] if i < 3 else f"{i + 1}."
        lines.append(f"{prefix} {model}: {jami} ta")

    if item_rows:
        lines.append("\n📦 Eng ko'p sotilgan aniq detallar (top 10):")
        for model, item, jami in item_rows:
            lines.append(f"• {model} {item}: {jami} ta")

    await update.message.reply_text("\n".join(lines))


def yigish_order_label(cur, guruh_id):
    """Yig'ish ro'yxati uchun buyurtma tarkibi: har bir model alohida, sonlari va mijoz bilan.
    Masalan: 'Mebel For Home — maya: kamod, krovat 2; anta: shkaf'."""
    cur.execute(
        "SELECT model, item, amount, mod_type, customer FROM orders WHERE guruh_id = ? ORDER BY id",
        (guruh_id,),
    )
    order_rows = cur.fetchall()
    if not order_rows:
        return "buyurtma o'chirilgan"
    by_model = {}
    for model, item, amount, mod_type, _ in order_rows:
        parts = by_model.setdefault(model, [])
        name = "komplekt" if item is None else item
        if mod_type == "-":
            name = f"-{name}"
        if amount and amount > 1:
            name = f"{name} {amount}"
        parts.append(name)
    body = "; ".join(f"{m}: {', '.join(p)}" for m, p in by_model.items())
    customer = order_rows[0][4]
    return f"{customer} — {body}" if customer else body


def build_worker_maosh_lines(cur, worker, turi_filter=None):
    """Bitta ishchining to'lanmagan ishlarini ixcham qatorlarga yig'adi:
    yig'ish ishlari BUYURTMA RAQAMI va TARKIBI (masalan 'Vena komplekt' yoki
    'Kafino: krovat, parta') bo'yicha guruhlanadi, upakovka ishlari esa
    detal bo'yicha ko'rsatiladi. Qaytaradi: (lines, worker_total, turi_totals) -
    turi_totals {'upakovka': N, 'yigish': N, 'spinka': N} har bir turi bo'yicha jami."""
    cur.execute(
        """
        SELECT wl.turi, wl.model, wl.item, wl.amount, wl.rate, wl.total, wl.created_at, o.guruh_id
        FROM work_log wl
        LEFT JOIN orders o ON wl.order_id = o.id
        WHERE wl.worker = ? AND wl.paid = 0
        ORDER BY wl.created_at
        """,
        (worker,),
    )
    rows = cur.fetchall()
    if turi_filter:
        rows = [r for r in rows if r[0] == turi_filter]
    if not rows:
        return [], 0, {}

    yigish_by_guruh = {}
    other_by_turi_model = {}
    worker_total = 0
    turi_totals = {}

    for turi, model, item, amount, rate, total, created_at, guruh_id in rows:
        worker_total += total
        turi_totals[turi] = turi_totals.get(turi, 0) + total
        date_part = created_at.split("T")[0] if created_at else "-"
        if turi == "yigish" and guruh_id is not None:
            entry = yigish_by_guruh.setdefault(guruh_id, {"total": 0, "date": date_part})
            entry["total"] += total
        else:
            key = (turi, model or "(model nomsiz)")
            group = other_by_turi_model.setdefault(key, [])
            group.append((item, amount, rate, total, date_part))

    lines = []
    for guruh_id, info in sorted(yigish_by_guruh.items()):
        label = yigish_order_label(cur, guruh_id)
        lines.append(f"  🚚 №{guruh_id} ({label}): {format_money(info['total'], 'som')}  ({info['date']})")

    turi_icon = {"upakovka": "📦", "spinka": "🔨"}
    for (turi, model_key), items in other_by_turi_model.items():
        icon = turi_icon.get(turi, "📦")
        lines.append(f"  {icon} {model_key}:")
        for item, amount, rate, total, date_part in items:
            lines.append(
                f"      {item}: {format_money(rate, 'som')} x{amount} = "
                f"{format_money(total, 'som')}  ({date_part})"
            )

    return lines, worker_total, turi_totals


def format_turi_totals(turi_totals):
    """turi_totals lug'atini o'qiladigan qatorlarga aylantiradi."""
    turi_label = {"yigish": "🚚 Yig'ish", "upakovka": "📦 Upakovka", "spinka": "🔨 Spinka"}
    out = []
    for turi in ("yigish", "upakovka", "spinka"):
        if turi in turi_totals:
            out.append(f"{turi_label[turi]}: {format_money(turi_totals[turi], 'som')}")
    return out


async def send_chunked(message_obj, lines, limit=3500):
    """Uzun matnni Telegram belgi chegarasidan (4096) oshib ketmasligi uchun,
    qatorlar ro'yxatini bir nechta xabarga bo'lib yuboradi."""
    chunks = []
    current = []
    current_len = 0
    for line in lines:
        line_len = len(line) + 1
        if current and current_len + line_len > limit:
            chunks.append(current)
            current = []
            current_len = 0
        current.append(line)
        current_len += line_len
    if current:
        chunks.append(current)
    for chunk in chunks:
        await message_obj.reply_text("\n".join(chunk))


# ---------------------------------------------------------------------------
# 👷 ISHCHILAR menyusi (faqat egasi): ishchi -> hisob, qilgan ishlari, avans berish, avans tarixi
# ---------------------------------------------------------------------------

def wk_summary(worker):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT COALESCE(SUM(total),0) FROM work_log WHERE worker = ? AND paid = 0", (worker,))
    ishlagan = cur.fetchone()[0]
    avans_sum = get_avans_total(cur, worker)
    conn.close()
    qolgan = ishlagan - avans_sum
    lines = [f"👷 {worker}", "", f"📊 Ishlagan (to'lanmagan): {format_money(ishlagan, 'som')}",
             f"💵 Olgan avanslari: {format_money(avans_sum, 'som')}"]
    if qolgan > 0:
        lines.append(f"❗ Qolgan qarz: {format_money(qolgan, 'som')}")
    elif qolgan < 0:
        lines.append(f"⚠️ Ishlaganidan {format_money(abs(qolgan), 'som')} ko'p avans olgan")
    else:
        lines.append("✅ Hisob teng")
    return "\n".join(lines)


def wk_keyboard(wid):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔨 Qilgan ishlari", callback_data=f"wk:ish:{wid}"),
         InlineKeyboardButton("💵 Avans berish", callback_data=f"wk:avans:{wid}")],
        [InlineKeyboardButton("📜 Avanslar tarixi", callback_data=f"wk:tarix:{wid}"),
         InlineKeyboardButton("💰 Mijoz puli", callback_data=f"wk:kassa:{wid}")],
        [InlineKeyboardButton("⬅️ Ishchilar", callback_data="wk:list")],
    ])


def wk_list_keyboard():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT rowid, name FROM workers ORDER BY name")
    rows = cur.fetchall()
    conn.close()
    buttons = [InlineKeyboardButton(name, callback_data=f"wk:w:{wid}") for wid, name in rows]
    return InlineKeyboardMarkup([buttons[i:i + 2] for i in range(0, len(buttons), 2)]) if buttons else None


def wk_name(wid):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT name FROM workers WHERE rowid = ?", (wid,))
    row = cur.fetchone()
    conn.close()
    return row[0] if row else None


async def ishchilar_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return
    context.user_data["awaiting"] = None
    kb = wk_list_keyboard()
    if kb is None:
        await update.message.reply_text("Hali ishchilar yo'q.")
        return
    await update.message.reply_text("👷 Ishchini tanlang:", reply_markup=kb)


async def wk_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Bu faqat egasi uchun.", show_alert=True)
        return
    await query.answer()
    parts = query.data.split(":")
    action = parts[1]
    if action == "list":
        context.user_data["awaiting"] = None
        await query.edit_message_text("👷 Ishchini tanlang:", reply_markup=wk_list_keyboard())
        return
    wid = int(parts[2])
    worker = wk_name(wid)
    if not worker:
        await query.edit_message_text("Bu ishchi topilmadi.")
        return
    if action == "w":
        context.user_data["awaiting"] = None
        await query.edit_message_text(wk_summary(worker), reply_markup=wk_keyboard(wid))
        return
    back = InlineKeyboardMarkup([[InlineKeyboardButton(f"⬅️ {worker}", callback_data=f"wk:w:{wid}")]])
    if action == "ish":
        # Avval turini tanlash: yig'ish / upakovka / spinka / hammasi
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT turi, COALESCE(SUM(total),0) FROM work_log WHERE worker = ? AND paid = 0 GROUP BY turi",
            (worker,),
        )
        sums = dict(cur.fetchall())
        conn.close()
        total = sum(sums.values())
        if not total and not sums:
            await query.edit_message_text(f"🔨 {worker} — to'lanmagan ish yo'q.", reply_markup=back)
            return
        turi_label = {"yigish": "🚚 Yig'ish", "upakovka": "📦 Upakovka", "spinka": "🔨 Spinka"}
        buttons = []
        order = ["yigish", "upakovka", "spinka"] + sorted(t for t in sums if t not in ("yigish", "upakovka", "spinka"))
        for t in order:
            if t in sums:
                buttons.append([InlineKeyboardButton(
                    f"{turi_label.get(t, t)} — {format_money(sums[t], 'som')}", callback_data=f"wk:ist:{wid}:{t}"
                )])
        buttons.append([InlineKeyboardButton("📋 Hammasi", callback_data=f"wk:ist:{wid}:all")])
        buttons.append([InlineKeyboardButton(f"⬅️ {worker}", callback_data=f"wk:w:{wid}")])
        await query.edit_message_text(
            f"🔨 {worker} — qilgan ishlari (to'lanmagan)\n💰 Jami: {format_money(total, 'som')}\n\nQaysi turini ko'rasiz?",
            reply_markup=InlineKeyboardMarkup(buttons),
        )
        return
    if action == "ist":
        turi = parts[3] if len(parts) > 3 else "all"
        turi_filter = None if turi == "all" else turi
        back = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Turlar", callback_data=f"wk:ish:{wid}")]])
        conn = get_conn()
        cur = conn.cursor()
        lines, total, turi_totals = build_worker_maosh_lines(cur, worker, turi_filter)
        conn.close()
        if not lines:
            await query.edit_message_text(f"🔨 {worker} — bu turda to'lanmagan ish yo'q.", reply_markup=back)
            return
        title = {"yigish": "🚚 Yig'ish", "upakovka": "📦 Upakovka", "spinka": "🔨 Spinka"}.get(turi, "to'lanmagan ishlari")
        out = [f"🔨 {worker} — {title}:", ""] + lines + [""] + format_turi_totals(turi_totals)
        out.append(f"💰 Jami: {format_money(total, 'som')}")
        text = "\n".join(out)
        if len(text) <= 3900:
            await query.edit_message_text(text, reply_markup=back)
        else:
            await query.edit_message_text(f"🔨 {worker} — ishlari uzun, alohida xabarlarda:")
            await send_chunked(query.message, out)
            await query.message.reply_text(f"💰 Jami: {format_money(total, 'som')}", reply_markup=back)
        return
    if action == "kassa":
        conn = get_conn()
        cur = conn.cursor()
        lines = mijoz_puli_lines(cur, worker, f"💰 {worker}dagi mijoz puli:")
        kb = mijoz_puli_keyboard(cur, worker, wid)
        conn.close()
        await query.edit_message_text("\n".join(lines), reply_markup=kb or back)
        return
    if action == "tarix":
        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT amount, settled, created_at FROM avanslar WHERE worker = ? COLLATE NOCASE "
            "ORDER BY created_at DESC LIMIT 20",
            (worker,),
        )
        rows = cur.fetchall()
        conn.close()
        if not rows:
            await query.edit_message_text(f"📜 {worker} — avans hali berilmagan.", reply_markup=back)
            return
        out = [f"📜 {worker} — avanslar (oxirgi {len(rows)} ta):", ""]
        for amount, settled, created_at in rows:
            d = created_at[:10].split("-")
            date = f"{d[2]}.{d[1]}.{d[0]}" if len(d) == 3 else created_at[:10]
            mark = "✔️ hisoblangan" if settled else "⏳ hisoblanmagan"
            out.append(f"{date} — {format_money(amount, 'som')}  ({mark})")
        await query.edit_message_text("\n".join(out), reply_markup=back)
        return
    if action == "avans":
        context.user_data["awaiting"] = "wk_avans"
        context.user_data["wk_worker"] = worker
        context.user_data["wk_wid"] = wid
        await query.edit_message_text(
            f"💵 {worker}ga qancha avans berdingiz?\n\nFaqat summani yozing (so'mda), masalan: 500000",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Bekor", callback_data=f"wk:w:{wid}")]]),
        )
        return


async def wk_avans_amount(update: Update, context: ContextTypes.DEFAULT_TYPE, text: str):
    worker = context.user_data.get("wk_worker")
    wid = context.user_data.get("wk_wid")
    cleaned = text.replace(" ", "").replace(",", "").replace(".", "").lower()
    for marker in ("so'm", "som", "sum"):
        if cleaned.endswith(marker):
            cleaned = cleaned[: -len(marker)]
    if not worker or not cleaned.isdigit() or int(cleaned) <= 0:
        await update.message.reply_text("Faqat summani raqam bilan yozing, masalan: 500000")
        return
    amount = int(cleaned)
    context.user_data["awaiting"] = None
    context.user_data["wk_worker"] = None
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO avanslar (worker, amount, settled, created_at) VALUES (?, ?, 0, ?)",
        (worker, amount, datetime.now(TASHKENT_TZ).isoformat()),
    )
    conn.commit()
    conn.close()
    await update.message.reply_text(
        f"✅ {worker} — avans {format_money(amount, 'som')} yozildi\n\n" + wk_summary(worker).split("\n", 2)[2],
        reply_markup=wk_keyboard(wid),
    )


def get_avans_total(cur, worker):
    cur.execute("SELECT SUM(amount) FROM avanslar WHERE worker = ? AND settled = 0", (worker,))
    return cur.fetchone()[0] or 0


async def maosh(update: Update, context: ContextTypes.DEFAULT_TYPE):
    owner = is_owner(update)
    linked_worker = get_linked_worker(update)

    if not owner and not linked_worker:
        await deny_access(update)
        return

    args = context.args
    conn = get_conn()
    cur = conn.cursor()

    if not owner:
        # Bog'langan ishchi - faqat O'ZINING maoshini ko'radi, boshqa argument shart emas.
        worker = linked_worker
        lines, worker_total, turi_totals = build_worker_maosh_lines(cur, worker)
        avans_total = get_avans_total(cur, worker)
        conn.close()

        if not lines:
            await update.message.reply_text(f"👷 {worker} — hozircha to'lanmagan ish yo'q.")
            return

        text_lines = [f"👷 {worker} — sizning to'lanmagan ishlaringiz:\n"]
        text_lines.extend(lines)
        text_lines.append("")
        text_lines.extend(format_turi_totals(turi_totals))
        text_lines.append(f"\n💰 Jami ishlagan: {format_money(worker_total, 'som')}")
        if avans_total:
            text_lines.append(f"💵 Avans olingan: {format_money(avans_total, 'som')}")
            text_lines.append(f"❗ Qolgan: {format_money(worker_total - avans_total, 'som')}")
        await send_chunked(update.message, text_lines)
        return

    if args:
        worker = " ".join(args)
        lines, worker_total, turi_totals = build_worker_maosh_lines(cur, worker)
        avans_total = get_avans_total(cur, worker)
        conn.close()

        if not lines:
            await update.message.reply_text(f"👷 {worker} — to'lanmagan ish topilmadi.")
            return

        text_lines = [f"👷 {worker} — to'lanmagan ishlar:\n"]
        text_lines.extend(lines)
        text_lines.append("")
        text_lines.extend(format_turi_totals(turi_totals))
        text_lines.append(f"\n💰 Jami ishlagan: {format_money(worker_total, 'som')}")
        if avans_total:
            text_lines.append(f"💵 Avans olingan: {format_money(avans_total, 'som')}")
            text_lines.append(f"❗ Qolgan: {format_money(worker_total - avans_total, 'som')}")
        text_lines.append(f"\nTo'langanda: /tolandi {worker}")
        await send_chunked(update.message, text_lines)
        return

    cur.execute(
        "SELECT DISTINCT worker FROM work_log WHERE paid = 0 ORDER BY worker"
    )
    workers_with_work = [row[0] for row in cur.fetchall()]
    cur.execute(
        "SELECT DISTINCT worker FROM avanslar WHERE settled = 0 ORDER BY worker"
    )
    workers_with_avans = [row[0] for row in cur.fetchall()]
    workers = sorted(set(workers_with_work) | set(workers_with_avans), key=str.lower)

    if not workers:
        conn.close()
        await update.message.reply_text("Hozircha hech kimga to'lanmagan ish yo'q.")
        return

    grand_total = 0
    grand_avans = 0
    all_lines = ["💰 To'lanmagan maoshlar:"]

    for worker in workers:
        lines, worker_total, turi_totals = build_worker_maosh_lines(cur, worker)
        avans_total = get_avans_total(cur, worker)
        grand_total += worker_total
        grand_avans += avans_total

        all_lines.append(f"\n👷 {worker}:")
        all_lines.extend(lines)
        all_lines.extend(f"  {t}" for t in format_turi_totals(turi_totals))
        all_lines.append(f"  Ishlagan: {format_money(worker_total, 'som')}")
        if avans_total:
            all_lines.append(f"  Avans: {format_money(avans_total, 'som')}")
            all_lines.append(f"  Qolgan: {format_money(worker_total - avans_total, 'som')}")

    conn.close()

    all_lines.append(f"\n\n💰 UMUMIY ISHLAGAN: {format_money(grand_total, 'som')}")
    if grand_avans:
        all_lines.append(f"💵 UMUMIY AVANS: {format_money(grand_avans, 'som')}")
        all_lines.append(f"❗ UMUMIY QOLGAN: {format_money(grand_total - grand_avans, 'som')}")
    all_lines.append("\nTo'langanda: /tolandi <ism>  |  Avans: /avans <ism> <summa>  |  Batafsil: /maosh <ism>")

    await send_chunked(update.message, all_lines)


async def avanstarix(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args:
        await update.message.reply_text(
            "Ishchining barcha avans tarixini (sana, summa, hisoblangan/hisoblanmagan) ko'rsatadi.\n\n"
            "Foydalanish: /avanstarix <ishchi ismi> [soni]\n"
            "Misol: /avanstarix Hojiakbar\n"
            "Misol (oxirgi 5 tasi): /avanstarix Hojiakbar 5"
        )
        return

    limit = 20
    name_parts = args
    if args[-1].isdigit():
        limit = int(args[-1])
        name_parts = args[:-1]
    worker = " ".join(name_parts).strip()
    if not worker:
        await update.message.reply_text("Ishchi ismini kiriting.\nMisol: /avanstarix Hojiakbar")
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT amount, settled, created_at FROM avanslar WHERE worker = ? COLLATE NOCASE "
        "ORDER BY created_at DESC LIMIT ?",
        (worker, limit),
    )
    rows = cur.fetchall()
    cur.execute(
        "SELECT COALESCE(SUM(amount),0) FROM avanslar WHERE worker = ? COLLATE NOCASE AND settled = 0",
        (worker,),
    )
    active_total = cur.fetchone()[0]
    cur.execute(
        "SELECT COALESCE(SUM(amount),0) FROM avanslar WHERE worker = ? COLLATE NOCASE",
        (worker,),
    )
    all_time_total = cur.fetchone()[0]
    conn.close()

    if not rows:
        await update.message.reply_text(f"👷 {worker} — hech qanday avans yozuvi topilmadi.")
        return

    lines = [f"💵 {worker} — avans tarixi (oxirgi {len(rows)} ta):\n"]
    for amount, settled, created_at in rows:
        date_part = created_at.split("T")[0] if created_at else "-"
        holat = "✅ hisoblangan" if settled else "⏳ hali hisoblanmagan"
        lines.append(f"• {format_money(amount, 'som')} — {date_part} ({holat})")

    lines.append(f"\n📊 Bot ishlay boshlaganidan buguncha jami avans: {format_money(all_time_total, 'som')}")
    if active_total:
        lines.append(f"⏳ Hali qarzga hisoblanmagan (qolgan) avans: {format_money(active_total, 'som')}")
    await update.message.reply_text("\n".join(lines))


async def avans(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if len(args) < 2 or not args[-1].isdigit():
        await update.message.reply_text(
            "Ishchiga hali barcha ishi tugamagan bo'lsa ham, oraliq pul (avans) berilganini "
            "qayd etadi — umumiy qarzdan avtomatik ayriladi.\n\n"
            "Foydalanish: /avans <ishchi ismi> <summa>\n"
            "Misol: /avans Hojiakbar 2000000"
        )
        return

    worker = " ".join(args[:-1])
    amount = int(args[-1])

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT SUM(total) FROM work_log WHERE worker = ? AND paid = 0", (worker,))
    work_total = cur.fetchone()[0] or 0
    cur.execute("SELECT SUM(amount) FROM avanslar WHERE worker = ? AND settled = 0", (worker,))
    prev_avans = cur.fetchone()[0] or 0

    now = datetime.now(TASHKENT_TZ).isoformat()
    cur.execute(
        "INSERT INTO avanslar (worker, amount, settled, created_at) VALUES (?, ?, 0, ?)",
        (worker, amount, now),
    )
    conn.commit()
    conn.close()

    qolgan = work_total - prev_avans - amount
    lines = [f"✅ {worker} — avans: {format_money(amount, 'som')} yozildi."]
    lines.append(f"\n📊 Ishlagan (jami): {format_money(work_total, 'som')}")
    lines.append(f"💵 Avans (jami, shu bilan): {format_money(prev_avans + amount, 'som')}")
    if qolgan > 0:
        lines.append(f"❗ Qolgan qarz: {format_money(qolgan, 'som')}")
    elif qolgan < 0:
        lines.append(f"⚠️ Ishlagan ishidan {format_money(abs(qolgan), 'som')} ko'proq avans olingan.")
    else:
        lines.append("✅ Hisob teng.")
    await update.message.reply_text("\n".join(lines))


async def tolandi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await deny_access(update)
        return

    args = context.args
    if not args:
        await update.message.reply_text(
            "Foydalanish: /tolandi <ishchi ismi>\nMisol: /tolandi Hojiakbar\n\n"
            "Faqat ma'lum sanagacha bo'lgan ishlarni to'lash: /tolandi <ism> <kun.oy>\n"
            "Misol: /tolandi Ibrohim 01.11  (1-noyabr ham kiradi)"
        )
        return

    if len(args) >= 2 and re.fullmatch(r"\d{1,2}[./]\d{1,2}([./]\d{2,4})?", args[-1]):
        await tolandi_sanagacha(update, context, " ".join(args[:-1]).strip(), args[-1])
        return

    worker = " ".join(args)
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT SUM(total), COUNT(*) FROM work_log WHERE worker = ? AND paid = 0", (worker,))
    total, count = cur.fetchone()
    cur.execute("SELECT SUM(amount) FROM avanslar WHERE worker = ? AND settled = 0", (worker,))
    avans_total = cur.fetchone()[0] or 0

    if not total and not avans_total:
        conn.close()
        await update.message.reply_text(f"👷 {worker} — to'lanmagan ish topilmadi.")
        return

    total = total or 0
    cur.execute("UPDATE work_log SET paid = 1 WHERE worker = ? AND paid = 0", (worker,))
    cur.execute("UPDATE avanslar SET settled = 1 WHERE worker = ? AND settled = 0", (worker,))
    conn.commit()
    conn.close()

    qoldiq = total - avans_total
    lines = [f"✅ {worker} — {format_money(total, 'som')} ({count} ta ish) to'landi deb belgilandi."]
    if avans_total:
        lines.append(f"💵 Bundan avval berilgan avans ({format_money(avans_total, 'som')}) hisobga olindi.")
        lines.append(f"➡️ Qo'shimcha to'lash kerak bo'lgan summa: {format_money(qoldiq, 'som')}")
    await update.message.reply_text("\n".join(lines))


def parse_kun_oy(text):
    parts = re.split(r"[./]", text)
    d, m = int(parts[0]), int(parts[1])
    today = date.today()
    if len(parts) > 2 and parts[2]:
        y = int(parts[2])
        y = y + 2000 if y < 100 else y
    else:
        y = today.year if (m, d) <= (today.month, today.day) else today.year - 1
    return date(y, m, d)


def tolandi_sanagacha_hisob(worker, cutoff):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT COALESCE(SUM(total),0), COUNT(*) FROM work_log WHERE worker = ? AND paid = 0 AND substr(created_at,1,10) <= ?",
        (worker, cutoff.isoformat()),
    )
    ish, count = cur.fetchone()
    cur.execute(
        "SELECT COALESCE(SUM(amount),0), COUNT(*) FROM avanslar WHERE worker = ? AND settled = 0 AND substr(created_at,1,10) <= ?",
        (worker, cutoff.isoformat()),
    )
    avans, avans_n = cur.fetchone()
    cur.execute(
        "SELECT COALESCE(SUM(total),0) FROM work_log WHERE worker = ? AND paid = 0 AND substr(created_at,1,10) > ?",
        (worker, cutoff.isoformat()),
    )
    keyin = cur.fetchone()[0]
    cur.execute(
        "SELECT COALESCE(SUM(amount),0) FROM avanslar WHERE worker = ? AND settled = 0 AND substr(created_at,1,10) > ?",
        (worker, cutoff.isoformat()),
    )
    keyin_avans = cur.fetchone()[0]
    conn.close()
    return ish, count, avans, avans_n, keyin, keyin_avans


async def tolandi_sanagacha(update, context, worker, sana_text):
    try:
        cutoff = parse_kun_oy(sana_text)
    except (ValueError, IndexError):
        await update.message.reply_text("Sanani tushunmadim. Misol: /tolandi Ibrohim 01.11")
        return
    names = known_worker_names()
    worker = names.get(worker.lower(), worker)
    ish, count, avans, avans_n, keyin, keyin_avans = tolandi_sanagacha_hisob(worker, cutoff)
    if not count and not avans_n:
        await update.message.reply_text(f"👷 {worker} — {cutoff:%d.%m.%Y} gacha to'lanmagan ish ham, avans ham yo'q.")
        return
    sana = cutoff.strftime("%d.%m.%Y")
    lines = [
        f"👷 {worker} — {sana} gacha (shu kun ham kiradi):",
        f"📊 Ishlagan: {format_money(ish, 'som')} ({count} ta yozuv)",
        f"💵 Shu davrdagi avanslar: {format_money(avans, 'som')}",
        f"➡️ Shu davr uchun qolgan to'lov: {format_money(ish - avans, 'som')}",
        "",
        f"📌 {sana} dan keyingi to'lanmagan ishlari: {format_money(keyin, 'som')}"
        + (f" (avans {format_money(keyin_avans, 'som')})" if keyin_avans else "")
        + " — bular qarz bo'lib qoladi.",
        "",
        "Shu davrni 'to'landi' deb belgilaymi?",
    ]
    context.user_data["tolandi_sana"] = (worker, cutoff.isoformat())
    await update.message.reply_text(
        "\n".join(lines),
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("✅ Ha, to'landi", callback_data="tls:ok"),
            InlineKeyboardButton("❌ Bekor", callback_data="tls:no"),
        ]]),
    )


async def tolandi_sana_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await query.answer("Bu faqat egasi uchun.", show_alert=True)
        return
    await query.answer()
    pending = context.user_data.pop("tolandi_sana", None)
    if query.data == "tls:no" or not pending:
        await query.edit_message_text("Bekor qilindi." if query.data == "tls:no" else "Bu so'rov eskirgan, qaytadan yozing.")
        return
    worker, cutoff_iso = pending
    ish, count, avans, avans_n, keyin, keyin_avans = tolandi_sanagacha_hisob(worker, date.fromisoformat(cutoff_iso))
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "UPDATE work_log SET paid = 1 WHERE worker = ? AND paid = 0 AND substr(created_at,1,10) <= ?",
        (worker, cutoff_iso),
    )
    cur.execute(
        "UPDATE avanslar SET settled = 1 WHERE worker = ? AND settled = 0 AND substr(created_at,1,10) <= ?",
        (worker, cutoff_iso),
    )
    conn.commit()
    conn.close()
    sana = date.fromisoformat(cutoff_iso).strftime("%d.%m.%Y")
    await query.edit_message_text(
        f"✅ {worker} — {sana} gacha bo'lgan ishlar to'landi deb belgilandi.\n"
        f"📊 Ishlagan: {format_money(ish, 'som')}, avans: {format_money(avans, 'som')}\n\n"
        f"📌 Qolgan qarz ({sana} dan keyin): {format_money(keyin - keyin_avans, 'som')}"
    )


async def job_oylik_hisobot(context: ContextTypes.DEFAULT_TYPE):
    if OWNER_ID is None:
        return

    tomorrow = date.today() + timedelta(days=1)
    if tomorrow.day != 1:
        return  # bugun oyning oxirgi kuni emas - hali eslatish vaqti kelmadi

    today = date.today()
    month_start = today.replace(day=1).isoformat()
    month_end = today.isoformat()

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT model, SUM(amount) as jami
        FROM orders
        WHERE status = 'bajarildi' AND (mod_type IS NULL OR mod_type != '-')
              AND bajarildi_at IS NOT NULL AND date(bajarildi_at) BETWEEN ? AND ?
        GROUP BY model
        ORDER BY jami DESC
        """,
        (month_start, month_end),
    )
    model_rows = cur.fetchall()
    conn.close()

    if not model_rows:
        return  # bu oy hech narsa sotilmagan - bekorga xabar yubormaymiz

    oy_nomlari = {
        1: "Yanvar", 2: "Fevral", 3: "Mart", 4: "Aprel", 5: "May", 6: "Iyun",
        7: "Iyul", 8: "Avgust", 9: "Sentyabr", 10: "Oktyabr", 11: "Noyabr", 12: "Dekabr",
    }
    lines = [f"📅 {oy_nomlari[today.month]} oyi yakuni — eng ko'p sotilgan modellar:\n"]
    medals = ["🥇", "🥈", "🥉"]
    for i, (model, jami) in enumerate(model_rows[:15]):
        prefix = medals[i] if i < 3 else f"{i + 1}."
        lines.append(f"{prefix} {model}: {jami} ta")

    await context.bot.send_message(chat_id=OWNER_ID, text="\n".join(lines))


async def job_kurs_yangilash(context: ContextTypes.DEFAULT_TYPE):
    """Har kuni ertalab Markaziy Bankdan joriy dollar kursini avtomatik olib, saqlaydi."""
    rate = fetch_cbu_usd_rate()
    if rate is not None:
        set_setting("kurs", str(rate))


async def job_muddat_eslatma(context: ContextTypes.DEFAULT_TYPE):
    if OWNER_ID is None:
        return

    groups = fetch_pending_order_groups()
    if not groups:
        return

    today = date.today()
    urgent = []
    for g in groups:
        deadline_date = date.fromisoformat(g["deadline"])
        days_left = (deadline_date - today).days
        if days_left <= 1:
            urgent.append(g)

    if not urgent:
        return  # dolzarb buyurtma yo'q - bekorga xabar yubormaymiz

    text = "🔔 Bugun/ertaga topshirilishi kerak (yoki muddati o'tgan) buyurtmalar:\n\n" + "\n\n".join(
        format_group_text(g) for g in urgent
    )
    await context.bot.send_message(chat_id=OWNER_ID, text=text)


async def job_buyurtma_eslatma(context: ContextTypes.DEFAULT_TYPE):
    if WORKER_CHAT_ID is None:
        return

    groups = fetch_pending_order_groups()
    if not groups:
        await context.bot.send_message(chat_id=WORKER_CHAT_ID, text="Hozircha bajarilmagan buyurtma yo'q.")
        return

    text = "\n\n".join(format_group_text(g) for g in groups)
    await context.bot.send_message(chat_id=WORKER_CHAT_ID, text=text)


async def job_kunlik_qoldiq(context: ContextTypes.DEFAULT_TYPE):
    if GROUP_CHAT_ID is None:
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT model, item, quantity FROM products ORDER BY model, item")
    rows = cur.fetchall()
    total_demand = compute_all_pending_demand(cur)
    qty_by_model = {}
    for model, item, quantity in rows:
        qty_by_model.setdefault(model, {})[item] = quantity
    spinka_blocks = {}
    conn.close()

    if not rows:
        return

    lines = ["📦 Kunlik zaxira qoldig'i:"]
    current_model = None
    any_reserved = False
    for model, item, quantity in rows:
        if model != current_model:
            if current_model is not None:
                lines.extend(spinka_blocks.get(current_model, []))
            lines.append(f"\n🔹 {model.capitalize()}")
            current_model = model
        reserved = total_demand.get((model, item), 0)
        if reserved:
            any_reserved = True
            free = quantity - reserved
            lines.append(
                f"{stock_indicator(quantity)} {item}: {quantity} ta (band: {reserved}, erkin: {free})"
            )
        else:
            lines.append(f"{stock_indicator(quantity)} {item}: {quantity} ta")
    if current_model is not None:
        lines.extend(spinka_blocks.get(current_model, []))
    if any_reserved:
        lines.append("\n📝 \"Band\" - hali 'kutilmoqda' bo'lgan buyurtmalarga ajratilgan miqdor.")

    # Telegram 4096 belgi chegarasi: uzun hisobotni qismlarga bo'lib yuboramiz
    text = "\n".join(lines)
    while text:
        if len(text) <= 3800:
            chunk, text = text, ""
        else:
            cut = text.rfind("\n\n", 0, 3800)
            if cut <= 0:
                cut = text.rfind("\n", 0, 3800)
            if cut <= 0:
                cut = 3800
            chunk, text = text[:cut], text[cut:].lstrip("\n")
        await context.bot.send_message(chat_id=GROUP_CHAT_ID, text=chunk)
    try:
        await context.bot.send_message(chat_id=GROUP_CHAT_ID, text=tayyor_modellar_text())
    except Exception as e:
        logger.warning("Tayyor modellar guruhga yuborilmadi: %s", e)


async def job_kam_qoldi(context: ContextTypes.DEFAULT_TYPE):
    if OWNER_ID is None:
        return

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT name, quantity FROM products WHERE quantity <= ? ORDER BY quantity ASC, name ASC",
        (LOW_STOCK_THRESHOLD,),
    )
    rows = cur.fetchall()
    conn.close()

    if not rows:
        return

    lines = [f"⚠️ Kam qolgan mahsulotlar ({LOW_STOCK_THRESHOLD} tadan kam):\n"]
    for name, quantity in rows:
        lines.append(f"• {name}: {quantity} ta")
    lines.append("\nKesish xizmatiga buyurtma berishni unutmang.")

    await context.bot.send_message(chat_id=OWNER_ID, text="\n".join(lines))


async def job_haftalik_hisobot(context: ContextTypes.DEFAULT_TYPE):
    if OWNER_ID is None:
        return

    week_ago = (datetime.now() - timedelta(days=7)).isoformat(timespec="seconds")

    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT product, SUM(amount) FROM transactions
        WHERE change_type = 'chiqim' AND created_at >= ?
        GROUP BY product ORDER BY SUM(amount) DESC
        """,
        (week_ago,),
    )
    sold_rows = cur.fetchall()

    cur.execute(
        """
        SELECT p.model, SUM(t.amount) FROM transactions t
        JOIN products p ON p.name = t.product
        WHERE t.change_type = 'chiqim' AND t.created_at >= ?
        GROUP BY p.model ORDER BY SUM(t.amount) DESC
        """,
        (week_ago,),
    )
    model_rows = cur.fetchall()
    conn.close()

    if not sold_rows:
        await context.bot.send_message(
            chat_id=OWNER_ID,
            text="📊 Haftalik hisobot:\n\nBu hafta hech qanday chiqim (sotuv) qayd etilmagan.",
        )
        return

    total_sold = sum(amount for _, amount in sold_rows)
    lines = [f"📊 Haftalik hisobot (oxirgi 7 kun):\n", f"Jami sotildi: {total_sold} ta\n"]

    lines.append("Mahsulotlar bo'yicha:")
    for product, amount in sold_rows:
        lines.append(f"• {product}: {amount} ta")

    if model_rows:
        top_model, top_amount = model_rows[0]
        lines.append(f"\n🏆 Eng ko'p sotilgan model: {top_model.capitalize()} ({top_amount} ta)")

    await context.bot.send_message(chat_id=OWNER_ID, text="\n".join(lines))


async def global_error_handler(update, context: ContextTypes.DEFAULT_TYPE):
    """Har qanday kutilmagan xato yuz berganda, uni to'g'ridan-to'g'ri egaga
    Telegram orqali yuboradi - Railway loglariga kirishning hojati bo'lmaydi.
    Vaqtinchalik tarmoq uzilishlari (bot avtomatik qayta ulanadi) - jim o'tkaziladi,
    faqat logga yoziladi, egaga xabar yuborilmaydi."""
    import traceback

    tb = "".join(traceback.format_exception(type(context.error), context.error, context.error.__traceback__))
    tb_short = tb[-3500:]  # Telegram xabar uzunligi cheklangan

    logging.error("Kutilmagan xato:\n%s", tb)

    if isinstance(context.error, NetworkError):
        return  # vaqtinchalik tarmoq muammosi - bot o'zi qayta urinadi, egani bezovta qilmaymiz

    if OWNER_ID is not None:
        update_info = ""
        if isinstance(update, Update) and update.effective_message:
            update_info = f"Xabar: {update.effective_message.text}\n\n"
        try:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=f"🐞 Botda kutilmagan xato yuz berdi:\n\n{update_info}```\n{tb_short}\n```",
                parse_mode="Markdown",
            )
        except Exception:
            # Markdown yuborish muvaffaqiyatsiz bo'lsa (masalan tracebackda maxsus
            # belgilar bo'lsa), oddiy (formatsiz) matn bilan qayta urinamiz -
            # shunda xato haqida xabar HAR DOIM yetib boradi, jim yo'qolib qolmaydi.
            try:
                await context.bot.send_message(
                    chat_id=OWNER_ID,
                    text=f"🐞 Botda kutilmagan xato yuz berdi:\n\n{update_info}{tb_short}",
                )
            except Exception:
                pass  # ikkinchi urinish ham muvaffaqiyatsiz bo'lsa, jim o'tkazamiz


def main():
    token = os.environ.get("BOT_TOKEN")
    if token:
        token = token.strip()  # Railway'ga joylashtirilganda tasodifan qo'shilib qoladigan
                                 # bo'sh qator/probel tokenni buzib qo'yishining oldini oladi.
    if not token:
        raise SystemExit(
            "BOT_TOKEN muhit o'zgaruvchisi topilmadi. "
            "Botni ishga tushirishdan oldin BOT_TOKEN ni sozlang."
        )

    init_db()

    async def _set_group_menu(application):
        """Guruhlardagi "Menu" tugmasida /tayyor ko'rinsin (shaxsiy chat menyusiga tegmaydi)."""
        try:
            from telegram import BotCommand, BotCommandScopeAllGroupChats

            await application.bot.set_my_commands(
                [BotCommand("tayyor", "Hozir tayyor komplektlar"), BotCommand("zakaz", "🆕 Zakaz berish")],
                scope=BotCommandScopeAllGroupChats(),
            )
        except Exception as e:
            logger.warning("Guruh menyusi o'rnatilmadi: %s", e)

    app = Application.builder().token(token).post_init(_set_group_menu).build()
    app.add_handler(CommandHandler(["start", "yordam", "help"], start))
    app.add_handler(CommandHandler("chatid", chatid))
    app.add_handler(CommandHandler("buyurtmaguruhi", buyurtmaguruhi))
    app.add_handler(CommandHandler("zakaz", zk_start))
    app.add_handler(CommandHandler("zakaztugma", zakaztugma))
    app.add_handler(CommandHandler("zakazraqam", zakazraqam))
    app.add_handler(CommandHandler("aksessuar", aksessuar_cmd))
    app.add_handler(CommandHandler("aksessuarochir", aksessuarochir))
    app.add_handler(CommandHandler("aksessuarqoshish", aksessuarqoshish))
    app.add_handler(CommandHandler("aiqoida", aiqoida))
    app.add_handler(CommandHandler("nazorat", nazorat_cmd))
    app.add_handler(CommandHandler("chala", chala_cmd))
    app.add_handler(CommandHandler("kirimxabar", kirimxabar_cmd))
    app.add_handler(CallbackQueryHandler(chala_callback, pattern=r"^ch:"))
    app.add_handler(CommandHandler("aiqoidaochir", aiqoidaochir))
    app.add_handler(CallbackQueryHandler(zk_callback, pattern=r"^zk:"))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['qoldiq']}$"), qoldiq))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['modellar']}$"), modellar))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['buyurtmalar']}$"), buyurtmalar))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['yordam']}$"), start))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['mijozlar']}$"), mijozlar_button))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['kirim']}$"), kirim_button))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['chiqim']}$"), chiqim_button))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['yangi_buyurtma']}$"), buyurtma_button))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['spinka']}$"), spinka_button))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['oyna']}$"), oyna_button))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['tayyor_modellar']}$"), tayyor_modellar))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['ishchilar']}$"), ishchilar_button))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['furnitura']}$"), furnitura_button))
    app.add_handler(CallbackQueryHandler(fur_callback, pattern=r"^fur:"))
    app.add_handler(CommandHandler("furyukla", furyukla))
    app.add_handler(MessageHandler(filters.Regex(f"^{MENU_BUTTONS['mijoz_puli']}$"), mijoz_puli_button))
    app.add_handler(CallbackQueryHandler(wk_callback, pattern=r"^wk:"))
    app.add_handler(MessageHandler(filters.Regex(f"^{FINISH_BUTTON}$"), tayyor_button))
    app.add_handler(MessageHandler(
        (filters.TEXT | filters.PHOTO) & filters.ChatType.GROUPS & ~filters.COMMAND & filters.UpdateType.MESSAGE,
        group_order_intake,
    ))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_awaiting_text))
    app.add_handler(CommandHandler("kirim", kirim))
    app.add_handler(CommandHandler("chiqim", chiqim))
    app.add_handler(CommandHandler("qoldiq", qoldiq))
    app.add_handler(CommandHandler("modellar", modellar))
    app.add_handler(CommandHandler("komplektlar", komplektlar))
    app.add_handler(CommandHandler("tarix", tarix))
    app.add_handler(CommandHandler("ochir", ochir))
    app.add_handler(CommandHandler("tozalash", tozalash))
    app.add_handler(CommandHandler("buyurtmalartozalash", buyurtmalartozalash))
    app.add_handler(CommandHandler("modelnomi", modelnomi))
    app.add_handler(CommandHandler("modelochirish", modelochirish))
    app.add_handler(CommandHandler("detalochirish", detalochirish))
    app.add_handler(CommandHandler("komplekttarkibi", komplekttarkibi))
    app.add_handler(CommandHandler("xomkirim", xomkirim))
    app.add_handler(CommandHandler("xomqoldiq", xomqoldiq))
    app.add_handler(CommandHandler("butkirim", butkirim))
    app.add_handler(CommandHandler("furkirim", butkirim))
    app.add_handler(CommandHandler("butqoldiq", butqoldiq))
    app.add_handler(CommandHandler("furqoldiq", butqoldiq))
    app.add_handler(CommandHandler("buttuzatish", buttuzatish))
    app.add_handler(CommandHandler("furtuzatish", buttuzatish))
    app.add_handler(CommandHandler("butqoida", butqoida))
    app.add_handler(CommandHandler("furqoida", butqoida))
    app.add_handler(CommandHandler("buttarix", buttarix))
    app.add_handler(CommandHandler("furtarix", buttarix))
    app.add_handler(CommandHandler("xomtarkibi", xomtarkibi))
    app.add_handler(CommandHandler("xommodeltarkibi", xommodeltarkibi))
    app.add_handler(CommandHandler("xomtarkibiochirish", xomtarkibiochirish))
    app.add_handler(CommandHandler("xomnomi", xomnomi))
    app.add_handler(CommandHandler("oynatasdiq", oynatasdiq))
    app.add_handler(CommandHandler("kirimkimlar", kirimkimlar))
    app.add_handler(CommandHandler("upakovkachilar", upakovkachilar))
    app.add_handler(CommandHandler("kirimhuquqi", kirimhuquqi))
    app.add_handler(CallbackQueryHandler(kk_callback, pattern=r"^kk:"))
    app.add_handler(CallbackQueryHandler(nm_callback, pattern=r"^nm:"))
    app.add_handler(CallbackQueryHandler(xq_callback, pattern=r"^xq:"))
    app.add_handler(CommandHandler("xomtarkiblar", xomtarkiblar))
    app.add_handler(CommandHandler("xomkirimlar", xomkirimlar))
    app.add_handler(CommandHandler("kirimtuzatish", kirimtuzatish))
    app.add_handler(CommandHandler("hisobtuzatish", hisobtuzatish))
    app.add_handler(CommandHandler("mijoztuzatish", mijoztuzatish))
    app.add_handler(CommandHandler("kurs", kurs_command))
    app.add_handler(CommandHandler("tolovtuzatish", tolovtuzatish))
    app.add_handler(CommandHandler("dastavka", dastavka_toggle))
    app.add_handler(CommandHandler("buyurtmatuzatish", buyurtmatuzatish))
    app.add_handler(CommandHandler("muddattuzatish", muddattuzatish))
    app.add_handler(CommandHandler("buyurtmaraqam", buyurtmaraqam))
    app.add_handler(CommandHandler("buyurtmaizoh", buyurtmaizoh))
    app.add_handler(TypeHandler(Update, fix_pasted_command), group=-2)
    app.add_handler(TypeHandler(Update, log_incoming_update), group=-1)
    app.add_handler(CommandHandler("versiya", versiya))
    app.add_handler(CommandHandler("zaxiranusxa", zaxiranusxa))
    app.add_handler(CommandHandler("buyurtmasana", buyurtmasana))
    app.add_handler(CommandHandler("buyurtmamodel", buyurtmamodel))
    app.add_handler(CommandHandler("buyurtmaqoshish", buyurtmaqoshish))
    app.add_handler(CommandHandler("komplektqilish", komplektqilish))
    app.add_handler(CommandHandler("modelstatistika", modelstatistika))
    app.add_handler(CommandHandler("buyurtmatarix", buyurtmatarix))
    app.add_handler(CommandHandler("spinkaqoqildi", spinkaqoqildi))
    app.add_handler(CommandHandler("spinkanarxlar", spinkanarxlar))
    app.add_handler(CommandHandler("spinkanarxlar110", spinkanarxlar110))
    app.add_handler(CommandHandler("spinka", spinka_button))
    app.add_handler(CallbackQueryHandler(spinka_callback, pattern=r"^sp:"))
    app.add_handler(CallbackQueryHandler(sd_callback, pattern=r"^sd:"))
    app.add_handler(CallbackQueryHandler(dk_callback, pattern=r"^dk:"))
    app.add_handler(CommandHandler("oyna", oyna_button))
    app.add_handler(CallbackQueryHandler(oyna_callback, pattern=r"^oy:"))
    app.add_handler(CommandHandler("spinkaochirish", spinkaochirish))
    app.add_handler(CommandHandler("spinkasoni", spinkasoni))
    app.add_handler(CommandHandler("spinkatarix", spinkatarix))
    app.add_handler(CommandHandler("spinkaqoldiq", spinkaqoldiq))
    app.add_handler(CommandHandler("yetmaydi", yetmaydi))
    app.add_handler(CommandHandler("kirimmodeltuzatish", kirimmodeltuzatish))
    app.add_handler(CommandHandler("kirimbekor", kirimbekor))
    app.add_handler(CommandHandler("ishchinomitolash", ishchinomitolash))
    app.add_handler(CommandHandler("ishchiochirish", ishchiochirish))
    app.add_handler(CommandHandler("nolniytuzatish", nolniytuzatish))
    app.add_handler(CommandHandler("yigishtuzatish", yigishtuzatish))
    app.add_handler(CommandHandler("ishchibuyurtmalari", ishchibuyurtmalari))
    app.add_handler(CommandHandler("buyurtmaishchisi", buyurtmaishchisi))
    app.add_handler(CommandHandler("qoshimchadetal", qoshimchadetal))
    app.add_handler(CommandHandler("qoshimchadetalochirish", qoshimchadetalochirish))
    app.add_handler(CommandHandler("narxochirish", narxochirish))
    app.add_handler(CommandHandler("qoshimchadetallar", qoshimchadetallar))
    app.add_handler(CommandHandler("tartibbelgila", tartibbelgila))
    app.add_handler(CommandHandler("modeltartib", modeltartib))
    app.add_handler(CommandHandler("tartib", tartib_korish))
    app.add_handler(CommandHandler("narx", narx))
    app.add_handler(CommandHandler("modelnarx", modelnarx))
    app.add_handler(CommandHandler("narxlar", narxlar))
    app.add_handler(CommandHandler("narxtozalash", narxtozalash))
    app.add_handler(CommandHandler("ishchilar", ishchilar))
    app.add_handler(CommandHandler("ishchiulash", ishchiulash))
    app.add_handler(CommandHandler("maosh", maosh))
    app.add_handler(CommandHandler("maoshdebug", maoshdebug))
    app.add_handler(CommandHandler("kopsotilgan", kopsotilgan))
    app.add_handler(CommandHandler("mijozhisob", mijozhisob))
    app.add_handler(CommandHandler("tolandi", tolandi))
    app.add_handler(CommandHandler("avans", avans))
    app.add_handler(CommandHandler("avanstarix", avanstarix))
    app.add_handler(CommandHandler("detalnomi", detalnomi))
    app.add_handler(CommandHandler("royxatga", royxatga))
    app.add_handler(CommandHandler("buyurtma", buyurtma))
    app.add_handler(CommandHandler("buyurtmalar", buyurtmalar))
    app.add_handler(CommandHandler("bajarildi", bajarildi))
    app.add_handler(CommandHandler("bekor", bekor))
    app.add_handler(CommandHandler("guruhlash", guruhlash))
    app.add_handler(CommandHandler("buyurtmaochirish", buyurtmaochirish))
    app.add_handler(CommandHandler("topshirilganibekor", topshirilganibekor))
    app.add_handler(CallbackQueryHandler(model_callback, pattern=r"^model:"))
    app.add_handler(CallbackQueryHandler(mijoz_callback, pattern=r"^mij:"))
    app.add_handler(CallbackQueryHandler(mijoz_tolov_callback, pattern=r"^mjt:"))
    app.add_handler(CallbackQueryHandler(ob_callback, pattern=r"^ob:"))
    app.add_handler(CallbackQueryHandler(orddone_callback, pattern=r"^orddone:"))
    app.add_handler(CallbackQueryHandler(chiqdi_callback, pattern=r"^chiqdi:"))
    app.add_handler(CallbackQueryHandler(sanoq_callback, pattern=r"^sq:"))
    app.add_handler(CallbackQueryHandler(bq_callback, pattern=r"^bq:"))
    app.add_handler(CallbackQueryHandler(pc_callback, pattern=r"^pc:"))
    app.add_handler(CallbackQueryHandler(tolandi_sana_callback, pattern=r"^tls:"))
    app.add_handler(CallbackQueryHandler(kassa_olindi_callback, pattern=r"^ko:"))
    app.add_handler(CallbackQueryHandler(sanoq_fix_callback, pattern=r"^sqf:"))
    app.add_handler(CommandHandler("sanoq", sanoq_tarix))
    app.add_handler(CallbackQueryHandler(qaytdi_callback, pattern=r"^qaytdi:"))
    app.add_handler(CommandHandler("yolda", yolda))
    app.add_handler(CommandHandler("holat", holat))
    app.add_handler(CommandHandler("tayyor", tayyor_modellar))
    app.add_handler(CommandHandler("kassa", kassa))
    app.add_handler(CommandHandler("kassaoldim", kassaoldim))
    app.add_handler(CallbackQueryHandler(kassa_callback, pattern=r"^kas:"))
    app.add_handler(CommandHandler("eslatmasinov", eslatmasinov))
    app.add_handler(CommandHandler("chiqdihuquqi", chiqdihuquqi))
    app.add_handler(CallbackQueryHandler(markdastavka_callback, pattern=r"^markdastavka:"))
    app.add_handler(CallbackQueryHandler(neww_callback, pattern=r"^neww:"))
    app.add_handler(CallbackQueryHandler(workerdone_callback, pattern=r"^workerdone:"))
    app.add_handler(CallbackQueryHandler(sb_callback, pattern=r"^sb:"))
    app.add_handler(CallbackQueryHandler(gord_callback, pattern=r"^gord:"))
    app.add_handler(CallbackQueryHandler(gold_callback, pattern=r"^gold:"))
    app.add_handler(CommandHandler("yozilmagan", yozilmagan))
    app.add_handler(CommandHandler("ai", ai_buyruq))

    if app.job_queue is not None:
        # Har kuni ertalab soat 9:00 (Toshkent vaqti) kam qolgan mahsulotlarni tekshiradi.
        app.job_queue.run_daily(
            job_kam_qoldi, time=time(hour=9, minute=0, tzinfo=TASHKENT_TZ)
        )
        # Har kuni ertalab soat 9:00 (Toshkent vaqti) guruhga to'liq qoldiqni yuboradi.
        # Har kuni ertalab soat 8:00 da Markaziy Bank kursini avtomatik yangilaydi.
        app.job_queue.run_daily(
            job_kurs_yangilash, time=time(hour=8, minute=0, tzinfo=TASHKENT_TZ)
        )
        app.job_queue.run_daily(
            job_kunlik_qoldiq, time=time(hour=9, minute=0, tzinfo=TASHKENT_TZ)
        )
        # Har kuni ertalab soat 9:00 (Toshkent vaqti) egaga bugun/ertaga/o'tgan
        # muddatli buyurtmalarni alohida eslatib turadi.
        app.job_queue.run_daily(
            job_muddat_eslatma, time=time(hour=9, minute=0, tzinfo=TASHKENT_TZ)
        )
        # Har kuni soat 9:00 va 14:00 da ishchiga bajarilmagan buyurtmalarni eslatadi.
        app.job_queue.run_daily(
            job_buyurtma_eslatma, time=time(hour=9, minute=0, tzinfo=TASHKENT_TZ)
        )
        app.job_queue.run_daily(
            job_buyurtma_eslatma, time=time(hour=14, minute=0, tzinfo=TASHKENT_TZ)
        )
        # Har yakshanba kuni soat 20:00 (Toshkent vaqti) haftalik hisobot yuboradi.
        app.job_queue.run_daily(
            job_haftalik_hisobot,
            time=time(hour=20, minute=0, tzinfo=TASHKENT_TZ),
            days=(6,),
        )
        # Har kuni soat 21:00 da tekshiradi - agar bugun oyning oxirgi kuni bo'lsa,
        # shu oyning eng ko'p sotilgan modellari haqida hisobot yuboradi.
        app.job_queue.run_daily(
            job_oylik_hisobot, time=time(hour=21, minute=0, tzinfo=TASHKENT_TZ)
        )
        # Har kuni soat 18:00 da guruhdan kelgan, lekin botga yozilmagan zakazlarni eslatadi.
        app.job_queue.run_daily(
            job_yozilmagan_eslatma, time=time(hour=18, minute=0, tzinfo=TASHKENT_TZ)
        )
        # Har kuni 8:20 da upakovkachi va spinkachilarga shaxsiy eslatma.
        app.job_queue.run_daily(
            job_ishchi_eslatma, time=time(hour=8, minute=20, tzinfo=TASHKENT_TZ)
        )
        # Har kuni 8:30 da holat hisoboti (manfiy qoldiq, muddati o'tgan, yo'lda, kirim yo'q, yozilmagan).
        app.job_queue.run_daily(
            job_holat_hisobot, time=time(hour=8, minute=30, tzinfo=TASHKENT_TZ)
        )
        # Har kuni 21:00 da bazaning zaxira nusxasini egaga yuboradi.
        app.job_queue.run_daily(
            job_kunlik_zaxira, time=time(hour=21, minute=0, tzinfo=TASHKENT_TZ)
        )
        # Furnitura: chegaraga yetganda darhol (har daqiqada tekshiradi) va har kuni 8:35 da eslatma.
        app.job_queue.run_repeating(job_fur_alert_flush, interval=60, first=60)
        app.job_queue.run_daily(
            job_fur_eslatma, time=time(hour=8, minute=35, tzinfo=TASHKENT_TZ)
        )
    else:
        logger.warning(
            "job_queue mavjud emas - avtomatik ogohlantirish va hisobot ishlamaydi. "
            "requirements.txt da 'python-telegram-bot[job-queue]' borligini tekshiring."
        )

    if OWNER_ID is None:
        logger.warning(
            "OWNER_ID sozlanmagan - hamma foydalanuvchi kirim/chiqim qila oladi."
        )
    else:
        logger.info("OWNER_ID sozlangan: %s", OWNER_ID)

    logger.info("Bot ishga tushdi...")
    app.add_error_handler(global_error_handler)

    _wrap_commands_for_logging(app)
    app.run_polling()


if __name__ == "__main__":
    main()
