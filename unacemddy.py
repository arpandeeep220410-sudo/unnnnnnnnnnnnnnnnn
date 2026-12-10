import asyncio
import datetime
import json
import os
import re
import sqlite3
import tempfile
import time
from collections import deque

import aiohttp
from aiogram import Bot, Dispatcher, F, types
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from playwright.async_api import async_playwright

# ==========================================
# ⚙️ CONFIGURATION (RAILWAY READY)
# ==========================================
BOT_TOKEN = "9031677704:AAHNDI8oy1QzaMydh0QDE5iO-fPBkdIcTa8"
ADMIN_ID = "1856777407"  # <-- Replace 0 with your Telegram numeric user ID

DATA_DIR = os.getenv("DATA_DIR", ".")
os.makedirs(DATA_DIR, exist_ok=True)

DB_PATH = os.path.join(DATA_DIR, "unacademy_bot.db")
USER_CONFIG_FILE = os.path.join(DATA_DIR, "users_data.json")

FILE_LOCK = asyncio.Lock()
DB_LOCK = asyncio.Lock()


def is_admin(user_id: int) -> bool:
    return ADMIN_ID != 0 and int(user_id) == int(ADMIN_ID)


# ==========================================
# 🗄️ DATABASE SETUP (Global Deduplication)
# ==========================================
def init_db():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS processed_phones (
                phone TEXT PRIMARY KEY,
                status TEXT,
                details TEXT,
                processed_at REAL
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def _sync_is_phone_processed(phone: str) -> bool:
    conn = sqlite3.connect(DB_PATH, timeout=30)
    try:
        row = conn.execute(
            "SELECT 1 FROM processed_phones WHERE phone=?", (phone,)
        ).fetchone()
        return row is not None
    finally:
        conn.close()


def _sync_mark_phone_processed(phone: str, status: str, details: str = ""):
    conn = sqlite3.connect(DB_PATH, timeout=30)
    try:
        conn.execute(
            """
            INSERT OR REPLACE INTO processed_phones(phone, status, details, processed_at)
            VALUES(?,?,?,?)
            """,
            (phone, status, details, time.time()),
        )
        conn.commit()
    finally:
        conn.close()


def _sync_get_global_success_count() -> int:
    conn = sqlite3.connect(DB_PATH, timeout=30)
    try:
        count = conn.execute(
            "SELECT COUNT(*) FROM processed_phones WHERE status='success'"
        ).fetchone()[0]
        return int(count)
    finally:
        conn.close()


async def is_phone_processed(phone: str) -> bool:
    async with DB_LOCK:
        return await asyncio.to_thread(_sync_is_phone_processed, phone)


async def mark_phone_processed(phone: str, status: str, details: str = ""):
    async with DB_LOCK:
        await asyncio.to_thread(_sync_mark_phone_processed, phone, status, details)


async def get_global_success_count() -> int:
    async with DB_LOCK:
        return await asyncio.to_thread(_sync_get_global_success_count)


init_db()


# ==========================================
# 💾 USER DATA MANAGEMENT (Per User)
# ==========================================
def _sync_load_users_data() -> dict:
    if not os.path.exists(USER_CONFIG_FILE):
        return {}
    try:
        with open(USER_CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _sync_save_users_data(data: dict):
    dir_name = os.path.dirname(os.path.abspath(USER_CONFIG_FILE))
    os.makedirs(dir_name, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=dir_name, prefix=".users_", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, USER_CONFIG_FILE)
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


def _default_user_record() -> dict:
    return {
        "refer_link": "",
        "firebase_urls": [],
        "state_name": "Assam",
        "goal_name": "UPSC CSE",
        "stats": {"hits": 0, "processed": 0},
    }


async def get_user_data(user_id: int) -> dict:
    async with FILE_LOCK:
        def _op():
            data = _sync_load_users_data()
            uid = str(user_id)
            if uid not in data or not isinstance(data[uid], dict):
                data[uid] = _default_user_record()
                _sync_save_users_data(data)
            else:
                defaults = _default_user_record()
                for k, v in defaults.items():
                    if k not in data[uid]:
                        data[uid][k] = v
            return data[uid]

        return await asyncio.to_thread(_op)


async def update_user_data(user_id: int, key: str, value):
    async with FILE_LOCK:
        def _op():
            data = _sync_load_users_data()
            uid = str(user_id)
            if uid not in data or not isinstance(data[uid], dict):
                data[uid] = _default_user_record()
            data[uid][key] = value
            _sync_save_users_data(data)

        await asyncio.to_thread(_op)


async def add_user_firebase_urls(user_id: int, new_urls: list[str]) -> tuple[int, int]:
    async with FILE_LOCK:
        def _op():
            data = _sync_load_users_data()
            uid = str(user_id)
            if uid not in data or not isinstance(data[uid], dict):
                data[uid] = _default_user_record()

            existing_urls = list(dict.fromkeys(data[uid].get("firebase_urls", [])))
            existing_set = set(existing_urls)
            added = 0

            for raw_url in new_urls:
                url = raw_url.strip()
                if not url:
                    continue
                if "firebaseio.com" in url or "firebasedatabase.app" in url:
                    if not url.startswith("http://") and not url.startswith("https://"):
                        url = "https://" + url
                    if not url.endswith("/"):
                        url += "/"
                    if url not in existing_set:
                        existing_set.add(url)
                        existing_urls.append(url)
                        added += 1

            data[uid]["firebase_urls"] = existing_urls
            _sync_save_users_data(data)
            return added, len(existing_urls)

        return await asyncio.to_thread(_op)


async def increment_user_hit(user_id: int):
    async with FILE_LOCK:
        def _op():
            data = _sync_load_users_data()
            uid = str(user_id)
            if uid not in data or not isinstance(data[uid], dict):
                data[uid] = _default_user_record()
            stats = data[uid].setdefault("stats", {"hits": 0, "processed": 0})
            stats["hits"] = int(stats.get("hits", 0)) + 1
            stats["processed"] = int(stats.get("processed", 0)) + 1
            _sync_save_users_data(data)

        await asyncio.to_thread(_op)


async def increment_user_processed(user_id: int):
    async with FILE_LOCK:
        def _op():
            data = _sync_load_users_data()
            uid = str(user_id)
            if uid not in data or not isinstance(data[uid], dict):
                data[uid] = _default_user_record()
            stats = data[uid].setdefault("stats", {"hits": 0, "processed": 0})
            stats["processed"] = int(stats.get("processed", 0)) + 1
            _sync_save_users_data(data)

        await asyncio.to_thread(_op)


async def get_all_users_summary() -> dict:
    async with FILE_LOCK:
        return await asyncio.to_thread(_sync_load_users_data)


# ==========================================
# 👤 USER SESSION (Memory State)
# ==========================================
class UserSession:
    def __init__(self, user_id: int):
        self.user_id = user_id
        self.is_scanning = False
        self.stop_event = asyncio.Event()
        self.scan_task: asyncio.Task | None = None
        self.status_task: asyncio.Task | None = None
        self.last_status_text: str = ""

        self.stats = {
            "hits": 0,
            "otp_success": 0,
            "processed": 0,
            "skipped": 0,
            "devices_found": 0,
        }
        self.logs = deque(maxlen=12)
        self.current_panel = "None"

    def log(self, msg: str):
        timestamp = datetime.datetime.now().strftime("%H:%M:%S")
        formatted = f"[{timestamp}] {msg}"
        self.logs.append(formatted)
        print(f"User {self.user_id} | {formatted}", flush=True)


SESSIONS: dict[int, UserSession] = {}


def get_session(user_id: int) -> UserSession:
    if user_id not in SESSIONS:
        SESSIONS[user_id] = UserSession(user_id)
    return SESSIONS[user_id]


# ==========================================
# 🤖 BOT SETUP
# ==========================================
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher(storage=MemoryStorage())


class States(StatesGroup):
    WAIT_FB_URLS = State()
    WAIT_USER_REFER = State()


# ==========================================
# 🎛️ KEYBOARDS
# ==========================================
def main_menu_kb(user_id: int = 0) -> InlineKeyboardMarkup:
    kb = [
        [
            InlineKeyboardButton(text="▶️ Start Scan", callback_data="start_scan"),
            InlineKeyboardButton(text="⏹ Stop Scan", callback_data="stop_scan"),
        ],
        [
            InlineKeyboardButton(text="📊 Live Status", callback_data="status"),
            InlineKeyboardButton(text="📄 My Panels", callback_data="view_panels"),
        ],
        [
            InlineKeyboardButton(text="🔗 Set My Refer Link", callback_data="set_user_refer"),
            InlineKeyboardButton(text="➕ Add My Firebase", callback_data="add_fb"),
        ],
    ]
    if is_admin(user_id):
        kb.append([InlineKeyboardButton(text="🛡️ Admin Stats", callback_data="admin_stats")])
    return InlineKeyboardMarkup(inline_keyboard=kb)


def back_kb(user_id: int = 0) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="🔙 Back to Menu", callback_data="back")]]
    )


# ==========================================
# 🚀 COMMANDS & NAVIGATION
# ==========================================
@dp.message(CommandStart())
async def cmd_start(message: types.Message, state: FSMContext):
    await state.clear()
    user_id = message.from_user.id
    user_data = await get_user_data(user_id)
    global_hits = await get_global_success_count()

    refer = user_data.get("refer_link", "")
    refer_display = (refer[:40] + "...") if len(refer) > 40 else (refer if refer else "❌ Not Set")
    panels_count = len(user_data.get("firebase_urls", []))
    role_badge = "🛡️ Admin" if is_admin(user_id) else "👤 User"

    text = (
        f"🤖 <b>Unacademy Auto Register Bot</b> ({role_badge})\n\n"
        f"🆔 User ID: <code>{user_id}</code>\n"
        f"🔗 Your Refer: <code>{refer_display}</code>\n"
        f"📄 Your Panels: <b>{panels_count}</b>\n"
        f"🏆 Global Success: <b>{global_hits}</b>\n\n"
        f"<i>Pehle Refer Link aur Firebase Panels set karein, fir Scan start karein.</i>"
    )
    await message.answer(text, reply_markup=main_menu_kb(user_id))


@dp.callback_query(F.data == "back")
async def cb_back(c: types.CallbackQuery, state: FSMContext):
    await c.answer()
    await state.clear()
    await c.message.edit_text("🤖 <b>Main Menu</b>", reply_markup=main_menu_kb(c.from_user.id))


@dp.callback_query(F.data == "admin_stats")
async def cb_admin_stats(c: types.CallbackQuery):
    if not is_admin(c.from_user.id):
        await c.answer("Access denied.", show_alert=True)
        return
    await c.answer()
    all_users = await get_all_users_summary()
    global_hits = await get_global_success_count()
    active_scans = sum(1 for s in SESSIONS.values() if s.is_scanning)

    text = (
        f"🛡️ <b>Admin Overview</b>\n\n"
        f"👥 Total Users: <b>{len(all_users)}</b>\n"
        f"▶️ Active Scans: <b>{active_scans}</b>\n"
        f"🏆 Global Success: <b>{global_hits}</b>\n"
    )
    await c.message.edit_text(text, reply_markup=back_kb(c.from_user.id))


# ==========================================
# 🔗 SET USER REFER LINK
# ==========================================
@dp.callback_query(F.data == "set_user_refer")
async def cb_set_user_refer(c: types.CallbackQuery, state: FSMContext):
    await c.answer()
    user_data = await get_user_data(c.from_user.id)
    current = user_data.get("refer_link") or "Not Set"

    await state.set_state(States.WAIT_USER_REFER)
    await c.message.edit_text(
        f"🔗 <b>Your Current Refer Link:</b>\n<code>{current}</code>\n\n"
        f"Apna naya Unacademy Referral link bhejein:",
        reply_markup=back_kb(c.from_user.id),
    )


@dp.message(States.WAIT_USER_REFER, F.text)
async def process_user_refer(m: types.Message, state: FSMContext):
    link = m.text.strip()
    if "unacademy.com" not in link or not link.startswith(("http://", "https://")):
        await m.answer("❌ Valid Unacademy URL (https://...) nahi hai. Dobara bhejein.")
        return

    await update_user_data(m.from_user.id, "refer_link", link)
    await state.clear()
    await m.answer(
        f"✅ <b>Aapka Referral Link set ho gaya!</b>\n\n<code>{link}</code>",
        reply_markup=main_menu_kb(m.from_user.id),
    )


# ==========================================
# ➕ ADD FIREBASE (For Every User)
# ==========================================
@dp.callback_query(F.data == "add_fb")
async def cb_add_fb(c: types.CallbackQuery, state: FSMContext):
    await c.answer()
    await state.set_state(States.WAIT_FB_URLS)
    await c.message.edit_text(
        "📝 <b>Send Firebase URLs</b> (one per line) or upload a `.txt` file.\n\n"
        "Aap ek saath multiple links bhej sakte hain.",
        reply_markup=back_kb(c.from_user.id),
    )


@dp.message(States.WAIT_FB_URLS, F.text)
async def process_fb_text(m: types.Message, state: FSMContext):
    urls = [line.strip() for line in m.text.splitlines() if line.strip()]
    await save_new_fbs(m, urls)
    await state.clear()


@dp.message(States.WAIT_FB_URLS, F.document)
async def process_fb_txt(m: types.Message, state: FSMContext):
    if not m.document.file_name or not m.document.file_name.lower().endswith(".txt"):
        await m.answer("❌ Please upload a .txt file.")
        return
    file = await bot.get_file(m.document.file_id)
    file_content = await bot.download_file(file.file_path)
    text = file_content.read().decode("utf-8", errors="ignore")
    urls = [line.strip() for line in text.splitlines() if line.strip()]
    await save_new_fbs(m, urls)
    await state.clear()


async def save_new_fbs(message: types.Message, new_urls: list[str]):
    added, total = await add_user_firebase_urls(message.from_user.id, new_urls)
    await message.answer(
        f"✅ Added <b>{added}</b> new Firebase panels.\nTotal Panels: <b>{total}</b>",
        reply_markup=main_menu_kb(message.from_user.id),
    )


@dp.callback_query(F.data == "view_panels")
async def cb_view_panels(c: types.CallbackQuery):
    await c.answer()
    user_data = await get_user_data(c.from_user.id)
    urls = user_data.get("firebase_urls", [])

    if not urls:
        await c.message.edit_text(
            "📄 Aapne abhi tak koi panel add nahi kiya.",
            reply_markup=back_kb(c.from_user.id),
        )
        return

    text = "📄 <b>Your Saved Panels:</b>\n\n"
    for idx, url in enumerate(urls[:20]):
        clean_u = url.replace("https://", "").replace("http://", "")
        text += f"{idx + 1}. <code>{clean_u}</code>\n"
    if len(urls) > 20:
        text += f"\n...and {len(urls) - 20} more."

    await c.message.edit_text(text, reply_markup=back_kb(c.from_user.id))


# ==========================================
# 🎭 PLAYWRIGHT AUTOMATION (Core Logic)
# ==========================================
async def trigger_otp_on_page(page, session: UserSession, phone: str, refer_link: str) -> bool:
    await page.goto(refer_link, wait_until="domcontentloaded", timeout=45000)
    phone_input = page.locator("input[type='tel']").first
    await phone_input.wait_for(state="visible", timeout=15000)
    await phone_input.fill(phone)

    send_btn = page.locator("button:has-text('Send OTP'), button:has-text('Get OTP')").first
    await send_btn.wait_for(state="visible", timeout=10000)
    await send_btn.click()
    await asyncio.sleep(2)
    session.log(f"📤 OTP triggered for {phone}")
    return True


async def complete_registration_on_page(
    page,
    session: UserSession,
    phone: str,
    otp: str,
    state_name: str,
    goal_name: str,
) -> bool:
    session.log(f"🌐 Completing registration: {phone}")
    try:
        otp_input = page.locator(
            "input[placeholder='One time password'], input[placeholder*='OTP' i], input[type='tel']"
        )
        # Prefer dedicated OTP field if present, else fallback to second tel/number input
        dedicated_otp = page.locator(
            "input[placeholder='One time password'], input[placeholder*='OTP' i]"
        ).first
        if await dedicated_otp.count() > 0:
            await dedicated_otp.wait_for(state="visible", timeout=10000)
            await dedicated_otp.fill(otp)
        else:
            count = await otp_input.count()
            target = otp_input.nth(1 if count > 1 else 0)
            await target.wait_for(state="visible", timeout=10000)
            await target.fill(otp)

        state_trigger = page.locator("text='Select - State of residence'").first
        if await state_trigger.count() > 0:
            await state_trigger.click()
            await page.locator(f"text='{state_name}'").first.click()

        verify_btn = page.locator("button:has-text('Verify OTP')").first
        await verify_btn.wait_for(state="visible", timeout=10000)
        await verify_btn.click()

        goal_trigger = page.locator("text='Goal'").first
        if await goal_trigger.count() > 0:
            await goal_trigger.wait_for(state="visible", timeout=15000)
            await goal_trigger.click()
            await page.locator(f"text='{goal_name}'").first.click()

        submit_btn = page.locator(
            "button:has-text('Submit'), button:has-text('Get Lottery Number')"
        ).first
        if await submit_btn.count() > 0 and await submit_btn.is_visible():
            await submit_btn.click()
            await asyncio.sleep(2)

        session.log(f"✅ Registration Success: {phone}")
        return True
    except Exception as e:
        session.log(f"❌ Web Error ({phone}): {str(e)[:60]}")
        return False


# ==========================================
# 🔥 FIREBASE SCANNER
# ==========================================
def clean_phone(raw) -> str | None:
    if not raw:
        return None
    digits = re.sub(r"\D", "", str(raw))
    if len(digits) >= 10:
        return digits[-10:]
    return None


def _extract_otp_from_payload(payload) -> str | None:
    """Safely search Firebase JSON values/strings for a standalone 6-digit OTP."""
    if isinstance(payload, dict):
        # Prioritize common OTP / SMS / message keys first
        priority_keys = ("otp", "code", "sms", "message", "body", "text", "msg")
        for pk in priority_keys:
            for k, v in payload.items():
                if pk in str(k).lower():
                    found = _extract_otp_from_payload(v)
                    if found:
                        return found
        for v in payload.values():
            found = _extract_otp_from_payload(v)
            if found:
                return found
    elif isinstance(payload, list):
        for item in reversed(payload):
            found = _extract_otp_from_payload(item)
            if found:
                return found
    elif isinstance(payload, (str, int)):
        s = str(payload)
        # Look for OTP context first, then standalone 6 digits
        ctx_match = re.search(r"(?:otp|code|password|pin)[^0-9]{0,12}(\d{6})\b", s, re.I)
        if ctx_match:
            return ctx_match.group(1)
        m = re.search(r"(?<!\d)(\d{6})(?!\d)", s)
        if m:
            return m.group(1)
    return None


async def get_firebase_devices(
    http_session: aiohttp.ClientSession,
    user_session: UserSession,
    panel_url: str,
) -> list[tuple[str, str]]:
    devices: list[tuple[str, str]] = []
    seen_phones: set[str] = set()
    panel_name = panel_url.replace("https://", "").replace("http://", "").split(".")[0]
    timeout = aiohttp.ClientTimeout(total=10)

    try:
        async with http_session.get(f"{panel_url}clients.json", timeout=timeout) as r:
            if r.status == 200:
                data = await r.json(content_type=None)
                if isinstance(data, dict) and data:
                    for cid, info in data.items():
                        phone = clean_phone(cid)
                        if not phone and isinstance(info, dict):
                            for k in ("phone", "mobile", "number", "mobNo", "phoneNumber"):
                                if k in info:
                                    phone = clean_phone(info[k])
                                    break
                        if phone and phone not in seen_phones:
                            seen_phones.add(phone)
                            devices.append((str(cid), phone))
                    if devices:
                        user_session.log(f"🔥 {panel_name}: {len(devices)} devices")
                        return devices

        async with http_session.get(f"{panel_url}.json?shallow=true", timeout=timeout) as r:
            if r.status == 200:
                data = await r.json(content_type=None)
                if isinstance(data, dict) and data:
                    for k in data.keys():
                        phone = clean_phone(k)
                        if phone and phone not in seen_phones:
                            seen_phones.add(phone)
                            devices.append((str(k), phone))
                    if devices:
                        user_session.log(f"🔥 {panel_name}: {len(devices)} devices (root)")
                        return devices

        user_session.log(f"⚠️ {panel_name}: No valid devices")
    except asyncio.CancelledError:
        raise
    except Exception as e:
        user_session.log(f"❌ {panel_name} error: {str(e)[:40]}")
    return devices


async def poll_firebase_otp(
    http_session: aiohttp.ClientSession,
    user_session: UserSession,
    panel_url: str,
    device_id: str,
    timeout: int = 45,
) -> str | None:
    paths = [
        f'messages/{device_id}.json?orderBy="$key"&limitToLast=5',
        f"{device_id}.json",
    ]
    start_time = time.time()
    req_timeout = aiohttp.ClientTimeout(total=6)
    user_session.log(f"⏳ Waiting OTP: {device_id[:12]}")

    while time.time() - start_time < timeout:
        if user_session.stop_event.is_set() or not user_session.is_scanning:
            return None
        for path in paths:
            try:
                async with http_session.get(f"{panel_url}{path}", timeout=req_timeout) as r:
                    if r.status == 200:
                        payload = await r.json(content_type=None)
                        otp = _extract_otp_from_payload(payload)
                        if otp:
                            user_session.log(f"🔑 OTP Found: {otp}")
                            return otp
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
        await asyncio.sleep(3)

    user_session.log(f"❌ OTP Timeout: {device_id[:12]}")
    return None


# ==========================================
# 📊 LIVE STATUS UPDATER
# ==========================================
def build_status_text(user_id: int, session: UserSession) -> str:
    log_text = "\n".join(session.logs) if session.logs else "No logs yet."
    st = session.stats
    return (
        f"📊 <b>YOUR PROGRESS (ID: {user_id})</b>\n"
        f"🎯 Current Panel: <code>{session.current_panel}</code>\n\n"
        f"📈 <b>STATS</b>\n"
        f"🎯 Hits: {st['hits']} 🎉\n"
        f"📩 OTPs Success: {st['otp_success']}\n"
        f"🔄 Processed: {st['processed']}\n"
        f"⏭️ Skipped: {st['skipped']}\n"
        f"📱 Devices Found: {st['devices_found']}\n\n"
        f"🛰️ <b>LIVE LOGS:</b>\n"
        f"<code>{log_text}</code>"
    )


async def update_status_message(chat_id: int, message_id: int, user_id: int):
    session = get_session(user_id)
    text = build_status_text(user_id, session)
    if text == session.last_status_text:
        return

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="🔄 Refresh", callback_data="status"),
                InlineKeyboardButton(text="🔙 Back", callback_data="back"),
            ]
        ]
    )
    try:
        await bot.edit_message_text(
            text, chat_id=chat_id, message_id=message_id, reply_markup=kb
        )
        session.last_status_text = text
    except Exception:
        pass


async def auto_status_updater(chat_id: int, message_id: int, user_id: int):
    session = get_session(user_id)
    try:
        while session.is_scanning and not session.stop_event.is_set():
            await update_status_message(chat_id, message_id, user_id)
            await asyncio.sleep(4)
        await update_status_message(chat_id, message_id, user_id)
    except asyncio.CancelledError:
        pass


@dp.callback_query(F.data == "status")
async def cb_status(c: types.CallbackQuery):
    await c.answer()
    session = get_session(c.from_user.id)
    session.last_status_text = ""
    await update_status_message(c.message.chat.id, c.message.message_id, c.from_user.id)


# ==========================================
# ▶️ SCAN WORKER LOOP
# ==========================================
async def run_scanner_loop(chat_id: int, user_id: int):
    session = get_session(user_id)
    user_data = await get_user_data(user_id)

    urls = user_data.get("firebase_urls", [])
    refer_link = user_data.get("refer_link", "")
    state_name = user_data.get("state_name", "Assam")
    goal_name = user_data.get("goal_name", "UPSC CSE")

    session.log("🚀 Scan Task Started")

    try:
        async with aiohttp.ClientSession() as http_session, async_playwright() as p:
            browser = await p.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            try:
                for idx, url in enumerate(urls):
                    if not session.is_scanning or session.stop_event.is_set():
                        break

                    panel_name = url.replace("https://", "").replace("http://", "").split(".")[0]
                    session.current_panel = panel_name
                    session.log(f"[{idx + 1}/{len(urls)}] Scanning {panel_name}")

                    devices = await get_firebase_devices(http_session, session, url)
                    session.stats["devices_found"] += len(devices)

                    if not devices:
                        continue

                    for device_id, phone in devices:
                        if not session.is_scanning or session.stop_event.is_set():
                            break

                        if await is_phone_processed(phone):
                            session.stats["skipped"] += 1
                            continue

                        session.log(f"📱 Processing {phone}...")
                        context = await browser.new_context()
                        page = await context.new_page()

                        try:
                            await trigger_otp_on_page(page, session, phone, refer_link)
                            otp = await poll_firebase_otp(
                                http_session, session, url, device_id, timeout=45
                            )

                            if otp:
                                session.stats["otp_success"] += 1
                                success = await complete_registration_on_page(
                                    page, session, phone, otp, state_name, goal_name
                                )
                                session.stats["processed"] += 1

                                if success:
                                    session.stats["hits"] += 1
                                    await mark_phone_processed(
                                        phone, "success", f"Registered by {user_id}"
                                    )
                                    await increment_user_hit(user_id)
                                else:
                                    session.stats["skipped"] += 1
                                    await mark_phone_processed(
                                        phone, "failed", "Web Automation Failed"
                                    )
                                    await increment_user_processed(user_id)
                            else:
                                session.stats["processed"] += 1
                                session.stats["skipped"] += 1
                                await mark_phone_processed(phone, "failed", "OTP Timeout")
                                await increment_user_processed(user_id)

                        except asyncio.CancelledError:
                            raise
                        except Exception as e:
                            session.stats["processed"] += 1
                            session.stats["skipped"] += 1
                            session.log(f"❌ Trigger Error: {str(e)[:45]}")
                            await mark_phone_processed(phone, "failed", "Trigger Error")
                            await increment_user_processed(user_id)
                        finally:
                            await context.close()

                        await asyncio.sleep(3)
            finally:
                await browser.close()
    except asyncio.CancelledError:
        session.log("🛑 Scan Task Cancelled")
    finally:
        session.is_scanning = False
        session.current_panel = "None"
        session.log("🏁 Scan Task Finished")


# ==========================================
# 🎮 START / STOP
# ==========================================
@dp.callback_query(F.data == "start_scan")
async def cb_start_scan(c: types.CallbackQuery):
    user_id = c.from_user.id
    session = get_session(user_id)
    await c.answer()

    if session.is_scanning and session.scan_task and not session.scan_task.done():
        await c.message.answer("⚠️ Scan already running!")
        return

    user_data = await get_user_data(user_id)
    if not user_data.get("refer_link"):
        await c.message.answer("❌ Pehle apna Refer Link set karein!")
        return

    if not user_data.get("firebase_urls"):
        await c.message.answer("❌ Pehle apne Firebase Panels add karein!")
        return

    session.is_scanning = True
    session.stop_event.clear()
    session.logs.clear()
    session.last_status_text = ""
    session.stats = {
        "hits": 0,
        "otp_success": 0,
        "processed": 0,
        "skipped": 0,
        "devices_found": 0,
    }

    msg = await c.message.answer("▶️ Scan started! Check Live Status...")
    session.scan_task = asyncio.create_task(run_scanner_loop(c.message.chat.id, user_id))
    session.status_task = asyncio.create_task(
        auto_status_updater(c.message.chat.id, msg.message_id, user_id)
    )


@dp.callback_query(F.data == "stop_scan")
async def cb_stop_scan(c: types.CallbackQuery):
    user_id = c.from_user.id
    session = get_session(user_id)
    await c.answer()

    if not session.is_scanning:
        await c.message.answer("⚠️ No scan is running.")
        return

    session.is_scanning = False
    session.stop_event.set()
    if session.scan_task and not session.scan_task.done():
        session.scan_task.cancel()
    if session.status_task and not session.status_task.done():
        session.status_task.cancel()

    session.log("⏹️ Scan Stopped by User")
    await c.message.answer("⏹️ Scanning stopped.")


# ==========================================
# 🏁 MAIN EXECUTION
# ==========================================
async def main():
    print("🚀 Starting Unacademy Bot on Railway...", flush=True)
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Bot stopped.", flush=True)
