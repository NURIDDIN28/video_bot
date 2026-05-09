import os
import sys
import asyncio
import logging
import re
import time
import uuid
from datetime import datetime
from typing import Optional, List, Dict, Any

from dotenv import load_dotenv
import aiohttp
from aiohttp import web
import yt_dlp
import aiosqlite
from cachetools import TTLCache

from aiogram import Bot, Dispatcher, types, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import CommandStart, Command, BaseFilter, CommandObject
from aiogram.types import Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton, FSInputFile
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.exceptions import TelegramAPIError

# ==========================================
# CONFIG & INITIALIZATION
# ==========================================
load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
ADMIN_IDS = [int(id_str) for id_str in os.getenv("ADMIN_IDS", "").split(",") if id_str.strip()]
DB_NAME = os.getenv("DB_NAME", "saas_bot.db")
TEMP_DIR = os.getenv("TEMP_DIR", "./temp")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
PORT = int(os.getenv("PORT", "8080"))

# Telegram limit is ~50MB for bots without local API server
TELEGRAM_MAX_SIZE_MB = 49.5  
MAX_CONCURRENT_DOWNLOADS = 5

if not BOT_TOKEN:
    sys.exit("Error: BOT_TOKEN is missing in .env")

os.makedirs(TEMP_DIR, exist_ok=True)

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("bot.log"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("MediaDownloaderSaaS")

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
storage = MemoryStorage()
dp = Dispatcher(storage=storage)
router = Router()
dp.include_router(router)

bot_username = ""

# Anti-memory-leak Cache: Max 10,000 URLs, TTL = 1 hour (3600 seconds)
url_cache = TTLCache(maxsize=10000, ttl=3600)

# Semaphore to prevent Thread Pool and Server exhaustion
dl_semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)

# ==========================================
# DATABASE MODULE (ASYNC aiosqlite)
# ==========================================
class AsyncDatabase:
    def __init__(self, db_name: str):
        self.db_name = db_name
        self.conn: Optional[aiosqlite.Connection] = None

    async def connect(self):
        self.conn = await aiosqlite.connect(self.db_name)
        self.conn.row_factory = aiosqlite.Row
        await self.setup_tables()

    async def setup_tables(self):
        tables = [
            """CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                full_name TEXT,
                registered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_activity TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                download_count INTEGER DEFAULT 0,
                is_premium BOOLEAN DEFAULT FALSE,
                premium_until TIMESTAMP,
                is_banned BOOLEAN DEFAULT FALSE,
                referred_by INTEGER
            )""",
            """CREATE TABLE IF NOT EXISTS admins (
                user_id INTEGER PRIMARY KEY,
                role TEXT DEFAULT 'admin',
                added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TABLE IF NOT EXISTS downloads (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                url TEXT,
                platform TEXT,
                quality TEXT,
                file_size INTEGER,
                downloaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(user_id) REFERENCES users(user_id)
            )""",
            """CREATE TABLE IF NOT EXISTS channels (
                channel_id INTEGER PRIMARY KEY,
                channel_username TEXT,
                channel_url TEXT,
                is_active BOOLEAN DEFAULT TRUE
            )""",
            """CREATE TABLE IF NOT EXISTS analytics (
                date DATE PRIMARY KEY,
                new_users INTEGER DEFAULT 0,
                total_downloads INTEGER DEFAULT 0
            )"""
        ]
        for query in tables:
            await self.conn.execute(query)
        
        for admin_id in ADMIN_IDS:
            await self.conn.execute("INSERT OR IGNORE INTO admins (user_id, role) VALUES (?, 'super_admin')", (admin_id,))
        await self.conn.commit()

    async def add_user(self, user_id: int, username: str, full_name: str, referred_by: int = None):
        try:
            await self.conn.execute(
                "INSERT INTO users (user_id, username, full_name, referred_by) VALUES (?, ?, ?, ?)",
                (user_id, username, full_name, referred_by)
            )
            await self.conn.execute(
                "INSERT INTO analytics (date, new_users) VALUES (DATE('now'), 1) ON CONFLICT(date) DO UPDATE SET new_users = new_users + 1"
            )
            await self.conn.commit()
            return True
        except aiosqlite.IntegrityError:
            await self.conn.execute("UPDATE users SET last_activity = CURRENT_TIMESTAMP WHERE user_id = ?", (user_id,))
            await self.conn.commit()
            return False

    async def get_user(self, user_id: int) -> Optional[aiosqlite.Row]:
        async with self.conn.execute("SELECT * FROM users WHERE user_id = ?", (user_id,)) as cursor:
            return await cursor.fetchone()

    async def is_admin(self, user_id: int) -> bool:
        async with self.conn.execute("SELECT * FROM admins WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            return row is not None

    async def increment_download(self, user_id: int, url: str, platform: str, quality: str, file_size: int = 0):
        await self.conn.execute("UPDATE users SET download_count = download_count + 1 WHERE user_id = ?", (user_id,))
        await self.conn.execute(
            "INSERT INTO downloads (user_id, url, platform, quality, file_size) VALUES (?, ?, ?, ?, ?)",
            (user_id, url, platform, quality, file_size)
        )
        await self.conn.execute(
            "INSERT INTO analytics (date, total_downloads) VALUES (DATE('now'), 1) ON CONFLICT(date) DO UPDATE SET total_downloads = total_downloads + 1"
        )
        await self.conn.commit()

    async def get_required_channels(self):
        async with self.conn.execute("SELECT channel_id, channel_url FROM channels WHERE is_active = TRUE") as cursor:
            return await cursor.fetchall()
            
    async def add_channel(self, channel_id: int, channel_url: str):
        await self.conn.execute("INSERT OR IGNORE INTO channels (channel_id, channel_url, is_active) VALUES (?, ?, TRUE)", (channel_id, channel_url))
        await self.conn.commit()

    async def remove_channel(self, channel_id: int):
        await self.conn.execute("DELETE FROM channels WHERE channel_id = ?", (channel_id,))
        await self.conn.commit()

db = AsyncDatabase(DB_NAME)

# ==========================================
# SECURITY & MIDDLEWARE
# ==========================================
class ThrottlingMiddleware:
    def __init__(self, rate_limit: float = 1.0):
        self.rate_limit = rate_limit
        self.cache = TTLCache(maxsize=10000, ttl=self.rate_limit * 2)

    async def __call__(self, handler, event: Message, data: dict):
        if not isinstance(event, Message):
            return await handler(event, data)
            
        user_id = event.from_user.id
        current_time = time.time()
        
        if user_id in self.cache:
            last_time = self.cache[user_id]
            if current_time - last_time < self.rate_limit:
                logger.warning(f"Flood control: {user_id} dropped.")
                return
                
        self.cache[user_id] = current_time
        return await handler(event, data)

dp.message.middleware(ThrottlingMiddleware(rate_limit=1.5))

async def check_subscription(user_id: int, bot: Bot) -> bool:
    channels = await db.get_required_channels()
    if not channels:
        return True
    
    for channel in channels:
        try:
            member = await bot.get_chat_member(chat_id=channel['channel_id'], user_id=user_id)
            if member.status in ['left', 'kicked']:
                return False
        except Exception as e:
            logger.error(f"Error checking channel {channel['channel_id']}: {e}")
            continue
    return True

# ==========================================
# KEYBOARDS
# ==========================================
def get_main_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👤 Profile", callback_data="my_profile")],
        [InlineKeyboardButton(text="ℹ️ Help", callback_data="help_menu"),
         InlineKeyboardButton(text="🌍 Supported Sites", callback_data="supported_sites")]
    ])

def get_admin_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📊 Statistics", callback_data="admin_stats")],
        [InlineKeyboardButton(text="📢 Broadcast", callback_data="admin_broadcast")],
        [InlineKeyboardButton(text="➕ Add Channel", callback_data="admin_add_channel"),
         InlineKeyboardButton(text="➖ Remove Channel", callback_data="admin_remove_channel")]
    ])

def get_subscription_keyboard(channels):
    buttons = []
    for i, ch in enumerate(channels):
        buttons.append([InlineKeyboardButton(text=f"📢 Channel {i+1}", url=ch['channel_url'])])
    buttons.append([InlineKeyboardButton(text="✅ I Subscribed", callback_data="check_sub")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)

# ==========================================
# DOWNLOADER ENGINE (with Retry + Smart Bypass)
# ==========================================
import glob
import copy

def _detect_browser_cookies() -> Optional[str]:
    """Kompyuterda o'rnatilgan brauzerdan cookies ni avtomatik topadi."""
    for browser in ['chrome', 'edge', 'firefox', 'opera', 'brave']:
        try:
            test_opts = {'quiet': True, 'no_warnings': True, 'cookiesfrombrowser': (browser,)}
            with yt_dlp.YoutubeDL(test_opts) as ydl:
                ydl.cookiejar  # noqa: brauzer mavjudligini tekshiradi
            logger.info(f"Browser cookies topildi: {browser}")
            return browser
        except Exception:
            continue
    return None

DETECTED_BROWSER = _detect_browser_cookies()

class DownloaderEngine:
    VIDEO_FORMATS = ['best[ext=mp4]/best', 'bestvideo+bestaudio/best', 'best']
    AUDIO_FORMATS = ['bestaudio/best', 'best']
    
    def detect_platform(self, url: str) -> str:
        url = url.lower()
        if 'instagram.com' in url: return 'instagram'
        if 'tiktok.com' in url: return 'tiktok'
        if 'youtube.com' in url or 'youtu.be' in url: return 'youtube'
        if 'facebook.com' in url or 'fb.watch' in url: return 'facebook'
        return 'unknown'

    def _base_opts(self, task_id: str) -> dict:
        opts = {
            'outtmpl': f'{TEMP_DIR}/{task_id}.%(ext)s',
            'quiet': True,
            'no_warnings': True,
            'ignoreerrors': False,
            'noplaylist': True,
            'socket_timeout': 30,
            'retries': 5,
            'fragment_retries': 5,
            'extractor_retries': 3,
            'http_headers': {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36',
                'Accept-Language': 'en-US,en;q=0.9',
            },
        }
        # Cookies: avval cookies.txt, keyin brauzerdan avtomatik
        if os.path.exists('cookies.txt'):
            opts['cookiefile'] = 'cookies.txt'
        elif DETECTED_BROWSER:
            opts['cookiesfrombrowser'] = (DETECTED_BROWSER,)
        return opts

    def _find_downloaded_file(self, task_id: str, ext_hint: str) -> Optional[str]:
        exact = f"{TEMP_DIR}/{task_id}.{ext_hint}"
        if os.path.exists(exact):
            return exact
        found = glob.glob(f"{TEMP_DIR}/{task_id}.*")
        return found[0] if found else None

    async def download_media(self, url: str, format_type: str, task_id: str) -> str:
        base_opts = self._base_opts(task_id)

        if format_type == 'audio':
            base_opts['postprocessors'] = [{
                'key': 'FFmpegExtractAudio',
                'preferredcodec': 'mp3',
                'preferredquality': '192',
            }]
            ext_hint = 'mp3'
            formats_to_try = self.AUDIO_FORMATS
        else:
            base_opts['merge_output_format'] = 'mp4'
            ext_hint = 'mp4'
            formats_to_try = self.VIDEO_FORMATS

        last_err = None
        for attempt, fmt in enumerate(formats_to_try):
            run_opts = copy.deepcopy(base_opts)
            run_opts['format'] = fmt
            try:
                def _do_download(o, u):
                    with yt_dlp.YoutubeDL(o) as ydl:
                        ydl.extract_info(u, download=True)
                await asyncio.to_thread(_do_download, run_opts, url)
                
                path = self._find_downloaded_file(task_id, ext_hint)
                if path:
                    return path
            except Exception as e:
                last_err = e
                logger.warning(f"Urinish {attempt+1}/{len(formats_to_try)} xato ({fmt}): {e}")
                # Xatolikdan keyin qolgan fayllarni tozalash
                for f in glob.glob(f"{TEMP_DIR}/{task_id}.*"):
                    try: os.remove(f)
                    except: pass
                await asyncio.sleep(1)

        raise last_err or Exception("Barcha urinishlar muvaffaqiyatsiz tugadi.")

downloader = DownloaderEngine()

def _cleanup_task_files(task_id: str):
    for f in glob.glob(f"{TEMP_DIR}/{task_id}.*"):
        try: os.remove(f)
        except: pass

# ==========================================
# USER HANDLERS
# ==========================================
@router.message(CommandStart())
async def cmd_start(message: Message, command: CommandObject = None):
    user = message.from_user
    referred_by = None
    if command and command.args:
        try: referred_by = int(command.args)
        except ValueError: pass

    await db.add_user(user.id, user.username, user.full_name, referred_by)
    
    if not await check_subscription(user.id, message.bot):
        channels = await db.get_required_channels()
        return await message.answer(
            "👋 <b>Xush kelibsiz!</b>\n\nBotdan foydalanish uchun quyidagi kanallarga obuna bo'ling:",
            reply_markup=get_subscription_keyboard(channels)
        )

    welcome_text = (
        f"👋 Salom <b>{user.full_name}</b>!\n\n"
        "🔗 Menga quyidagi tarmoqlardan havola (link) yuboring:\n"
        "• Instagram (Reels, Posts, Stories)\n"
        "• TikTok (Suv belgisiz)\n"
        "• YouTube (Shorts, Video, Audio)\n"
        "• Facebook (Video)\n\n"
        "⚡️ Men sizga uni tezda yuklab beraman!"
    )
    await message.answer(welcome_text, reply_markup=get_main_keyboard())

@router.callback_query(F.data == "check_sub")
async def process_sub_check(callback: CallbackQuery):
    if await check_subscription(callback.from_user.id, callback.bot):
        await callback.message.edit_text("✅ Obuna uchun rahmat! Menga havola yuborishingiz mumkin.")
    else:
        await callback.answer("❌ Hali barcha kanallarga obuna bo'lmadingiz!", show_alert=True)

@router.callback_query(F.data == "my_profile")
async def show_profile(callback: CallbackQuery):
    user = await db.get_user(callback.from_user.id)
    if not user:
        return await callback.answer("Profil ma'lumotlarini yuklashda xatolik", show_alert=True)
        
    text = (
        f"👤 <b>Sizning Profilingiz</b>\n\n"
        f"🆔 ID: <code>{user['user_id']}</code>\n"
        f"📥 Yuklashlar: {user['download_count']}\n"
        f"📅 Qo'shilgan sana: {user['registered_at'].split(' ')[0]}\n\n"
        f"♾️ Status: Cheksiz yuklash (Freemium)"
    )
    await callback.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Orqaga", callback_data="home")]
    ]))

@router.callback_query(F.data == "home")
async def go_home(callback: CallbackQuery):
    await callback.message.edit_text("🔗 Menga havola (link) yuboring.", reply_markup=get_main_keyboard())

# ==========================================
# DOWNLOAD HANDLER
# ==========================================
url_pattern = re.compile(r'https?://(?:[-\w.]|(?:%[\da-fA-F]{2}))+')

@router.message(F.text.regexp(url_pattern))
async def handle_url(message: Message):
    user_id = message.from_user.id
    url = message.text.strip()
    
    if not await check_subscription(user_id, message.bot):
        channels = await db.get_required_channels()
        return await message.answer("Avval obuna bo'ling:", reply_markup=get_subscription_keyboard(channels))

    platform = downloader.detect_platform(url)
    if platform == 'unknown':
        return await message.answer("❌ Noto'g'ri havola. Faqat Instagram, TikTok, YouTube yoki Facebook qo'llab-quvvatlanadi.")

    status_msg = await message.answer("⏳ <i>Havola tekshirilmoqda...</i>")
    
    if platform == 'youtube':
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🎥 Video", callback_data=f"dl_vid_{message.message_id}")],
            [InlineKeyboardButton(text="🎵 Audio (MP3)", callback_data=f"dl_aud_{message.message_id}")]
        ])
        url_cache[message.message_id] = url
        await status_msg.edit_text("🎬 Formatni tanlang:", reply_markup=kb)
    else:
        await process_download(message, status_msg, url, platform, 'video')

@router.callback_query(F.data.startswith("dl_"))
async def handle_format_selection(callback: CallbackQuery):
    parts = callback.data.split("_")
    fmt = "audio" if parts[1] == "aud" else "video"
    msg_id = int(parts[2])
    url = url_cache.get(msg_id)
    
    if not url:
        return await callback.answer("Kechirasiz, seans eskirgan. Linkni qayta yuboring.", show_alert=True)
        
    await callback.message.edit_text(f"⏳ <i>{fmt} tayyorlanmoqda...</i>")
    await process_download(callback.message.reply_to_message or callback.message, callback.message, url, 'youtube', fmt)

async def process_download(message: Message, status_msg: Message, url: str, platform: str, fmt: str):
    user_id = message.from_user.id
    task_id = f"user_{user_id}_{uuid.uuid4().hex[:8]}"
    
    async with dl_semaphore:
        try:
            await status_msg.edit_text("⏳ <i>Yuklab olinmoqda... Bir oz vaqt olishi mumkin.</i>")
            file_path = await downloader.download_media(url, format_type=fmt, task_id=task_id)
            
            if not file_path or not os.path.exists(file_path):
                raise FileNotFoundError("Fayl topilmadi.")
                
            file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
            if file_size_mb > TELEGRAM_MAX_SIZE_MB:
                _cleanup_task_files(task_id)
                return await status_msg.edit_text(
                    f"❌ Fayl hajmi juda katta ({file_size_mb:.1f}MB).\n"
                    f"Telegram botlar uchun maksimal hajm 50MB."
                )
            
            await status_msg.edit_text("⏳ <i>Telegramga yuklanmoqda...</i>")
            
            file = FSInputFile(file_path)
            global bot_username
            caption = f"📥 <b>@{bot_username} orqali yuklandi</b>" if bot_username else "📥 <b>Yuklandi</b>"
            
            if fmt == 'video':
                await message.answer_video(file, caption=caption)
            else:
                await message.answer_audio(file, caption=caption)
                
            _cleanup_task_files(task_id)
            await status_msg.delete()
            await db.increment_download(user_id, url, platform, fmt)
            
        except Exception as e:
            logger.error(f"Download error for {url}: {e}")
            _cleanup_task_files(task_id)
            
            err_str = str(e).lower()
            if 'private' in err_str or 'login' in err_str:
                msg = "🔒 Bu kontent yopiq (private). Ochiq havolani yuboring."
            elif 'unavailable' in err_str or 'removed' in err_str or 'not found' in err_str:
                msg = "🚫 Bu kontent o'chirilgan yoki mavjud emas."
            elif 'geo' in err_str or 'country' in err_str:
                msg = "🌍 Bu kontent sizning hududingizda cheklangan."
            elif 'age' in err_str or 'sign in' in err_str:
                msg = "🔞 Yosh cheklovi mavjud. cookies.txt faylini qo'shing."
            elif 'copyright' in err_str:
                msg = "©️ Mualliflik huquqi tufayli yuklab bo'lmadi."
            else:
                msg = "❌ Yuklab bo'lmadi. Havola to'g'ri va ochiq ekanligini tekshiring."
            
            await status_msg.edit_text(msg)

# ==========================================
# ADMIN SYSTEM
# ==========================================
class AdminFilter(BaseFilter):
    async def __call__(self, message: Message) -> bool:
        return await db.is_admin(message.from_user.id)

@router.message(Command("admin"), AdminFilter())
async def admin_panel(message: Message):
    await message.answer("👑 <b>Admin Panel</b>", reply_markup=get_admin_keyboard())

@router.callback_query(F.data == "admin_stats", AdminFilter())
async def admin_stats(callback: CallbackQuery):
    async with db.conn.execute("SELECT COUNT(*) FROM users") as cursor:
        total_users = (await cursor.fetchone())[0]
    async with db.conn.execute("SELECT COUNT(*) FROM downloads") as cursor:
        total_dls = (await cursor.fetchone())[0]
    
    text = (
        f"📊 <b>Bot Statistikasi</b>\n\n"
        f"👥 Foydalanuvchilar: <code>{total_users}</code>\n"
        f"📥 Jami yuklashlar: <code>{total_dls}</code>\n"
    )
    await callback.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Orqaga", callback_data="admin_home")]
    ]))

@router.callback_query(F.data == "admin_home", AdminFilter())
async def admin_home(callback: CallbackQuery):
    await callback.message.edit_text("👑 <b>Admin Panel</b>", reply_markup=get_admin_keyboard())

class ChannelState(StatesGroup):
    waiting_for_channel = State()

@router.callback_query(F.data == "admin_add_channel", AdminFilter())
async def add_channel_start(callback: CallbackQuery, state: FSMContext):
    await callback.message.answer("📝 Kanal qo'shish uchun ID va Link yuboring:\nMasalan: `-1001234567890 https://t.me/kanal_link`", parse_mode=ParseMode.MARKDOWN)
    await state.set_state(ChannelState.waiting_for_channel)
    await callback.answer()

@router.message(ChannelState.waiting_for_channel, AdminFilter())
async def add_channel_process(message: Message, state: FSMContext):
    try:
        parts = message.text.split()
        await db.add_channel(int(parts[0]), parts[1])
        await message.answer("✅ Kanal muvaffaqiyatli qo'shildi!")
    except:
        await message.answer("❌ Xatolik. Format xato bo'lishi mumkin.")
    await state.clear()

@router.callback_query(F.data == "admin_remove_channel", AdminFilter())
async def remove_channel_start(callback: CallbackQuery):
    channels = await db.get_required_channels()
    if not channels:
        return await callback.answer("O'chirish uchun kanal yo'q.", show_alert=True)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"🗑 O'chirish: {ch['channel_id']}", callback_data=f"del_ch_{ch['channel_id']}")] for ch in channels
    ])
    await callback.message.answer("O'chirish uchun kanalni tanlang:", reply_markup=kb)
    await callback.answer()

@router.callback_query(F.data.startswith("del_ch_"), AdminFilter())
async def process_remove_channel(callback: CallbackQuery):
    await db.remove_channel(int(callback.data.split("_")[2]))
    await callback.message.edit_text("✅ Kanal o'chirildi.")

class BroadcastState(StatesGroup):
    waiting_for_message = State()

@router.callback_query(F.data == "admin_broadcast", AdminFilter())
async def start_broadcast(callback: CallbackQuery, state: FSMContext):
    await callback.message.answer("📝 Tarqatish uchun xabarni yuboring:")
    await state.set_state(BroadcastState.waiting_for_message)
    await callback.answer()

async def run_broadcast(users: list, message: Message, status_msg: Message):
    success, failed = 0, 0
    for user in users:
        try:
            await message.copy_to(user['user_id'])
            success += 1
            await asyncio.sleep(0.05) # Safe API limits
        except:
            failed += 1
    await status_msg.edit_text(f"✅ <b>Xabar tarqatish yakunlandi!</b>\n\n🟢 Yetkazildi: {success}\n🔴 Xatolik: {failed}")

@router.message(BroadcastState.waiting_for_message, AdminFilter())
async def process_broadcast(message: Message, state: FSMContext):
    async with db.conn.execute("SELECT user_id FROM users") as cursor:
        users = await cursor.fetchall()
    
    status_msg = await message.answer(f"⏳ {len(users)} ta foydalanuvchiga jo'natilmoqda... Orqa fonda ishlayapti, botdan bemalol foydalanishingiz mumkin.")
    
    # Run in background to prevent blocking
    asyncio.create_task(run_broadcast(users, message, status_msg))
    await state.clear()

# ==========================================
# SERVER KEEP ALIVE (HEARTBEAT)
# ==========================================
async def health_check(request):
    return web.Response(text="Bot is running! Server is awake.")

async def dummy_web_server():
    app = web.Application()
    app.router.add_get('/', health_check)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '0.0.0.0', PORT)
    await site.start()
    logger.info(f"Keep-alive web server running on port {PORT}")

# ==========================================
# MAIN EXECUTION
# ==========================================
async def main():
    await db.connect() # Async DB Init
    
    global bot_username
    me = await bot.get_me()
    bot_username = me.username
    logger.info(f"Starting bot @{bot_username}")
    
    await dummy_web_server()
    await bot.delete_webhook(drop_pending_updates=True)
    await dp.start_polling(bot)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Bot stopped.")
