import asyncio
import html
import logging
import os
import random
import re
import time
import uuid
import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import Command
from aiogram.types import (
    Message, InlineKeyboardMarkup, InlineKeyboardButton,
    CallbackQuery, InputMediaPhoto, InputMediaVideo, ReplyParameters
)
from aiogram.exceptions import TelegramRetryAfter, TelegramForbiddenError, TelegramBadRequest

# ================== LOGGING SETUP ==================
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# ================== CONFIGURATION ==================
BOT_TOKEN="9066501662:AAGHM91_XSL6p9Rai_PXaSoGaanYll_-YVk"
DB_FILE = "/data/lobby.db"
ADMIN_ID = "8633391285"
WELCOME_IMAGE = "https://files.catbox.moe/z5a53h.jpg"

NAME_EMOJIS = ["🦊", "🐯", "🐶", "🐼", "🦁", "🐰", "🦄", "🐉", "🦉", "🐙", "🦅", "🐺"]

# ================== SAFE RATE LIMIT SETTINGS ==================
USER_COOLDOWN = 5.0       # Normal users: 1 message/album every 5 seconds
VIP_COOLDOWN = 2.0        # VIP users: 1 message/album every 2 seconds
REPORT_COOLDOWN = 30.0    # 1 report every 30 seconds per user
BATCH_SIZE = 10           # Max 10 text/single media sends per batch
BATCH_DELAY = 1.5         # Pause between batches (seconds)
ALBUM_BATCH_SIZE = 4      # Smaller batch for albums (heavier on Telegram API)
ALBUM_BATCH_DELAY = 1.8   # Pause between album batches (seconds)

LINK_PATTERN = re.compile(
    r"(https?://\S+|www\.\S+|t\.me/\S+|telegram\.me/\S+|discord\.gg/\S+|@[A-Za-z0-9_]{4,})",
    re.IGNORECASE
)

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()

broadcast_semaphore = asyncio.Semaphore(10)
BROADCAST_QUEUE: asyncio.Queue = asyncio.Queue()
GLOBAL_FLOOD_UNTIL = 0.0

ALBUMS = {}
REJECTED_ALBUMS = {}
USER_LAST_MSG = {}
USER_LAST_TEXT = {}       # {user_id: (normalized_text, timestamp)}
USER_LAST_REPORT = {}
WAITING_ALIAS = set()

# ================== ULTRA-FAST ASYNC SQLITE (WAL MODE) ==================
async def init_db():
    os.makedirs(os.path.dirname(DB_FILE), exist_ok=True)
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("PRAGMA synchronous=NORMAL;")
        await db.execute('''CREATE TABLE IF NOT EXISTS users (
                            user_id TEXT PRIMARY KEY,
                            tg_name TEXT DEFAULT '',
                            alias TEXT,
                            media_count INTEGER DEFAULT 0,
                            banned INTEGER DEFAULT 0,
                            last_active REAL,
                            vip INTEGER DEFAULT 0,
                            blocked_bot INTEGER DEFAULT 0,
                            muted INTEGER DEFAULT 0
                        )''')
        # Safe migrations for existing database
        for col_sql in [
            "ALTER TABLE users ADD COLUMN vip INTEGER DEFAULT 0",
            "ALTER TABLE users ADD COLUMN blocked_bot INTEGER DEFAULT 0",
            "ALTER TABLE users ADD COLUMN tg_name TEXT DEFAULT ''",
            "ALTER TABLE users ADD COLUMN muted INTEGER DEFAULT 0",
        ]:
            try:
                await db.execute(col_sql)
            except Exception:
                pass

        # Message mapping table for cross-chat reply & report support
        await db.execute('''CREATE TABLE IF NOT EXISTS message_map (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            broadcast_id TEXT,
                            chat_id TEXT,
                            message_id INTEGER,
                            sender_id TEXT DEFAULT '',
                            created_at REAL
                        )''')
        try:
            await db.execute("ALTER TABLE message_map ADD COLUMN sender_id TEXT DEFAULT ''")
        except Exception:
            pass

        await db.execute("CREATE INDEX IF NOT EXISTS idx_map_chat_msg ON message_map(chat_id, message_id)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_map_bid ON message_map(broadcast_id)")

        # Clean up reply mappings older than 7 days to keep DB fast
        cutoff = time.time() - (7 * 86400)
        await db.execute("DELETE FROM message_map WHERE created_at < ?", (cutoff,))
        await db.commit()
    logging.info("Async SQLite Database (WAL Mode) Initialized.")

async def ensure_user(user_id_str: str, full_name: str, username: str = None):
    safe_name = html.escape(full_name or "Anonymous")
    tg_name = f"{safe_name} (@{html.escape(username)})" if username else safe_name

    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute(
            "SELECT alias, media_count, banned, vip, COALESCE(blocked_bot, 0), COALESCE(tg_name, ''), COALESCE(muted, 0) "
            "FROM users WHERE user_id=?",
            (user_id_str,)
        ) as cursor:
            user = await cursor.fetchone()

        if not user:
            alias = f"{random.choice(NAME_EMOJIS)} {safe_name}"
            current_time = time.time()
            await db.execute(
                "INSERT INTO users (user_id, tg_name, alias, media_count, banned, last_active, vip, blocked_bot, muted) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (user_id_str, tg_name, alias, 0, 0, current_time, 0, 0, 0)
            )
            await db.commit()
            user = (alias, 0, 0, 0, 0, tg_name, 0)
            logging.info(f"New User Registered: {tg_name} | ID: {user_id_str} | Alias: {alias}")
        else:
            updates = []
            params = []
            if user[4] == 1:
                updates.append("blocked_bot=0")
            if user[5] != tg_name:
                updates.append("tg_name=?")
                params.append(tg_name)
            if updates:
                params.append(user_id_str)
                await db.execute(
                    f"UPDATE users SET {', '.join(updates)} WHERE user_id=?",
                    tuple(params)
                )
                await db.commit()

    return {
        "alias": user[0],
        "media_count": user[1] or 0,
        "banned": bool(user[2]),
        "vip": bool(user[3]),
        "tg_name": tg_name,
        "muted": bool(user[6])
    }

async def set_user_mute(user_id_str: str, muted: bool):
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("UPDATE users SET muted=? WHERE user_id=?", (1 if muted else 0, user_id_str))
        await db.commit()

def format_header(alias: str, is_vip: bool, user_id_str: str = None) -> str:
    base = f"👑 <b>[VIP] {alias}</b>\n" if is_vip else f"<b>{alias}</b>\n"
    if user_id_str:
        return f"{base}🆔 <code>{user_id_str}</code>\n"
    return base

def contains_blocked_link(text: str) -> bool:
    if not text:
        return False
    return bool(LINK_PATTERN.search(text))

def is_duplicate_spam(user_id_str: str, text: str) -> bool:
    if user_id_str == ADMIN_ID:
        return False
    normalized = " ".join(text.lower().split())
    now = time.time()
    prev = USER_LAST_TEXT.get(user_id_str)
    if prev and prev[0] == normalized and (now - prev[1]) < 60:
        return True
    USER_LAST_TEXT[user_id_str] = (normalized, now)
    return False

async def update_alias(user_id_str: str, new_alias: str):
    safe_alias = html.escape(new_alias.strip())
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("UPDATE users SET alias=? WHERE user_id=?", (safe_alias, user_id_str))
        await db.commit()
    return safe_alias

async def update_user_activity(user_id_str: str, increment: int = 1):
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute(
            "UPDATE users SET media_count = COALESCE(media_count, 0) + ?, last_active=? WHERE user_id=?",
            (increment, time.time(), user_id_str)
        )
        await db.commit()

async def mark_users_blocked(user_ids: list):
    if not user_ids:
        return
    async with aiosqlite.connect(DB_FILE) as db:
        await db.executemany(
            "UPDATE users SET blocked_bot=1 WHERE user_id=?",
            [(u_id,) for u_id in set(user_ids)]
        )
        await db.commit()

async def get_stats():
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT COUNT(*) FROM users") as c:
            total = (await c.fetchone())[0]
        async with db.execute(
            "SELECT COUNT(*) FROM users WHERE banned=0 AND COALESCE(blocked_bot, 0)=0 AND COALESCE(muted, 0)=0"
        ) as c:
            active = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE banned=1") as c:
            banned = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE vip=1") as c:
            vips = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE COALESCE(blocked_bot, 0)=1") as c:
            blocked = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE COALESCE(muted, 0)=1 AND banned=0") as c:
            muted = (await c.fetchone())[0]
    return total, active, banned, vips, blocked, muted

async def admin_action(user_id_str: str, action: str):
    async with aiosqlite.connect(DB_FILE) as db:
        if action == "ban":
            await db.execute("UPDATE users SET banned=1 WHERE user_id=?", (user_id_str,))
        elif action == "unban":
            await db.execute("UPDATE users SET banned=0, last_active=? WHERE user_id=?", (time.time(), user_id_str))
        elif action == "unbanall":
            await db.execute("UPDATE users SET banned=0, last_active=?", (time.time(),))
        await db.commit()

# ================== REPLY & REPORT MAPPING HELPERS ==================
async def get_reply_map(chat_id_str: str, replied_msg_id: int) -> dict:
    """Find corresponding message IDs across all lobby chats for a replied message."""
    if not replied_msg_id:
        return {}
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute(
            "SELECT broadcast_id FROM message_map WHERE chat_id=? AND message_id=? ORDER BY id DESC LIMIT 1",
            (chat_id_str, replied_msg_id)
        ) as c:
            row = await c.fetchone()
        if not row:
            return {}
        b_id = row[0]
        async with db.execute(
            "SELECT chat_id, message_id FROM message_map WHERE broadcast_id=? ORDER BY id ASC",
            (b_id,)
        ) as c:
            rows = await c.fetchall()

    reply_map = {}
    for c_id, m_id in rows:
        if c_id not in reply_map:
            reply_map[c_id] = m_id
    return reply_map

async def get_message_sender(chat_id_str: str, replied_msg_id: int):
    """Find the original sender_id of a broadcasted lobby message."""
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute(
            "SELECT sender_id FROM message_map WHERE chat_id=? AND message_id=? ORDER BY id DESC LIMIT 1",
            (chat_id_str, replied_msg_id)
        ) as c:
            row = await c.fetchone()
    if not row or not row[0]:
        return None
    return str(row[0])

async def save_message_mappings(rows: list):
    if not rows:
        return
    async with aiosqlite.connect(DB_FILE) as db:
        await db.executemany(
            "INSERT INTO message_map (broadcast_id, chat_id, message_id, sender_id, created_at) VALUES (?, ?, ?, ?, ?)",
            rows
        )
        await db.commit()

def get_main_menu(is_muted: bool = False):
    mute_btn = (
        InlineKeyboardButton(text="🔔 Unmute Lobby", callback_data="toggle_mute")
        if is_muted else
        InlineKeyboardButton(text="🔕 Pause Lobby", callback_data="toggle_mute")
    )
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="📊 My Profile", callback_data="my_profile"),
            InlineKeyboardButton(text="🌐 Lobby Stats", callback_data="lobby_stats")
        ],
        [
            InlineKeyboardButton(text="✏️ Choose Alias", callback_data="choose_alias"),
            mute_btn
        ]
    ])

def check_user_cooldown(user_id_str: str, is_vip: bool) -> float:
    """Returns remaining wait seconds, or 0 if allowed."""
    if user_id_str == ADMIN_ID:
        return 0.0
    limit = VIP_COOLDOWN if is_vip else USER_COOLDOWN
    now = time.time()
    last = USER_LAST_MSG.get(user_id_str, 0.0)
    remaining = limit - (now - last)
    if remaining > 0:
        return remaining
    USER_LAST_MSG[user_id_str] = now
    return 0.0

# ================== RATE-LIMITED ASYNC BROADCASTER ==================
async def safe_send(chat_id: int, func, reply_to_id: int = None, **kwargs):
    global GLOBAL_FLOOD_UNTIL
    async with broadcast_semaphore:
        call_kwargs = dict(kwargs)
        if reply_to_id:
            call_kwargs["reply_parameters"] = ReplyParameters(
                message_id=reply_to_id,
                allow_sending_without_reply=True
            )
        for _ in range(3):
            now = time.time()
            if GLOBAL_FLOOD_UNTIL > now:
                await asyncio.sleep(GLOBAL_FLOOD_UNTIL - now)

            try:
                res = await func(chat_id=chat_id, **call_kwargs)
                return str(chat_id), res, False
            except TelegramRetryAfter as e:
                wait_time = e.retry_after + 1
                GLOBAL_FLOOD_UNTIL = max(GLOBAL_FLOOD_UNTIL, time.time() + wait_time)
                logging.warning(f"FloodWait hit! Pausing {wait_time}s...")
                await asyncio.sleep(wait_time)
            except TelegramForbiddenError:
                return str(chat_id), None, True
            except TelegramBadRequest as e:
                err_msg = str(e).lower()
                if "chat not found" in err_msg or "user is deactivated" in err_msg:
                    return str(chat_id), None, True
                return str(chat_id), None, False
            except Exception as e:
                logging.error(f"Send Error ({chat_id}): {e}")
                await asyncio.sleep(1)
        return str(chat_id), None, False

async def execute_broadcast(
    sender_id_str: str,
    func,
    origin_msg_ids: list = None,
    reply_map: dict = None,
    is_album: bool = False,
    admin_kwargs: dict = None,
    **kwargs
):
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute(
            "SELECT user_id FROM users WHERE banned=0 AND COALESCE(blocked_bot, 0)=0 AND COALESCE(muted, 0)=0"
        ) as cursor:
            users_list = await cursor.fetchall()

    b_id = uuid.uuid4().hex
    now = time.time()
    mapped_rows = []
    blocked_ids = []

    if origin_msg_ids:
        for m_id in origin_msg_ids:
            mapped_rows.append((b_id, sender_id_str, m_id, sender_id_str, now))

    batch_size = ALBUM_BATCH_SIZE if is_album else BATCH_SIZE
    batch_delay = ALBUM_BATCH_DELAY if is_album else BATCH_DELAY

    tasks = []
    results = []
    for (u_id,) in users_list:
        u_id_str = str(u_id)
        if u_id_str == sender_id_str:
            continue

        target_reply_id = reply_map.get(u_id_str) if reply_map else None
        send_kwargs = admin_kwargs if (admin_kwargs and u_id_str == ADMIN_ID) else kwargs
        tasks.append(safe_send(int(u_id), func, reply_to_id=target_reply_id, **send_kwargs))

        if len(tasks) >= batch_size:
            results.extend(await asyncio.gather(*tasks))
            tasks = []
            await asyncio.sleep(batch_delay)

    if tasks:
        results.extend(await asyncio.gather(*tasks))

    for chat_id_str, res, is_blocked in results:
        if is_blocked:
            blocked_ids.append(chat_id_str)
            continue
        if not res:
            continue
        if isinstance(res, list):
            for msg in res:
                mapped_rows.append((b_id, chat_id_str, msg.message_id, sender_id_str, now))
        elif hasattr(res, "message_id"):
            mapped_rows.append((b_id, chat_id_str, res.message_id, sender_id_str, now))

    if blocked_ids:
        await mark_users_blocked(blocked_ids)
    if mapped_rows:
        await save_message_mappings(mapped_rows)

async def enqueue_broadcast(
    sender_id_str: str,
    func,
    origin_msg_ids: list = None,
    reply_map: dict = None,
    is_album: bool = False,
    admin_kwargs: dict = None,
    **kwargs
):
    await BROADCAST_QUEUE.put((sender_id_str, func, origin_msg_ids, reply_map, is_album, admin_kwargs, kwargs))

async def broadcast_worker():
    """Processes broadcasts sequentially so concurrent users never exceed Telegram limits."""
    logging.info("Safe Rate-Limited Broadcast Worker Started.")
    while True:
        sender_id_str, func, origin_msg_ids, reply_map, is_album, admin_kwargs, kwargs = await BROADCAST_QUEUE.get()
        try:
            await execute_broadcast(
                sender_id_str=sender_id_str,
                func=func,
                origin_msg_ids=origin_msg_ids,
                reply_map=reply_map,
                is_album=is_album,
                admin_kwargs=admin_kwargs,
                **kwargs
            )
            await asyncio.sleep(0.5)
        except Exception as e:
            logging.error(f"Broadcast Worker Error: {e}")
        finally:
            BROADCAST_QUEUE.task_done()

async def broadcast_album(
    group_id: str,
    sender_id_str: str,
    public_header: str,
    admin_header: str,
    reply_to_msg_id: int = None
):
    await asyncio.sleep(2.0)
    album_items = ALBUMS.pop(group_id, [])
    if not album_items:
        return

    public_media = []
    admin_media = []
    origin_ids = []
    for i, item in enumerate(album_items):
        origin_ids.append(item["message_id"])
        pub_caption = f"{public_header}\n{item['caption']}" if (i == 0 and item["caption"]) else (public_header if i == 0 else "")
        adm_caption = f"{admin_header}\n{item['caption']}" if (i == 0 and item["caption"]) else (admin_header if i == 0 else "")
        if item["type"] == "photo":
            public_media.append(InputMediaPhoto(media=item["file_id"], caption=pub_caption))
            admin_media.append(InputMediaPhoto(media=item["file_id"], caption=adm_caption))
        else:
            public_media.append(InputMediaVideo(media=item["file_id"], caption=pub_caption))
            admin_media.append(InputMediaVideo(media=item["file_id"], caption=adm_caption))

    reply_map = await get_reply_map(sender_id_str, reply_to_msg_id) if reply_to_msg_id else {}
    await enqueue_broadcast(
        sender_id_str,
        bot.send_media_group,
        origin_msg_ids=origin_ids,
        reply_map=reply_map,
        is_album=True,
        admin_kwargs={"media": admin_media},
        media=public_media
    )

# ================== ADMIN PANEL COMMANDS ==================
@dp.message(Command("users", "userlist", "ban", "unban", "unbanall", "vip", "unvip", "vips", "broadcast", "pin"))
async def admin_controls(message: Message):
    if str(message.from_user.id) != ADMIN_ID:
        return

    parts = message.text.split(" ", 1)
    command = parts[0].lower()

    if command == "/users":
        t, a, b, v, blk, m = await get_stats()
        text = (
            f"📊 <b>BOT STATISTICS</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"👥 Total Users: {t}\n✅ Active (Receiving): {a}\n"
            f"🔇 Muted: {m}\n👑 VIP Users: {v}\n"
            f"🚫 Banned: {b}\n🔕 Blocked Bot: {blk}\n"
            f"📦 Broadcast Queue: {BROADCAST_QUEUE.qsize()}\n━━━━━━━━━━━━━━━━━━\n"
            f"📋 Full list dekhne ke liye: /userlist"
        )
        return await message.reply(text)

    if command == "/userlist":
        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute(
                "SELECT user_id, COALESCE(tg_name, ''), alias, vip, banned, COALESCE(blocked_bot, 0), COALESCE(muted, 0) "
                "FROM users ORDER BY rowid ASC"
            ) as c:
                rows = await c.fetchall()

        if not rows:
            return await message.reply("👥 Database mein abhi koi user nahi hai.")

        header = f"📋 <b>ALL USERS LIST ({len(rows)})</b>\n━━━━━━━━━━━━━━━━━━\n"
        current_msg = header

        for idx, (u_id, tg_name, alias, is_vip, is_banned, is_blocked, is_muted) in enumerate(rows, start=1):
            display_name = tg_name if tg_name else "Unknown"
            tags = ""
            if is_vip:
                tags += " 👑"
            if is_muted:
                tags += " 🔇"
            if is_banned:
                tags += " 🚫"
            if is_blocked:
                tags += " 🔕"

            entry = (
                f"<b>{idx}.</b>{tags}\n"
                f"👤 <b>Name:</b> {display_name}\n"
                f"🎭 <b>Alias:</b> {alias}\n"
                f"🆔 <b>Chat ID:</b> <code>{u_id}</code>\n"
                f"──────────────\n"
            )

            if len(current_msg) + len(entry) > 3800:
                await message.answer(current_msg)
                current_msg = entry
            else:
                current_msg += entry

        if current_msg:
            await message.answer(current_msg)
        return

    if command == "/vips":
        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT user_id, alias FROM users WHERE vip=1") as c:
                vip_rows = await c.fetchall()
        if not vip_rows:
            return await message.reply("👑 There are currently no VIP users.")
        lines = [f"• <b>{alias}</b> — <code>{u_id}</code>" for u_id, alias in vip_rows]
        return await message.reply(f"👑 <b>VIP USERS ({len(vip_rows)})</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines))

    if command in ["/vip", "/unvip"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: {command} USER_ID")
        target_id = parts[1].strip()

        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT alias, COALESCE(muted, 0) FROM users WHERE user_id=?", (target_id,)) as c:
                row = await c.fetchone()
            if not row:
                return await message.reply(f"⚠️ User <code>{target_id}</code> was not found in the database.")

            if command == "/vip":
                await db.execute("UPDATE users SET vip=1, last_active=? WHERE user_id=?", (time.time(), target_id))
                await db.commit()
                try:
                    await bot.send_message(
                        int(target_id),
                        "👑 <b>Congratulations! You are now a VIP Member!</b>\n\n"
                        "All of your messages will now display the 👑 <b>[VIP]</b> badge.",
                        reply_markup=get_main_menu(bool(row[1]))
                    )
                except Exception:
                    pass
                return await message.reply(f"👑 User <b>{row[0]}</b> (<code>{target_id}</code>) is now a VIP member!")
            else:
                await db.execute("UPDATE users SET vip=0 WHERE user_id=?", (target_id,))
                await db.commit()
                return await message.reply(f"✅ VIP status has been removed from user <b>{row[0]}</b> (<code>{target_id}</code>).")

    if command == "/unbanall":
        await admin_action("", "unbanall")
        return await message.reply("✅ All banned users have been unbanned!")

    if command in ["/ban", "/unban"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: {command} USER_ID")
        target_id = parts[1].strip()

        if command == "/ban":
            await admin_action(target_id, "ban")
            await message.reply(f"🚫 User {target_id} has been banned.")
        else:
            await admin_action(target_id, "unban")
            await message.reply(f"✅ User {target_id} has been unbanned.")

    elif command == "/broadcast":
        if len(parts) < 2:
            return
        await enqueue_broadcast(
            ADMIN_ID, bot.send_message,
            origin_msg_ids=[message.message_id],
            text=f"📢 <b>ADMIN ANNOUNCEMENT</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(parts[1])}"
        )
        await message.reply("✅ Broadcast queued safely.")

    elif command == "/pin":
        if len(parts) < 2:
            return
        async def send_and_pin(chat_id: int, text: str, **kwargs):
            msg = await bot.send_message(chat_id, f"📌 <b>PINNED LINK</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(text)}")
            try:
                await bot.pin_chat_message(chat_id, msg.message_id)
            except Exception:
                pass
            return msg

        await enqueue_broadcast(ADMIN_ID, send_and_pin, text=parts[1])
        await message.reply("✅ Pinning message queued across the Lobby.")

# ================== MUTE / UNMUTE COMMANDS ==================
@dp.message(Command("mute", "unmute"))
async def mute_commands(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    u_data = await ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )
    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    cmd = message.text.split(" ", 1)[0].lower()
    if cmd == "/mute":
        await set_user_mute(user_id_str, True)
        await message.reply(
            "🔕 <b>Lobby Paused!</b>\nAb aap ko lobby messages nahi aayenge.\n"
            "Wapis shuru karne ke liye /unmute bhejein.",
            reply_markup=get_main_menu(is_muted=True)
        )
    else:
        await set_user_mute(user_id_str, False)
        await message.reply(
            "🔔 <b>Lobby Resumed!</b>\nAb aap dobara lobby messages receive aur send kar sakte hain.",
            reply_markup=get_main_menu(is_muted=False)
        )

# ================== REPORT COMMAND (/report) ==================
@dp.message(Command("report"))
async def report_command(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    reporter = await ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )
    if reporter["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    if not message.reply_to_message:
        return await message.reply(
            "⚠️ Kisi message ko report karne ke liye us message par <b>Reply</b> karein aur <code>/report</code> likhein."
        )

    now = time.time()
    last_rep = USER_LAST_REPORT.get(user_id_str, 0.0)
    if (now - last_rep) < REPORT_COOLDOWN and user_id_str != ADMIN_ID:
        wait_left = REPORT_COOLDOWN - (now - last_rep)
        return await message.reply(f"⏳ Please wait <b>{wait_left:.0f}s</b> before sending another report.")

    replied_id = message.reply_to_message.message_id
    sender_id = await get_message_sender(user_id_str, replied_id)
    if not sender_id:
        return await message.reply("⚠️ Is message ka sender record mein nahi mila (ya message purana hai).")

    if sender_id == user_id_str:
        return await message.reply("⚠️ Aap apne hi message ko report nahi kar sakte.")
    if sender_id == ADMIN_ID:
        return await message.reply("⚠️ Admin announcement ko report nahi kiya ja sakta.")

    USER_LAST_REPORT[user_id_str] = now

    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute(
            "SELECT COALESCE(tg_name, ''), alias FROM users WHERE user_id=?",
            (sender_id,)
        ) as c:
            row = await c.fetchone()

    reported_name = row[0] if (row and row[0]) else "Unknown"
    reported_alias = row[1] if row else "Unknown"

    parts = message.text.split(" ", 1)
    reason = html.escape(parts[1].strip()) if len(parts) > 1 and parts[1].strip() else "No reason provided"

    snippet_raw = message.reply_to_message.text or message.reply_to_message.caption or "[Media without caption]"
    snippet = html.escape(snippet_raw[:300])

    admin_alert = (
        f"🚨 <b>NEW USER REPORT</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"🎯 <b>Reported User:</b> {reported_name}\n"
        f"🎭 <b>Alias:</b> {reported_alias}\n"
        f"🆔 <b>Chat ID:</b> <code>{sender_id}</code>\n"
        f"──────────────\n"
        f"📣 <b>Reported By:</b> {reporter['tg_name']} (<code>{user_id_str}</code>)\n"
        f"📝 <b>Reason:</b> {reason}\n"
        f"💬 <b>Message:</b>\n<blockquote>{snippet}</blockquote>"
    )

    action_kb = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🚫 Ban User", callback_data=f"admin_ban:{sender_id}"),
            InlineKeyboardButton(text="❌ Dismiss", callback_data="admin_dismiss")
        ]
    ])

    try:
        await bot.send_message(int(ADMIN_ID), admin_alert, reply_markup=action_kb)
        await message.reply("✅ Report admin ko bhej di gayi hai. Shukriya!")
    except Exception as e:
        logging.error(f"Failed to send report to admin: {e}")
        await message.reply("⚠️ Report bhejne mein masla aaya, baad mein try karein.")

# ================== ALIAS COMMAND (/alias) ==================
@dp.message(Command("alias"))
async def alias_command(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    u_data = await ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )

    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    parts = message.text.split(" ", 1)
    if len(parts) < 2 or not parts[1].strip():
        WAITING_ALIAS.add(user_id_str)
        cancel_kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="❌ Cancel", callback_data="cancel_alias")]
        ])
        return await message.reply(
            "✏️ <b>Choose Your Alias</b>\n\nSend the new alias name you want to use (max 25 characters):",
            reply_markup=cancel_kb
        )

    new_name = parts[1].strip()
    if len(new_name) > 25:
        return await message.reply("⚠️ Alias is too long! Please keep it under 25 characters.")
    if contains_blocked_link(new_name) and user_id_str != ADMIN_ID:
        return await message.reply("⚠️ Links or @usernames are not allowed in aliases.")

    WAITING_ALIAS.discard(user_id_str)
    saved = await update_alias(user_id_str, new_name)
    await message.reply(f"✅ Your alias has been updated to: <b>{saved}</b>")

# ================== START COMMAND ==================
@dp.message(Command("start"))
async def start_info(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    WAITING_ALIAS.discard(user_id_str)
    u_data = await ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )

    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    vip_tag = " 👑" if u_data["vip"] else ""
    welcome_text = (
        f"👋 <b>Welcome to the Media Lobby, {u_data['alias']}{vip_tag}!</b>\n\n"
        f"Drop Text, Photo, or Video to chat with the lobby.\n"
        f"💬 Swipe/reply to any message to reply directly.\n\n"
        f"📜 <b>Rules:</b>\n"
        f"• No spam, links, or @usernames.\n"
        f"• Reply <code>/report</code> on any bad message to alert Admin.\n"
        f"• Use <b>Pause Lobby</b> (/mute) anytime to take a break."
    )
    try:
        await message.answer_photo(WELCOME_IMAGE, caption=welcome_text, reply_markup=get_main_menu(u_data["muted"]))
    except Exception:
        await message.answer(welcome_text, reply_markup=get_main_menu(u_data["muted"]))

# ================== INLINE BUTTONS ==================
@dp.callback_query()
async def button_handler(call: CallbackQuery):
    user_id_str = str(call.from_user.id)

    # --- ADMIN REPORT ACTIONS ---
    if call.data.startswith("admin_ban:"):
        if user_id_str != ADMIN_ID:
            return await call.answer("❌ Admin only.", show_alert=True)
        target_id = call.data.split(":", 1)[1]
        await admin_action(target_id, "ban")
        try:
            await call.message.edit_text(
                call.message.html_text + f"\n\n✅ <b>Action Taken:</b> User <code>{target_id}</code> BANNED."
            )
        except Exception:
            pass
        return await call.answer(f"User {target_id} banned!", show_alert=True)

    if call.data == "admin_dismiss":
        if user_id_str != ADMIN_ID:
            return await call.answer("❌ Admin only.", show_alert=True)
        try:
            await call.message.edit_text(call.message.html_text + "\n\n☑️ <b>Report Dismissed.</b>")
        except Exception:
            pass
        return await call.answer("Dismissed")

    u_data = await ensure_user(
        user_id_str,
        call.from_user.full_name or "Anonymous",
        call.from_user.username
    )
    if u_data["banned"]:
        return await call.answer("❌ You are blocked.", show_alert=True)

    back_kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 Back", callback_data="back_start")]])

    if call.data == "toggle_mute":
        new_state = not u_data["muted"]
        await set_user_mute(user_id_str, new_state)
        status_msg = "🔕 Lobby Paused! Messages band kar diye gaye hain." if new_state else "🔔 Lobby Resumed! Messages dobara start ho gaye hain."
        try:
            await call.message.edit_reply_markup(reply_markup=get_main_menu(is_muted=new_state))
        except Exception:
            pass
        return await call.answer(status_msg, show_alert=True)

    elif call.data == "choose_alias":
        WAITING_ALIAS.add(user_id_str)
        cancel_kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="❌ Cancel", callback_data="cancel_alias")]
        ])
        await call.message.answer(
            f"✏️ <b>Choose Your Alias</b>\n\n"
            f"Current Alias: <b>{u_data['alias']}</b>\n"
            f"Send your new alias name now (max 25 characters, emojis allowed):",
            reply_markup=cancel_kb
        )
        return await call.answer()

    elif call.data == "cancel_alias":
        WAITING_ALIAS.discard(user_id_str)
        try:
            await call.message.edit_text("❌ Alias change cancelled.")
        except Exception:
            pass
        return await call.answer("Cancelled")

    elif call.data == "my_profile":
        profile_kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="✏️ Choose Alias", callback_data="choose_alias")],
            [InlineKeyboardButton(text="🔙 Back", callback_data="back_start")]
        ])
        status_label = "👑 VIP Member" if u_data["vip"] else "👤 Member"
        mute_label = "🔕 Paused" if u_data["muted"] else "🔔 Active"
        text = (
            f"👤 <b>Your Profile</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"<b>Alias:</b> {u_data['alias']}\n"
            f"<b>Status:</b> {status_label}\n"
            f"<b>Lobby:</b> {mute_label}\n"
            f"<b>Sent:</b> {u_data['media_count']}\n━━━━━━━━━━━━━━━━━━"
        )
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=profile_kb)
        else:
            await call.message.edit_text(text, reply_markup=profile_kb)

    elif call.data == "lobby_stats":
        t, a, b, v, blk, m = await get_stats()
        text = (
            f"🌐 <b>Live Lobby Stats</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"👥 <b>Active Users:</b> {a}\n"
            f"👑 <b>VIP Members:</b> {v}\n━━━━━━━━━━━━━━━━━━"
        )
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=back_kb)
        else:
            await call.message.edit_text(text, reply_markup=back_kb)

    elif call.data == "back_start":
        vip_tag = " 👑" if u_data["vip"] else ""
        text = f"👋 <b>Welcome back, {u_data['alias']}{vip_tag}!</b>\n\nChoose an option below."
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=get_main_menu(u_data["muted"]))
        else:
            await call.message.edit_text(text, reply_markup=get_main_menu(u_data["muted"]))

    await call.answer()

# ================== MAIN LOBBY HANDLER ==================
@dp.message(F.content_type.in_({"text", "photo", "video"}))
async def handle_media(message: Message):
    if message.chat.type != "private":
        return
    if message.text and message.text.startswith('/'):
        return

    user_id_str = str(message.from_user.id)
    user = await ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )
    if user["banned"]:
        return

    # --- HANDLE NEW ALIAS INPUT ---
    if user_id_str in WAITING_ALIAS:
        if not message.text:
            return await message.reply("⚠️ Please send a text name for your alias (or press Cancel).")
        new_name = message.text.strip()
        if len(new_name) < 1 or len(new_name) > 25:
            return await message.reply("⚠️ Alias must be between 1 and 25 characters. Try again:")
        if contains_blocked_link(new_name) and user_id_str != ADMIN_ID:
            return await message.reply("⚠️ Links or @usernames are not allowed in aliases. Try another name:")
        WAITING_ALIAS.discard(user_id_str)
        saved = await update_alias(user_id_str, new_name)
        return await message.reply(f"✅ Your alias has been updated to: <b>{saved}</b>")

    # --- BLOCK SENDING WHILE MUTED ---
    if user["muted"]:
        unmute_kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔔 Unmute Lobby", callback_data="toggle_mute")]
        ])
        return await message.reply(
            "🔕 Aap ne lobby pause ki hui hai. Message bhejne ke liye pehle <b>Unmute</b> karein (/unmute).",
            reply_markup=unmute_kb
        )

    # --- LINK & SPAM FILTER (NON-ADMIN) ---
    group_id = message.media_group_id
    now = time.time()

    for gid in [k for k, ts in REJECTED_ALBUMS.items() if now - ts > 15]:
        REJECTED_ALBUMS.pop(gid, None)

    if group_id and group_id in REJECTED_ALBUMS:
        return

    content_to_check = message.text or message.caption or ""
    if user_id_str != ADMIN_ID and contains_blocked_link(content_to_check):
        if group_id:
            REJECTED_ALBUMS[group_id] = now
        return await message.reply("🚫 Links aur @usernames lobby mein allowed nahi hain.")

    if message.text and is_duplicate_spam(user_id_str, message.text):
        return await message.reply("⚠️ Same message bar bar na bhejein (spam filter).")

    # --- PER-USER COOLDOWN CHECK (ALLOWS MULTI-ITEM ALBUMS) ---
    if not (group_id and group_id in ALBUMS):
        wait_sec = check_user_cooldown(user_id_str, user["vip"])
        if wait_sec > 0:
            if group_id:
                REJECTED_ALBUMS[group_id] = now
            return await message.reply(f"⏳ Slow down! Please wait <b>{wait_sec:.1f}s</b> before sending again.")

    # --- NORMAL LOBBY FLOW ---
    await update_user_activity(user_id_str)
    public_header = format_header(user["alias"], user["vip"])
    admin_header = format_header(user["alias"], user["vip"], user_id_str)
    replied_msg_id = message.reply_to_message.message_id if message.reply_to_message else None

    # --- 1. TEXT ---
    if message.text:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        escaped_text = html.escape(message.text)
        public_text = f"{public_header}━━━━━━━━━━\n{escaped_text}"
        admin_text = f"{admin_header}━━━━━━━━━━\n{escaped_text}"
        await enqueue_broadcast(
            user_id_str,
            bot.send_message,
            origin_msg_ids=[message.message_id],
            reply_map=reply_map,
            admin_kwargs={"text": admin_text},
            text=public_text
        )
        return

    # --- 2. PHOTO / VIDEO / ALBUM ---
    is_photo = message.photo is not None
    file_id = message.photo[-1].file_id if is_photo else message.video.file_id
    raw_caption = html.escape(message.caption or "")

    if not group_id:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        pub_caption = f"{public_header}\n{raw_caption}" if raw_caption else public_header
        adm_caption = f"{admin_header}\n{raw_caption}" if raw_caption else admin_header
        if is_photo:
            await enqueue_broadcast(
                user_id_str,
                bot.send_photo,
                origin_msg_ids=[message.message_id],
                reply_map=reply_map,
                admin_kwargs={"photo": file_id, "caption": adm_caption},
                photo=file_id,
                caption=pub_caption
            )
        else:
            await enqueue_broadcast(
                user_id_str,
                bot.send_video,
                origin_msg_ids=[message.message_id],
                reply_map=reply_map,
                admin_kwargs={"video": file_id, "caption": adm_caption},
                video=file_id,
                caption=pub_caption
            )
    else:
        if group_id not in ALBUMS:
            ALBUMS[group_id] = []
            asyncio.create_task(broadcast_album(group_id, user_id_str, public_header, admin_header, replied_msg_id))

        ALBUMS[group_id].append({
            "type": "photo" if is_photo else "video",
            "file_id": file_id,
            "caption": raw_caption,
            "message_id": message.message_id
        })

# ================== MAIN STARTUP (RAILWAY POLLING) ==================
async def main():
    await init_db()
    asyncio.create_task(broadcast_worker())
    await bot.delete_webhook(drop_pending_updates=True)
    logging.info("🚀 Safe Rate-Limited Media Lobby Bot is LIVE on Railway!")
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
