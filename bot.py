import asyncio
import logging
import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone

from aiohttp import web
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import (
    ADMINISTRATOR,
    KICKED,
    LEFT,
    MEMBER,
    BaseFilter,
    ChatMemberUpdatedFilter,
    Command,
    CommandStart,
)
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    CallbackQuery,
    Chat,
    ChatMemberUpdated,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    ReactionTypeEmoji,
)
from dotenv import load_dotenv

load_dotenv(".env")
if not os.getenv("EXTRA_BOT_TOKENS", "").strip() and os.path.exists(".env.extra"):
    load_dotenv(".env.extra", override=False)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
if not BOT_TOKEN:
    raise ValueError("BOT_TOKEN topilmadi! Uni .env yoki Render Environment Variables qismiga kiriting.")

EXTRA_BOT_TOKENS = [t.strip() for t in os.getenv("EXTRA_BOT_TOKENS", "").split(",") if t.strip()]
ENV_ADMIN_IDS = {int(x.strip()) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip().isdigit()}

DEFAULT_CHANNEL_ID = os.getenv("DEFAULT_CHANNEL_ID", "").strip()
DEFAULT_CHANNEL_URL = os.getenv("DEFAULT_CHANNEL_URL", "").strip()

HISTORY_COUNT = 15
REPORT_HOUR_UZ = 21
POSITIVE_EMOJIS = [
    "\U0001F970", "\U0001F44F", "\U0001F44D", "\U0001F929", "\U0001F389",
    "\U0001F525", "\u2764", "\U0001F601", "\U0001F64F", "\U0001F4AF"
]

UZ_TZ = timezone(timedelta(hours=5))
DB_PATH = "positive_reactions.db"

logging.basicConfig(level=logging.INFO)
router = Router()

extra_bots: list[Bot] = []
all_bot_usernames: list[str] = []
history_in_progress: set[int] = set()


class AdminStates(StatesGroup):
    waiting_broadcast = State()
    waiting_channel_id = State()
    waiting_channel_url = State()


class UserStates(StatesGroup):
    waiting_sync_chat = State()


def init_db():
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                full_name TEXT,
                username TEXT,
                joined_at TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS chats (
                chat_id INTEGER PRIMARY KEY,
                owner_id INTEGER NOT NULL,
                title TEXT,
                chat_type TEXT,
                history_done INTEGER DEFAULT 0,
                added_at TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS reaction_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                emoji TEXT NOT NULL,
                log_date TEXT NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)
        defaults = {
            "req_channel_id": DEFAULT_CHANNEL_ID,
            "req_channel_url": DEFAULT_CHANNEL_URL,
            "req_sub_enabled": "1" if DEFAULT_CHANNEL_ID else "0",
        }
        for k, v in defaults.items():
            conn.execute("INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)", (k, v))


def today_uz() -> str:
    return datetime.now(UZ_TZ).strftime("%Y-%m-%d")


def get_setting(key: str, default: str = "") -> str:
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
        return row[0] if row else default


def set_setting(key: str, value: str):
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, value))


def is_admin(user_id: int) -> bool:
    if user_id in ENV_ADMIN_IDS:
        return True
    saved = get_setting("owner_admin_id")
    return saved.isdigit() and int(saved) == user_id


class IsAdmin(BaseFilter):
    async def __call__(self, event) -> bool:
        user = getattr(event, "from_user", None)
        return bool(user and is_admin(user.id))


def save_user(user_id: int, full_name: str, username: str | None):
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        conn.execute("""
            INSERT INTO users (user_id, full_name, username, joined_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                full_name=excluded.full_name,
                username=excluded.username
        """, (user_id, full_name, username, datetime.now(UZ_TZ).isoformat()))


def chat_exists(chat_id: int) -> bool:
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        row = conn.execute("SELECT 1 FROM chats WHERE chat_id = ?", (chat_id,)).fetchone()
        return bool(row)


def save_chat(chat_id: int, owner_id: int, title: str, chat_type: str):
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        conn.execute("""
            INSERT INTO chats (chat_id, owner_id, title, chat_type, added_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(chat_id) DO UPDATE SET
                owner_id=CASE WHEN excluded.owner_id > 0 THEN excluded.owner_id ELSE chats.owner_id END,
                title=excluded.title
        """, (chat_id, owner_id, title, chat_type, datetime.now(UZ_TZ).isoformat()))


def remove_chat(chat_id: int):
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        conn.execute("DELETE FROM chats WHERE chat_id = ?", (chat_id,))


def is_history_done(chat_id: int) -> bool:
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        row = conn.execute("SELECT history_done FROM chats WHERE chat_id = ?", (chat_id,)).fetchone()
        return bool(row and row[0] == 1)


def mark_history_done(chat_id: int):
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        conn.execute("UPDATE chats SET history_done = 1 WHERE chat_id = ?", (chat_id,))


def log_reaction(chat_id: int, message_id: int, emoji: str):
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        conn.execute(
            "INSERT INTO reaction_logs (chat_id, message_id, emoji, log_date) VALUES (?, ?, ?, ?)",
            (chat_id, message_id, emoji, today_uz()),
        )


async def ensure_chat_registered(bot: Bot, chat: Chat, fallback_owner_id: int | None = None):
    if chat_exists(chat.id):
        return

    owner_id = 0
    try:
        admins = await bot.get_chat_administrators(chat.id)
        for adm in admins:
            if adm.status == "creator" and adm.user and not adm.user.is_bot:
                owner_id = adm.user.id
                break
        if owner_id == 0:
            for adm in admins:
                if adm.user and not adm.user.is_bot:
                    owner_id = adm.user.id
                    break
    except Exception as e:
        logging.debug(f"Adminlarni olishda xato ({chat.id}): {e}")

    if owner_id == 0 and fallback_owner_id:
        owner_id = fallback_owner_id
    if owner_id == 0 and ENV_ADMIN_IDS:
        owner_id = next(iter(ENV_ADMIN_IDS))
    if owner_id == 0:
        saved_adm = get_setting("owner_admin_id")
        if saved_adm.isdigit():
            owner_id = int(saved_adm)

    save_chat(chat.id, owner_id, chat.title or "Nomsiz", chat.type)
    logging.info(f"Chat avtomatik bazaga tiklandi: {chat.title} ({chat.id}), owner={owner_id}")


def get_owner_report(owner_id: int, date_str: str) -> str:
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        if is_admin(owner_id):
            chats = conn.execute("SELECT chat_id, title FROM chats").fetchall()
        else:
            chats = conn.execute("SELECT chat_id, title FROM chats WHERE owner_id = ?", (owner_id,)).fetchall()

        if not chats:
            return (
                "Hozircha sizga ulangan kanal yoki guruhlar topilmadi.\n\n"
                "Agar botni avval qo'shgan bo'lsangiz, <b>\U0001F504 Avval qo'shilgan kanalni tiklash</b> "
                "tugmasini bosing yoki kanalingizga 1 ta yangi post tashlang."
            )

        lines = [f"\U0001F4CA <b>Kunlik hisobot ({date_str})</b>\n"]
        grand_total = 0

        for chat_id, title in chats:
            rows = conn.execute(
                "SELECT emoji, COUNT(*) FROM reaction_logs WHERE chat_id = ? AND log_date = ? GROUP BY emoji",
                (chat_id, date_str),
            ).fetchall()
            msg_count = conn.execute(
                "SELECT COUNT(DISTINCT message_id) FROM reaction_logs WHERE chat_id = ? AND log_date = ?",
                (chat_id, date_str),
            ).fetchone()[0]

            total_chat = sum(r[1] for r in rows)
            grand_total += total_chat
            details = "  ".join(f"{r[0]}:{r[1]}" for r in rows) if rows else "Hali bosilmagan"

            lines.append(
                f"\U0001F4CC <b>{title}</b>\n"
                f"   - Qamralgan xabarlar: {msg_count} ta\n"
                f"   - Jami reaksiyalar: {total_chat} ta\n"
                f"   - Tarkibi: {details}\n"
            )

        lines.append(f"\u2705 <b>Umumiy jami:</b> {grand_total} ta ijobiy reaksiya")
        return "\n".join(lines)


def get_admin_stats() -> str:
    today = today_uz()
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        users_cnt = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        chats_cnt = conn.execute("SELECT COUNT(*) FROM chats").fetchone()[0]
        today_reacts = conn.execute(
            "SELECT COUNT(*) FROM reaction_logs WHERE log_date = ?", (today,)
        ).fetchone()[0]
        total_reacts = conn.execute("SELECT COUNT(*) FROM reaction_logs").fetchone()[0]

    sub_status = "Yoqilgan \u2705" if get_setting("req_sub_enabled") == "1" else "O'chirilgan \u274C"
    channel_id = get_setting("req_channel_id") or "Kiritilmagan"

    return (
        "\U0001F4CA <b>Bot umumiy statistikasi</b>\n\n"
        f"\U0001F464 Foydalanuvchilar: <b>{users_cnt}</b> ta\n"
        f"\U0001F4E2 Ulangan kanal/guruhlar: <b>{chats_cnt}</b> ta\n"
        f"\U0001F525 Bugungi reaksiyalar: <b>{today_reacts}</b> ta\n"
        f"\U0001F3C6 Jami reaksiyalar: <b>{total_reacts}</b> ta\n"
        f"\U0001F916 Faol botlar (yagona tizim): <b>{1 + len(extra_bots)}</b> ta\n\n"
        f"\U0001F510 Majburiy obuna: <b>{sub_status}</b>\n"
        f"\U0001F4CC Kanal: <code>{channel_id}</code>"
    )


def sub_keyboard() -> InlineKeyboardMarkup:
    url = get_setting("req_channel_url") or "https://t.me"
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="\U0001F4E2 Kanalga obuna bo'lish", url=url)],
        [InlineKeyboardButton(text="\u2705 Obunani tekshirish", callback_data="check_sub")],
    ])


def main_menu_keyboard(bot_username: str) -> InlineKeyboardMarkup:
    total_bots = 1 + len(extra_bots)
    rows = [
        [
            InlineKeyboardButton(
                text="\u2795 Asosiy botni kanalga qo'shish",
                url=f"https://t.me/{bot_username}?startchannel=true&admin=post_messages+delete_messages",
            )
        ],
        [
            InlineKeyboardButton(
                text="\u2795 Asosiy botni guruhga qo'shish",
                url=f"https://t.me/{bot_username}?startgroup=true&admin=delete_messages",
            )
        ],
    ]
    if total_bots > 1:
        rows.append([
            InlineKeyboardButton(
                text=f"\U0001F916 Barcha {total_bots} ta botni kanalga ulash",
                callback_data="connect_all_channel",
            )
        ])
        rows.append([
            InlineKeyboardButton(
                text=f"\U0001F916 Barcha {total_bots} ta botni guruhga ulash",
                callback_data="connect_all_group",
            )
        ])
    rows.append([InlineKeyboardButton(text="\U0001F504 Avval qo'shilgan kanalni tiklash", callback_data="sync_old_chat")])
    rows.append([InlineKeyboardButton(text="\U0001F4CA Bugungi hisobot", callback_data="show_report")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def all_bots_connect_keyboard(target: str) -> InlineKeyboardMarkup:
    rows = []
    for idx, uname in enumerate(all_bot_usernames, 1):
        if target == "channel":
            url = f"https://t.me/{uname}?startchannel=true&admin=post_messages+delete_messages"
            label = f"{idx}/{len(all_bot_usernames)} - @{uname} (Kanal)"
        else:
            url = f"https://t.me/{uname}?startgroup=true&admin=delete_messages"
            label = f"{idx}/{len(all_bot_usernames)} - @{uname} (Guruh)"
        rows.append([InlineKeyboardButton(text=label, url=url)])
    rows.append([InlineKeyboardButton(text="\u2B05\uFE0F Orqaga", callback_data="back_main")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def admin_keyboard() -> InlineKeyboardMarkup:
    sub_on = get_setting("req_sub_enabled") == "1"
    toggle_text = "\U0001F513 Majburiy obunani o'chirish" if sub_on else "\U0001F510 Majburiy obunani yoqish"
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="\U0001F4CA Statistika", callback_data="adm_stats")],
        [InlineKeyboardButton(text="\U0001F4E2 Xabar tarqatish", callback_data="adm_broadcast")],
        [InlineKeyboardButton(text="\U0001F517 Majburiy kanalni o'zgartirish", callback_data="adm_set_channel")],
        [InlineKeyboardButton(text=toggle_text, callback_data="adm_toggle_sub")],
        [InlineKeyboardButton(text="\U0001F4CB Ulangan chatlar", callback_data="adm_chats")],
    ])


def cancel_keyboard(cb_data: str = "adm_cancel") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="\u274C Bekor qilish", callback_data=cb_data)]
    ])


async def check_subscription(bot: Bot, user_id: int) -> bool:
    if is_admin(user_id):
        return True
    if get_setting("req_sub_enabled") != "1":
        return True
    channel_id = get_setting("req_channel_id")
    if not channel_id:
        return True
    try:
        member = await bot.get_chat_member(chat_id=channel_id, user_id=user_id)
        return member.status in ("member", "administrator", "creator")
    except Exception as e:
        logging.warning(f"Obunani tekshirishda xatolik ({channel_id}): {e}")
        return False


async def _single_react(bot_instance: Bot, chat_id: int, message_id: int, emoji: str):
    try:
        await bot_instance.set_message_reaction(
            chat_id=chat_id,
            message_id=message_id,
            reaction=[ReactionTypeEmoji(emoji=emoji)],
        )
        log_reaction(chat_id, message_id, emoji)
    except Exception as e:
        logging.debug(f"Reaksiya bosilmadi (bot={bot_instance.id}, {chat_id}/{message_id}): {e}")


async def react_to_message(main_bot: Bot, chat_id: int, message_id: int):
    all_bots = [main_bot, *extra_bots]
    chosen_emojis = random.sample(POSITIVE_EMOJIS, k=min(len(all_bots), len(POSITIVE_EMOJIS)))
    await asyncio.gather(
        *(_single_react(b, chat_id, message_id, em) for b, em in zip(all_bots, chosen_emojis)),
        return_exceptions=True,
    )


async def process_previous_messages(bot: Bot, chat_id: int, latest_msg_id: int):
    if chat_id in history_in_progress or is_history_done(chat_id):
        return
    history_in_progress.add(chat_id)
    mark_history_done(chat_id)
    try:
        start_id = max(1, latest_msg_id - HISTORY_COUNT)
        for mid in range(start_id, latest_msg_id):
            await react_to_message(bot, chat_id, mid)
            await asyncio.sleep(0.4)
    finally:
        history_in_progress.discard(chat_id)


@router.message(CommandStart())
async def cmd_start(message: Message, bot: Bot, state: FSMContext):
    await state.clear()
    user = message.from_user
    save_user(user.id, user.full_name, user.username)

    if not await check_subscription(bot, user.id):
        await message.answer(
            "\U0001F44B Assalomu alaykum!\n\nBotdan foydalanish uchun avval kanalimizga obuna bo'ling:",
            reply_markup=sub_keyboard(),
        )
        return

    me = await bot.get_me()
    total_bots = 1 + len(extra_bots)
    await message.answer(
        "\u2705 Xush kelibsiz!\n\n"
        f"Tizimda <b>{total_bots} ta bot</b> yagona boshqaruvda ulangan:\n"
        "- Oldingi <b>15 ta xabarga</b> avtomatik ijobiy reaksiyalar bosiladi.\n"
        "- Keyingi barcha yangi xabarlarga bir vaqtda <b>10 xil ijobiy reaksiya</b> qo'yiladi.\n"
        "- Har kuni soat 21:00 da <b>kunlik hisobot</b> kelib turadi.",
        parse_mode="HTML",
        reply_markup=main_menu_keyboard(me.username),
    )


@router.callback_query(F.data == "check_sub")
async def cb_check_sub(callback: CallbackQuery, bot: Bot):
    if not await check_subscription(bot, callback.from_user.id):
        await callback.answer("\u274C Hali kanalga obuna bo'lmagansiz!", show_alert=True)
        return

    me = await bot.get_me()
    await callback.message.edit_text(
        "\u2705 Obuna tasdiqlandi! Endi botlarni kanal yoki guruhingizga ulang:",
        reply_markup=main_menu_keyboard(me.username),
    )


@router.callback_query(F.data == "back_main")
async def cb_back_main(callback: CallbackQuery, bot: Bot, state: FSMContext):
    await state.clear()
    me = await bot.get_me()
    await callback.message.edit_text(
        "\U0001F3E0 Asosiy menyu — kerakli bo'limni tanlang:",
        reply_markup=main_menu_keyboard(me.username),
    )
    await callback.answer()


@router.callback_query(F.data == "sync_old_chat")
async def cb_sync_old_chat(callback: CallbackQuery, state: FSMContext):
    await state.set_state(UserStates.waiting_sync_chat)
    await callback.message.edit_text(
        "\U0001F504 <b>Avval qo'shilgan kanal yoki guruhni tiklash</b>\n\n"
        "Bot admin qilingan kanalingizdan istalgan <b>1 ta postni shu yerga Forward (uzatish)</b> qiling "
        "yoki kanal/guruh <code>@username</code> ini yuboring:",
        parse_mode="HTML",
        reply_markup=cancel_keyboard("back_main"),
    )
    await callback.answer()


@router.message(UserStates.waiting_sync_chat, F.chat.type == "private")
async def process_sync_chat(message: Message, bot: Bot, state: FSMContext):
    target_chat = None
    forwarded_msg_id = None

    origin = getattr(message, "forward_origin", None)
    if origin and getattr(origin, "type", None) == "channel":
        target_chat = origin.chat
        forwarded_msg_id = origin.message_id
    elif origin and getattr(origin, "type", None) == "chat":
        target_chat = origin.sender_chat
    elif message.text:
        ref = message.text.strip()
        try:
            target_chat = await bot.get_chat(ref)
        except Exception:
            await message.answer(
                "\u274C Kanal topilmadi. Bot admin bo'lgan kanaldan 1 ta postni <b>Forward</b> qiling "
                "yoki to'g'ri <code>@username</code> yuboring:",
                parse_mode="HTML",
                reply_markup=cancel_keyboard("back_main"),
            )
            return

    if not target_chat:
        await message.answer(
            "\u274C Kanal aniqlanmadi. Kanaldan 1 ta postni Forward qiling yoki <code>@username</code> yuboring:",
            parse_mode="HTML",
            reply_markup=cancel_keyboard("back_main"),
        )
        return

    try:
        me = await bot.get_me()
        member = await bot.get_chat_member(target_chat.id, me.id)
        if member.status not in ("administrator", "member", "creator"):
            await message.answer("\u274C Bot hali bu kanal/guruhga qo'shilmagan!")
            return
    except Exception:
        await message.answer(
            "\u274C Bot bu kanalda admin emas. Avval botni kanalga admin qilib qo'shing.",
            reply_markup=cancel_keyboard("back_main"),
        )
        return

    save_chat(target_chat.id, message.from_user.id, target_chat.title or "Nomsiz", target_chat.type)
    await state.clear()

    me = await bot.get_me()
    await message.answer(
        f"\u2705 <b>{target_chat.title}</b> muvaffaqiyatli tiklandi!\n"
        f"Oldingi {HISTORY_COUNT} ta xabarga reaksiyalar bosilmoqda va endi hisobotda ko'rinadi.",
        parse_mode="HTML",
        reply_markup=main_menu_keyboard(me.username),
    )

    if forwarded_msg_id:
        asyncio.create_task(process_previous_messages(bot, target_chat.id, forwarded_msg_id + 1))
    else:
        try:
            probe = await bot.send_message(target_chat.id, "\u2728", disable_notification=True)
            latest_id = probe.message_id
            await bot.delete_message(target_chat.id, latest_id)
            asyncio.create_task(process_previous_messages(bot, target_chat.id, latest_id))
        except Exception:
            pass


@router.callback_query(F.data.in_({"connect_all_channel", "connect_all_group"}))
async def cb_connect_all(callback: CallbackQuery):
    target = "channel" if callback.data == "connect_all_channel" else "group"
    place = "kanalingizga (admin qilib)" if target == "channel" else "guruhingizga (admin qilib)"
    await callback.message.edit_text(
        f"\U0001F916 Bitta postga <b>{len(all_bot_usernames)} ta</b> har xil reaksiya tushishi uchun "
        f"quyidagi botlarni ketma-ket {place} qo'shing:",
        parse_mode="HTML",
        reply_markup=all_bots_connect_keyboard(target),
    )
    await callback.answer()


@router.message(Command("hisobot"))
async def cmd_report(message: Message):
    await message.answer(get_owner_report(message.from_user.id, today_uz()), parse_mode="HTML")


@router.callback_query(F.data == "show_report")
async def cb_report(callback: CallbackQuery):
    await callback.message.answer(get_owner_report(callback.from_user.id, today_uz()), parse_mode="HTML")
    await callback.answer()


@router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext):
    uid = message.from_user.id
    if not ENV_ADMIN_IDS and not get_setting("owner_admin_id"):
        set_setting("owner_admin_id", str(uid))
        await message.answer("\u2705 Siz ushbu botning asosiy <b>Admini</b> sifatida biriktirildingiz!", parse_mode="HTML")

    if not is_admin(uid):
        return

    await state.clear()
    await message.answer(
        "\U0001F6E0 <b>Admin panel</b>\nKerakli bo'limni tanlang:",
        parse_mode="HTML",
        reply_markup=admin_keyboard(),
    )


@router.callback_query(F.data == "adm_cancel", IsAdmin())
async def cb_adm_cancel(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.edit_text(
        "\U0001F6E0 <b>Admin panel</b>\nAmal bekor qilindi.",
        parse_mode="HTML",
        reply_markup=admin_keyboard(),
    )
    await callback.answer()


@router.callback_query(F.data == "adm_stats", IsAdmin())
async def cb_adm_stats(callback: CallbackQuery):
    await callback.message.edit_text(get_admin_stats(), parse_mode="HTML", reply_markup=admin_keyboard())
    await callback.answer()


@router.callback_query(F.data == "adm_toggle_sub", IsAdmin())
async def cb_adm_toggle_sub(callback: CallbackQuery):
    new_val = "0" if get_setting("req_sub_enabled") == "1" else "1"
    set_setting("req_sub_enabled", new_val)
    status = "yoqildi \u2705" if new_val == "1" else "o'chirildi \u274C"
    await callback.answer(f"Majburiy obuna {status}", show_alert=True)
    await callback.message.edit_text(get_admin_stats(), parse_mode="HTML", reply_markup=admin_keyboard())


@router.callback_query(F.data == "adm_chats", IsAdmin())
async def cb_adm_chats(callback: CallbackQuery):
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        chats = conn.execute("SELECT title, chat_type, chat_id FROM chats ORDER BY added_at DESC LIMIT 30").fetchall()

    if not chats:
        text = "\U0001F4CB Hozircha ulangan kanal yoki guruhlar yo'q."
    else:
        lines = ["\U0001F4CB <b>Ulangan kanal va guruhlar (oxirgi 30 ta):</b>\n"]
        for i, (title, ctype, cid) in enumerate(chats, 1):
            lines.append(f"{i}. <b>{title}</b> ({ctype}) - <code>{cid}</code>")
        text = "\n".join(lines)

    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=admin_keyboard())
    await callback.answer()


@router.callback_query(F.data == "adm_set_channel", IsAdmin())
async def cb_adm_set_channel(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.waiting_channel_id)
    await callback.message.edit_text(
        "\U0001F517 Yangi majburiy kanal <b>@username</b> yoki <b>ID</b> raqamini yuboring:\n"
        "<i>Masalan: @mening_kanalim yoki -1001234567890</i>",
        parse_mode="HTML",
        reply_markup=cancel_keyboard(),
    )
    await callback.answer()


@router.message(AdminStates.waiting_channel_id, IsAdmin())
async def process_channel_id(message: Message, state: FSMContext):
    await state.update_data(channel_id=(message.text or "").strip())
    await state.set_state(AdminStates.waiting_channel_url)
    await message.answer(
        "Endi kanalga o'tish <b>havolasini (URL)</b> yuboring:\n"
        "<i>Masalan: https://t.me/mening_kanalim</i>",
        parse_mode="HTML",
        reply_markup=cancel_keyboard(),
    )


@router.message(AdminStates.waiting_channel_url, IsAdmin())
async def process_channel_url(message: Message, state: FSMContext):
    url = (message.text or "").strip()
    if not url.startswith("http"):
        await message.answer("\u274C Havola https:// bilan boshlanishi kerak. Qaytadan yuboring:")
        return

    data = await state.get_data()
    set_setting("req_channel_id", data["channel_id"])
    set_setting("req_channel_url", url)
    set_setting("req_sub_enabled", "1")
    await state.clear()

    await message.answer(
        f"\u2705 Majburiy kanal yangilandi!\n"
        f"ID: <code>{data['channel_id']}</code>\n"
        f"Havola: {url}\n\n"
        "<i>Eslatma: Botni shu kanalga admin qilib qo'shishni unutmang.</i>",
        parse_mode="HTML",
        reply_markup=admin_keyboard(),
    )


@router.callback_query(F.data == "adm_broadcast", IsAdmin())
async def cb_adm_broadcast(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.waiting_broadcast)
    await callback.message.edit_text(
        "\U0001F4E2 Barcha foydalanuvchilarga yuboriladigan xabarni yozing yoki forward qiling:",
        reply_markup=cancel_keyboard(),
    )
    await callback.answer()


@router.message(AdminStates.waiting_broadcast, IsAdmin())
async def process_broadcast(message: Message, state: FSMContext):
    await state.clear()
    with sqlite3.connect(DB_PATH, timeout=15) as conn:
        user_ids = [row[0] for row in conn.execute("SELECT user_id FROM users").fetchall()]

    status_msg = await message.answer(f"\u23F3 Xabar tarqatish boshlandi ({len(user_ids)} ta foydalanuvchi)...")
    sent, failed = 0, 0

    for uid in user_ids:
        try:
            await message.copy_to(chat_id=uid)
            sent += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)

    await status_msg.edit_text(
        f"\u2705 Xabar tarqatish yakunlandi!\n\n"
        f"\U0001F4E9 Yetkazildi: <b>{sent}</b>\n"
        f"\U0001F6AB Yetkazilmadi: <b>{failed}</b>",
        parse_mode="HTML",
        reply_markup=admin_keyboard(),
    )


@router.my_chat_member(ChatMemberUpdatedFilter(member_status_changed=(KICKED | LEFT) >> (MEMBER | ADMINISTRATOR)))
async def on_bot_added(event: ChatMemberUpdated, bot: Bot):
    chat = event.chat
    owner_id = event.from_user.id
    save_chat(chat.id, owner_id, chat.title or "Nomsiz", chat.type)

    try:
        await bot.send_message(
            owner_id,
            f"\u2705 Bot <b>{chat.title}</b> ga ulandi!\n"
            f"Oldingi {HISTORY_COUNT} ta xabarga ijobiy reaksiyalar bosish boshlandi...",
            parse_mode="HTML",
        )
    except Exception:
        pass

    try:
        probe = await bot.send_message(chat.id, "\u2728", disable_notification=True)
        latest_id = probe.message_id
        await bot.delete_message(chat.id, latest_id)
        asyncio.create_task(process_previous_messages(bot, chat.id, latest_id))
    except Exception:
        logging.info(f"Probe yuborilmadi ({chat.id}), keyingi xabarda oldingi 15 ta qayta ishlanadi.")


@router.my_chat_member(ChatMemberUpdatedFilter(member_status_changed=(MEMBER | ADMINISTRATOR) >> (KICKED | LEFT)))
async def on_bot_removed(event: ChatMemberUpdated):
    remove_chat(event.chat.id)


@router.channel_post()
async def on_channel_post(message: Message, bot: Bot):
    await ensure_chat_registered(bot, message.chat)
    if not is_history_done(message.chat.id):
        asyncio.create_task(process_previous_messages(bot, message.chat.id, message.message_id))
    await react_to_message(bot, message.chat.id, message.message_id)


@router.message(F.chat.type.in_({"group", "supergroup"}))
async def on_group_message(message: Message, bot: Bot):
    fallback = message.from_user.id if message.from_user and not message.from_user.is_bot else None
    await ensure_chat_registered(bot, message.chat, fallback_owner_id=fallback)
    if not is_history_done(message.chat.id):
        asyncio.create_task(process_previous_messages(bot, message.chat.id, message.message_id))
    await react_to_message(bot, message.chat.id, message.message_id)


async def daily_report_scheduler(bot: Bot):
    while True:
        try:
            now = datetime.now(UZ_TZ)
            today_str = now.strftime("%Y-%m-%d")

            if now.hour == REPORT_HOUR_UZ and get_setting("last_report_date") != today_str:
                set_setting("last_report_date", today_str)
                with sqlite3.connect(DB_PATH, timeout=15) as conn:
                    owners = conn.execute("SELECT DISTINCT owner_id FROM chats WHERE owner_id > 0").fetchall()

                for (owner_id,) in owners:
                    try:
                        await bot.send_message(owner_id, get_owner_report(owner_id, today_str), parse_mode="HTML")
                        await asyncio.sleep(0.1)
                    except Exception as e:
                        logging.warning(f"Hisobot yuborilmadi ({owner_id}): {e}")
        except Exception as e:
            logging.error(f"Scheduler xatolik: {e}")

        await asyncio.sleep(60)


async def start_health_server():
    app = web.Application()
    app.router.add_get("/", lambda request: web.Response(text="Bot ishlayapti!"))
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.getenv("PORT", "10000"))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logging.info(f"Health server {port}-portda ishga tushdi.")
    return runner


async def main():
    global extra_bots, all_bot_usernames
    init_db()

    bot = Bot(token=BOT_TOKEN)
    main_me = await bot.get_me()
    all_bot_usernames = [main_me.username]

    extra_bots = []
    for t in EXTRA_BOT_TOKENS:
        eb = Bot(token=t)
        try:
            me = await eb.get_me()
            extra_bots.append(eb)
            all_bot_usernames.append(me.username)
        except Exception as e:
            logging.warning(f"Qo'shimcha bot tokenida xatolik: {e}")
            await eb.session.close()

    logging.info(f"Yagona tizim tayyor: jami {1 + len(extra_bots)} ta bot ulandi ({', '.join('@' + u for u in all_bot_usernames)})")

    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)

    health_runner = None
    if os.getenv("PORT"):
        health_runner = await start_health_server()

    scheduler_task = asyncio.create_task(daily_report_scheduler(bot))
    try:
        await bot.delete_webhook(drop_pending_updates=True)
        await dp.start_polling(bot)
    finally:
        scheduler_task.cancel()
        if health_runner:
            await health_runner.cleanup()
        await bot.session.close()
        for eb in extra_bots:
            await eb.session.close()


if __name__ == "__main__":
    asyncio.run(main())