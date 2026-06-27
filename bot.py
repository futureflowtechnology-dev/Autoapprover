"""
Telegram Auto Join Request Approver Bot
========================================
- Each group/channel gets its OWN independent queue
- Each queue processes one by one with stealth random delay
- All queues run simultaneously but independently
"""

import asyncio
import logging
import os
import random
import sys
from datetime import datetime

from telegram import Update, ChatJoinRequest
from telegram.error import (
    BadRequest,
    Forbidden,
    NetworkError,
    RetryAfter,
    TelegramError,
)
from telegram.ext import (
    Application,
    ChatJoinRequestHandler,
    CommandHandler,
    ContextTypes,
)

# ─────────────────────────────────────────────
#  CONFIGURATION
# ─────────────────────────────────────────────

BOT_TOKEN: str = os.getenv("BOT_TOKEN", "8552747974:AAGhpmMjIkQM3GvDomUoWeK_lu7Eu0JLR-I")

# Leave empty to handle ALL groups/channels
TARGET_CHAT_ID: str = os.getenv("TARGET_CHAT_ID", "")

# Stealth delay range in seconds between each approval (per group)
MIN_DELAY: int = int(os.getenv("MIN_DELAY", "35"))
MAX_DELAY: int = int(os.getenv("MAX_DELAY", "65"))

# Extra jitter on top of delay
JITTER_MIN: float = float(os.getenv("JITTER_MIN", "0.5"))
JITTER_MAX: float = float(os.getenv("JITTER_MAX", "4.5"))

# Skip bot accounts
SKIP_BOT_ACCOUNTS: bool = os.getenv("SKIP_BOT_ACCOUNTS", "true").lower() == "true"

# Admin IDs (comma separated)
ADMIN_IDS: list[int] = [
    int(x.strip())
    for x in os.getenv("ADMIN_IDS", "").split(",")
    if x.strip().isdigit()
]

# ─────────────────────────────────────────────
#  LOGGING
# ─────────────────────────────────────────────

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(message)s"
logging.basicConfig(
    level=logging.INFO,
    format=LOG_FORMAT,
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("bot.log", encoding="utf-8"),
    ],
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("telegram").setLevel(logging.WARNING)
logger = logging.getLogger("JoinApprover")

# ─────────────────────────────────────────────
#  GLOBAL STATE
# ─────────────────────────────────────────────

# One queue per chat_id  {chat_id: asyncio.Queue}
chat_queues: dict[int, asyncio.Queue] = {}

# One worker task per chat_id  {chat_id: asyncio.Task}
chat_workers: dict[int, asyncio.Task] = {}

# Per-chat stats  {chat_id: {received, approved, skipped, errors}}
chat_stats: dict[int, dict] = {}

# Global totals
global_stats = {
    "received": 0,
    "approved": 0,
    "skipped": 0,
    "errors": 0,
    "start_time": datetime.now(),
}

# Runtime adjustable delay
current_min_delay = MIN_DELAY
current_max_delay = MAX_DELAY


# ─────────────────────────────────────────────
#  HELPERS
# ─────────────────────────────────────────────

def random_delay() -> float:
    base = random.uniform(current_min_delay, current_max_delay)
    jitter = random.uniform(JITTER_MIN, JITTER_MAX)
    return round(base + jitter, 2)


def is_bot_account(user) -> bool:
    if not SKIP_BOT_ACCOUNTS:
        return False
    username = (user.username or "").lower()
    first_name = (user.first_name or "").lower()
    return username.endswith("bot") or first_name.endswith("bot")


def is_target_chat(chat_id: int) -> bool:
    if not TARGET_CHAT_ID:
        return True
    return str(chat_id) == str(TARGET_CHAT_ID)


def uptime() -> str:
    delta = datetime.now() - global_stats["start_time"]
    h, rem = divmod(int(delta.total_seconds()), 3600)
    m, s = divmod(rem, 60)
    return f"{h}h {m}m {s}s"


def get_or_create_chat_stats(chat_id: int) -> dict:
    if chat_id not in chat_stats:
        chat_stats[chat_id] = {
            "received": 0,
            "approved": 0,
            "skipped": 0,
            "errors": 0,
            "chat_title": "Unknown",
        }
    return chat_stats[chat_id]


# ─────────────────────────────────────────────
#  PER-CHAT QUEUE WORKER
# ─────────────────────────────────────────────

async def chat_queue_worker(chat_id: int, chat_title: str, application: Application) -> None:
    """
    Each group/channel gets its own worker.
    Processes join requests one by one with independent delay.
    """
    queue = chat_queues[chat_id]
    logger.info(f"▶ Worker started for: {chat_title} [ID:{chat_id}]")

    while True:
        try:
            join_request: ChatJoinRequest = await queue.get()

            user = join_request.from_user
            chat = join_request.chat
            user_display = f"{user.full_name} (@{user.username or 'no_username'}) [ID:{user.id}]"
            stats = get_or_create_chat_stats(chat_id)

            # Skip bot accounts
            if is_bot_account(user):
                logger.info(f"SKIPPED (bot) | {chat_title} | {user_display}")
                stats["skipped"] += 1
                global_stats["skipped"] += 1
                queue.task_done()
                continue

            # Wait stealth delay
            delay = random_delay()
            logger.info(
                f"⏳ [{chat_title}] Will approve in {delay:.1f}s | "
                f"{user_display} | Queue: {queue.qsize()} pending"
            )
            await asyncio.sleep(delay)

            # Approve
            try:
                await application.bot.approve_chat_join_request(
                    chat_id=chat.id,
                    user_id=user.id,
                )
                stats["approved"] += 1
                global_stats["approved"] += 1
                logger.info(
                    f"✅ APPROVED | [{chat_title}] | {user_display} | "
                    f"Total for this chat: {stats['approved']}"
                )

            except RetryAfter as e:
                wait = e.retry_after + random.uniform(5, 15)
                logger.warning(f"⏳ RATE LIMITED — waiting {wait:.0f}s | [{chat_title}]")
                await asyncio.sleep(wait)
                await queue.put(join_request)

            except Forbidden:
                logger.error(
                    f"🚫 FORBIDDEN in [{chat_title}] — "
                    f"make sure bot has 'Add Members' admin permission!"
                )
                stats["errors"] += 1
                global_stats["errors"] += 1

            except BadRequest as e:
                if "USER_ALREADY_PARTICIPANT" in str(e) or "HIDE_REQUESTER_MISSING" in str(e):
                    logger.info(f"ℹ️  Already member or cancelled | [{chat_title}] | {user_display}")
                else:
                    logger.error(f"❌ BadRequest: {e} | [{chat_title}] | {user_display}")
                    stats["errors"] += 1
                    global_stats["errors"] += 1

            except NetworkError as e:
                logger.warning(f"🌐 Network error: {e} — re-queuing | [{chat_title}]")
                await asyncio.sleep(10)
                await queue.put(join_request)

            except TelegramError as e:
                logger.error(f"❌ TelegramError: {e} | [{chat_title}]")
                stats["errors"] += 1
                global_stats["errors"] += 1

        except asyncio.CancelledError:
            logger.info(f"⏹ Worker stopped for [{chat_title}]")
            break

        except Exception as e:
            logger.exception(f"Unexpected error in worker [{chat_title}]: {e}")
            await asyncio.sleep(5)

        finally:
            try:
                queue.task_done()
            except ValueError:
                pass


# ─────────────────────────────────────────────
#  JOIN REQUEST HANDLER
# ─────────────────────────────────────────────

async def handle_join_request(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    join_request: ChatJoinRequest = update.chat_join_request
    if join_request is None:
        return

    chat = join_request.chat
    user = join_request.from_user

    if not is_target_chat(chat.id):
        return

    chat_id = chat.id
    chat_title = chat.title or str(chat_id)

    # Create queue + worker for this chat if first time seeing it
    if chat_id not in chat_queues:
        chat_queues[chat_id] = asyncio.Queue()
        get_or_create_chat_stats(chat_id)["chat_title"] = chat_title
        task = asyncio.create_task(
            chat_queue_worker(chat_id, chat_title, context.application)
        )
        chat_workers[chat_id] = task
        logger.info(f"🆕 New group detected — created queue for [{chat_title}]")

    # Update stats
    stats = get_or_create_chat_stats(chat_id)
    stats["received"] += 1
    stats["chat_title"] = chat_title
    global_stats["received"] += 1

    user_display = f"{user.full_name} (@{user.username or 'no_username'}) [ID:{user.id}]"
    logger.info(
        f"📥 REQUEST | [{chat_title}] | {user_display} | "
        f"Queue: {chat_queues[chat_id].qsize() + 1} pending"
    )

    await chat_queues[chat_id].put(join_request)


# ─────────────────────────────────────────────
#  ADMIN COMMANDS
# ─────────────────────────────────────────────

def admin_only(func):
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        user_id = update.effective_user.id if update.effective_user else None
        if ADMIN_IDS and user_id not in ADMIN_IDS:
            await update.message.reply_text("⛔ Not authorised.")
            return
        return await func(update, context)
    return wrapper


@admin_only
async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    lines = [
        f"📊 *Bot Status*",
        f"🟢 Uptime: `{uptime()}`",
        f"📥 Total received: `{global_stats['received']}`",
        f"✅ Total approved: `{global_stats['approved']}`",
        f"⏭ Total skipped: `{global_stats['skipped']}`",
        f"❌ Total errors: `{global_stats['errors']}`",
        f"⏱ Delay: `{current_min_delay}–{current_max_delay}s`",
        f"",
        f"*Per Group:*",
    ]
    if chat_stats:
        for cid, s in chat_stats.items():
            q_size = chat_queues[cid].qsize() if cid in chat_queues else 0
            lines.append(
                f"• {s['chat_title']}: ✅{s['approved']} | ⏳{q_size} pending"
            )
    else:
        lines.append("No groups seen yet.")

    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


@admin_only
async def cmd_setdelay(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    global current_min_delay, current_max_delay
    args = context.args
    if len(args) != 2 or not all(a.isdigit() for a in args):
        await update.message.reply_text(
            "Usage: `/setdelay <min> <max>`\nExample: `/setdelay 30 90`",
            parse_mode="Markdown",
        )
        return
    new_min, new_max = int(args[0]), int(args[1])
    if new_min < 5:
        await update.message.reply_text("⚠️ Min must be at least 5 seconds.")
        return
    if new_min >= new_max:
        await update.message.reply_text("⚠️ Min must be less than Max.")
        return
    current_min_delay = new_min
    current_max_delay = new_max
    logger.info(f"Delay updated to {new_min}–{new_max}s")
    await update.message.reply_text(
        f"✅ Delay updated to `{new_min}–{new_max}` seconds for ALL groups.",
        parse_mode="Markdown",
    )


@admin_only
async def cmd_queuesize(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not chat_queues:
        await update.message.reply_text("No groups active yet.")
        return
    lines = ["⏳ *Pending approvals per group:*"]
    for cid, q in chat_queues.items():
        title = chat_stats.get(cid, {}).get("chat_title", str(cid))
        size = q.qsize()
        eta_min = size * current_min_delay // 60
        eta_max = size * current_max_delay // 60
        lines.append(f"• {title}: `{size}` pending (~{eta_min}–{eta_max} min)")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(
        "👋 *Join Request Approver Bot* is running!\n\n"
        "Each group gets its own independent queue.\n\n"
        "Admin commands:\n"
        "• /status — full stats per group\n"
        "• /setdelay <min> <max> — change delay\n"
        "• /queuesize — pending per group",
        parse_mode="Markdown",
    )


# ─────────────────────────────────────────────
#  STARTUP / SHUTDOWN
# ─────────────────────────────────────────────

async def post_init(application: Application) -> None:
    bot_info = await application.bot.get_me()
    logger.info(
        f"Bot started: @{bot_info.username} | "
        f"Target: {TARGET_CHAT_ID or 'ALL GROUPS'} | "
        f"Delay: {MIN_DELAY}–{MAX_DELAY}s | "
        f"Each group has its own independent queue ✅"
    )


async def post_shutdown(application: Application) -> None:
    for task in chat_workers.values():
        task.cancel()
    logger.info(
        f"Bot stopped. Approved: {global_stats['approved']} | "
        f"Errors: {global_stats['errors']}"
    )


# ─────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────

def main() -> None:
    if not BOT_TOKEN or BOT_TOKEN == "YOUR_TOKEN_HERE":
        logger.error("❌ BOT_TOKEN is not set!")
        sys.exit(1)

    logger.info("Initialising bot…")

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    app.add_handler(ChatJoinRequestHandler(handle_join_request))
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("setdelay", cmd_setdelay))
    app.add_handler(CommandHandler("queuesize", cmd_queuesize))

    logger.info("Starting polling…")
    app.run_polling(
        allowed_updates=["chat_join_request", "message"],
        drop_pending_updates=True,
    )


if __name__ == "__main__":
    main()
