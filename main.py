import asyncio
import logging
import os
import sqlite3
from datetime import datetime, timedelta, timezone

from telegram import Update
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter, TimedOut
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
)

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

# ---------- Configuration ----------
BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN environment variable is required")

DB_PATH = "/data/bot.db"
FIRST_FOLLOWUP_DELAY = 5 * 60          # 5 minutes
REPEAT_INTERVAL = 2 * 60 * 60          # 2 hours
JOB_NAME_PREFIX = "followup_"

# ---------- Messages ----------
MSG_WELCOME = (
    "Welcome! 👋\n\n"
    "Thank you for connecting with us.\n\n"
    "We are delighted to have you here. Stay connected for useful information, "
    "updates and interesting insights.\n\n"
    "We appreciate your presence. Enjoy your time with us! 💙"
)

MSG_FIRST_FOLLOWUP = (
    "Hello! Are you still online? 😊\n\n"
    "Nice having you here!\n\n"
    "Stay tuned for more information, updates and insights. "
    "We are glad to have you with us. 💙"
)

MSG_REPEAT_FOLLOWUP = (
    "Hello again! 👋\n\n"
    "We are glad to have you here.\n\n"
    "Stay connected for more information, useful updates and insights. "
    "Thank you for being part of our community! 💙"
)


# ---------- Database ----------
def init_db() -> None:
    os.makedirs("/data", exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS users (
            chat_id INTEGER PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            active INTEGER NOT NULL DEFAULT 1,
            registered_at TEXT NOT NULL,
            first_followup_sent INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.commit()
    conn.close()


def get_user(chat_id: int):
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute(
        "SELECT chat_id, active, first_followup_sent, registered_at "
        "FROM users WHERE chat_id = ?",
        (chat_id,),
    ).fetchone()
    conn.close()
    return row


def register_user(chat_id: int, username, first_name) -> bool:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.execute(
        """
        INSERT OR IGNORE INTO users (chat_id, username, first_name, active, registered_at)
        VALUES (?, ?, ?, 1, ?)
        """,
        (chat_id, username, first_name, datetime.now(timezone.utc).isoformat()),
    )
    is_new = cur.rowcount > 0
    if not is_new:
        # Re-activate if previously stopped
        conn.execute("UPDATE users SET active = 1 WHERE chat_id = ?", (chat_id,))
    conn.commit()
    conn.close()
    return is_new


def set_active(chat_id: int, active: int) -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("UPDATE users SET active = ? WHERE chat_id = ?", (active, chat_id))
    conn.commit()
    conn.close()


def mark_first_followup_sent(chat_id: int) -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "UPDATE users SET first_followup_sent = 1 WHERE chat_id = ?", (chat_id,)
    )
    conn.commit()
    conn.close()


def get_all_users():
    conn = sqlite3.connect(DB_PATH)
    rows = conn.execute(
        "SELECT chat_id, active, first_followup_sent, registered_at FROM users"
    ).fetchall()
    conn.close()
    return rows


# ---------- Scheduling helpers ----------
def job_name(chat_id: int) -> str:
    return f"{JOB_NAME_PREFIX}{chat_id}"


def remove_jobs_for(chat_id: int, job_queue) -> None:
    for job in job_queue.get_jobs_by_name(job_name(chat_id)):
        job.schedule_removal()


async def safe_send(context: ContextTypes.DEFAULT_TYPE, chat_id: int, text: str) -> bool:
    """
    Sends a message. Returns True on success.
    On Forbidden / unreachable chat: deactivates user and removes all jobs.
    On transient network errors: retries with backoff.
    """
    for attempt in range(3):
        try:
            await context.bot.send_message(chat_id=chat_id, text=text)
            return True
        except Forbidden:
            logger.info("User %s blocked the bot; deactivating.", chat_id)
            set_active(chat_id, 0)
            remove_jobs_for(chat_id, context.job_queue)
            return False
        except BadRequest as e:
            msg = str(e).lower()
            if "chat not found" in msg or "user is deactivated" in msg:
                logger.info("User %s unreachable; deactivating.", chat_id)
                set_active(chat_id, 0)
                remove_jobs_for(chat_id, context.job_queue)
            else:
                logger.warning("BadRequest for %s: %s", chat_id, e)
            return False
        except RetryAfter as e:
            logger.warning("RetryAfter for %s: %.1f seconds", chat_id, e.retry_after)
            await asyncio.sleep(e.retry_after)
        except (TimedOut, NetworkError) as e:
            logger.warning(
                "Network error for %s (attempt %s): %s", chat_id, attempt + 1, e
            )
            await asyncio.sleep(2 ** attempt)
        except Exception:
            logger.exception("Unexpected error sending to %s", chat_id)
            return False
    return False


# ---------- Scheduled job callbacks ----------
async def first_followup_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = context.job.data["chat_id"]
    row = get_user(chat_id)
    if not row or row[1] == 0:
        return
    if row[2] == 1:
        return  # already sent

    ok = await safe_send(context, chat_id, MSG_FIRST_FOLLOWUP)
    if ok:
        mark_first_followup_sent(chat_id)
        # Start the 2-hour repeating loop
        context.job_queue.run_repeating(
            repeat_followup_job,
            interval=REPEAT_INTERVAL,
            first=REPEAT_INTERVAL,
            data={"chat_id": chat_id},
            name=job_name(chat_id),
            replace_existing=True,
        )
    else:
        # If user is still active (not blocked), retry after another delay
        row = get_user(chat_id)
        if row and row[1] == 1:
            context.job_queue.run_once(
                first_followup_job,
                when=FIRST_FOLLOWUP_DELAY,
                data={"chat_id": chat_id},
                name=job_name(chat_id),
                replace_existing=True,
            )


async def repeat_followup_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = context.job.data["chat_id"]
    row = get_user(chat_id)
    if not row or row[1] == 0:
        context.job.schedule_removal()
        return
    await safe_send(context, chat_id, MSG_REPEAT_FOLLOWUP)


# ---------- Restore schedules on startup ----------
async def restore_jobs(application: Application) -> None:
    now = datetime.now(timezone.utc)
    active_count = 0
    for chat_id, active, first_sent, registered_at in get_all_users():
        if not active:
            continue
        active_count += 1
        remove_jobs_for(chat_id, application.job_queue)
        if first_sent == 0:
            registered = datetime.fromisoformat(registered_at)
            due = registered + timedelta(seconds=FIRST_FOLLOWUP_DELAY)
            delay = max(2.0, (due - now).total_seconds())
            application.job_queue.run_once(
                first_followup_job,
                when=delay,
                data={"chat_id": chat_id},
                name=job_name(chat_id),
                replace_existing=True,
            )
        else:
            application.job_queue.run_repeating(
                repeat_followup_job,
                interval=REPEAT_INTERVAL,
                first=REPEAT_INTERVAL,
                data={"chat_id": chat_id},
                name=job_name(chat_id),
                replace_existing=True,
            )
    logger.info("Scheduler restored for %d active user(s).", active_count)


# ---------- Command handlers ----------
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat = update.effective_chat
    user = update.effective_user
    if not chat or not user:
        return
    if chat.type != "private":
        await context.bot.send_message(
            chat_id=chat.id, text="Please use this bot in a private chat."
        )
        return

    is_new = register_user(chat.id, user.username, user.first_name)
    remove_jobs_for(chat.id, context.job_queue)
    await context.bot.send_message(chat_id=chat.id, text=MSG_WELCOME)

    row = get_user(chat.id)
    if row and row[2] == 1:
        # Already received first follow-up earlier (e.g. after /stop -> /start)
        context.job_queue.run_repeating(
            repeat_followup_job,
            interval=REPEAT_INTERVAL,
            first=REPEAT_INTERVAL,
            data={"chat_id": chat.id},
            name=job_name(chat.id),
            replace_existing=True,
        )
    else:
        context.job_queue.run_once(
            first_followup_job,
            when=FIRST_FOLLOWUP_DELAY,
            data={"chat_id": chat.id},
            name=job_name(chat.id),
            replace_existing=True,
        )
    logger.info("User %s /start (new=%s)", chat.id, is_new)


async def cmd_stop(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat = update.effective_chat
    if not chat or chat.type != "private":
        return
    set_active(chat.id, 0)
    remove_jobs_for(chat.id, context.job_queue)
    await context.bot.send_message(
        chat_id=chat.id,
        text="Automated messages have been stopped. Use /resume to turn them back on.",
    )
    logger.info("User %s stopped.", chat.id)


async def cmd_resume(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat = update.effective_chat
    if not chat or chat.type != "private":
        return
    row = get_user(chat.id)
    if not row:
        await context.bot.send_message(
            chat_id=chat.id, text="Please send /start first."
        )
        return

    set_active(chat.id, 1)
    remove_jobs_for(chat.id, context.job_queue)

    if row[2] == 1:
        context.job_queue.run_repeating(
            repeat_followup_job,
            interval=REPEAT_INTERVAL,
            first=REPEAT_INTERVAL,
            data={"chat_id": chat.id},
            name=job_name(chat.id),
            replace_existing=True,
        )
    else:
        context.job_queue.run_once(
            first_followup_job,
            when=FIRST_FOLLOWUP_DELAY,
            data={"chat_id": chat.id},
            name=job_name(chat.id),
            replace_existing=True,
        )
    await context.bot.send_message(
        chat_id=chat.id, text="Automated messages have been resumed."
    )
    logger.info("User %s resumed.", chat.id)


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat = update.effective_chat
    if not chat or chat.type != "private":
        return
    await context.bot.send_message(
        chat_id=chat.id,
        text=(
            "Available commands:\n\n"
            "/start — Register and activate the welcome sequence\n"
            "/stop — Stop automated messages\n"
            "/resume — Resume automated messages\n"
            "/help — Show this help message"
        ),
    )


# ---------- Error handler ----------
async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error("Exception while handling an update:", exc_info=context.error)


# ---------- Entry point ----------
def main() -> None:
    init_db()

    application = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .post_init(restore_jobs)
        .build()
    )

    application.add_handler(CommandHandler("start", cmd_start))
    application.add_handler(CommandHandler("stop", cmd_stop))
    application.add_handler(CommandHandler("resume", cmd_resume))
    application.add_handler(CommandHandler("help", cmd_help))
    application.add_error_handler(error_handler)

    logger.info("Starting bot with long polling...")
    application.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=False,
    )


if __name__ == "__main__":
    main()
