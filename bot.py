import asyncio
import itertools
import logging
import os
import random
import re
import secrets
import shutil
import uuid
from dataclasses import dataclass

from aiohttp import ClientSession, ClientTimeout, web
from pyrogram import Client, filters
from pyrogram.enums import ChatMemberStatus, ChatType
from pyrogram.errors import FloodWait, UserNotParticipant
from pyrogram.types import (
    CallbackQuery, ChatMemberUpdated, InlineKeyboardButton, InlineKeyboardMarkup, Message,
)

import config as C
from db import Store, is_premium
from i18n import t
from thumb import DEFAULT_DIR, ensure_default_thumbs, make_thumb_jpeg, video_frame

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger("filebot")

app = Client(
    "file_manager_bot",
    api_id=C.API_ID,
    api_hash=C.API_HASH,
    bot_token=C.BOT_TOKEN,
    workdir=".",
)
store = Store()
ME = {}

COMMANDS = [
    "start", "help", "lang", "credits", "refer", "verify",
    "myid", "premium", "broadcast", "stats",
]

FILE_RATE_LIMIT = int(os.getenv("FILE_RATE_LIMIT", "8"))
FILE_RATE_WINDOW = int(os.getenv("FILE_RATE_WINDOW", "600"))
AD_RATE_LIMIT = int(os.getenv("AD_RATE_LIMIT", "6"))
AD_RATE_WINDOW = int(os.getenv("AD_RATE_WINDOW", "600"))

TRANSFER_TIMEOUT_SEC = int(os.getenv("TRANSFER_TIMEOUT_SEC", "1800"))

SELF_PING_URL = os.getenv("SELF_PING_URL", "").strip()
PING_MIN_SECONDS = int(os.getenv("PING_MIN_SECONDS", "120"))
PING_MAX_SECONDS = int(os.getenv("PING_MAX_SECONDS", "420"))


@dataclass
class Job:
    id: str
    uid: int
    chat_id: int
    msg_id: int
    name: str
    size: int
    kind: str
    charged: bool
    seq: int
    new_name: str | None = None
    thumb_path: str | None = None
    status: str = "queued"


jobs: dict[str, Job] = {}
by_msg: dict[tuple[int, int], str] = {}
latest_job: dict[int, str] = {}
queue: asyncio.PriorityQueue = asyncio.PriorityQueue()
seq_counter = itertools.count()


async def user_lang(uid: int) -> str:
    u = await store.get_user(uid)
    return (u or {}).get("lang") or "bn"


def job_dir(job: Job) -> str:
    return os.path.join(C.TMP_DIR, str(job.uid), job.id)


def cleanup_job(job: Job):
    shutil.rmtree(job_dir(job), ignore_errors=True)
    try:
        os.rmdir(os.path.join(C.TMP_DIR, str(job.uid)))
    except OSError:
        pass
    log.info("event=cleanup job=%s uid=%s", job.id, job.uid)


def queue_info(job: Job):
    waiting = sorted((j for j in jobs.values() if j.status == "queued"),
                     key=lambda j: (j.size, j.seq))
    idx = waiting.index(job)
    minutes = 1 + (idx // C.MAX_CONCURRENT_JOBS) * 3
    return idx + 1, minutes


def find_job(uid: int, message: Message):
    if message.reply_to_message:
        jid = by_msg.get((uid, message.reply_to_message.id))
    else:
        jid = latest_job.get(uid)
    return jobs.get(jid) if jid else None


def clean_name(text: str, original: str):
    name = re.sub(r'[\\/:*?"<>|\r\n\t]+', "_", text.strip())[:150]
    if not name:
        return None
    orig_ext = os.path.splitext(original)[1]
    if not os.path.splitext(name)[1] and orig_ext:
        name += orig_ext
    return name


def join_keyboard(lang: str):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(t(lang, "join_btn"), url=C.HELP_CHANNEL_LINK)],
        [InlineKeyboardButton(t(lang, "check_btn"), callback_data="check_join")],
    ])


async def has_joined(uid: int) -> bool:
    if not C.HELP_CHANNEL:
        return True
    try:
        m = await app.get_chat_member(C.HELP_CHANNEL, uid)
        return m.status in (ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR,
                            ChatMemberStatus.OWNER)
    except UserNotParticipant:
        return False
    except FloodWait as e:
        log.warning("event=floodwait op=get_chat_member uid=%s wait=%s", uid, e.value)
        await asyncio.sleep(min(e.value, 10))
        return True
    except Exception as e:
        log.warning("event=join_check_failed uid=%s err=%s", uid, e)
        return True


async def gate(message: Message) -> bool:
    uid = message.from_user.id
    lang = await user_lang(uid)
    if await has_joined(uid):
        res = await store.reward_referral_if_due(uid)
        if res:
            await notify_referrer(*res)
        return True
    await message.reply(t(lang, "join_req"), reply_markup=join_keyboard(lang))
    return False


async def notify_referrer(ref_id: int, premium_given: bool):
    lang = await user_lang(ref_id)
    text = t(lang, "ref_reward")
    if premium_given:
        text += t(lang, "ref_prem", days=C.REFERRAL_PREMIUM_DAYS)
    try:
        await app.send_message(ref_id, text)
    except Exception as e:
        log.info("event=notify_referrer_failed ref_id=%s err=%s", ref_id, e)


@app.on_callback_query(filters.regex("^check_join$"))
async def cb_check_join(client, q: CallbackQuery):
    lang = await user_lang(q.from_user.id)
    if await has_joined(q.from_user.id):
        await q.answer(t(lang, "join_ok"), show_alert=True)
    else:
        await q.answer(t(lang, "join_no"), show_alert=True)


async def send_ad_link(chat_id: int, uid: int):
    lang = await user_lang(uid)
    if not C.AD_PAGE_URL:
        await app.send_message(chat_id, t(lang, "ad_missing"))
        return
    if not await store.check_rate_limit(uid, "ad_token", AD_RATE_LIMIT, AD_RATE_WINDOW):
        await app.send_message(chat_id, t(lang, "ad_rate"))
        return
    token = secrets.token_urlsafe(16)
    if not await store.create_token(token, uid):
        await app.send_message(chat_id, t(lang, "token_err"))
        return
    url = f"{C.AD_PAGE_URL}?token={token}"
    await app.send_message(
        chat_id,
        t(lang, "ad_msg", mins=C.TOKEN_TTL_SECONDS // 60),
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(t(lang, "ad_btn"), url=url)]]),
    )


async def handle_verify(message: Message, token: str):
    uid = message.from_user.id
    lang = await user_lang(uid)
    if await store.redeem_token(token, uid):
        await message.reply(t(lang, "verify_ok"))
    else:
        await message.reply(t(lang, "verify_fail"))


@app.on_callback_query(filters.regex("^get_ad$"))
async def cb_get_ad(client, q: CallbackQuery):
    await q.answer()
    if await has_joined(q.from_user.id):
        await send_ad_link(q.message.chat.id, q.from_user.id)


@app.on_message(filters.private & filters.command("lang"))
async def lang_cmd(client, message: Message):
    uid = message.from_user.id
    await store.ensure_user(uid, message.from_user.first_name or "")
    lang = await user_lang(uid)
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("বাংলা", callback_data="set_lang:bn"),
            InlineKeyboardButton("English", callback_data="set_lang:en"),
        ],
        [
            InlineKeyboardButton("हिन्दी", callback_data="set_lang:hi"),
            InlineKeyboardButton("العربية", callback_data="set_lang:ar"),
        ],
    ])
    await message.reply(t(lang, "lang_menu"), reply_markup=kb)


@app.on_callback_query(filters.regex("^set_lang:(bn|en|hi|ar)$"))
async def cb_set_lang(client, q: CallbackQuery):
    code = q.data.split(":", 1)[1]
    await store.set_lang(q.from_user.id, code)
    await q.answer(t(code, "lang_set"), show_alert=True)
    await q.message.edit_text(t(code, "lang_set"))


@app.on_message(filters.private & filters.command("start"))
async def start_cmd(client, message: Message):
    uid = message.from_user.id
    arg = message.command[1] if len(message.command) > 1 else ""
    referred_by = int(arg) if arg.isdigit() else None
    await store.ensure_user(uid, message.from_user.first_name or "", referred_by)
    if not await gate(message):
        return
    if arg.startswith("verify_"):
        await handle_verify(message, arg[len("verify_"):])
        return
    lang = await user_lang(uid)
    await message.reply(t(lang, "welcome"))


@app.on_message(filters.private & filters.command(["help"]))
async def help_cmd(client, message: Message):
    if await gate(message):
        lang = await user_lang(message.from_user.id)
        await message.reply(t(lang, "welcome"))


@app.on_message(filters.private & filters.command("verify"))
async def verify_cmd(client, message: Message):
    if await gate(message):
        await send_ad_link(message.chat.id, message.from_user.id)


@app.on_message(filters.private & filters.command(["credits"]))
async def credits_cmd(client, message: Message):
    if not await gate(message):
        return
    uid = message.from_user.id
    lang = await user_lang(uid)
    user = await store.get_user(uid) or {}
    if is_premium(user):
        until = user["premium_until"].strftime("%Y-%m-%d %H:%M")
        premium_txt = t(lang, "premium_until", until=until)
    else:
        premium_txt = t(lang, "premium_none")
    await message.reply(
        t(
            lang,
            "credits_msg",
            credits=user.get("credits", 0),
            premium=premium_txt,
            referrals=user.get("referrals", 0),
            ads=user.get("ads_watched", 0),
        )
    )


@app.on_message(filters.private & filters.command(["refer"]))
async def refer_cmd(client, message: Message):
    if not await gate(message):
        return
    uid = message.from_user.id
    lang = await user_lang(uid)
    link = f"https://t.me/{ME['username']}?start={uid}"
    await message.reply(
        t(
            lang,
            "ref_msg",
            link=link,
            limit=C.REFERRAL_PREMIUM_LIMIT,
            days=C.REFERRAL_PREMIUM_DAYS,
        )
    )


def is_admin(uid: int) -> bool:
    return uid in C.ADMIN_IDS


@app.on_message(filters.private & filters.command("myid"))
async def myid_cmd(client, message: Message):
    await message.reply(f"ID: `{message.from_user.id}`")


@app.on_message(filters.private & filters.command("premium"))
async def premium_cmd(client, message: Message):
    if not is_admin(message.from_user.id):
        return
    try:
        target, days = int(message.command[1]), int(message.command[2])
    except (IndexError, ValueError):
        await message.reply("Usage: /premium <user_id> <days>")
        return
    until = await store.add_premium(target, days)
    log.info("event=admin_premium admin=%s target=%s days=%s", message.from_user.id, target, days)
    await message.reply(f"✅ {target} -> {days}d (until {until} UTC)")


@app.on_message(filters.private & filters.command("broadcast"))
async def broadcast_cmd(client, message: Message):
    if not is_admin(message.from_user.id):
        return
    if len(message.command) < 2:
        await message.reply("Usage: /broadcast <text>")
        return
    text = message.text.split(maxsplit=1)[1]
    ok = fail = 0
    for ch in await store.admin_channels():
        try:
            await app.send_message(ch["_id"], text)
            ok += 1
        except FloodWait as e:
            fail += 1
            log.warning("event=floodwait op=broadcast ch=%s wait=%s", ch["_id"], e.value)
        except Exception as e:
            fail += 1
            log.warning("event=broadcast_failed ch=%s err=%s", ch["_id"], e)
    log.info("event=broadcast_done admin=%s ok=%s fail=%s", message.from_user.id, ok, fail)
    await message.reply(f"📢 ok={ok}, fail={fail}")


@app.on_message(filters.private & filters.command("stats"))
async def stats_cmd(client, message: Message):
    if not is_admin(message.from_user.id):
        return
    s = await store.stats()
    await message.reply(f"👥 users={s['users']}\n📢 channels={s['channels']}")


@app.on_chat_member_updated()
async def on_member_updated(client, upd: ChatMemberUpdated):
    if not ME or not upd.new_chat_member or upd.new_chat_member.user.id != ME["id"]:
        return
    if upd.chat.type != ChatType.CHANNEL:
        return
    is_adm = upd.new_chat_member.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
    await store.upsert_channel(upd.chat.id, upd.chat.title, is_adm)


MEDIA_FILTER = filters.private & (filters.document | filters.video | filters.audio | filters.animation)


@app.on_message(MEDIA_FILTER)
async def on_file(client, message: Message):
    uid = message.from_user.id
    await store.ensure_user(uid, message.from_user.first_name or "")
    if not await gate(message):
        return
    lang = await user_lang(uid)

    if not await store.check_rate_limit(uid, "file_submit", FILE_RATE_LIMIT, FILE_RATE_WINDOW):
        await message.reply(t(lang, "file_rate"))
        return

    media = message.document or message.video or message.audio or message.animation
    size = media.file_size or 0
    name = getattr(media, "file_name", None) or f"file_{message.id}"
    kind = ("video" if message.video else "animation" if message.animation
            else "audio" if message.audio else "document")

    if size > C.MAX_FILE_BYTES:
        await message.reply(t(lang, "too_big"))
        return

    os.makedirs(C.TMP_DIR, exist_ok=True)
    if shutil.disk_usage(C.TMP_DIR).free < size * 2 + 200 * 1024 * 1024:
        await message.reply(t(lang, "no_space"))
        return

    user = await store.get_user(uid)
    charged = False
    if not is_premium(user):
        if not await store.spend_credit(uid):
            await message.reply(
                t(lang, "no_credit"),
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(t(lang, "get_ad_btn"), callback_data="get_ad")]]),
            )
            return
        charged = True

    job = Job(
        id=uuid.uuid4().hex[:10],
        uid=uid,
        chat_id=message.chat.id,
        msg_id=message.id,
        name=name,
        size=size,
        kind=kind,
        charged=charged,
        seq=next(seq_counter),
    )
    jobs[job.id] = job
    by_msg[(uid, message.id)] = job.id
    latest_job[uid] = job.id
    queue.put_nowait((size, job.seq, job.id))
    log.info("event=job_queued job=%s uid=%s size=%s charged=%s", job.id, uid, size, charged)

    pos, minutes = queue_info(job)
    await message.reply(t(lang, "queued", pos=pos, minutes=minutes))


@app.on_message(filters.private & filters.photo & filters.reply)
async def on_photo_reply(client, message: Message):
    uid = message.from_user.id
    lang = await user_lang(uid)
    job = find_job(uid, message)
    if not job:
        await message.reply(t(lang, "reply_photo"))
        return
    if job.status != "queued":
        await message.reply(t(lang, "locked"))
        return
    work = job_dir(job)
    os.makedirs(work, exist_ok=True)
    raw = await asyncio.wait_for(
        message.download(file_name=os.path.abspath(os.path.join(work, "user_thumb_raw"))),
        timeout=120,
    )
    out = os.path.join(work, "user_thumb.jpg")
    try:
        make_thumb_jpeg(raw, out)
    except Exception:
        await message.reply(t(lang, "thumb_err"))
        return
    job.thumb_path = out
    await message.reply(t(lang, "thumb_set"))


@app.on_message(filters.private & filters.text & ~filters.command(COMMANDS))
async def on_text(client, message: Message):
    uid = message.from_user.id
    if not await gate(message):
        return
    lang = await user_lang(uid)
    job = find_job(uid, message)
    if not job:
        await message.reply(t(lang, "send_file_first"))
        return
    if job.status != "queued":
        await message.reply(t(lang, "locked"))
        return
    new = clean_name(message.text, job.name)
    if not new:
        await message.reply(t(lang, "bad_name"))
        return
    job.new_name = new
    await message.reply(t(lang, "renamed", name=new))


async def process_job(job: Job):
    work = job_dir(job)
    os.makedirs(work, exist_ok=True)
    lang = await user_lang(job.uid)

    msg = await app.get_messages(job.chat_id, job.msg_id)
    src = await asyncio.wait_for(
        msg.download(file_name=os.path.abspath(os.path.join(work, "source"))),
        timeout=TRANSFER_TIMEOUT_SEC,
    )
    if not src:
        raise RuntimeError("download failed")

    final_name = job.new_name or job.name
    final_path = os.path.join(work, final_name)
    os.replace(src, final_path)

    thumb_out = os.path.join(work, "thumb.jpg")
    if job.thumb_path and os.path.exists(job.thumb_path):
        make_thumb_jpeg(job.thumb_path, thumb_out)
    else:
        base = None
        if job.kind == "video":
            base = await asyncio.to_thread(video_frame, final_path, os.path.join(work, "frame.jpg"))
        if not base:
            base = os.path.join(
                DEFAULT_DIR,
                f"{job.kind if job.kind in ('video', 'audio', 'animation') else 'document'}.jpg",
            )
        await asyncio.to_thread(make_thumb_jpeg, base, thumb_out)

    await asyncio.wait_for(
        app.send_document(
            chat_id=job.uid,
            document=final_path,
            file_name=final_name,
            thumb=thumb_out,
            caption=t(lang, "done", name=final_name),
        ),
        timeout=TRANSFER_TIMEOUT_SEC,
    )


async def worker(n: int):
    while True:
        _, _, job_id = await queue.get()
        job = jobs.get(job_id)
        if not job or job.status != "queued":
            queue.task_done()
            continue
        job.status = "processing"
        lang = await user_lang(job.uid)
        log.info("event=job_start worker=%s job=%s uid=%s", n, job.id, job.uid)
        try:
            await process_job(job)
            job.status = "done"
            log.info("event=job_done worker=%s job=%s uid=%s", n, job.id, job.uid)
        except FloodWait as e:
            log.warning("event=floodwait worker=%s job=%s wait=%s", n, job.id, e.value)
            job.status = "failed"
            if job.charged:
                await store.refund_credit(job.uid)
        except asyncio.TimeoutError:
            log.warning("event=job_timeout worker=%s job=%s uid=%s", n, job.id, job.uid)
            job.status = "failed"
            if job.charged:
                await store.refund_credit(job.uid)
            refund = t(lang, "refund") if job.charged else ""
            try:
                await app.send_message(job.chat_id, t(lang, "timeout", refund=refund))
            except Exception:
                pass
        except Exception:
            log.exception("event=job_failed worker=%s job=%s uid=%s", n, job.id, job.uid)
            job.status = "failed"
            if job.charged:
                await store.refund_credit(job.uid)
            refund = t(lang, "refund") if job.charged else ""
            try:
                await app.send_message(job.chat_id, t(lang, "failed", refund=refund))
            except Exception:
                pass
        finally:
            cleanup_job(job)
            jobs.pop(job.id, None)
            by_msg.pop((job.uid, job.msg_id), None)
            queue.task_done()


async def health(request):
    return web.Response(text="ok")


async def start_health_server():
    web_app = web.Application()
    web_app.router.add_get("/", health)
    web_app.router.add_get("/health", health)
    runner = web.AppRunner(web_app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", C.PORT).start()
    return runner


async def health_ping_loop():
    if not SELF_PING_URL:
        log.info("event=self_ping_disabled reason=no_SELF_PING_URL")
        return
    timeout = ClientTimeout(total=15)
    async with ClientSession(timeout=timeout) as session:
        while True:
            delay = random.randint(PING_MIN_SECONDS, PING_MAX_SECONDS)
            await asyncio.sleep(delay)
            try:
                async with session.get(SELF_PING_URL) as resp:
                    log.info("event=self_ping status=%s delay=%ss", resp.status, delay)
            except Exception as e:
                log.warning("event=self_ping_failed delay=%ss err=%s", delay, e)


async def main():
    shutil.rmtree(C.TMP_DIR, ignore_errors=True)
    os.makedirs(C.TMP_DIR, exist_ok=True)
    ensure_default_thumbs()

    await store.init()
    await app.start()
    me = await app.get_me()
    ME.update(id=me.id, username=me.username)
    runner = await start_health_server()
    workers = [asyncio.create_task(worker(i)) for i in range(C.MAX_CONCURRENT_JOBS)]
    ping_task = asyncio.create_task(health_ping_loop())
    log.info("event=bot_started username=@%s", me.username)
    try:
        await asyncio.Event().wait()
    finally:
        ping_task.cancel()
        for w in workers:
            w.cancel()
        await app.stop()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
