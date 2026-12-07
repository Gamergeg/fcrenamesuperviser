import asyncio
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

from pymongo import MongoClient

# Python 3.12+: an event loop must exist before Pyrogram is imported.
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from pyrogram import Client, enums, filters, idle
from pyrogram.errors import FloodWait


# ---------------- CONFIG (ENV) ----------------
def required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Environment variable '{name}' is not set.")
    return value


def parse_ids(raw: str) -> set:
    ids = set()
    for part in re.split(r"[,\s]+", raw or ""):
        if part.lstrip("-").isdigit():
            ids.add(int(part))
    return ids


API_ID = int(required("API_ID"))
API_HASH = required("API_HASH")
SUPERVISOR_BOT_TOKEN = required("SUPERVISOR_BOT_TOKEN")
MONGO_URI = required("MONGO_URI")
DB_NAME = os.getenv("DB_NAME", "FcsonicBotDB")  # must be the same as the workers

OWNER_ID = int(required("OWNER_ID"))
ADMIN_IDS = parse_ids(os.getenv("ADMIN_IDS", "")) | {OWNER_ID}
# Optional fallback only; groups can be added/removed inside the bot via /addgroup & /delgroup
SEED_GROUP_IDS = parse_ids(os.getenv("GROUP_IDS", ""))

ACK_QUEUE = os.getenv("ACK_QUEUE", "1") == "1"  # reply "Queued #n" in the group
NOTIFY = os.getenv("NOTIFY", "1") == "1"  # reply in the group when a file is done / failed
STALE_SECONDS = int(os.getenv("STALE_SECONDS", "120"))  # job lease timeout (worker died)
WORKER_TIMEOUT = int(os.getenv("WORKER_TIMEOUT", "60"))  # worker counts as offline after this
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
KEEP_DAYS = int(os.getenv("KEEP_DAYS", "3"))  # finished jobs are deleted after this many days
START_TIME = time.time()


# ---------------- HEALTH SERVER ----------------
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"OK")

    def log_message(self, format, *args):
        pass


def start_health_server():
    port = int(os.getenv("PORT", "8080"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"Health server listening on port {port}", flush=True)


# ---------------- DATABASE ----------------
mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=20000)
db = mongo_client[DB_NAME]
jobs_col = db["rename_jobs"]
workers_col = db["rename_workers"]
groups_col = db["rename_groups"]

try:
    mongo_client.admin.command("ping")
    print("MongoDB connected successfully!", flush=True)
    jobs_col.create_index([("status", 1), ("created", 1)])
    workers_col.create_index("last_seen")
    groups_col.create_index("chat_id", unique=True)
    for gid in SEED_GROUP_IDS:
        groups_col.update_one(
            {"chat_id": int(gid)},
            {"$setOnInsert": {"chat_id": int(gid), "title": "Seeded Group", "added_at": time.time()}},
            upsert=True,
        )
except Exception as e:
    print("MongoDB error:", e, flush=True)


def get_active_groups_sync() -> set:
    return {int(doc["chat_id"]) for doc in groups_col.find({}, {"chat_id": 1})}


def add_group_sync(chat_id: int, title: str, added_by: int | None):
    groups_col.update_one(
        {"chat_id": int(chat_id)},
        {
            "$set": {"title": (title or "Group")[:200]},
            "$setOnInsert": {"chat_id": int(chat_id), "added_by": added_by, "added_at": time.time()},
        },
        upsert=True,
    )


def remove_group_sync(chat_id: int) -> bool:
    res = groups_col.delete_one({"chat_id": int(chat_id)})
    return res.deleted_count > 0


# ---------------- HELPERS ----------------
def is_group_chat(chat) -> bool:
    if not chat:
        return False
    ctype = getattr(chat, "type", None)
    return ctype in (
        enums.ChatType.GROUP,
        enums.ChatType.SUPERGROUP,
        "group",
        "supergroup",
    )


def extract_media(message):
    """Extract renameable media from direct or forwarded messages."""
    for kind in ("document", "video", "audio", "animation"):
        media = getattr(message, kind, None)
        if media:
            return media, kind
    return None, None


def human_duration(seconds) -> str:
    seconds = int(max(0, seconds))
    d, rem = divmod(seconds, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    parts = []
    if d:
        parts.append(f"{d}d")
    if h:
        parts.append(f"{h}h")
    if m and not d:
        parts.append(f"{m}m")
    if not parts:
        parts.append(f"{s}s")
    return " ".join(parts)


def human_size(size_bytes) -> str:
    size = float(size_bytes or 0)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def esc(value) -> str:
    return str(value).replace("`", "'")[:200]


def short(text, n=45) -> str:
    text = esc(text)
    return text if len(text) <= n else text[: n - 1] + "…"


bot = Client(
    "RenameSupervisor",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=SUPERVISOR_BOT_TOKEN,
    in_memory=True,
)


# ---------------- FILTERS ----------------
async def _is_admin(_, __, m):
    return bool(m.from_user) and m.from_user.id in ADMIN_IDS


async def _in_group(_, __, m):
    if not is_group_chat(m.chat):
        return False
    active_groups = await asyncio.to_thread(get_active_groups_sync)
    return int(m.chat.id) in active_groups


admin_filter = filters.create(_is_admin)
group_filter = filters.create(_in_group)


# ---------------- DEBUG & GROUP MANAGEMENT ----------------
@bot.on_message(filters.group, group=-1)
async def debug_group(client, message):
    uid = message.from_user.id if message.from_user else None
    print(
        f"[DEBUG] group msg chat={message.chat.id} type={message.chat.type} "
        f"from={uid} fwd={bool(message.forward_date or message.forward_origin)} media={message.media}",
        flush=True,
    )


@bot.on_message(filters.command("ping"))
async def ping_cmd(client, message):
    uid = message.from_user.id if message.from_user else None
    await message.reply_text(f"🏓 Pong! Chat: `{message.chat.id}` | Your ID: `{uid}`")


@bot.on_message(filters.command("chatid"))
async def chatid_cmd(client, message):
    uid = message.from_user.id if message.from_user else None
    cid = int(message.chat.id)
    active_groups = await asyncio.to_thread(get_active_groups_sync)
    await message.reply_text(
        f"Chat ID: `{cid}`\n"
        f"Your ID: `{uid}` {'(anonymous admin - turn it off)' if uid is None else ''}\n"
        f"Group active in DB: `{cid in active_groups}`\n"
        f"You are admin: `{uid in ADMIN_IDS}`"
    )


@bot.on_message(admin_filter & filters.command("addgroup"))
async def addgroup_cmd(client, message):
    target_id = None
    title = message.chat.title if is_group_chat(message.chat) else "Group"

    if len(message.command) > 1:
        raw = message.command[1].strip()
        if raw.lstrip("-").isdigit():
            target_id = int(raw)
    elif is_group_chat(message.chat):
        target_id = int(message.chat.id)

    if not target_id:
        await message.reply_text(
            "Use `/addgroup` inside the target group, or send `/addgroup -1001234567890` in chat."
        )
        return

    try:
        chat = await client.get_chat(target_id)
        title = chat.title or title
    except Exception:
        pass

    uid = message.from_user.id if message.from_user else None
    await asyncio.to_thread(add_group_sync, target_id, title, uid)
    await message.reply_text(f"✅ Added group: **{esc(title)}** (`{target_id}`)")


@bot.on_message(admin_filter & filters.command("delgroup"))
async def delgroup_cmd(client, message):
    target_id = None
    if len(message.command) > 1:
        raw = message.command[1].strip()
        if raw.lstrip("-").isdigit():
            target_id = int(raw)
    elif is_group_chat(message.chat):
        target_id = int(message.chat.id)

    if not target_id:
        await message.reply_text("Use `/delgroup` inside the group or `/delgroup -1001234567890`.")
        return

    removed = await asyncio.to_thread(remove_group_sync, target_id)
    if removed:
        await message.reply_text(f"🗑 Removed group `{target_id}`.")
    else:
        await message.reply_text(f"⚠️ Group `{target_id}` was not in the active list.")


@bot.on_message(filters.private & admin_filter & filters.command("groups"))
async def list_groups_cmd(client, message):
    docs = await asyncio.to_thread(lambda: list(groups_col.find({}).sort("added_at", 1)))
    if not docs:
        await message.reply_text(
            "No active groups added yet.\nAdd the bot to your group and send `/addgroup` there."
        )
        return
    lines = ["👥 **Active Rename Groups**\n"]
    for i, g in enumerate(docs, 1):
        lines.append(f"{i}. **{esc(g.get('title') or 'Group')}** — `{g['chat_id']}`")
    await message.reply_text("\n".join(lines)[:4000])


# ---------------- ENQUEUE (direct + forwarded files in the group) ----------------
def enqueue_sync(message, media, kind: str):
    name = getattr(media, "file_name", None)
    if not name:
        caption = str(message.caption or "")
        name = next((ln.strip() for ln in caption.splitlines() if ln.strip()), "") or kind
    chat_id = int(message.chat.id)
    doc = {
        "chat_id": chat_id,
        "msg_id": int(message.id),
        "kind": kind,
        "file_name": str(name)[:300],
        "size": int(getattr(media, "file_size", 0) or 0),
        "status": "queued",
        "created": time.time(),
        "attempts": 0,
        "notified": False,
        "user_id": message.from_user.id if message.from_user else None,
    }
    res = jobs_col.update_one({"_id": f"{chat_id}_{message.id}"}, {"$setOnInsert": doc}, upsert=True)
    pos = jobs_col.count_documents({"status": "queued"})
    return res.upserted_id is not None, pos


@bot.on_message(group_filter)
async def on_group_message(client, message):
    media, kind = extract_media(message)
    if not media:
        return

    uid = message.from_user.id if message.from_user else None
    if uid not in ADMIN_IDS:
        print(
            f"[SKIP FILE] chat={message.chat.id} msg={message.id} from={uid} "
            f"(not in ADMIN_IDS or anonymous admin)",
            flush=True,
        )
        return

    try:
        inserted, pos = await asyncio.to_thread(enqueue_sync, message, media, kind)
        print(f"[ENQUEUED] chat={message.chat.id} msg={message.id} kind={kind} pos={pos}", flush=True)
    except Exception as e:
        print(f"[ENQUEUE ERROR] {type(e).__name__}: {e}", flush=True)
        return

    if inserted and ACK_QUEUE:
        try:
            await message.reply_text(f"📥 Queued (#{pos})")
        except FloodWait as e:
            await asyncio.sleep(int(e.value) + 1)
        except Exception as e:
            print(f"[ACK REPLY ERROR] {type(e).__name__}: {e}", flush=True)


# ---------------- BACKGROUND LOOPS ----------------
def requeue_stale_sync():
    now = time.time()
    stale = {"status": "processing", "lease_at": {"$lt": now - STALE_SECONDS}}
    jobs_col.update_many(
        {**stale, "attempts": {"$gte": MAX_ATTEMPTS}},
        {"$set": {"status": "failed", "error": "Worker lost too many times", "finished_at": now, "notified": False}},
    )
    res = jobs_col.update_many(
        stale,
        {"$set": {"status": "queued"}, "$unset": {"worker": "", "worker_username": "", "lease_at": ""}},
    )
    old = now - KEEP_DAYS * 86400
    jobs_col.delete_many({"status": {"$in": ["done", "cancelled"]}, "finished_at": {"$lt": old}})
    return res.modified_count


async def maintenance_loop():
    while True:
        try:
            n = await asyncio.to_thread(requeue_stale_sync)
            if n:
                print(f"[MAINT] re-queued {n} stale job(s)", flush=True)
        except Exception as e:
            print(f"[MAINT ERROR] {type(e).__name__}: {e}", flush=True)
        await asyncio.sleep(20)


def claim_notification_sync():
    return jobs_col.find_one_and_update(
        {"status": {"$in": ["done", "failed"]}, "notified": False},
        {"$set": {"notified": True}},
        sort=[("finished_at", 1)],
    )


async def notifier_loop(client):
    while True:
        try:
            while True:
                job = await asyncio.to_thread(claim_notification_sync)
                if not job:
                    break
                if job["status"] == "done":
                    text = (
                        f"✅ **Done:** `{esc(job.get('final_name') or job.get('file_name'))}`\n"
                        f"🤖 @{job.get('worker_username') or 'worker'}"
                    )
                else:
                    text = (
                        f"❌ **Failed:** `{esc(job.get('file_name'))}`\n"
                        f"`{esc(job.get('error') or 'unknown error')}`\n"
                        "Send /retry to the supervisor bot to try again."
                    )
                try:
                    await client.send_message(job["chat_id"], text, reply_to_message_id=job["msg_id"])
                except FloodWait as e:
                    await asyncio.sleep(int(e.value) + 1)
                except Exception as e:
                    print(f"[NOTIFY ERROR] {type(e).__name__}: {e}", flush=True)
                await asyncio.sleep(3.2)
        except Exception as e:
            print(f"[NOTIFIER ERROR] {type(e).__name__}: {e}", flush=True)
        await asyncio.sleep(5)


# ---------------- COMMANDS ----------------
HELP_TEXT = (
    "🧭 **Rename Supervisor**\n\n"
    "Add groups inside the bot using `/addgroup` and drop or forward files there. "
    "They go into one queue, and every free rename bot takes the next file automatically.\n\n"
    "/addgroup — add current group (or `/addgroup <chat_id>`)\n"
    "/delgroup — remove group (or `/delgroup <chat_id>`)\n"
    "/groups — list active groups\n"
    "/ping — test if bot responds\n"
    "/status — queue + workers summary\n"
    "/workers — every rename bot, what it is doing\n"
    "/queue — files waiting / in progress\n"
    "/clearqueue — cancel all waiting files\n"
    "/stop — cancel waiting AND running files\n"
    "/retry — put failed files back in the queue\n"
    "/cleanworkers — forget offline workers\n"
    "/chatid — show chat ID and your ID"
)


@bot.on_message(filters.private & filters.command(["start", "help"]) & admin_filter)
async def start_cmd(client, message):
    await message.reply_text(HELP_TEXT)


@bot.on_message(filters.private & filters.command(["start", "help"]) & ~admin_filter)
async def start_denied(client, message):
    await message.reply_text("🔒 This is a private bot.")


def is_online(w) -> bool:
    return w.get("state") != "offline" and (time.time() - w.get("last_seen", 0)) <= WORKER_TIMEOUT


def status_data_sync():
    counts = {}
    for row in jobs_col.aggregate([{"$group": {"_id": "$status", "n": {"$sum": 1}}}]):
        counts[row["_id"]] = row["n"]
    workers = list(workers_col.find({}))
    return counts, workers


@bot.on_message(filters.private & admin_filter & filters.command("status"))
async def status_cmd(client, message):
    counts, workers = await asyncio.to_thread(status_data_sync)
    online = [w for w in workers if is_online(w)]
    busy = [w for w in online if w.get("state") == "busy"]
    idle = len(online) - len(busy)
    total_done = sum(int(w.get("done", 0)) for w in workers)
    await message.reply_text(
        "📊 **Supervisor Status**\n\n"
        f"⏳ **Queued:** `{counts.get('queued', 0)}`\n"
        f"⚙️ **Processing:** `{counts.get('processing', 0)}`\n"
        f"✅ **Done (kept {KEEP_DAYS}d):** `{counts.get('done', 0)}`\n"
        f"❌ **Failed:** `{counts.get('failed', 0)}`\n\n"
        f"🤖 **Workers online:** `{len(online)}` (busy `{len(busy)}`, free `{idle}`)\n"
        f"💤 **Workers offline:** `{len(workers) - len(online)}`\n"
        f"🏁 **Total finished by all workers:** `{total_done}`\n"
        f"⏱ **Supervisor uptime:** `{human_duration(time.time() - START_TIME)}`"
    )


@bot.on_message(filters.private & admin_filter & filters.command("workers"))
async def workers_cmd(client, message):
    _, workers = await asyncio.to_thread(status_data_sync)
    if not workers:
        await message.reply_text(
            "No workers yet.\nDeploy the rename bot with the same `MONGO_URI` and `DB_NAME`; it appears here automatically."
        )
        return
    workers.sort(key=lambda w: (not is_online(w), w.get("username") or ""))
    lines = ["🤖 **Rename Workers**\n"]
    for w in workers:
        label = f"@{w.get('username')}" + (f" ({esc(w['name'])})" if w.get("name") else "")
        if not is_online(w):
            ago = human_duration(time.time() - w.get("last_seen", 0))
            lines.append(f"🔴 {label} — offline (last seen {ago} ago) • done `{w.get('done', 0)}`\n")
            continue
        ram = f"{w.get('ram_mb', 0):.0f}/{w.get('ram_limit_mb', 0):.0f} MB"
        if w.get("state") == "busy" and w.get("file_name"):
            lines.append(
                f"🟡 {label} — **busy**\n"
                f"   📄 `{short(w.get('file_name'))}`\n"
                f"   ⚙️ {esc(w.get('stage'))} • {w.get('percent', 0):.0f}%\n"
                f"   🧠 {ram} • done `{w.get('done', 0)}`\n"
            )
        else:
            lines.append(f"🟢 {label} — **free** • 🧠 {ram} • done `{w.get('done', 0)}`\n")
    await message.reply_text("\n".join(lines)[:4000])


@bot.on_message(filters.private & admin_filter & filters.command("queue"))
async def queue_cmd(client, message):
    def load():
        running = list(jobs_col.find({"status": "processing"}).sort("claimed_at", 1).limit(20))
        waiting = list(jobs_col.find({"status": "queued"}).sort("created", 1).limit(15))
        total = jobs_col.count_documents({"status": "queued"})
        return running, waiting, total

    running, waiting, total = await asyncio.to_thread(load)
    if not running and not waiting:
        await message.reply_text("✅ Queue is empty.")
        return
    lines = []
    if running:
        lines.append("⚙️ **In progress**")
        for j in running:
            lines.append(
                f"• `{short(j.get('file_name'))}` — @{j.get('worker_username') or '?'} • {j.get('percent', 0):.0f}%"
            )
        lines.append("")
    if waiting:
        lines.append(f"⏳ **Waiting ({total})**")
        for i, j in enumerate(waiting, 1):
            lines.append(f"{i}. `{short(j.get('file_name'))}` ({human_size(j.get('size'))})")
        if total > len(waiting):
            lines.append(f"… and {total - len(waiting)} more")
    await message.reply_text("\n".join(lines)[:4000])


@bot.on_message(filters.private & admin_filter & filters.command("clearqueue"))
async def clearqueue_cmd(client, message):
    res = await asyncio.to_thread(
        lambda: jobs_col.update_many(
            {"status": "queued"},
            {"$set": {"status": "cancelled", "finished_at": time.time(), "notified": True}},
        )
    )
    await message.reply_text(f"🧹 Cancelled `{res.modified_count}` waiting files. Running files continue.")


@bot.on_message(filters.private & admin_filter & filters.command("stop"))
async def stop_cmd(client, message):
    res = await asyncio.to_thread(
        lambda: jobs_col.update_many(
            {"status": {"$in": ["queued", "processing"]}},
            {"$set": {"status": "cancelled", "finished_at": time.time(), "notified": True}},
        )
    )
    await message.reply_text(
        f"🛑 Cancelled `{res.modified_count}` files (waiting + running).\n"
        "Running workers stop within about 15 seconds."
    )


@bot.on_message(filters.private & admin_filter & filters.command("retry"))
async def retry_cmd(client, message):
    res = await asyncio.to_thread(
        lambda: jobs_col.update_many(
            {"status": "failed"},
            {
                "$set": {"status": "queued", "attempts": 0, "notified": False, "created": time.time()},
                "$unset": {"error": "", "worker": "", "worker_username": "", "lease_at": "", "finished_at": ""},
            },
        )
    )
    await message.reply_text(f"🔁 Put `{res.modified_count}` failed files back in the queue.")


@bot.on_message(filters.private & admin_filter & filters.command("cleanworkers"))
async def cleanworkers_cmd(client, message):
    def clean():
        removed = 0
        for w in list(workers_col.find({})):
            if not is_online(w):
                workers_col.delete_one({"_id": w["_id"]})
                removed += 1
        return removed

    removed = await asyncio.to_thread(clean)
    await message.reply_text(f"🧽 Removed `{removed}` offline workers from the list.")


# ---------------- STARTUP ----------------
async def main():
    start_health_server()
    await bot.start()
    me = await bot.get_me()
    print(f"Supervisor started as @{me.username}", flush=True)

    for gid in sorted(await asyncio.to_thread(get_active_groups_sync)):
        try:
            chat = await bot.get_chat(gid)
            print(f"[GROUP OK] {gid} -> {chat.title}", flush=True)
        except Exception as e:
            print(f"[GROUP ERROR] {gid}: {type(e).__name__}: {e} (add the supervisor to the group)", flush=True)

    tasks = [asyncio.create_task(maintenance_loop())]
    if NOTIFY:
        tasks.append(asyncio.create_task(notifier_loop(bot)))
    try:
        await idle()
    finally:
        for t in tasks:
            t.cancel()
        await bot.stop()


if __name__ == "__main__":
    loop.run_until_complete(main())
