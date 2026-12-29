import os
import sys
import json
import html
import asyncio
import logging
import sqlite3
from collections import deque
from logging.handlers import RotatingFileHandler
import shutil
import time
import uuid
import subprocess
import re
import mimetypes
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse
from dotenv import load_dotenv
import httpx
from telethon import TelegramClient, events, Button, functions, errors
from telethon.sessions import SQLiteSession
from telethon.tl.types import DocumentAttributeVideo, DocumentAttributeFilename, BotCommand, BotCommandScopeDefault
from telethon.tl.functions.messages import CreateForumTopicRequest, GetForumTopicsRequest
from telethon.tl import types
from tqdm import tqdm
from hachoir.metadata import extractMetadata
from hachoir.parser import createParser
import hachoir.core.config
from fasttelethon import upload_file, upload_http_stream
from ai_caption import generate_ai_caption, generate_ai_name
from scraper import (
    parse_media_url,
    parse_page_range,
    fetch_all_posts,
    extract_video_urls,
    download_video,
    resolve_media_stream_info
)
from pimpbunny_adapter import (
    parse_pimpbunny_url,
    pimpbunny_to_video_dict,
    fetch_pimpbunny_all_posts,
    DEFAULT_DOMAIN as PINKBunny_DOMAIN,
)

hachoir.core.config.quiet = True
LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger(__name__)
for noisy in ("telethon", "asyncio", "httpx"):
    logging.getLogger(noisy).setLevel(logging.WARNING)
logging.getLogger("hachoir").setLevel(logging.ERROR)
_IS_TTY: bool = sys.stderr.isatty()
LOG_FILE = Path(__file__).parent / "bot.log"
RESTART_MARKER_FILE = Path(__file__).parent / ".restart_marker.json"
LOCK_FILE = Path(__file__).parent / ".bot.lock"
_RESTART_REQUESTED: bool = False
_INSTANCE_LOCK_FH = None
try:
    import fcntl
except ImportError:
    fcntl = None
_LOG_BUFFER: deque[tuple[int, str]] = deque(maxlen=250)


class _MemoryLogHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        try:
            _LOG_BUFFER.append((record.levelno, self.format(record)))
        except Exception:
            pass


def _attach_memory_log_handler() -> None:
    root = logging.getLogger()
    if not any(isinstance(h, _MemoryLogHandler) for h in root.handlers):
        mem_handler = _MemoryLogHandler()
        mem_handler.setLevel(logging.INFO)
        mem_handler.setFormatter(logging.Formatter(LOG_FORMAT))
        root.addHandler(mem_handler)


def _setup_file_logging() -> None:
    root = logging.getLogger()
    target = str(LOG_FILE.resolve())
    for h in root.handlers:
        if isinstance(h, RotatingFileHandler) and getattr(h, "baseFilename", None) == target:
            return
    try:
        fh = RotatingFileHandler(LOG_FILE, maxBytes=2 * 1024 * 1024, backupCount=2, encoding="utf-8")
        fh.setLevel(logging.INFO)
        fh.setFormatter(logging.Formatter(LOG_FORMAT))
        root.addHandler(fh)
    except OSError as e:
        logger.warning(f"Could not open log file {LOG_FILE}: {e}")


_attach_memory_log_handler()

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

def _parse_admin_ids(raw: str) -> list[int]:
    ids = []
    for part in (raw or "").replace('"', "").replace("'", "").split(","):
        part = part.strip()
        if part:
            try:
                ids.append(int(part))
            except ValueError:
                pass
    return ids


ENV_FILE = Path(__file__).resolve().parent / ".env"
load_dotenv(ENV_FILE, override=True)
API_ID = int(os.getenv("API_ID", 0))
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
_raw_bot_id = BOT_TOKEN.split(":", 1)[0].strip()
BOT_USER_ID: int | None = int(_raw_bot_id) if _raw_bot_id.isdigit() else None
raw_storage = os.getenv("STORAGE_CHANNEL_ID", "")
STORAGE_CHANNELS = []
for x in raw_storage.replace('"', '').replace("'", "").split(","):
    x = x.strip()
    if x and x != "0":
        try:
            STORAGE_CHANNELS.append(int(x))
        except ValueError:
            pass
STORAGE_CHANNEL_ID = STORAGE_CHANNELS[0] if STORAGE_CHANNELS else 0
ADMIN_IDS = _parse_admin_ids(os.getenv("ADMIN_IDS", ""))
IS_TERMUX = bool(os.getenv("TERMUX_VERSION")) or "com.termux" in os.getenv("PREFIX", "")

def _env_int(name: str, default: int, minimum: int = 1) -> int:
    try:
        return max(minimum, int(os.getenv(name, default)))
    except (TypeError, ValueError):
        return default

_raw_download_dir = os.getenv("DOWNLOAD_DIR", "bot_downloads").strip() or "bot_downloads"
if sys.platform != "win32" and re.match(r"^[a-zA-Z]:(?:[/\\]|$)", _raw_download_dir):
    logger.warning(
        f"Ignoring Windows drive path DOWNLOAD_DIR={_raw_download_dir!r} on {sys.platform}; using 'bot_downloads'"
    )
    _raw_download_dir = "bot_downloads"
DOWNLOAD_DIR = str(Path(_raw_download_dir).resolve())
ENABLE_STREAM_UPLOAD = os.getenv(
    "ENABLE_STREAM_UPLOAD", "false" if IS_TERMUX else "true"
).lower() in ("true", "1", "yes")
STREAM_CONCURRENCY = _env_int("STREAM_CONCURRENCY", 1 if IS_TERMUX else 2)
DOWNLOAD_CONCURRENCY = _env_int("DOWNLOAD_CONCURRENCY", 2 if IS_TERMUX else 3)
UPLOAD_CONCURRENCY = _env_int("UPLOAD_CONCURRENCY", 1 if IS_TERMUX else 2)
MAX_CONCURRENT_TASKS = _env_int("MAX_CONCURRENT_TASKS", 1)
MTPROTO_CONNECTIONS = _env_int("MTPROTO_CONNECTIONS", 2 if IS_TERMUX else 4)
MTPROTO_PIPELINE_DEPTH = _env_int("MTPROTO_PIPELINE_DEPTH", 2)
HTTP_STREAM_CONNECTIONS = _env_int("HTTP_STREAM_CONNECTIONS", 3 if IS_TERMUX else 6)
STREAM_PROBE_BYTES = _env_int(
    "STREAM_PROBE_BYTES", 6 * 1024 * 1024 if IS_TERMUX else 16 * 1024 * 1024, minimum=1024 * 1024
)
_default_session_name = (
    f"uploader_bot_{_raw_bot_id}_session" if _raw_bot_id.isdigit() else "uploader_bot_session"
)
SESSION_NAME = os.getenv("TELETHON_SESSION", "").strip() or _default_session_name

MISTRAL_API_KEY = os.getenv("MISTRAL_API_KEY", "").strip()
SUPABASE_URL = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.getenv("SUPABASE_KEY", "").strip()


class SupabaseRestClient:
    """Lightweight async PostgREST client with a reusable HTTP connection pool."""

    def __init__(self, url: str, key: str):
        self.base_url = url.rstrip("/")
        self.headers = {
            "apikey": key,
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
        }
        self._http_client: httpx.AsyncClient | None = None

    def _get_http_client(self) -> httpx.AsyncClient:
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = httpx.AsyncClient(timeout=15.0)
        return self._http_client

    async def close(self) -> None:
        if self._http_client is not None and not self._http_client.is_closed:
            await self._http_client.aclose()

    async def insert(self, table: str, row: dict) -> None:
        headers = {**self.headers, "Prefer": "return=minimal"}
        resp = await self._get_http_client().post(
            f"{self.base_url}/rest/v1/{table}", headers=headers, json=row
        )
        resp.raise_for_status()

    async def select(self, table: str, params: dict | None = None) -> list[dict]:
        resp = await self._get_http_client().get(
            f"{self.base_url}/rest/v1/{table}", headers=self.headers, params=params
        )
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, list) else []

    async def upsert(
        self,
        table: str,
        rows: dict | list[dict],
        on_conflict: str,
        ignore_duplicates: bool = False,
    ) -> None:
        if not rows:
            return
        resolution = "ignore-duplicates" if ignore_duplicates else "merge-duplicates"
        headers = {**self.headers, "Prefer": f"resolution={resolution},return=minimal"}
        resp = await self._get_http_client().post(
            f"{self.base_url}/rest/v1/{table}",
            headers=headers,
            params={"on_conflict": on_conflict},
            json=rows,
        )
        resp.raise_for_status()

    async def delete(self, table: str, params: dict) -> None:
        headers = {**self.headers, "Prefer": "return=minimal"}
        resp = await self._get_http_client().delete(
            f"{self.base_url}/rest/v1/{table}", headers=headers, params=params
        )
        resp.raise_for_status()

    async def update(self, table: str, params: dict, values: dict) -> None:
        headers = {**self.headers, "Prefer": "return=minimal"}
        resp = await self._get_http_client().patch(
            f"{self.base_url}/rest/v1/{table}",
            headers=headers,
            params=params,
            json=values,
        )
        resp.raise_for_status()

    async def count(self, table: str, select_col: str = "id") -> int:
        headers = {**self.headers, "Prefer": "count=exact", "Range": "0-0"}
        resp = await self._get_http_client().get(
            f"{self.base_url}/rest/v1/{table}?select={select_col}", headers=headers
        )
        if resp.status_code not in (200, 206, 416):
            resp.raise_for_status()
        content_range = resp.headers.get("Content-Range", "")
        if "/" in content_range:
            total_part = content_range.split("/")[-1].strip()
            if total_part.isdigit():
                return int(total_part)
        return 0


supabase_client = None
if SUPABASE_URL and SUPABASE_KEY:
    supabase_client = SupabaseRestClient(SUPABASE_URL, SUPABASE_KEY)
    logging.info("Configured lightweight Supabase REST client for automatic upload indexing.")

async def _index_to_supabase(db_title: str, message_id: int, file_size: int) -> None:
    if not supabase_client:
        return
    try:
        db_entry = {
            "id": str(uuid.uuid4()),
            "title": db_title[:150],
            "file_id": "mtproto_uploaded",
            "message_id": message_id,
            "file_size": file_size,
            "upload_date": datetime.now(timezone.utc).isoformat(),
        }
        await supabase_client.insert("media", db_entry)
        logger.info(f"Indexed to Supabase: {db_title[:60]} (Msg ID: {message_id})")
    except httpx.HTTPStatusError as db_err:
        detail = (db_err.response.text or "").strip()
        hint = ""
        if db_err.response.status_code == 401 and "42501" in detail:
            hint = " (RLS blocked anon INSERT on 'media'; run supabase_media_rls.sql in Supabase SQL Editor or set SUPABASE_KEY to service_role)"
        logger.warning(f"Supabase auto-index error ({db_err.response.status_code}){hint}: {detail or db_err}")
    except Exception as db_err:
        logger.warning(f"Supabase auto-index error: {db_err}")

async def _get_supabase_media_count() -> str:
    if not supabase_client:
        return "N/A"
    try:
        return str(await supabase_client.count("media"))
    except Exception:
        return "N/A"

class _WalSQLiteSession(SQLiteSession):
    """SQLiteSession with WAL mode and extended busy_timeout to avoid 'database is locked' errors."""

    def _cursor(self):
        if self._conn is None:
            self._conn = sqlite3.connect(self.filename, timeout=30.0, check_same_thread=False)
            try:
                self._conn.execute("PRAGMA journal_mode=WAL")
                self._conn.execute("PRAGMA synchronous=NORMAL")
                self._conn.execute("PRAGMA busy_timeout=30000")
            except sqlite3.OperationalError:
                pass
        return self._conn.cursor()


def _acquire_instance_lock(lock_path: Path = LOCK_FILE) -> None:
    """Ensure only one bot process owns the session DB in this directory at a time."""
    global _INSTANCE_LOCK_FH
    if fcntl is None or _INSTANCE_LOCK_FH is not None:
        return
    fh = open(lock_path, "a+", encoding="utf-8")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        fh.seek(0)
        existing_pid = fh.read().strip()
        fh.close()
        pid_note = f" (PID {existing_pid})" if existing_pid else ""
        raise RuntimeError(
            f"Another bot instance{pid_note} is already running in {lock_path.parent}. "
            "Stop it before starting a new instance so the session DB does not lock."
        ) from exc
    fh.seek(0)
    fh.truncate()
    fh.write(str(os.getpid()))
    fh.flush()
    _INSTANCE_LOCK_FH = fh


def _release_instance_lock(lock_path: Path = LOCK_FILE, unlink: bool = True) -> None:
    """Release the single-instance file lock held by the current process."""
    global _INSTANCE_LOCK_FH
    fh = _INSTANCE_LOCK_FH
    _INSTANCE_LOCK_FH = None
    if fh is not None:
        if fcntl is not None:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        try:
            fh.close()
        except OSError:
            pass
    if unlink:
        try:
            lock_path.unlink(missing_ok=True)
        except OSError:
            pass


os.makedirs(DOWNLOAD_DIR, exist_ok=True)
MAX_UPLOAD_RETRIES = 3
RETRY_DELAY = 5
client = TelegramClient(_WalSQLiteSession(SESSION_NAME), API_ID, API_HASH)

class BoundedDict(dict):
    def __init__(self, maxsize=500):
        super().__init__()
        self.maxsize = maxsize
    def __setitem__(self, k, v):
        if len(self) >= self.maxsize and k not in self:
            self.pop(next(iter(self)))
        super().__setitem__(k, v)

USER_STATES = BoundedDict(500)
RUNNING_TASKS = BoundedDict(500)
ACTIVE_TASKS = BoundedDict(500)
DB_ACTIVE_TASKS = BoundedDict(500)
_RECENTLY_FINISHED_TASKS = BoundedDict(100)
LAST_TASK_INFO = BoundedDict(500)
ADMIN_NAMES_CACHE = BoundedDict(500)
ACTIVE_USERS = BoundedDict(100)
TASK_QUEUE: list[dict] = []
_BG_DB_TASKS: set[asyncio.Task] = set()
_QUEUE_LOCK: asyncio.Lock | None = None
DOWNLOAD_QUEUE_FILE = Path(__file__).parent / "download_queue.json"
DOWNLOAD_QUEUE_TABLE = "download_queue"
_supabase_queue_missing_warned = False


class _QueuedChatEvent:
    """Lightweight event proxy when resuming DB-persisted queue jobs."""

    def __init__(self, chat_id: int, sender_id: int, sender=None, msg_id: int = 0):
        self.chat_id = int(chat_id or sender_id)
        self.sender_id = int(sender_id)
        self.sender = sender
        self.id = int(msg_id or 0)
        self.is_group = self.chat_id < 0 and str(self.chat_id).startswith("-100")

    async def get_sender(self):
        return self.sender

    async def respond(self, text, **kwargs):
        if client.is_connected():
            return await client.send_message(self.chat_id, text, **kwargs)
        return None


def _to_iso_ts(ts=None) -> str:
    if isinstance(ts, (int, float)) and ts > 0:
        return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
    return datetime.now(timezone.utc).isoformat()


def _parse_iso_ts(val, default: int | None = None) -> int:
    if isinstance(val, (int, float)):
        return int(val)
    if isinstance(val, str) and val.strip():
        try:
            return int(datetime.fromisoformat(val.strip().replace("Z", "+00:00")).timestamp())
        except ValueError:
            pass
    return int(time.time()) if default is None else default

class BarPositionManager:
    def __init__(self, max_bars=6):
        self.max_bars = max_bars
        self.occupied = [False] * max_bars
        self._lock = None

    @property
    def lock(self):
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    async def get_pos(self):
        for _ in range(50):
            async with self.lock:
                for i in range(self.max_bars):
                    if not self.occupied[i]:
                        self.occupied[i] = True
                        return i + 1
            await asyncio.sleep(0.1)
        return 0

    async def release_pos(self, pos):
        if pos <= 0: return
        async with self.lock:
            if pos - 1 < len(self.occupied):
                self.occupied[pos - 1] = False

BAR_MANAGER = BarPositionManager()

# ── Helpers ──────────────────────────────────────────────────────────────────

def _esc(val) -> str:
    """Escape dynamic text for Telegram HTML parse mode."""
    return html.escape(str(val or ""), quote=False)

def _extract_target_and_topic(event) -> tuple[int, int | None]:
    """Resolve upload destination chat and forum topic from a command event."""
    dest_id = STORAGE_CHANNEL_ID
    topic_id = None
    if getattr(event, "is_group", False):
        dest_id = event.chat_id
        reply_to = getattr(getattr(event, "message", None), "reply_to", None)
        if reply_to:
            topic_id = getattr(reply_to, "reply_to_top_id", None) or getattr(reply_to, "reply_to_msg_id", None)
    return dest_id, topic_id

async def _resolve_forum_dest(event) -> int:
    """Resolve the target forum group ID from the current chat or configured storage channels."""
    if getattr(event, "is_group", False):
        return event.chat_id
    for cid in STORAGE_CHANNELS:
        if await is_forum_chat(cid):
            return cid
    return STORAGE_CHANNEL_ID

def _extract_sender_label(sender, fallback_id: int) -> str:
    if sender is None:
        return str(fallback_id)
    first = (getattr(sender, "first_name", None) or "").strip()
    last = (getattr(sender, "last_name", None) or "").strip()
    username = (getattr(sender, "username", None) or "").strip()
    full_name = f"{first} {last}".strip()
    if full_name and username:
        return f"{full_name} (@{username})"
    if username:
        return f"@{username}"
    if full_name:
        return full_name
    return str(fallback_id)


def _record_active_user(user_id: int | None, label: str | None = None, sender=None) -> str:
    if user_id is None or (BOT_USER_ID is not None and user_id == BOT_USER_ID):
        return ""
    resolved = label or ADMIN_NAMES_CACHE.get(user_id)
    if (not resolved or resolved == str(user_id)) and sender is not None:
        resolved = _extract_sender_label(sender, user_id)
    resolved = resolved or str(user_id)
    if resolved != str(user_id):
        ADMIN_NAMES_CACHE[user_id] = resolved
    ACTIVE_USERS[user_id] = {"name": resolved, "last_seen": time.time()}
    return resolved


async def _resolve_admin_label(event, user_id: int) -> str:
    """Resolve a human-readable label for the admin who started a task."""
    cached = ADMIN_NAMES_CACHE.get(user_id)
    if cached:
        _record_active_user(user_id, cached)
        return cached
    sender = getattr(event, "sender", None)
    if sender is None and hasattr(event, "get_sender"):
        try:
            sender = await event.get_sender()
        except Exception:
            sender = None
    if sender is None and client.is_connected():
        try:
            sender = await client.get_entity(user_id)
        except Exception:
            sender = None
    if sender is not None:
        label = _extract_sender_label(sender, user_id)
        return _record_active_user(user_id, label, sender=sender)
    return _record_active_user(user_id, str(user_id))


async def _warm_admin_names(live_tasks: list[dict] | None = None) -> None:
    if not client.is_connected():
        return
    uids: list[int] = []
    for t in (live_tasks or []):
        uid = t.get("user_id")
        if isinstance(uid, int) and uid not in uids:
            uids.append(uid)
    for j in TASK_QUEUE:
        uid = j.get("user_id")
        if isinstance(uid, int) and uid not in uids:
            uids.append(uid)
    for uid in list(ACTIVE_USERS.keys()) + list(ADMIN_IDS):
        if isinstance(uid, int) and uid not in uids:
            uids.append(uid)
    for uid in uids:
        if BOT_USER_ID is not None and uid == BOT_USER_ID:
            continue
        if ADMIN_NAMES_CACHE.get(uid):
            continue
        try:
            entity = await client.get_entity(uid)
            if entity is not None:
                _record_active_user(uid, sender=entity)
        except Exception:
            pass

def _format_admin_display(user_id, admin_label: str) -> str:
    if admin_label and str(admin_label) != str(user_id):
        return f"{_esc(admin_label)} (<code>{user_id}</code>)"
    return f"<code>{user_id}</code>"

def _get_live_active_tasks() -> list[dict]:
    """Return active task records from memory, cross-instance DB snapshots, and RUNNING_TASKS."""
    live = []
    seen_users = set()
    seen_ids = set()
    for info in list(ACTIVE_TASKS.values()):
        task_obj = info.get("task")
        if task_obj is not None and hasattr(task_obj, "done") and task_obj.done():
            continue
        live.append(info)
        if info.get("task_id"):
            seen_ids.add(str(info["task_id"]))
        if info.get("user_id") is not None:
            seen_users.add(info["user_id"])
    for tid, info in list(DB_ACTIVE_TASKS.items()):
        if str(tid) in seen_ids or str(tid) in _RECENTLY_FINISHED_TASKS:
            continue
        live.append(info)
        seen_ids.add(str(tid))
        if info.get("user_id") is not None:
            seen_users.add(info["user_id"])
    for uid, task_obj in list(RUNNING_TASKS.items()):
        if uid in seen_users:
            continue
        if task_obj is not None and hasattr(task_obj, "done") and task_obj.done():
            continue
        live.append({
            "user_id": uid,
            "admin": ADMIN_NAMES_CACHE.get(uid) or str(uid),
            "url": "",
            "stage": "running",
            "state": None,
            "pending_items": None,
        })
    return live

def _task_metrics(info: dict) -> tuple[int, int, int, int, int, float]:
    """Return (done, left, active_now, queued_waiting, upload_q, pct) for a task record."""
    state = info.get("state") or {}
    total = int(state.get("total") or 0)
    done = int(state.get("uploaded") or 0) + int(state.get("skipped") or 0) + int(state.get("failed") or 0)
    left = max(0, total - done)
    active_now = len(state.get("active_downloads") or {}) + len(state.get("active_uploads") or {})
    max_queued = max(0, left - active_now)
    pending_items = info.get("pending_items")
    upload_q_obj = info.get("upload_queue")
    raw_upload_q = upload_q_obj.qsize() if upload_q_obj is not None else 0
    if pending_items is not None:
        upload_q = min(raw_upload_q, max(0, max_queued - len(pending_items)))
        queued = min(len(pending_items) + upload_q, max_queued)
    else:
        upload_q = min(raw_upload_q, max_queued)
        queued = max_queued

    dl_ratios = state.get("active_dl_ratios") or {}
    up_ratios = state.get("active_up_ratios") or {}
    if state.get("progress_pct_override") is not None and not dl_ratios and not up_ratios:
        pct = min(100.0, max(0.0, float(state["progress_pct_override"])))
    else:
        partial = sum(float(r) for r in up_ratios.values()) + 0.5 * sum(
            float(r) for k, r in dl_ratios.items() if k not in up_ratios
        )
        partial = min(float(left), max(0.0, partial))
        pct = min(100.0, ((done + partial) / total) * 100.0) if total > 0 else 0.0
    return done, left, active_now, queued, upload_q, pct

def _extract_current_file(info: dict) -> str:
    state = info.get("state") or {}
    up_names = list((state.get("active_uploads") or {}).keys())
    dl_names = list((state.get("active_downloads") or {}).keys())
    active_names = up_names + [n for n in dl_names if n not in up_names]
    if active_names:
        summary = ", ".join(str(n) for n in active_names[:2])
        if len(active_names) > 2:
            summary += f" +{len(active_names) - 2} more"
        return summary
    return str(info.get("current_file") or "")

def _get_admins_summary(live_tasks: list[dict]) -> str:
    running_uids = {t.get("user_id") for t in live_tasks if t.get("user_id") is not None}
    queued_uids = {j.get("user_id") for j in TASK_QUEUE if j.get("user_id") is not None}
    seen: dict[int | str, str] = {}

    def _add(uid, raw_label: str | None = None) -> None:
        if uid is None or (BOT_USER_ID is not None and uid == BOT_USER_ID):
            return
        if uid in seen:
            return
        active_entry = ACTIVE_USERS.get(uid) or {}
        name = raw_label or ADMIN_NAMES_CACHE.get(uid) or active_entry.get("name") or str(uid)
        disp = _format_admin_display(uid, name)
        if uid in running_uids and uid in queued_uids:
            prefix = "🚀🕒 "
        elif uid in running_uids:
            prefix = "🚀 "
        elif uid in queued_uids:
            prefix = "🕒 "
        else:
            prefix = ""
        seen[uid] = f"{prefix}{disp}"

    for t in live_tasks:
        _add(t.get("user_id"), t.get("admin"))
    for j in TASK_QUEUE:
        _add(j.get("user_id"), j.get("admin"))
    for uid in list(ACTIVE_USERS.keys()):
        _add(uid)
    for uid in ADMIN_IDS:
        _add(uid)
    return ", ".join(seen.values()) if seen else "Open"

def _format_job_items(job: dict) -> str:
    if job.get("selected_videos"):
        return f"{len(job['selected_videos'])} selected"
    return f"Pages {_esc(job['page_range'])}" if job.get("page_range") else "All"

def _format_job_target(job: dict) -> str:
    dest_label = job.get("dest_name") or str(job.get("dest") or STORAGE_CHANNEL_ID)
    topic_title = job.get("topic_title")
    if topic_title:
        return f"{_esc(dest_label)} · {_esc(topic_title)}"
    if job.get("topic_id"):
        return f"{_esc(dest_label)} · Topic #{job['topic_id']}"
    return _esc(dest_label)

def _build_active_tasks_block() -> tuple[list[str], int, int, int]:
    """Build formatted lines for active tasks, admin attribution, percentage, left counts, and queue."""
    live_tasks = _get_live_active_tasks()
    if not live_tasks:
        return [], 0, 0, 0

    lines = []
    total_left = 0
    total_queued = 0
    for idx, info in enumerate(live_tasks, start=1):
        uid = info.get("user_id", "?")
        admin_disp = _format_admin_display(uid, info.get("admin") or str(uid))
        url = info.get("url") or ""
        url_disp = f"<code>{_esc(url[:48])}{'...' if len(url) > 48 else ''}</code>" if url else "<i>Active task</i>"
        stage = info.get("stage") or "running"
        state = info.get("state")

        lines.append(f"<b>{idx}. Started by:</b> {admin_disp}")
        lines.append(f"   • <b>Source:</b> {url_disp}")
        if info.get("dest"):
            lines.append(f"   • <b>Target:</b> {_format_job_target(info)}")

        if stage == "scanning" or not state:
            lines.append(f"   • <b>Status:</b> {'🔍 Scanning source... (0.0%)' if stage == 'scanning' else '⚙️ Running...'}")
            continue

        cur_file = _extract_current_file(info)
        if cur_file:
            lines.append(f"   • <b>Current File:</b> <code>{_esc(cur_file[:48])}{'...' if len(cur_file) > 48 else ''}</code>")

        total = int(state.get("total") or 0)
        done, left, active_now, queued, upload_q, pct = _task_metrics(info)
        total_left += left
        total_queued += queued

        active_dl_items = list((state.get("active_downloads") or {}).items())
        active_up_items = list((state.get("active_uploads") or {}).items())
        done_blocks = int((pct / 100.0) * 10)
        pct_bar = f"<code>[{'🟦' * done_blocks}{'⬜' * (10 - done_blocks)}] {pct:.1f}%</code>"

        prog_parts = [pct_bar, f"{done}/{total} done", f"<b>Left:</b> <code>{left}</code>"]
        if state.get("uploaded"):
            prog_parts.append(f"📤 {state['uploaded']}")
        if state.get("skipped"):
            prog_parts.append(f"⏩ {state['skipped']}")
        if state.get("failed"):
            prog_parts.append(f"❌ {state['failed']}")
        lines.append(f"   • <b>Progress:</b> {' · '.join(prog_parts)}")

        queue_line = f"<b>Active:</b> <code>{active_now}</code> (📥 {len(active_dl_items)} · 🚀 {len(active_up_items)}) · <b>Waiting:</b> <code>{queued}</code>"
        if upload_q > 0:
            queue_line += f" (📤 {upload_q} buffered)"
        lines.append(f"   • {queue_line}")

        for v_name, pbar in active_dl_items[:2]:
            lines.append(f"   • 📥 <code>{_esc(str(v_name)[:22])}</code> {pbar}")
        for v_name, pbar in active_up_items[:2]:
            lines.append(f"   • 🚀 <code>{_esc(str(v_name)[:22])}</code> {pbar}")

        pending_vals = list((info.get("pending_items") or {}).values())
        if pending_vals:
            preview = ", ".join(f"<code>{_esc(str(n)[:22])}</code>" for n in pending_vals[:2])
            if len(pending_vals) > 2:
                preview += f" +{len(pending_vals) - 2} more"
            lines.append(f"   • <b>Next in Task:</b> {preview}")

    return lines, len(live_tasks), total_left, total_queued

def _build_queued_tasks_block(limit: int = 5) -> list[str]:
    """Build formatted lines for upcoming jobs in TASK_QUEUE."""
    if not TASK_QUEUE:
        return []
    lines = []
    for idx, job in enumerate(TASK_QUEUE[:limit], start=1):
        admin_disp = _format_admin_display(job.get("user_id", "?"), job.get("admin") or str(job.get("user_id", "?")))
        url = job.get("url") or ""
        url_disp = f"<code>{_esc(url[:42])}{'...' if len(url) > 42 else ''}</code>"
        lines.append(
            f"<b>#{idx}.</b> {url_disp}\n"
            f"   • <b>By:</b> {admin_disp} · <b>Items:</b> {_format_job_items(job)} · <b>To:</b> {_format_job_target(job)}"
        )
    if len(TASK_QUEUE) > limit:
        lines.append(f"<i>...and {len(TASK_QUEUE) - limit} more queued task(s).</i>")
    return lines

async def _edit_callback_msg(event, text: str, buttons=None) -> None:
    try:
        await event.edit(text, parse_mode='html', buttons=buttons)
    except errors.MessageNotModifiedError:
        pass
    except Exception:
        await event.respond(text, parse_mode='html', buttons=buttons)

async def _build_status_view(header: str = "📡 <b>Bot & Task Status</b>", refresh_data: bytes = b"status_refresh") -> tuple[str, list]:
    await _refresh_queue_from_db()
    total_idx = await _get_supabase_media_count()
    live_tasks = _get_live_active_tasks()
    await _warm_admin_names(live_tasks)
    task_lines, active_count, total_left, total_queued = _build_active_tasks_block()
    queued_job_lines = _build_queued_tasks_block(limit=5)
    mode_label = "⚡ RAM Stream" if ENABLE_STREAM_UPLOAD else "💾 Disk Queue"

    lines = [
        header,
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        f"• <b>Active Tasks:</b> <code>{active_count}</code>  ·  <b>Upcoming Queue:</b> <code>{len(TASK_QUEUE)}</code>",
        f"• <b>Items Left (Active):</b> <code>{total_left}</code>  ·  <b>Waiting:</b> <code>{total_queued}</code>",
        f"• <b>Admins:</b> {_get_admins_summary(live_tasks)}",
        f"• <b>Queue DB:</b> {'🟢 Supabase Synced' if supabase_client else '⚪ Local JSON'}",
        f"• <b>Pipeline:</b> {mode_label}",
        f"• <b>Storage Channels:</b> <code>{', '.join(str(c) for c in STORAGE_CHANNELS) or 'Not set'}</code>",
        f"• <b>Indexed Videos:</b> <code>{total_idx}</code>",
        f"• <b>Temp Download Dir:</b> <code>{_esc(DOWNLOAD_DIR)}</code>",
        f"• <b>Mistral AI:</b> {'⚡ Active' if MISTRAL_API_KEY else '⚪ Disabled'}",
    ]
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")
    if task_lines:
        lines.append("🚀 <b>Current Running Task(s):</b>")
        lines.extend(task_lines)
    else:
        lines.append("<i>No active downloads or uploads right now.</i>")
    if queued_job_lines:
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")
        lines.append(f"🕒 <b>Upcoming Download Queue ({len(TASK_QUEUE)}):</b>")
        lines.extend(queued_job_lines)
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")

    buttons = [[
        Button.inline("🔄 Refresh", refresh_data),
        Button.inline(f"📋 Queue ({len(TASK_QUEUE)})", b"queue_view:0"),
    ]]
    action_row = []
    if live_tasks and live_tasks[0].get("task_id"):
        action_row.append(Button.inline("🛑 Cancel Running", f"cancel_active:{live_tasks[0]['task_id']}".encode()))
    action_row.append(Button.inline("📜 Logs", b"logs_view:ALL"))
    action_row.append(Button.inline("🔁 Restart", b"restart_prompt"))
    action_row.append(Button.inline("🏠 Main Menu", b"main_menu"))
    buttons.append(action_row)
    return "\n".join(lines), buttons


def _read_log_lines(level_filter: str = "ALL", limit: int = 25) -> tuple[list[str], str]:
    norm = "WARN" if str(level_filter).upper() == "WARN" else "ALL"
    if _LOG_BUFFER:
        entries = list(_LOG_BUFFER)
        if norm == "WARN":
            lines = [msg for lvl, msg in entries if lvl >= logging.WARNING]
        else:
            lines = [msg for _, msg in entries]
        return lines[-limit:], "Live Memory"
    if LOG_FILE.exists():
        try:
            raw_lines = LOG_FILE.read_text(encoding="utf-8", errors="replace").splitlines()
            if norm == "WARN":
                raw_lines = [
                    ln for ln in raw_lines
                    if any(tag in ln for tag in (" - WARNING - ", " - ERROR - ", " - CRITICAL - "))
                ]
            return raw_lines[-limit:], LOG_FILE.name
        except OSError as e:
            return [f"Failed to read {LOG_FILE.name}: {e}"], LOG_FILE.name
    return [], "Live Memory"


def _build_logs_view(level_filter: str = "ALL") -> tuple[str, list]:
    norm = "WARN" if str(level_filter).upper() == "WARN" else "ALL"
    lines, source = _read_log_lines(norm, limit=25)
    mode_label = "⚠️ Warnings &amp; Errors" if norm == "WARN" else "📜 All Logs"

    body_lines: list[str] = []
    total_chars = 0
    for line in reversed(lines):
        trimmed = line if len(line) <= 240 else line[:237] + "..."
        if total_chars + len(trimmed) + 1 > 3000:
            break
        body_lines.append(trimmed)
        total_chars += len(trimmed) + 1
    body_lines.reverse()

    body = _esc("\n".join(body_lines)) if body_lines else "<i>No matching log entries recorded yet.</i>"
    pre_block = f"<pre>{body}</pre>" if body_lines else body

    text = (
        f"📜 <b>Bot Logs</b> ({mode_label})\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Source:</b> <code>{_esc(source)}</code>  ·  <b>Showing:</b> <code>{len(body_lines)}</code> line(s)\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{pre_block}"
    )
    buttons = [
        [
            Button.inline("📜 All", b"logs_view:ALL"),
            Button.inline("⚠️ Warn/Err", b"logs_view:WARN"),
            Button.inline("🔄 Refresh", f"logs_view:{norm}".encode()),
        ],
        [
            Button.inline("📥 Download bot.log", b"logs_file"),
            Button.inline("🏠 Main Menu", b"main_menu"),
        ],
    ]
    return text, buttons


def _build_restart_prompt() -> tuple[str, list]:
    live_tasks = _get_live_active_tasks()
    active_count = len(live_tasks)
    queued_count = len(TASK_QUEUE)
    lines = [
        "🔁 <b>Restart Bot?</b>",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        "This will fast-forward-pull Git updates, then disconnect Telegram and restart the bot.",
        "Uncommitted or untracked files block the update, and the bot will stay running.",
    ]
    if active_count or queued_count:
        lines.append(
            f"⚠️ <b>Current Workload:</b> <code>{active_count}</code> active (will be cancelled) · "
            f"<code>{queued_count}</code> queued (saved &amp; auto-resumed)"
        )
    buttons = [
        [
            Button.inline("✅ Confirm Restart", b"restart_confirm"),
            Button.inline("❌ Cancel", b"main_menu"),
        ]
    ]
    return "\n".join(lines), buttons


def _git_pull_for_restart() -> tuple[bool, str]:
    """Fast-forward the current checkout before a confirmed bot restart."""
    repo_dir = Path(__file__).resolve().parent
    try:
        status = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=repo_dir,
            capture_output=True,
            text=True,
            stdin=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        if status.returncode != 0:
            detail = (status.stderr or status.stdout).strip()
            return False, detail or "Could not inspect Git worktree."
        if status.stdout.strip():
            return False, "Git pull skipped: uncommitted or untracked files are present."

        pull = subprocess.run(
            ["git", "pull", "--ff-only"],
            cwd=repo_dir,
            capture_output=True,
            text=True,
            stdin=subprocess.DEVNULL,
            timeout=120,
            check=False,
        )
        detail = (pull.stdout or pull.stderr).strip()
        if pull.returncode != 0:
            return False, detail or f"git pull exited with status {pull.returncode}."
        return True, detail or "Git checkout is up to date."
    except (OSError, subprocess.TimeoutExpired) as exc:
        return False, str(exc)


async def _perform_bot_restart(event) -> None:
    global _RESTART_REQUESTED
    try:
        pull_ok, pull_message = await asyncio.to_thread(_git_pull_for_restart)
    except Exception as e:
        pull_ok, pull_message = False, str(e)
    if not pull_ok:
        logger.error(f"Git pull before restart failed: {pull_message}")
        try:
            await event.edit(
                "❌ <b>Restart cancelled; Git update failed.</b>\n"
                f"<code>{_esc(pull_message[:900])}</code>",
                parse_mode="html",
            )
        except Exception:
            await event.respond(
                "❌ <b>Restart cancelled; Git update failed.</b>\n"
                f"<code>{_esc(pull_message[:900])}</code>",
                parse_mode="html",
            )
        return

    _RESTART_REQUESTED = True
    logger.warning(f"Restart requested by admin {getattr(event, 'sender_id', '?')}; git pull: {pull_message}")

    for info in list(ACTIVE_TASKS.values()):
        t = info.get("task")
        if t and not t.done():
            t.cancel()
    for t in list(RUNNING_TASKS.values()):
        if t and not t.done():
            t.cancel()
    await asyncio.sleep(0)
    _save_queue_to_local_file()

    chat_id = getattr(event, "chat_id", None) or getattr(event, "sender_id", None)
    msg_id = getattr(event, "message_id", None)
    try:
        edited = await event.edit(
            "🔁 <b>Restarting bot...</b>\n<i>Back online in a few seconds.</i>",
            parse_mode='html',
        )
        if msg_id is None and edited is not None:
            msg_id = getattr(edited, "id", None)
    except Exception:
        try:
            sent = await event.respond(
                "🔁 <b>Restarting bot...</b>\n<i>Back online in a few seconds.</i>",
                parse_mode='html',
            )
            if msg_id is None and sent is not None:
                msg_id = getattr(sent, "id", None)
        except Exception:
            pass

    if chat_id is not None:
        try:
            RESTART_MARKER_FILE.write_text(
                json.dumps({"chat_id": int(chat_id), "msg_id": msg_id}),
                encoding="utf-8",
            )
        except OSError as e:
            logger.warning(f"Failed to write restart marker: {e}")

    for h in logging.getLogger().handlers:
        try:
            h.flush()
        except Exception:
            pass

    await client.disconnect()


async def _notify_post_restart() -> None:
    if not RESTART_MARKER_FILE.exists():
        return
    try:
        data = json.loads(RESTART_MARKER_FILE.read_text(encoding="utf-8"))
    except Exception:
        data = {}
    finally:
        RESTART_MARKER_FILE.unlink(missing_ok=True)

    chat_id = data.get("chat_id")
    msg_id = data.get("msg_id")
    if not chat_id:
        return
    text = "✅ <b>Bot restarted and online!</b>"
    try:
        if msg_id:
            await client.edit_message(int(chat_id), int(msg_id), text, parse_mode='html')
        else:
            await client.send_message(int(chat_id), text, parse_mode='html')
    except Exception:
        try:
            await client.send_message(int(chat_id), text, parse_mode='html')
        except Exception as e:
            logger.debug(f"Could not send post-restart notice: {e}")


def _exec_restart() -> None:
    script = str(Path(__file__).resolve())
    args = [sys.executable, script, *sys.argv[1:]]
    for h in logging.getLogger().handlers:
        try:
            h.flush()
        except Exception:
            pass
    try:
        if getattr(client, "session", None) is not None:
            client.session.close()
    except Exception:
        pass
    _release_instance_lock(unlink=False)
    if sys.platform == "win32":
        subprocess.Popen(args)
        return
    os.execv(sys.executable, args)

def _build_queue_view(page: int = 0) -> tuple[str, list]:
    live_tasks = _get_live_active_tasks()
    task_lines, active_count, _, _ = _build_active_tasks_block()
    total_q = len(TASK_QUEUE)
    page_size = 5
    total_pages = max(1, (total_q + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    start_idx = page * page_size
    end_idx = min(total_q, start_idx + page_size)

    lines = [
        f"📋 <b>Download Queue Manager</b> ({total_q} queued)",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        f"• <b>Admins:</b> {_get_admins_summary(live_tasks)}",
        f"• <b>Queue DB:</b> {'🟢 Supabase Synced' if supabase_client else '⚪ Local JSON'}",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
    ]
    if task_lines:
        lines.append("🚀 <b>Currently Running:</b>")
        lines.extend(task_lines)
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")
    else:
        lines.append("🚀 <b>Currently Running:</b> <i>Idle</i>")
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")

    buttons = []
    if total_q == 0:
        lines.append("<i>Upcoming queue is empty. Paste any link or tap New Download to add one.</i>")
    else:
        lines.append(f"🕒 <b>Upcoming Queue (Page {page + 1}/{total_pages}):</b>")
        for idx in range(start_idx, end_idx):
            job = TASK_QUEUE[idx]
            admin_disp = _format_admin_display(job.get("user_id", "?"), job.get("admin") or str(job.get("user_id", "?")))
            url = job.get("url") or ""
            short_url = url[:38] + ("..." if len(url) > 38 else "")
            lines.append(
                f"<b>#{idx + 1}.</b> <code>{_esc(short_url)}</code>\n"
                f"   • <b>By:</b> {admin_disp} · <b>Items:</b> {_format_job_items(job)} · <b>To:</b> {_format_job_target(job)}"
            )
            btn_label = re.sub(r"^https?://", "", url)[:22] or f"Task {idx + 1}"
            buttons.append([Button.inline(f"✏️ #{idx + 1} {btn_label}", f"q_item:{job['queue_id']}".encode())])

        if total_pages > 1:
            nav_row = []
            if page > 0:
                nav_row.append(Button.inline("◀️ Prev", f"queue_view:{page - 1}".encode()))
            nav_row.append(Button.inline(f"📄 {page + 1}/{total_pages}", b"noop"))
            if page < total_pages - 1:
                nav_row.append(Button.inline("Next ▶️", f"queue_view:{page + 1}".encode()))
            buttons.append(nav_row)

    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")
    ctrl_row = [Button.inline("🔄 Refresh", f"queue_view:{page}".encode())]
    if total_q > 0:
        ctrl_row.append(Button.inline("🧹 Clear Queue", b"q_clear"))
    buttons.append(ctrl_row)

    bottom_row = [Button.inline("📡 Status", b"status_refresh")]
    live_tasks = _get_live_active_tasks()
    if active_count and live_tasks[0].get("task_id"):
        bottom_row.append(Button.inline("🛑 Cancel Running", f"cancel_active:{live_tasks[0]['task_id']}".encode()))
    bottom_row.append(Button.inline("🏠 Main Menu", b"main_menu"))
    buttons.append(bottom_row)
    return "\n".join(lines), buttons

def _find_queued_job(qid: str) -> tuple[int, dict | None]:
    for idx, job in enumerate(TASK_QUEUE):
        if job.get("queue_id") == qid:
            return idx, job
    return -1, None

def _build_queue_item_view(qid: str) -> tuple[str | None, list]:
    idx, job = _find_queued_job(qid)
    if job is None:
        return None, []
    admin_disp = _format_admin_display(job.get("user_id", "?"), job.get("admin") or str(job.get("user_id", "?")))
    text = (
        f"✏️ <b>Edit Queued Task (#{idx + 1} of {len(TASK_QUEUE)})</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Added by:</b> {admin_disp}\n"
        f"• <b>Source:</b> <code>{_esc(job.get('url', ''))}</code>\n"
        f"• <b>Items:</b> {_format_job_items(job)}\n"
        f"• <b>Target:</b> {_format_job_target(job)}\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━"
    )
    buttons = [[
        Button.inline("⬆️ Up", f"q_up:{qid}".encode()),
        Button.inline("⬇️ Down", f"q_down:{qid}".encode()),
        Button.inline("⏫ Run Next", f"q_top:{qid}".encode()),
    ]]
    edit_row = [Button.inline("🔗 Edit URL", f"q_url:{qid}".encode())]
    if not job.get("selected_videos"):
        edit_row.append(Button.inline("📄 Edit Pages", f"q_range:{qid}".encode()))
    edit_row.append(Button.inline("🗑️ Remove", f"q_del:{qid}".encode()))
    buttons.append(edit_row)
    buttons.append([Button.inline("‹ Back to Queue", b"queue_view:0")])
    return text, buttons

def _get_queue_lock() -> asyncio.Lock:
    global _QUEUE_LOCK
    loop = asyncio.get_running_loop()
    if _QUEUE_LOCK is None or getattr(_QUEUE_LOCK, "_bot_loop", None) is not loop:
        _QUEUE_LOCK = asyncio.Lock()
        _QUEUE_LOCK._bot_loop = loop
    return _QUEUE_LOCK

def _schedule_db_task(coro) -> None:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        coro.close()
        return
    task = loop.create_task(coro)
    _BG_DB_TASKS.add(task)
    task.add_done_callback(_BG_DB_TASKS.discard)

def _reset_supabase_queue_warning() -> None:
    global _supabase_queue_missing_warned
    _supabase_queue_missing_warned = False

def _log_supabase_queue_error(action: str, err: Exception) -> None:
    global _supabase_queue_missing_warned
    if isinstance(err, httpx.HTTPStatusError) and err.response.status_code == 404 and "PGRST205" in (err.response.text or ""):
        if not _supabase_queue_missing_warned:
            logger.warning(
                "Supabase table 'download_queue' does not exist yet; run supabase_download_queue.sql "
                "in Supabase SQL Editor. Using download_queue.json fallback."
            )
            _supabase_queue_missing_warned = True
        return
    logger.warning(f"Supabase download_queue {action} failed (using local fallback): {err}")

def _safe_json_val(val):
    if val is None:
        return None
    try:
        return json.loads(json.dumps(val, default=str))
    except Exception:
        return None

def _job_to_supabase_row(job: dict, position: int) -> dict:
    qid = str(job.get("queue_id") or job.get("task_id") or uuid.uuid4().hex[:8])
    chat_id = job.get("chat_id")
    if chat_id is None and job.get("event") is not None:
        chat_id = getattr(job["event"], "chat_id", None) or getattr(job["event"], "sender_id", None)
    sel = _safe_json_val(job.get("selected_videos"))
    total_items = len(sel) if isinstance(sel, list) else 0
    return {
        "task_id": qid,
        "status": "queued",
        "position": int(position),
        "user_id": int(job.get("user_id") or 0),
        "admin_label": str(job.get("admin") or job.get("user_id") or "?"),
        "chat_id": int(chat_id) if chat_id is not None else None,
        "url": str(job.get("url") or ""),
        "page_range": job.get("page_range"),
        "dest_id": int(job.get("dest") or 0),
        "dest_name": job.get("dest_name"),
        "topic_id": int(job["topic_id"]) if job.get("topic_id") is not None else None,
        "topic_title": job.get("topic_title"),
        "selected_videos": sel,
        "current_file": None,
        "progress_pct": 0.0,
        "total_items": total_items,
        "done_items": 0,
        "left_items": total_items,
        "active_downloads": {},
        "active_uploads": {},
        "pending_items": [],
        "queued_at": _to_iso_ts(job.get("queued_at")),
        "started_at": None,
        "updated_at": _to_iso_ts(),
    }

def _active_info_to_supabase_row(info: dict) -> dict:
    tid = str(info.get("task_id") or uuid.uuid4().hex[:8])
    state = info.get("state") or {}
    stage = info.get("stage") or "running"
    status = "scanning" if stage == "scanning" or not state else "running"
    total = int(state.get("total") or 0)
    if state:
        done, left, _, _, _, pct = _task_metrics(info)
    else:
        done, left, pct = 0, 0, 0.0
    pending_vals = [str(v) for v in list((info.get("pending_items") or {}).values())[:25]]
    chat_id = info.get("chat_id")
    if chat_id is None and info.get("event") is not None:
        chat_id = getattr(info["event"], "chat_id", None) or getattr(info["event"], "sender_id", None)
    return {
        "task_id": tid,
        "status": status,
        "position": 0,
        "user_id": int(info.get("user_id") or 0),
        "admin_label": str(info.get("admin") or info.get("user_id") or "?"),
        "chat_id": int(chat_id) if chat_id is not None else None,
        "url": str(info.get("url") or ""),
        "page_range": info.get("page_range"),
        "dest_id": int(info.get("dest") or 0),
        "dest_name": info.get("dest_name"),
        "topic_id": int(info["topic_id"]) if info.get("topic_id") is not None else None,
        "topic_title": info.get("topic_title"),
        "selected_videos": None,
        "current_file": _extract_current_file(info) or None,
        "progress_pct": round(float(pct), 2),
        "total_items": total,
        "done_items": done,
        "left_items": left,
        "active_downloads": _safe_json_val(state.get("active_downloads") or {}) or {},
        "active_uploads": _safe_json_val(state.get("active_uploads") or {}) or {},
        "pending_items": pending_vals,
        "queued_at": _to_iso_ts(info.get("queued_at") or info.get("started_at")),
        "started_at": _to_iso_ts(info.get("started_at")),
        "updated_at": _to_iso_ts(),
    }

def _supabase_row_to_queued_job(row: dict, old_events: dict | None = None) -> dict:
    qid = str(row.get("task_id") or row.get("queue_id") or uuid.uuid4().hex[:8])
    uid = int(row.get("user_id") or 0)
    chat_id = row.get("chat_id")
    if chat_id is None:
        chat_id = uid
    admin_label = str(row.get("admin_label") or row.get("admin") or uid)
    if uid and admin_label and admin_label != str(uid):
        ADMIN_NAMES_CACHE.setdefault(uid, admin_label)
    ev = (old_events or {}).get(qid)
    if ev is None:
        ev = _QueuedChatEvent(chat_id=chat_id, sender_id=uid)
    sel = row.get("selected_videos")
    if not isinstance(sel, list):
        sel = None
    return {
        "queue_id": qid,
        "event": ev,
        "chat_id": int(chat_id),
        "user_id": uid,
        "admin": admin_label,
        "url": str(row.get("url") or ""),
        "page_range": row.get("page_range"),
        "dest": int(row.get("dest_id") if row.get("dest_id") is not None else (row.get("dest") or 0)),
        "dest_name": row.get("dest_name"),
        "selected_videos": sel,
        "topic_id": int(row["topic_id"]) if row.get("topic_id") is not None else None,
        "topic_title": row.get("topic_title"),
        "queued_at": _parse_iso_ts(row.get("queued_at")),
    }

def _supabase_row_to_active_info(row: dict) -> dict:
    tid = str(row.get("task_id") or uuid.uuid4().hex[:8])
    uid = int(row.get("user_id") or 0)
    admin_label = str(row.get("admin_label") or row.get("admin") or uid)
    if uid and admin_label and admin_label != str(uid):
        ADMIN_NAMES_CACHE.setdefault(uid, admin_label)
    status = str(row.get("status") or "running")
    total = int(row.get("total_items") or 0)
    done = int(row.get("done_items") or 0)
    left = int(row.get("left_items") if row.get("left_items") is not None else max(0, total - done))
    pct = float(row.get("progress_pct") or 0.0)
    active_dl = row.get("active_downloads") if isinstance(row.get("active_downloads"), dict) else {}
    active_up = row.get("active_uploads") if isinstance(row.get("active_uploads"), dict) else {}
    pending_list = row.get("pending_items") if isinstance(row.get("pending_items"), list) else []
    pending_map = {idx: name for idx, name in enumerate(pending_list)}
    state = None
    if status == "running" or total > 0 or active_dl or active_up:
        state = {
            "total": total,
            "downloaded": done,
            "uploaded": done,
            "skipped": 0,
            "failed": 0,
            "active_downloads": active_dl,
            "active_uploads": active_up,
            "progress_pct_override": pct,
        }
    return {
        "task_id": tid,
        "task": None,
        "from_db": True,
        "user_id": uid,
        "admin": admin_label,
        "url": str(row.get("url") or ""),
        "page_range": row.get("page_range"),
        "dest": int(row.get("dest_id") or 0),
        "dest_name": row.get("dest_name"),
        "topic_id": int(row["topic_id"]) if row.get("topic_id") is not None else None,
        "topic_title": row.get("topic_title"),
        "current_file": row.get("current_file"),
        "stage": "scanning" if status == "scanning" else "running",
        "state": state,
        "pending_items": pending_map,
        "upload_queue": None,
        "started_at": _parse_iso_ts(row.get("started_at")),
    }

def _save_queue_to_local_file() -> None:
    try:
        if not TASK_QUEUE and not DOWNLOAD_QUEUE_FILE.exists():
            return
        payload = [_job_to_supabase_row(job, idx) for idx, job in enumerate(TASK_QUEUE, start=1)]
        with open(DOWNLOAD_QUEUE_FILE, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error(f"Error saving download_queue.json: {e}")

def _load_queue_from_local_file(old_events: dict | None = None) -> list[dict]:
    if not DOWNLOAD_QUEUE_FILE.exists():
        return []
    try:
        with open(DOWNLOAD_QUEUE_FILE, "r", encoding="utf-8") as f:
            rows = json.load(f)
        if isinstance(rows, list):
            return [_supabase_row_to_queued_job(r, old_events=old_events) for r in rows if isinstance(r, dict)]
    except Exception as e:
        logger.error(f"Error loading download_queue.json: {e}")
    return []

async def _upsert_queue_rows_to_supabase(rows: dict | list[dict], action: str) -> bool:
    if not supabase_client or not rows:
        return False
    try:
        await supabase_client.upsert(DOWNLOAD_QUEUE_TABLE, rows, on_conflict="task_id")
        _reset_supabase_queue_warning()
        return True
    except Exception as e:
        _log_supabase_queue_error(action, e)
        return False

async def _persist_queued_job_to_db(job: dict, position: int) -> None:
    async with _get_queue_lock():
        _save_queue_to_local_file()
        await _upsert_queue_rows_to_supabase(_job_to_supabase_row(job, position), action="enqueue")

async def _sync_queue_order_to_db_locked() -> None:
    _save_queue_to_local_file()
    if not supabase_client or not TASK_QUEUE:
        return
    rows = [_job_to_supabase_row(job, idx) for idx, job in enumerate(TASK_QUEUE, start=1)]
    await _upsert_queue_rows_to_supabase(rows, action="reorder")

async def _sync_queue_order_to_db() -> None:
    async with _get_queue_lock():
        await _sync_queue_order_to_db_locked()

async def _sync_active_task_to_db(info: dict) -> None:
    if not supabase_client or not info or not info.get("task_id"):
        return
    tid = str(info["task_id"])
    if tid in _RECENTLY_FINISHED_TASKS:
        return
    row = _active_info_to_supabase_row(info)
    info["current_file"] = row.get("current_file")
    await _upsert_queue_rows_to_supabase(row, action="active_sync")

async def _delete_task_from_db(task_id: str) -> None:
    if not supabase_client or not task_id:
        return
    try:
        await supabase_client.delete(DOWNLOAD_QUEUE_TABLE, params={"task_id": f"eq.{task_id}"})
        _reset_supabase_queue_warning()
    except Exception as e:
        _log_supabase_queue_error("delete", e)

async def _clear_queued_jobs_in_db() -> None:
    async with _get_queue_lock():
        _save_queue_to_local_file()
        if not supabase_client:
            return
        try:
            await supabase_client.delete(DOWNLOAD_QUEUE_TABLE, params={"status": "eq.queued"})
            _reset_supabase_queue_warning()
        except Exception as e:
            _log_supabase_queue_error("clear", e)

async def _refresh_queue_from_db_locked(include_active: bool = True) -> None:
    if not supabase_client:
        return
    now = time.time()
    for tid, ts in list(_RECENTLY_FINISHED_TASKS.items()):
        if now - ts > 15.0:
            _RECENTLY_FINISHED_TASKS.pop(tid, None)
    try:
        rows = await supabase_client.select(
            DOWNLOAD_QUEUE_TABLE,
            params={"order": "position.asc,queued_at.asc"},
        )
        _reset_supabase_queue_warning()
    except Exception as e:
        _log_supabase_queue_error("refresh", e)
        return

    old_events = {j["queue_id"]: j.get("event") for j in TASK_QUEUE if j.get("event") is not None}
    old_selected = {j["queue_id"]: j.get("selected_videos") for j in TASK_QUEUE if j.get("selected_videos") is not None}
    active_ids = {str(k) for k in ACTIVE_TASKS.keys()}
    queued_jobs = []
    db_active = {}
    for row in rows:
        tid = str(row.get("task_id") or "")
        if not tid or tid in _RECENTLY_FINISHED_TASKS:
            continue
        status = str(row.get("status") or "queued")
        if status == "queued":
            if tid in active_ids:
                continue
            job = _supabase_row_to_queued_job(row, old_events=old_events)
            if job.get("selected_videos") is None and tid in old_selected:
                job["selected_videos"] = old_selected[tid]
            queued_jobs.append(job)
        elif include_active and status in ("scanning", "running"):
            if tid not in active_ids:
                db_active[tid] = _supabase_row_to_active_info(row)

    TASK_QUEUE[:] = queued_jobs
    DB_ACTIVE_TASKS.clear()
    DB_ACTIVE_TASKS.update(db_active)
    _save_queue_to_local_file()

async def _refresh_queue_from_db(include_active: bool = True) -> None:
    if not supabase_client:
        return
    async with _get_queue_lock():
        await _refresh_queue_from_db_locked(include_active=include_active)

async def _sync_after_pump(finished_task_id: str | None = None, launched_ids: list[str] | None = None) -> None:
    need_pump = False
    async with _get_queue_lock():
        if finished_task_id:
            await _delete_task_from_db(finished_task_id)
        for tid in (launched_ids or []):
            info = ACTIVE_TASKS.get(tid)
            if info is not None:
                await _sync_active_task_to_db(info)
        if not launched_ids and not TASK_QUEUE and len(_get_live_active_tasks()) < MAX_CONCURRENT_TASKS:
            await _refresh_queue_from_db_locked(include_active=False)
            if TASK_QUEUE:
                need_pump = True
        await _sync_queue_order_to_db_locked()
    if need_pump:
        _pump_task_queue()

async def sync_download_queue_on_startup() -> int:
    """Clean stale active DB rows from prior runs, restore persisted queued tasks, and start if ready."""
    restored = []
    if supabase_client:
        try:
            stale = await supabase_client.select(
                DOWNLOAD_QUEUE_TABLE,
                params={"status": "in.(scanning,running)", "select": "task_id"},
            )
            if stale:
                logger.warning(f"Cleared {len(stale)} interrupted active task(s) in Supabase from previous run.")
                await supabase_client.delete(DOWNLOAD_QUEUE_TABLE, params={"status": "in.(scanning,running)"})
            rows = await supabase_client.select(
                DOWNLOAD_QUEUE_TABLE,
                params={"status": "eq.queued", "order": "position.asc,queued_at.asc"},
            )
            _reset_supabase_queue_warning()
            if rows:
                restored = [_supabase_row_to_queued_job(r) for r in rows]
            else:
                local_jobs = _load_queue_from_local_file()
                if local_jobs:
                    restored = local_jobs
        except Exception as e:
            _log_supabase_queue_error("startup_sync", e)
            restored = _load_queue_from_local_file()
    else:
        restored = _load_queue_from_local_file()

    async with _get_queue_lock():
        TASK_QUEUE[:] = restored
        DB_ACTIVE_TASKS.clear()
        if restored:
            await _sync_queue_order_to_db_locked()
        else:
            _save_queue_to_local_file()

    if restored:
        logger.info(f"Restored {len(restored)} queued download task(s); launching queue.")
        _pump_task_queue()
    return len(restored)

def _launch_job(job: dict) -> asyncio.Task:
    task_id = job["queue_id"]
    user_id = job["user_id"]
    chat_id = job.get("chat_id")
    ev = job.get("event")
    if chat_id is None and ev is not None:
        chat_id = getattr(ev, "chat_id", None) or user_id
    if ev is None:
        ev = _QueuedChatEvent(chat_id=chat_id or user_id, sender_id=user_id)
        job["event"] = ev
    task_info = {
        "task_id": task_id,
        "task": None,
        "event": ev,
        "chat_id": chat_id or user_id,
        "user_id": user_id,
        "admin": job["admin"],
        "url": job["url"],
        "page_range": job.get("page_range"),
        "dest": job["dest"],
        "dest_name": job.get("dest_name"),
        "topic_id": job.get("topic_id"),
        "topic_title": job.get("topic_title"),
        "current_file": None,
        "stage": "scanning",
        "state": None,
        "pending_items": None,
        "upload_queue": None,
        "queued_at": job.get("queued_at"),
        "started_at": time.time(),
    }
    ACTIVE_TASKS[task_id] = task_info

    async def _runner():
        cur = asyncio.current_task()
        task_info["task"] = cur
        RUNNING_TASKS[user_id] = cur
        await download_and_upload(
            ev,
            job["url"],
            job["page_range"],
            job["dest"],
            selected_videos=job.get("selected_videos"),
            topic_id=job.get("topic_id"),
            _task_info=task_info,
        )

    task = asyncio.create_task(_runner())
    task_info["task"] = task
    RUNNING_TASKS[user_id] = task
    return task

def _pump_task_queue(finished_task_id: str | None = None) -> None:
    launched_ids: list[str] = []
    while TASK_QUEUE and len(_get_live_active_tasks()) < MAX_CONCURRENT_TASKS:
        next_job = TASK_QUEUE.pop(0)
        _launch_job(next_job)
        launched_ids.append(next_job["queue_id"])
    if launched_ids or finished_task_id:
        _save_queue_to_local_file()
        _schedule_db_task(_sync_after_pump(finished_task_id=finished_task_id, launched_ids=launched_ids))

def _format_queued_reply(job: dict, position: int) -> tuple[str, list]:
    admin_disp = _format_admin_display(job.get("user_id", "?"), job.get("admin") or str(job.get("user_id", "?")))
    lines = [
        f"🕒 <b>Added to Download Queue (#{position})</b>",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        f"• <b>Added by:</b> {admin_disp}",
        f"• <b>Source:</b> <code>{_esc(job.get('url', ''))}</code>",
        f"• <b>Items:</b> {_format_job_items(job)}",
        f"• <b>Target:</b> {_format_job_target(job)}",
    ]
    running_lines, _, _, _ = _build_active_tasks_block()
    if running_lines:
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")
        lines.append("🚀 <b>Currently Running:</b>")
        lines.extend(running_lines)
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")
    buttons = [[
        Button.inline(f"📋 Edit Queue ({len(TASK_QUEUE)})", b"queue_view:0"),
        Button.inline("📡 Status", b"status_refresh"),
    ]]
    return "\n".join(lines), buttons

async def enqueue_download_task(
    event,
    url: str,
    page_range_str: str | None,
    target_channel_id=None,
    selected_videos=None,
    topic_id=None,
    topic_title: str | None = None,
) -> tuple[bool, int, dict]:
    """Start a download task immediately if a slot is free, or persist it to the shared queue."""
    user_id = event.sender_id
    chat_id = getattr(event, "chat_id", None) or user_id
    dest = target_channel_id if target_channel_id is not None else STORAGE_CHANNEL_ID
    admin_label = await _resolve_admin_label(event, user_id)
    dest_name = await get_chat_title_cached(dest) if dest else str(dest)
    resolved_topic_title = topic_title
    if topic_id and not resolved_topic_title and dest:
        resolved_topic_title = await get_forum_topic_title(dest, topic_id)

    job = {
        "queue_id": uuid.uuid4().hex[:8],
        "event": event,
        "chat_id": int(chat_id),
        "user_id": user_id,
        "admin": admin_label,
        "url": url,
        "page_range": None if selected_videos else page_range_str,
        "dest": dest,
        "dest_name": dest_name,
        "selected_videos": selected_videos,
        "topic_id": topic_id,
        "topic_title": resolved_topic_title,
        "queued_at": time.time(),
    }
    async with _get_queue_lock():
        await _refresh_queue_from_db_locked()
        if len(_get_live_active_tasks()) < MAX_CONCURRENT_TASKS and not TASK_QUEUE:
            _launch_job(job)
            await _sync_active_task_to_db(ACTIVE_TASKS[job["queue_id"]])
            return False, 0, job
        TASK_QUEUE.append(job)
        pos = len(TASK_QUEUE)
        _save_queue_to_local_file()
        await _upsert_queue_rows_to_supabase(_job_to_supabase_row(job, pos), action="enqueue")
        return True, pos, job

def is_admin(user_id):
    if BOT_USER_ID is not None and user_id == BOT_USER_ID:
        return False
    try:
        load_dotenv(ENV_FILE, override=True)
        admin_list = _parse_admin_ids(os.getenv("ADMIN_IDS", ""))
        return not admin_list or user_id in admin_list
    except Exception:
        return not ADMIN_IDS or user_id in ADMIN_IDS

async def check_admin_or_notify(event):
    if getattr(event, "out", False) or (BOT_USER_ID is not None and event.sender_id == BOT_USER_ID):
        return False
    if is_admin(event.sender_id):
        _record_active_user(event.sender_id, sender=getattr(event, "sender", None))
        return True
    await event.respond(
        f"⛔ <b>Access Restricted</b>\n\n"
        f"Your Telegram User ID is: <code>{event.sender_id}</code>\n"
        f"To enable access, add this ID to <code>ADMIN_IDS</code> in <code>.env</code> or ask the bot administrator.",
        parse_mode='html'
    )
    return False

async def is_forum_chat(chat_id):
    if not chat_id:
        return False
    try:
        cid = int(chat_id)
        entity = await client.get_entity(cid)
        return bool(getattr(entity, 'forum', False))
    except Exception as e:
        logger.debug(f"is_forum_chat check failed for {chat_id}: {e}")
        return False

CHAT_TITLES_CACHE = {}

async def get_chat_title_cached(chat_id):
    if not chat_id:
        return ""
    if chat_id in CHAT_TITLES_CACHE:
        return CHAT_TITLES_CACHE[chat_id]
    try:
        cid = int(chat_id)
        entity = await client.get_entity(cid)
        title = getattr(entity, 'title', None) or getattr(entity, 'first_name', str(chat_id))
        CHAT_TITLES_CACHE[chat_id] = title
        return title
    except Exception:
        return str(chat_id)

FORUM_TOPICS_FILE = Path(__file__).parent / "forum_topics.json"
FORUM_TOPICS_TABLE = "forum_topics"
_supabase_topics_missing_warned = False


def _reset_supabase_topic_warning() -> None:
    global _supabase_topics_missing_warned
    _supabase_topics_missing_warned = False


def _log_supabase_topic_error(action: str, err: Exception) -> None:
    global _supabase_topics_missing_warned
    if isinstance(err, httpx.HTTPStatusError) and err.response.status_code == 404 and "PGRST205" in (err.response.text or ""):
        if not _supabase_topics_missing_warned:
            logger.warning(
                "Supabase table 'forum_topics' does not exist yet; run supabase_forum_topics.sql "
                "in Supabase SQL Editor. Using forum_topics.json fallback."
            )
            _supabase_topics_missing_warned = True
        return
    logger.warning(f"Supabase forum_topics {action} failed (using local fallback): {err}")


def load_forum_topics():
    if not FORUM_TOPICS_FILE.exists():
        return {}
    try:
        with open(FORUM_TOPICS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.error(f"Error loading forum_topics.json: {e}")
        return {}


def _write_forum_topics_file(data: dict) -> None:
    try:
        with open(FORUM_TOPICS_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error(f"Error saving forum_topics.json: {e}")


def _cache_forum_topics_locally(chat_id, entries: list[dict], overwrite: bool = True) -> None:
    if not chat_id or not entries:
        return
    data = load_forum_topics()
    cid_str = str(int(chat_id))
    chat_map = data.setdefault(cid_str, {})
    changed = False
    now_ts = int(time.time())
    for item in entries:
        tid = item.get("id")
        if not tid:
            continue
        tid_str = str(int(tid))
        if not overwrite and tid_str in chat_map:
            continue
        prev = chat_map.get(tid_str) if isinstance(chat_map.get(tid_str), dict) else {}
        updated_entry = {
            **prev,
            "id": int(tid),
            "title": str(item.get("title") or "").strip() or f"Topic #{tid}",
            "closed": bool(item.get("closed", prev.get("closed", False))),
            "updated_at": int(item.get("updated_at") or now_ts),
        }
        if chat_map.get(tid_str) != updated_entry:
            chat_map[tid_str] = updated_entry
            changed = True
    if changed:
        _write_forum_topics_file(data)


def _topic_to_supabase_row(cid: int, tid: int, title: str, closed: bool = False, updated_at=None) -> dict:
    return {
        "chat_id": int(cid),
        "topic_id": int(tid),
        "title": str(title or "").strip() or f"Topic #{tid}",
        "closed": bool(closed),
        "updated_at": _to_iso_ts(updated_at),
    }


def _supabase_row_to_topic(row: dict, fallback_tid: int | None = None) -> dict:
    tid = int(row.get("topic_id") if row.get("topic_id") is not None else fallback_tid)
    return {
        "id": tid,
        "title": str(row.get("title") or f"Topic #{tid}").strip() or f"Topic #{tid}",
        "closed": bool(row.get("closed", False)),
        "updated_at": _parse_iso_ts(row.get("updated_at")),
    }


async def _upsert_topics_to_supabase(rows: dict | list[dict], action: str, ignore_duplicates: bool = False) -> bool:
    if not supabase_client or not rows:
        return False
    try:
        await supabase_client.upsert(
            FORUM_TOPICS_TABLE,
            rows,
            on_conflict="chat_id,topic_id",
            ignore_duplicates=ignore_duplicates,
        )
        _reset_supabase_topic_warning()
        return True
    except Exception as e:
        _log_supabase_topic_error(action, e)
        return False


async def _fetch_supabase_topic_row(cid: int, tid: int) -> dict | None:
    if not supabase_client:
        return None
    try:
        rows = await supabase_client.select(
            FORUM_TOPICS_TABLE,
            params={
                "chat_id": f"eq.{cid}",
                "topic_id": f"eq.{tid}",
                "select": "topic_id,title,closed,updated_at",
                "limit": "1",
            },
        )
        _reset_supabase_topic_warning()
        if rows:
            entry = _supabase_row_to_topic(rows[0], fallback_tid=tid)
            _cache_forum_topics_locally(cid, [entry], overwrite=True)
            return entry
    except Exception as e:
        _log_supabase_topic_error("lookup", e)
    return None


async def _get_forum_topics_count() -> int:
    if supabase_client:
        try:
            cnt = await supabase_client.count(FORUM_TOPICS_TABLE, select_col="topic_id")
            _reset_supabase_topic_warning()
            return cnt
        except Exception as e:
            _log_supabase_topic_error("count", e)
    return sum(len(v) for v in load_forum_topics().values() if isinstance(v, dict))


async def get_forum_topic_title(chat_id, topic_id) -> str:
    if not chat_id or not topic_id:
        return ""
    cid, tid = int(chat_id), int(topic_id)
    if supabase_client:
        fetched = await _fetch_supabase_topic_row(cid, tid)
        if fetched and fetched.get("title"):
            return fetched["title"]
    stored = load_forum_topics().get(str(cid), {}).get(str(tid))
    if stored and stored.get("title"):
        return stored["title"]
    return f"Topic #{tid}"


async def save_forum_topic(chat_id, topic_id, title, closed: bool = False, overwrite: bool = True):
    if not chat_id or not topic_id:
        return
    cid, tid = int(chat_id), int(topic_id)
    if not overwrite:
        if str(tid) in load_forum_topics().get(str(cid), {}):
            return
        if await _fetch_supabase_topic_row(cid, tid) is not None:
            return

    clean_title = str(title).strip() or f"Topic #{tid}"
    now_ts = int(time.time())
    _cache_forum_topics_locally(
        cid,
        [{"id": tid, "title": clean_title, "closed": bool(closed), "updated_at": now_ts}],
        overwrite=overwrite,
    )
    await _upsert_topics_to_supabase(
        _topic_to_supabase_row(cid, tid, clean_title, closed=closed, updated_at=now_ts),
        action="save",
        ignore_duplicates=not overwrite,
    )


async def delete_forum_topic(chat_id, topic_id):
    if not chat_id or not topic_id:
        return
    cid, tid = int(chat_id), int(topic_id)
    data = load_forum_topics()
    cid_str, tid_str = str(cid), str(tid)
    if cid_str in data and tid_str in data[cid_str]:
        del data[cid_str][tid_str]
        _write_forum_topics_file(data)
    if supabase_client:
        try:
            await supabase_client.delete(
                FORUM_TOPICS_TABLE,
                params={"chat_id": f"eq.{cid}", "topic_id": f"eq.{tid}"},
            )
            _reset_supabase_topic_warning()
        except Exception as e:
            _log_supabase_topic_error("delete", e)


async def sync_forum_topics_to_supabase(chat_id=None) -> int:
    if not supabase_client:
        return 0
    data = load_forum_topics()
    if not data:
        return 0

    target_cid = str(int(chat_id)) if chat_id else None
    rows = []
    for cid_str, topics_map in data.items():
        if target_cid and cid_str != target_cid:
            continue
        if not isinstance(topics_map, dict):
            continue
        try:
            cid = int(cid_str)
        except ValueError:
            continue
        for tid_str, tinfo in topics_map.items():
            if not isinstance(tinfo, dict):
                continue
            try:
                tid = int(tinfo.get("id") or tid_str)
            except (TypeError, ValueError):
                continue
            rows.append(
                _topic_to_supabase_row(
                    cid,
                    tid,
                    tinfo.get("title") or f"Topic #{tid}",
                    closed=bool(tinfo.get("closed", False)),
                    updated_at=tinfo.get("updated_at") or tinfo.get("created_at"),
                )
            )

    if await _upsert_topics_to_supabase(rows, action="sync", ignore_duplicates=True):
        logger.info(f"Synced {len(rows)} forum topic(s) to Supabase.")
        return len(rows)
    return 0


async def _resolve_topic_title_from_telegram(chat_id: int, topic_id: int) -> tuple[str | None, bool]:
    """Fetch the root topic service message from Telegram to recover its real title and closed status."""
    try:
        msgs = await client.get_messages(int(chat_id), ids=[int(topic_id)])
        m = msgs[0] if msgs else None
        if m:
            act = getattr(m, 'action', None)
            if isinstance(act, types.MessageActionTopicCreate) and getattr(act, 'title', None):
                return str(act.title).strip(), False
            if isinstance(act, types.MessageActionTopicEdit) and getattr(act, 'title', None):
                return str(act.title).strip(), bool(getattr(act, 'closed', False))
    except Exception as e:
        logger.debug(f"Could not resolve topic #{topic_id} title from Telegram chat {chat_id}: {e}")
    return None, False


async def _find_chat_max_message_id(cid: int) -> int:
    """Locate the highest existing message ID in a forum group using batched get_messages probes."""
    probes = [1, 100, 300, 600, 1000, 1500, 2000, 3000, 5000, 8000, 12000, 20000, 35000, 50000]
    msgs = await client.get_messages(cid, ids=probes)
    lo = 0
    hi = 0
    for pid, msg in zip(probes, msgs or ()):
        if msg is not None:
            lo = pid
        elif hi == 0:
            hi = pid
            break
    if lo == 0:
        return 60
    while hi == 0:
        nxt = lo + 15000
        res = await client.get_messages(cid, ids=[nxt])
        if res and res[0] is not None:
            lo = nxt
            if lo >= 200000:
                return lo
        else:
            hi = nxt
    while hi - lo > 200:
        mid = (lo + hi) // 2
        res = await client.get_messages(cid, ids=[mid])
        if res and res[0] is not None:
            lo = mid
        else:
            hi = mid
    return max(lo, min(hi, lo + 200))


async def discover_topics_from_chat(chat_id, start_id: int = 1):
    """
    Scan message IDs in a Telegram forum group to discover all topics and their real titles
    (including edits/closures), then persist them to local cache and Supabase.
    """
    if not chat_id:
        return []
    discovered_map: dict[int, dict] = {}
    try:
        cid = int(chat_id)
        max_id = await _find_chat_max_message_id(cid)
        scan_start = max(1, int(start_id))
        if scan_start > max_id:
            return []

        for batch_start in range(scan_start, max_id + 1, 200):
            batch_end = min(max_id + 1, batch_start + 200)
            msgs = await client.get_messages(cid, ids=list(range(batch_start, batch_end)))
            for m in (msgs or ()):
                if not m:
                    continue
                action = getattr(m, 'action', None)
                if isinstance(action, types.MessageActionTopicCreate):
                    title = (getattr(action, 'title', None) or '').strip() or f"Topic #{m.id}"
                    discovered_map[int(m.id)] = {'id': int(m.id), 'title': title, 'closed': False}
                elif isinstance(action, types.MessageActionTopicEdit):
                    rt = getattr(m, 'reply_to', None)
                    top_id = (
                        getattr(rt, 'reply_to_top_id', None) or getattr(rt, 'reply_to_msg_id', None)
                    ) if rt else None
                    tid = int(top_id or m.id)
                    entry = discovered_map.setdefault(tid, {'id': tid, 'title': f"Topic #{tid}", 'closed': False})
                    if getattr(action, 'title', None):
                        entry['title'] = str(action.title).strip()
                    if getattr(action, 'closed', None) is not None:
                        entry['closed'] = bool(action.closed)
                elif getattr(m, 'reply_to', None) and getattr(m.reply_to, 'forum_topic', False):
                    top_id = getattr(m.reply_to, 'reply_to_top_id', None) or getattr(m.reply_to, 'reply_to_msg_id', None)
                    if top_id:
                        tid = int(top_id)
                        if tid not in discovered_map:
                            discovered_map[tid] = {'id': tid, 'title': f"Topic #{tid}", 'closed': False}

        # Resolve any leftover placeholder titles directly from their root message
        for tid, entry in list(discovered_map.items()):
            if entry['title'] == f"Topic #{tid}":
                real_title, is_closed = await _resolve_topic_title_from_telegram(cid, tid)
                if real_title:
                    entry['title'] = real_title
                    entry['closed'] = is_closed

        discovered = sorted(discovered_map.values(), key=lambda x: x['id'], reverse=True)
        if discovered:
            now_ts = int(time.time())
            _cache_forum_topics_locally(cid, discovered, overwrite=True)
            await _upsert_topics_to_supabase(
                [
                    _topic_to_supabase_row(
                        cid, t['id'], t['title'], closed=t.get('closed', False), updated_at=now_ts
                    )
                    for t in discovered
                ],
                action="discover",
                ignore_duplicates=False,
            )
        return discovered
    except Exception as e:
        logger.debug(f"Topic discovery scan error for {chat_id}: {e}")
    return []

async def get_forum_topics_list(chat_id, limit=40):
    if not chat_id:
        return []
    cid = int(chat_id)
    cid_str = str(cid)

    # 1. MTProto GetForumTopicsRequest (works on user accounts, raises BotMethodInvalidError on bots)
    try:
        entity = await client.get_entity(cid)
        res = await client(GetForumTopicsRequest(
            peer=entity,
            offset_date=None,
            offset_id=0,
            offset_topic=0,
            limit=limit
        ))
        mtproto_topics = []
        for t in getattr(res, 'topics', []):
            if isinstance(t, types.ForumTopic):
                mtproto_topics.append({
                    'id': t.id,
                    'title': t.title,
                    'closed': bool(getattr(t, 'closed', False))
                })
        if mtproto_topics:
            _cache_forum_topics_locally(cid, mtproto_topics, overwrite=True)
            now_ts = int(time.time())
            await _upsert_topics_to_supabase(
                [
                    _topic_to_supabase_row(cid, t["id"], t["title"], closed=t.get("closed", False), updated_at=now_ts)
                    for t in mtproto_topics
                ],
                action="batch_save",
                ignore_duplicates=False,
            )
            return mtproto_topics
    except Exception as e:
        # Standard Telegram restriction: Bots are not allowed to call GetForumTopicsRequest
        logger.debug(f"MTProto GetForumTopicsRequest unavailable for bot on {chat_id}: {e}")

    # 2. Check Supabase DB first (authoritative), falling back to local file only if DB is unavailable
    db_ok = False
    if supabase_client:
        try:
            rows = await supabase_client.select(
                FORUM_TOPICS_TABLE,
                params={
                    "chat_id": f"eq.{cid}",
                    "select": "topic_id,title,closed,updated_at",
                    "order": "topic_id.desc",
                    "limit": str(limit),
                },
            )
            _reset_supabase_topic_warning()
            db_ok = True
            if rows:
                topics = [_supabase_row_to_topic(r) for r in rows if r.get("topic_id") is not None]
                _cache_forum_topics_locally(cid, topics, overwrite=True)
                return [{"id": t["id"], "title": t["title"], "closed": t["closed"]} for t in topics[:limit]]
        except Exception as e:
            _log_supabase_topic_error("list", e)

    if db_ok:
        discovered = await discover_topics_from_chat(cid)
        if discovered:
            return discovered[:limit]
        return []

    all_stored = load_forum_topics().get(cid_str, {})
    if not all_stored:
        # Try active discovery from group messages
        await discover_topics_from_chat(cid)
        all_stored = load_forum_topics().get(cid_str, {})

    topics = []
    for tid_str, tinfo in all_stored.items():
        topics.append({
            'id': int(tid_str),
            'title': tinfo.get('title', f"Topic #{tid_str}"),
            'closed': bool(tinfo.get('closed', False))
        })

    # Sort with newest topic first
    topics.sort(key=lambda x: x['id'], reverse=True)
    return topics[:limit]

async def create_forum_topic_helper(chat_id, title):
    if not chat_id or not title:
        return None
    cid = int(chat_id)
    clean_title = title.strip()[:128]
    # First: use official Telegram Bot API HTTP endpoint (recommended for bots)
    try:
        async with httpx.AsyncClient(timeout=15.0) as http_client:
            resp = await http_client.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/createForumTopic",
                json={"chat_id": cid, "name": clean_title}
            )
            data = resp.json()
            if data.get("ok"):
                topic_id = data["result"]["message_thread_id"]
                logger.info(f"Created forum topic '{clean_title}' via Bot API (ID: {topic_id})")
                await save_forum_topic(cid, topic_id, clean_title)
                return topic_id
            else:
                desc = data.get("description", "")
                if "not enough rights" in desc.lower():
                    raise Exception(
                        "Bot lacks 'Manage Topics' admin permission in this group. "
                        "Enable 'Manage Topics' for the bot in Group Settings > Administrators."
                    )
                logger.warning(f"Bot API createForumTopic returned error: {desc}")
    except Exception as e:
        if "lacks 'Manage Topics'" in str(e):
            raise e
        logger.debug(f"HTTP createForumTopic failed, trying MTProto: {e}")

    # Fallback: MTProto
    try:
        import random
        entity = await client.get_entity(cid)
        rnd_id = random.randint(0, 0x7fffffffffffffff)
        result = await client(CreateForumTopicRequest(
            peer=entity,
            title=clean_title,
            random_id=rnd_id
        ))
        topic_id = None
        if hasattr(result, 'updates'):
            for u in result.updates:
                msg = getattr(u, 'message', None)
                if msg:
                    action = getattr(msg, 'action', None)
                    if isinstance(action, types.MessageActionTopicCreate):
                        topic_id = msg.id
                        break
            if not topic_id:
                for u in result.updates:
                    msg = getattr(u, 'message', None)
                    if msg and hasattr(msg, 'id'):
                        topic_id = msg.id
                        break
        elif hasattr(result, 'id'):
            topic_id = result.id

        if topic_id:
            await save_forum_topic(cid, topic_id, clean_title)
        return topic_id
    except Exception as e:
        logger.error(f"Error creating topic '{title}' in {chat_id}: {e}")
        if "can't write" in str(e).lower() or "rights" in str(e).lower():
            raise Exception(
                "Bot lacks 'Manage Topics' admin permission in this group. "
                "Enable 'Manage Topics' for the bot in Group Settings > Administrators."
            )
        raise e

def format_bytes(size_bytes: int) -> str:
    if not size_bytes:
        return "0 MB"
    if size_bytes >= 1024 * 1024 * 1024:
        return f"{size_bytes / (1024**3):.2f} GB"
    return f"{size_bytes / (1024**2):.1f} MB"

def get_progress_bar(current, total):
    if not total or total <= 0:
        return f"<code>[{'🟦' * 5}{'⬜' * 5}] {format_bytes(current)}</code>"
    current = min(current, total)
    percentage = current / total
    done = int(percentage * 10)
    remain = 10 - done
    return f"<code>[{'🟦' * done}{'⬜' * remain}] {percentage:.1%} ({format_bytes(current)} / {format_bytes(total)})</code>"

_FFMPEG: str | None = None
_FFPROBE: str | None = None

def _get_ffmpeg() -> str:
    global _FFMPEG
    if _FFMPEG is None:
        try:
            import imageio_ffmpeg
            _FFMPEG = imageio_ffmpeg.get_ffmpeg_exe()
        except Exception:
            _FFMPEG = shutil.which("ffmpeg") or "ffmpeg"
    return _FFMPEG

def _get_ffprobe() -> str | None:
    global _FFPROBE
    if _FFPROBE is None:
        _FFPROBE = shutil.which("ffprobe")
    return _FFPROBE

def _resolve_ffmpeg_input(src: str | Path) -> str:
    """Resolve local filesystem paths so ffmpeg never treats prefixes like 'E:' as a URL protocol."""
    s = str(src)
    if s.startswith(("http://", "https://")):
        return s
    return str(Path(s).resolve())

def _format_ffmpeg_seek(seconds: int) -> str:
    seconds = max(0, int(seconds))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}.000"

def _parse_ffmpeg_metadata_output(out: str, meta: dict) -> None:
    if not meta.get('duration'):
        m = re.search(r'Duration:\s*(\d+):(\d+):(\d+\.?\d*)', out)
        if m:
            meta['duration'] = int(int(m[1]) * 3600 + int(m[2]) * 60 + float(m[3]))
    if not meta.get('width') or not meta.get('height'):
        vm = re.search(r'Stream.*Video:.*?(\d{2,5})x(\d{2,5})', out)
        if vm:
            meta['width'], meta['height'] = int(vm[1]), int(vm[2])

def get_video_metadata(filepath):
    filepath = Path(filepath).resolve()
    meta = {'duration': 0, 'width': 0, 'height': 0}
    ffprobe = _get_ffprobe()
    if ffprobe:
        try:
            res = subprocess.run(
                [ffprobe, "-v", "error", "-select_streams", "v:0",
                 "-show_entries", "stream=width,height,duration:format=duration",
                 "-of", "default=noprint_wrappers=1:nokey=1", str(filepath)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=10
            )
            lines = [x.strip() for x in res.stdout.strip().splitlines() if x.strip()]
            for val in lines:
                try:
                    fval = float(val)
                    if '.' in val or meta['duration'] == 0:
                        meta['duration'] = int(fval)
                except ValueError:
                    pass
            if len(lines) >= 2:
                try:
                    meta['width'], meta['height'] = int(lines[0]), int(lines[1])
                except ValueError:
                    pass
        except Exception:
            pass
    if not meta['duration'] or not meta['width']:
        try:
            res = subprocess.run(
                [_get_ffmpeg(), "-hide_banner", "-i", str(filepath)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=8, errors="replace"
            )
            out = (res.stderr or "") + " " + (res.stdout or "")
            _parse_ffmpeg_metadata_output(out, meta)
        except Exception:
            pass
    if not meta['duration'] or not meta['width']:
        try:
            parser = createParser(str(filepath))
            if parser:
                with parser:
                    data = extractMetadata(parser)
                    if data:
                        if not meta['duration'] and data.has('duration'):
                            meta['duration'] = int(data.get('duration').seconds)
                        if not meta['width'] and data.has('width'):
                            meta['width'] = int(data.get('width'))
                        if not meta['height'] and data.has('height'):
                            meta['height'] = int(data.get('height'))
        except Exception:
            pass
    return meta

async def _run_ffmpeg_thumbnail(
    input_src: str | Path,
    thumb_path: Path,
    seek: str | None = None,
    headers: dict | None = None,
    timeout: float = 15.0,
) -> tuple[bool, str]:
    """Extract or convert a single JPEG thumbnail (<=320x320) using resolved paths."""
    resolved_thumb = Path(thumb_path).resolve()
    cmd = [_get_ffmpeg(), "-y"]
    if headers:
        clean_headers = {
            k: v for k, v in headers.items()
            if k.lower() not in ("connection", "accept-encoding", "range")
        }
        if clean_headers:
            cmd.extend(["-headers", "".join(f"{k}: {v}\r\n" for k, v in clean_headers.items())])
    if seek:
        cmd.extend(["-ss", seek])
    cmd.extend([
        "-i", _resolve_ffmpeg_input(input_src),
        "-vframes", "1",
        "-vf", "scale=320:320:force_original_aspect_ratio=decrease",
        "-q:v", "2",
        str(resolved_thumb),
    ])
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            try:
                proc.kill()
                await proc.communicate()
            except Exception:
                pass
            logger.debug(f"ffmpeg thumbnail timed out after {timeout}s for {str(input_src)[:80]}")
            return False, ""
        out = (stderr.decode(errors="replace") or "") + " " + (stdout.decode(errors="replace") or "")
        ok = proc.returncode == 0 and resolved_thumb.exists() and resolved_thumb.stat().st_size > 0
        if not ok:
            tail = " | ".join(out.strip().splitlines()[-3:])
            logger.debug(f"ffmpeg thumbnail failed (rc={proc.returncode}): {tail}")
        return ok, out
    except Exception as e:
        logger.debug(f"ffmpeg thumbnail execution error: {e}")
        return False, ""

async def generate_thumbnail(filepath, thumb_path, duration=0):
    resolved_thumb = Path(thumb_path).resolve()
    seeks = (
        [_format_ffmpeg_seek(max(1, duration // 2)), "00:00:05.000", "00:00:01.000", "00:00:00.000"]
        if duration > 2
        else ["00:00:05.000", "00:00:01.000", "00:00:00.000"]
    )
    best_bytes = b""
    for ss in seeks:
        ok, _ = await _run_ffmpeg_thumbnail(filepath, resolved_thumb, seek=ss, timeout=15.0)
        if not ok:
            continue
        size = resolved_thumb.stat().st_size
        if size >= 3000:
            return True
        if size > len(best_bytes):
            best_bytes = resolved_thumb.read_bytes()
    if best_bytes:
        resolved_thumb.write_bytes(best_bytes)
        return True
    return False

async def _fetch_fallback_thumbnail(vid: dict, thumb_path: Path) -> bool:
    """Download external thumbnail/poster URL and transcode to Telegram-compatible <=320x320 JPEG."""
    thumb_url = vid.get("thumbnail") or vid.get("poster")
    if not thumb_url:
        return False
    resolved_thumb = Path(thumb_path).resolve()
    raw_thumb = resolved_thumb.with_suffix(".img")
    try:
        parsed = urlparse(thumb_url)
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
            "Referer": f"{parsed.scheme}://{parsed.netloc}/" if parsed.netloc else "",
        }
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True, headers=headers) as thumb_client:
            t_resp = await thumb_client.get(thumb_url)
            if t_resp.status_code == 200 and len(t_resp.content) > 500:
                raw_thumb.write_bytes(t_resp.content)
                ok, _ = await _run_ffmpeg_thumbnail(raw_thumb, resolved_thumb, seek=None, timeout=15.0)
                if ok and resolved_thumb.stat().st_size <= 200 * 1024:
                    return True
    except Exception as e:
        logger.debug(f"Fallback thumbnail download/convert failed for {thumb_url}: {e}")
    finally:
        raw_thumb.unlink(missing_ok=True)
    return False

async def generate_stream_thumbnail_and_metadata(
    url: str,
    headers: dict,
    thumb_path: Path,
    file_size: int = 0,
    vid: dict | None = None,
) -> tuple[dict, bool]:
    meta = {'duration': 0, 'width': 0, 'height': 0}
    if vid and vid.get("duration"):
        try:
            meta['duration'] = max(0, int(vid["duration"]))
        except (TypeError, ValueError):
            pass
    resolved_thumb = Path(thumb_path).resolve()
    ok, out = await _run_ffmpeg_thumbnail(url, resolved_thumb, seek="00:00:05.000", headers=headers, timeout=20.0)
    if out:
        _parse_ffmpeg_metadata_output(out, meta)

    if ok and resolved_thumb.stat().st_size < 3000 and meta['duration'] > 20:
        alt_thumb = resolved_thumb.with_name(f"{resolved_thumb.stem}_alt.jpg")
        try:
            alt_seek = _format_ffmpeg_seek(min(30, max(15, meta['duration'] // 10)))
            alt_ok, _ = await _run_ffmpeg_thumbnail(url, alt_thumb, seek=alt_seek, headers=headers, timeout=15.0)
            if alt_ok and alt_thumb.stat().st_size > resolved_thumb.stat().st_size:
                alt_thumb.replace(resolved_thumb)
        finally:
            alt_thumb.unlink(missing_ok=True)
    elif not ok and meta['duration'] > 0:
        fallback_seek = _format_ffmpeg_seek(max(0, meta['duration'] // 2))
        ok, _ = await _run_ffmpeg_thumbnail(url, resolved_thumb, seek=fallback_seek, headers=headers, timeout=15.0)

    has_thumb = ok and resolved_thumb.exists() and resolved_thumb.stat().st_size > 0
    if not has_thumb and vid:
        has_thumb = await _fetch_fallback_thumbnail(vid, resolved_thumb)

    if not has_thumb or meta['duration'] == 0:
        probe_limit = min(STREAM_PROBE_BYTES, 4 * 1024 * 1024)
        chunk_path = resolved_thumb.with_suffix('.part.mp4')
        try:
            chunk_headers = dict(headers or {})
            chunk_headers["Range"] = f"bytes=0-{probe_limit - 1}"
            async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as hclient:
                written = 0
                async with hclient.stream("GET", url, headers=chunk_headers) as r:
                    if r.status_code in (200, 206):
                        with open(chunk_path, "wb") as cf:
                            async for chunk in r.aiter_bytes(65536):
                                cf.write(chunk)
                                written += len(chunk)
                                if written >= probe_limit:
                                    break
                if written > 1024:
                    if not has_thumb:
                        has_thumb = await generate_thumbnail(chunk_path, resolved_thumb, duration=meta['duration'])
                    if meta['duration'] == 0 or not meta['width']:
                        part_meta = await asyncio.to_thread(get_video_metadata, chunk_path)
                        if meta['duration'] == 0 and part_meta['duration'] > 0:
                            meta['duration'] = part_meta['duration']
                        if not meta['width']:
                            meta['width'], meta['height'] = part_meta['width'], part_meta['height']

                    if meta['duration'] == 0 and file_size > probe_limit + 2097152:
                        tail_headers = dict(headers or {})
                        tail_headers["Range"] = f"bytes={file_size - 2097152}-{file_size - 1}"
                        tail_path = resolved_thumb.with_suffix('.tail.mp4')
                        try:
                            tail_written = 0
                            async with hclient.stream("GET", url, headers=tail_headers) as tr:
                                if tr.status_code in (200, 206):
                                    with open(tail_path, "wb") as tf:
                                        async for chunk in tr.aiter_bytes(65536):
                                            tf.write(chunk)
                                            tail_written += len(chunk)
                            if tail_written > 1024:
                                tail_meta = await asyncio.to_thread(get_video_metadata, tail_path)
                                if tail_meta['duration'] > 0:
                                    meta['duration'] = tail_meta['duration']
                        finally:
                            if tail_path.exists(): tail_path.unlink(missing_ok=True)
        except Exception as e:
            logger.debug(f"Stream chunk probe fallback failed: {e}")
        finally:
            if chunk_path.exists(): chunk_path.unlink(missing_ok=True)

    return meta, has_thumb

async def _send_video_with_thumb(
    target_channel_id: int,
    uploaded_file,
    clean_name: str,
    rich_caption: str,
    metadata: dict,
    thumb_path: Path | None,
    has_thumb: bool,
    topic_id=None,
):
    """Send an uploaded video with validated thumbnail, video attributes, and video MIME type."""
    valid_thumb = None
    if has_thumb and thumb_path:
        resolved_thumb = Path(thumb_path).resolve()
        if resolved_thumb.exists() and resolved_thumb.stat().st_size > 0:
            valid_thumb = str(resolved_thumb)

    mime_type = mimetypes.guess_type(clean_name)[0]
    if not mime_type or not mime_type.startswith("video/"):
        mime_type = "video/mp4"

    attributes = [
        DocumentAttributeVideo(
            duration=int(metadata.get('duration') or 0),
            w=int(metadata.get('width') or (320 if valid_thumb else 0)),
            h=int(metadata.get('height') or (320 if valid_thumb else 0)),
            supports_streaming=True,
        ),
        DocumentAttributeFilename(file_name=clean_name),
    ]

    return await client.send_file(
        target_channel_id,
        uploaded_file,
        caption=rich_caption,
        parse_mode='html',
        supports_streaming=True,
        mime_type=mime_type,
        attributes=attributes,
        thumb=valid_thumb,
        reply_to=int(topic_id) if topic_id else None,
    )


def render_album_browser(user_id: int):
    """Render the paginated album files selector with checkbox toggles and rich field previews."""
    info = USER_STATES.get(user_id, {})
    url = info.get('url', '')
    videos = info.get('videos', [])
    selected = info.get('selected', set())
    page = info.get('browser_page', 0)
    page_size = 5

    total_items = len(videos)
    total_pages = max(1, (total_items + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    info['browser_page'] = page

    start_idx = page * page_size
    end_idx = min(total_items, start_idx + page_size)

    file_lines = []
    for i in range(start_idx, end_idx):
        vid = videos[i]
        name = vid.get("name") or vid.get("title") or f"File_{i+1}"
        service = vid.get("service") or "media"
        checked = "✅" if i in selected else "◻️"
        file_lines.append(f"{checked} <b>#{i+1}</b> <code>{_esc(name[:38])}</code> ({_esc(service)})")

    file_preview = "\n".join(file_lines) if file_lines else "<i>No files on this page.</i>"

    text = (
        f"📁 <b>Album File Browser (Page {page + 1}/{total_pages})</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Source:</b> <code>{_esc(url[:55])}...</code>\n"
        f"• <b>Total Files:</b> {total_items} items\n"
        f"• <b>Selected:</b> <b>{len(selected)}</b> / {total_items} items\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{file_preview}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"<i>Tap an item below to toggle selection:</i>"
    )

    buttons = []
    # Video rows with checkboxes
    for i in range(start_idx, end_idx):
        vid = videos[i]
        name = vid.get("name") or vid.get("title") or f"File_{i+1}"
        display_name = name[:26]
        checked = "✅" if i in selected else "◻️"
        btn_text = f"{checked} #{i+1} {display_name}"
        buttons.append([Button.inline(btn_text, f"sel_tog:{i}".encode())])

    # Navigation row
    nav_row = []
    if page > 0:
        nav_row.append(Button.inline("◀️ Prev", f"sel_pg:{page - 1}".encode()))
    nav_row.append(Button.inline(f"📄 {page + 1}/{total_pages}", b"noop"))
    if page < total_pages - 1:
        nav_row.append(Button.inline("Next ▶️", f"sel_pg:{page + 1}".encode()))
    buttons.append(nav_row)

    # Page controls & Select All
    buttons.append([
        Button.inline(f"✅ Select All ({total_items})", b"sel_all_items"),
        Button.inline("🔘 Select Page", f"sel_all_pg:{page}".encode()),
        Button.inline("🔄 Clear", b"sel_clear")
    ])

    # Download actions
    buttons.append([
        Button.inline(f"📥 Download Selected ({len(selected)})", b"sel_confirm")
    ])
    buttons.append([
        Button.inline(f"🚀 Download All ({total_items})", b"sel_all_download"),
        Button.inline("🏠 Menu", b"cancel_flow")
    ])

    return text, buttons


async def _run_bounded_items(items, limit: int, worker) -> None:
    """Process indexed items with a fixed worker pool instead of one task per item."""
    item_iter = iter(enumerate(items))
    worker_count = min(max(1, int(limit)), len(items))

    async def consume() -> None:
        while True:
            item = next(item_iter, None)
            if item is None:
                return
            await worker(*item)

    if worker_count:
        await asyncio.gather(*(consume() for _ in range(worker_count)))


async def download_and_upload(event, url, page_range_str, target_channel_id=None, selected_videos=None, topic_id=None, _task_info=None):
    user_id = event.sender_id
    LAST_TASK_INFO[user_id] = {
        'url': url,
        'range': page_range_str,
        'dest': target_channel_id,
        'selected_videos': selected_videos,
        'topic_id': topic_id
    }
    current_task = asyncio.current_task()
    if _task_info is not None:
        task_info = _task_info
        task_id = task_info["task_id"]
        task_info["task"] = current_task
        task_info.setdefault("started_at", time.time())
        task_info.setdefault("chat_id", getattr(event, "chat_id", None) or user_id)
        ACTIVE_TASKS[task_id] = task_info
    else:
        task_id = uuid.uuid4().hex[:8]
        admin_label = await _resolve_admin_label(event, user_id)
        resolved_dest = target_channel_id if target_channel_id is not None else STORAGE_CHANNEL_ID
        task_info = {
            "task_id": task_id,
            "task": current_task,
            "event": event,
            "chat_id": getattr(event, "chat_id", None) or user_id,
            "user_id": user_id,
            "admin": admin_label,
            "url": url,
            "page_range": page_range_str,
            "dest": resolved_dest,
            "dest_name": await get_chat_title_cached(resolved_dest) if resolved_dest else str(resolved_dest),
            "topic_id": topic_id,
            "current_file": None,
            "stage": "scanning",
            "state": None,
            "pending_items": None,
            "upload_queue": None,
            "started_at": time.time(),
        }
        ACTIVE_TASKS[task_id] = task_info
    RUNNING_TASKS[user_id] = current_task

    if target_channel_id is None:
        target_channel_id = STORAGE_CHANNEL_ID
    await _sync_active_task_to_db(task_info)

    status_msg = None
    temp_dir = None
    status_task = None
    try:
        domain, service, cur_user_id, post_id = parse_media_url(url)
        if not domain:
            await event.respond("❌ <b>Invalid URL.</b>\nSupported formats: Viralchut, Coomer creator/post URLs, Bunkr album/video URLs.", parse_mode='html')
            return

        page_range = parse_page_range(page_range_str) if page_range_str else None

        safe_folder = re.sub(r'[^a-zA-Z0-9_-]', '_', f"{service}_{cur_user_id}_{event.id}")[:64]
        temp_dir = Path(DOWNLOAD_DIR) / safe_folder
        temp_dir.mkdir(parents=True, exist_ok=True)

        if selected_videos:
            videos = selected_videos
            status_msg = await event.respond(f"📦 <b>Starting download of {len(videos)} selected files...</b>", parse_mode='html')
        else:
            status_msg = await event.respond(f"🔍 <b>Scraping:</b> {_esc(service)}/{_esc(cur_user_id)}...", parse_mode='html')

            posts = await fetch_all_posts(domain, service, cur_user_id, page_range, post_id=post_id)
            if not posts:
                await status_msg.edit("❌ No posts found.")
                return

            videos = extract_video_urls(domain, posts)
            if not videos:
                await status_msg.edit("⚠ No videos found in posts.")
                return

            await status_msg.edit(f"📦 Found {len(videos)} videos. Starting parallel optimized download & upload...")

        # Shared progress state
        state = {
            "total": len(videos),
            "downloaded": 0,
            "uploaded": 0,
            "skipped": 0,
            "failed": 0,
            "active_downloads": {},  # video_name: progress_str
            "active_uploads": {},    # video_name: progress_str
            "active_dl_ratios": {},  # video_name: float (0.0 - 1.0)
            "active_up_ratios": {},  # video_name: float (0.0 - 1.0)
            "running": True
        }
        pending_items = {
            idx: (v.get("name") or v.get("title") or f"video_{idx + 1}")
            for idx, v in enumerate(videos)
        }
        task_info["stage"] = "running"
        task_info["state"] = state
        task_info["pending_items"] = pending_items
        await _sync_active_task_to_db(task_info)

        cancel_button = [Button.inline("🛑 Cancel Task", b"cancel_task")]

        # Background status updater (throttled to avoid FloodWait)
        async def status_updater():
            last_text = ""
            last_edit_err = ""
            # Let initial stream/download workers enter active state before the first status edit.
            await asyncio.sleep(0.25)
            while state["running"]:
                text = (
                    f"📊 <b>Pipeline Progress ({'⚡ RAM Stream' if ENABLE_STREAM_UPLOAD else '💾 Disk Pipeline'}):</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"📥 <b>Processed:</b> {state['downloaded']}/{state['total']} videos\n"
                    f"📤 <b>Uploaded:</b> {state['uploaded']}/{state['total']} videos\n"
                )
                if state["skipped"] > 0:
                    text += f"⏩ <b>Skipped:</b> {state['skipped']}\n"
                if state["failed"] > 0:
                    text += f"❌ <b>Failed:</b> {state['failed']}\n"
                text += "━━━━━━━━━━━━━━━━━━━━━━━━\n\n"

                active_dl = list(state["active_downloads"].items())
                if active_dl:
                    text += "<b>📥 Active Downloads:</b>\n"
                    for v_name, pbar in active_dl[:3]:
                        text += f"• <code>{_esc(v_name[:24])}...</code>\n  {pbar}\n"
                    text += "\n"

                active_up = list(state["active_uploads"].items())
                if active_up:
                    text += "<b>🚀 Active Uploads:</b>\n"
                    for v_name, pbar in active_up[:3]:
                        text += f"• <code>{_esc(v_name[:24])}...</code>\n  {pbar}\n"

                if text != last_text and status_msg is not None:
                    try:
                        await status_msg.edit(text, parse_mode='html', buttons=cancel_button)
                        last_text = text
                        last_edit_err = ""
                    except errors.MessageNotModifiedError:
                        last_text = text
                    except errors.FloodWaitError as fwe:
                        await asyncio.sleep(fwe.seconds)
                    except Exception as edit_err:
                        err_str = str(edit_err)
                        if err_str != last_edit_err:
                            logger.warning(f"Status message edit failed: {err_str}")
                            last_edit_err = err_str
                await _sync_active_task_to_db(task_info)
                await asyncio.sleep(3.0)

        status_task = asyncio.create_task(status_updater())

        # Pipeline worker definitions
        async def disk_pipeline_worker(vid, pos=None):
            vid = dict(vid)
            if 'name' not in vid or not vid['name'].lower().endswith(('.mp4', '.mkv', '.webm', '.avi', '.mov', '.m4v')):
                vid['name'] = (vid.get('name') or 'video') + '.mp4'
            need_release = False
            if pos is None:
                pos = await BAR_MANAGER.get_pos()
                need_release = True
            vid_name = vid.get('name') or vid.get('title') or "video"
            state["active_downloads"][vid_name] = "<code>[Connecting...] ⏳</code>"

            last_dl_pbar_time = [0.0]
            def dl_progress_callback(current, total):
                if total:
                    state["active_dl_ratios"][vid_name] = min(1.0, max(0.0, current / total))
                if time.time() - last_dl_pbar_time[0] >= 2.0:
                    state["active_downloads"][vid_name] = get_progress_bar(current, total)
                    last_dl_pbar_time[0] = time.time()

            filepath = None
            thumb_path = None
            has_thumb = False
            try:
                download_res = await download_video(
                    domain, vid, temp_dir, pos=pos, progress_callback=dl_progress_callback
                )
                if download_res in ["skipped_size", "skipped_small", "error_html"]:
                    state["skipped"] += 1
                    return
                filepath = temp_dir / f"{vid['id']}_{vid['name']}"
                if not (download_res and filepath.exists()):
                    state["failed"] += 1
                    return

                state["downloaded"] += 1
                state["active_downloads"].pop(vid_name, None)

                # Upload phase
                file_size = filepath.stat().st_size
                state["active_uploads"][vid['name']] = "<code>[Processing Metadata...] ⚙️</code>"

                last_pbar_time = [0.0]
                async def progress_callback(current, total):
                    if total:
                        state["active_up_ratios"][vid['name']] = min(1.0, max(0.0, current / total))
                    if time.time() - last_pbar_time[0] > 3:
                        state["active_uploads"][vid['name']] = get_progress_bar(current, total)
                        last_pbar_time[0] = time.time()

                metadata = await asyncio.to_thread(get_video_metadata, filepath)
                thumb_path = filepath.with_name(f"{filepath.stem}_{uuid.uuid4().hex[:8]}.jpg")
                has_thumb = await generate_thumbnail(filepath, thumb_path, duration=metadata.get('duration', 0))
                if not has_thumb:
                    has_thumb = await _fetch_fallback_thumbnail(vid, thumb_path)

                ai_meta = await generate_ai_caption(vid, service, cur_user_id)
                rich_caption = ai_meta["rich_caption"]
                db_title = ai_meta["db_title"]
                clean_name = ai_meta.get("file_name") or vid['name']

                sent_msg = None
                for attempt in range(1, MAX_UPLOAD_RETRIES + 1):
                    try:
                        with tqdm(total=file_size, unit="B", unit_scale=True, desc=f"   [UP] {vid['name'][:20]}", position=pos, leave=False, disable=not _IS_TTY) as t_pbar:
                            async def upload_progress(current, total):
                                await progress_callback(current, total)
                                t_pbar.n = current
                                t_pbar.refresh()
                            with open(filepath, "rb") as f:
                                uploaded_file = await upload_file(
                                    client, f, progress_callback=upload_progress,
                                    file_name=clean_name, connection_count=MTPROTO_CONNECTIONS,
                                    pipeline_depth=MTPROTO_PIPELINE_DEPTH,
                                )
                            sent_msg = await _send_video_with_thumb(
                                target_channel_id, uploaded_file, clean_name,
                                rich_caption, metadata, thumb_path, has_thumb, topic_id=topic_id
                            )
                        break
                    except Exception as e:
                        if attempt == MAX_UPLOAD_RETRIES:
                            raise e
                        logger.warning(f"Upload attempt {attempt} failed for {vid['name']}: {e}. Retrying in {RETRY_DELAY}s...")
                        await asyncio.sleep(RETRY_DELAY)

                # Automated indexing into Supabase if configured
                if sent_msg:
                    await _index_to_supabase(db_title, sent_msg.id, file_size)

                state["uploaded"] += 1
            except Exception as e:
                logger.error(f"Error processing {vid_name}: {e}")
                state["failed"] += 1
            finally:
                state["active_downloads"].pop(vid_name, None)
                state["active_uploads"].pop(vid['name'], None)
                state["active_dl_ratios"].pop(vid_name, None)
                state["active_up_ratios"].pop(vid['name'], None)
                if has_thumb and thumb_path and thumb_path.exists():
                    try: os.remove(thumb_path)
                    except Exception: pass
                if filepath and filepath.exists():
                    try: os.remove(filepath)
                    except Exception: pass
                if need_release:
                    await BAR_MANAGER.release_pos(pos)

        async def stream_pipeline_worker(vid):
            orig_vid = dict(vid)
            vid = dict(orig_vid)
            if 'name' not in vid or not vid['name'].lower().endswith(('.mp4', '.mkv', '.webm', '.avi', '.mov', '.m4v')):
                vid['name'] = (vid.get('name') or 'video') + '.mp4'
            pos = await BAR_MANAGER.get_pos()
            vid_name = vid.get('name') or vid.get('title') or "video"
            state["active_uploads"][vid_name] = "<code>[Connecting Stream...] ⏳</code>"

            last_pbar_time = [0.0]
            async def progress_callback(current, total):
                if total:
                    state["active_up_ratios"][vid_name] = min(1.0, max(0.0, current / total))
                if time.time() - last_pbar_time[0] >= 2.0:
                    state["active_uploads"][vid_name] = get_progress_bar(current, total)
                    last_pbar_time[0] = time.time()

            thumb_path = None
            has_thumb = False
            try:
                info = await resolve_media_stream_info(domain, vid)
                status = info.get("status")

                if status in ["skipped_size", "skipped_small"]:
                    state["skipped"] += 1
                    return
                elif status == "error_html" or not info.get("url") or not info.get("file_size"):
                    logger.warning(f"Stream resolution unavailable for {vid_name} ({info.get('error', 'no length')}). Falling back to disk pipeline...")
                    state["active_uploads"].pop(vid_name, None)
                    state["active_up_ratios"].pop(vid_name, None)
                    await disk_pipeline_worker(vid, pos)
                    return

                stream_url = info["url"]
                stream_headers = {k: v for k, v in info.get("headers", {}).items() if k.lower() != "range"}
                file_size = info["file_size"]
                stream_filename = info.get("name") or f"{vid['id']}_{vid_name}"

                async def refresh_stream():
                    ref_vid = dict(orig_vid)
                    if 'name' not in ref_vid or not ref_vid['name'].lower().endswith(('.mp4', '.mkv', '.webm', '.avi', '.mov', '.m4v')):
                        ref_vid['name'] = (ref_vid.get('name') or 'video') + '.mp4'
                    ref_info = await resolve_media_stream_info(domain, ref_vid)
                    if ref_info.get("status") == "ok" and ref_info.get("url"):
                        ref_hdrs = {k: v for k, v in ref_info.get("headers", {}).items() if k.lower() != "range"}
                        return ref_info["url"], ref_hdrs
                    return None

                state["active_uploads"][vid_name] = "<code>[Probing Stream...] ⚙️</code>"
                thumb_path = temp_dir / f"{vid['id']}_{uuid.uuid4().hex[:8]}_thumb.jpg"
                (meta, has_thumb), ai_meta = await asyncio.gather(
                    generate_stream_thumbnail_and_metadata(
                        stream_url, stream_headers, thumb_path, file_size=file_size, vid=vid
                    ),
                    generate_ai_caption(vid, service, cur_user_id),
                )

                if not has_thumb:
                    has_thumb = await _fetch_fallback_thumbnail(vid, thumb_path)

                rich_caption = ai_meta["rich_caption"]
                db_title = ai_meta["db_title"]
                clean_name = ai_meta.get("file_name") or stream_filename

                state["active_uploads"][vid_name] = "<code>[Streaming to Telegram...] 🚀</code>"

                sent_msg = None
                for attempt in range(1, MAX_UPLOAD_RETRIES + 1):
                    try:
                        with tqdm(total=file_size, unit="B", unit_scale=True, desc=f"   [STREAM] {vid_name[:20]}", position=pos, leave=False, disable=not _IS_TTY) as t_pbar:
                            async def upload_progress(current, total):
                                await progress_callback(current, total)
                                t_pbar.n = current
                                t_pbar.refresh()

                            uploaded_file, _ = await upload_http_stream(
                                client=client,
                                url=stream_url,
                                file_name=clean_name,
                                headers=stream_headers,
                                progress_callback=upload_progress,
                                connection_count=MTPROTO_CONNECTIONS,
                                http_connections=HTTP_STREAM_CONNECTIONS,
                                pipeline_depth=MTPROTO_PIPELINE_DEPTH,
                                url_refresh_cb=refresh_stream,
                            )
                            sent_msg = await _send_video_with_thumb(
                                target_channel_id, uploaded_file, clean_name,
                                rich_caption, meta, thumb_path, has_thumb, topic_id=topic_id
                            )
                        break
                    except Exception as e:
                        if attempt == MAX_UPLOAD_RETRIES:
                            logger.warning(f"Stream upload failed for {vid_name} after {MAX_UPLOAD_RETRIES} attempts: {e}. Falling back to disk pipeline...")
                            state["active_uploads"].pop(vid_name, None)
                            await disk_pipeline_worker(dict(orig_vid), pos)
                            return
                        logger.warning(f"Stream attempt {attempt} failed for {vid_name}: {e}. Retrying in {RETRY_DELAY}s...")
                        await asyncio.sleep(RETRY_DELAY)

                if sent_msg:
                    await _index_to_supabase(db_title, sent_msg.id, file_size)

                state["uploaded"] += 1
                state["downloaded"] += 1
            except Exception as e:
                logger.error(f"Error in stream pipeline for {vid_name}: {e}")
                state["failed"] += 1
            finally:
                state["active_uploads"].pop(vid_name, None)
                state["active_up_ratios"].pop(vid_name, None)
                if has_thumb and thumb_path and thumb_path.exists():
                    try: os.remove(thumb_path)
                    except Exception: pass
                await BAR_MANAGER.release_pos(pos)

        if ENABLE_STREAM_UPLOAD:
            # Fixed-size worker pool avoids one waiting task per video on large collections.
            async def bounded_stream(idx, vid):
                pending_items.pop(idx, None)
                await stream_pipeline_worker(vid)

            await _run_bounded_items(videos, STREAM_CONCURRENCY, bounded_stream)
        else:
            # Traditional disk-buffered pipeline
            upload_queue = asyncio.Queue(maxsize=3)
            task_info["upload_queue"] = upload_queue

            async def download_worker(vid):
                pos = await BAR_MANAGER.get_pos()
                vid_name = vid.get('name') or vid.get('title') or "video"
                state["active_downloads"][vid_name] = "<code>[Connecting...] ⏳</code>"

                last_dl_pbar_time = [0.0]
                def dl_progress_callback(current, total):
                    if total:
                        state["active_dl_ratios"][vid_name] = min(1.0, max(0.0, current / total))
                    if time.time() - last_dl_pbar_time[0] >= 2.0:
                        state["active_downloads"][vid_name] = get_progress_bar(current, total)
                        last_dl_pbar_time[0] = time.time()

                try:
                    download_res = await download_video(
                        domain, vid, temp_dir, pos=pos, progress_callback=dl_progress_callback
                    )
                    if download_res in ["skipped_size", "skipped_small", "error_html"]:
                        state["skipped"] += 1
                        return
                    filepath = temp_dir / f"{vid['id']}_{vid['name']}"
                    if download_res and filepath.exists():
                        state["downloaded"] += 1
                        await upload_queue.put((vid, filepath))
                    else:
                        state["failed"] += 1
                finally:
                    state["active_downloads"].pop(vid_name, None)
                    state["active_dl_ratios"].pop(vid_name, None)
                    await BAR_MANAGER.release_pos(pos)

            async def upload_worker():
                while state["running"]:
                    try:
                        item = await upload_queue.get()
                    except asyncio.CancelledError:
                        break
                    if item is None:
                        upload_queue.task_done()
                        break

                    vid, filepath = item
                    vid = dict(vid)
                    pos = await BAR_MANAGER.get_pos()
                    try:
                        file_size = filepath.stat().st_size
                        state["active_uploads"][vid['name']] = "<code>[Processing Metadata...] ⚙️</code>"

                        last_pbar_time = [0.0]
                        async def progress_callback(current, total):
                            if total:
                                state["active_up_ratios"][vid['name']] = min(1.0, max(0.0, current / total))
                            if time.time() - last_pbar_time[0] > 3:
                                state["active_uploads"][vid['name']] = get_progress_bar(current, total)
                                last_pbar_time[0] = time.time()

                        metadata = await asyncio.to_thread(get_video_metadata, filepath)
                        thumb_path = filepath.with_name(f"{filepath.stem}_{uuid.uuid4().hex[:8]}.jpg")
                        has_thumb = await generate_thumbnail(filepath, thumb_path, duration=metadata.get('duration', 0))
                        if not has_thumb:
                            has_thumb = await _fetch_fallback_thumbnail(vid, thumb_path)
                        ai_meta = await generate_ai_caption(vid, service, cur_user_id)
                        rich_caption = ai_meta["rich_caption"]
                        db_title = ai_meta["db_title"]
                        clean_name = ai_meta.get("file_name") or vid['name']

                        sent_msg = None
                        for attempt in range(1, MAX_UPLOAD_RETRIES + 1):
                            try:
                                with tqdm(total=file_size, unit="B", unit_scale=True, desc=f"   [UP] {vid['name'][:20]}", position=pos, leave=False, disable=not _IS_TTY) as t_pbar:
                                    async def upload_progress(current, total):
                                        await progress_callback(current, total)
                                        t_pbar.n = current
                                        t_pbar.refresh()
                                    with open(filepath, "rb") as f:
                                        uploaded_file = await upload_file(
                                            client, f, progress_callback=upload_progress,
                                            file_name=clean_name, connection_count=MTPROTO_CONNECTIONS,
                                            pipeline_depth=MTPROTO_PIPELINE_DEPTH,
                                        )
                                    sent_msg = await _send_video_with_thumb(
                                        target_channel_id, uploaded_file, clean_name,
                                        rich_caption, metadata, thumb_path, has_thumb, topic_id=topic_id
                                    )
                                break
                            except Exception as e:
                                if attempt == MAX_UPLOAD_RETRIES:
                                    raise e
                                logger.warning(f"Upload attempt {attempt} failed for {vid['name']}: {e}. Retrying in {RETRY_DELAY}s...")
                                await asyncio.sleep(RETRY_DELAY)

                        if sent_msg:
                            await _index_to_supabase(db_title, sent_msg.id, file_size)

                        state["uploaded"] += 1
                    except Exception as e:
                        logger.error(f"Error uploading {vid['name']}: {e}")
                        state["failed"] += 1
                    finally:
                        state["active_uploads"].pop(vid['name'], None)
                        state["active_up_ratios"].pop(vid['name'], None)
                        if has_thumb and thumb_path.exists():
                            try: os.remove(thumb_path)
                            except: pass
                        if filepath.exists():
                            try: os.remove(filepath)
                            except: pass
                        await BAR_MANAGER.release_pos(pos)
                        upload_queue.task_done()

            upload_tasks = [asyncio.create_task(upload_worker()) for _ in range(UPLOAD_CONCURRENCY)]
            async def bounded_download(idx, vid):
                pending_items.pop(idx, None)
                await download_worker(vid)

            await _run_bounded_items(videos, DOWNLOAD_CONCURRENCY, bounded_download)

            for _ in range(len(upload_tasks)):
                await upload_queue.put(None)
            await asyncio.gather(*upload_tasks)

        state["running"] = False
        if status_task:
            status_task.cancel()
            try:
                await status_task
            except (asyncio.CancelledError, Exception):
                pass

        final_text = (
            f"🏁 <b>Task Completed!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 <b>Downloaded:</b> {state['downloaded']}/{len(videos)} videos\n"
            f"✅ <b>Uploaded:</b> {state['uploaded']}/{len(videos)} videos"
        )
        if state['skipped'] > 0:
            final_text += f"\n⏩ <b>Skipped:</b> {state['skipped']}"
        if state['failed'] > 0:
            final_text += f"\n❌ <b>Failed:</b> {state['failed']}"
        final_text += "\n━━━━━━━━━━━━━━━━━━━━━━━━"

        if status_msg is not None:
            await status_msg.edit(final_text, parse_mode='html')

    except asyncio.CancelledError:
        logger.info(f"Task for {url} was cancelled.")
        if status_msg:
            try:
                await status_msg.edit(f"🛑 <b>Task Cancelled.</b>\n🔗 {_esc(url)}", parse_mode='html')
            except Exception:
                pass
    except Exception as e:
        logger.error(f"Global error in download_and_upload: {e}")
        try:
            await event.respond(f"❌ <b>Error:</b> {_esc(e)}", parse_mode='html')
        except Exception:
            pass
    finally:
        _RECENTLY_FINISHED_TASKS[task_id] = time.time()
        ACTIVE_TASKS.pop(task_id, None)
        DB_ACTIVE_TASKS.pop(task_id, None)
        if RUNNING_TASKS.get(user_id) is current_task:
            RUNNING_TASKS.pop(user_id, None)
        if status_task and not status_task.done():
            status_task.cancel()
        if temp_dir and temp_dir.exists():
            try:
                shutil.rmtree(temp_dir, ignore_errors=True)
            except Exception:
                pass
        _pump_task_queue(finished_task_id=task_id)

# ── Commands & Menu ──────────────────────────────────────────────────────────

@client.on(events.NewMessage(incoming=True, pattern=r"^/start(?:@\S+)?$"))
async def start_handler(event):
    if not await check_admin_or_notify(event):
        return

    await _resolve_admin_label(event, event.sender_id)
    await _refresh_queue_from_db()
    live_tasks = _get_live_active_tasks()
    await _warm_admin_names(live_tasks)
    task_lines, active_count, total_left, total_queued = _build_active_tasks_block()
    queued_job_lines = _build_queued_tasks_block(limit=3)
    total_idx = await _get_supabase_media_count()
    topics_count = await _get_forum_topics_count()
    mode_label = "⚡ RAM Stream" if ENABLE_STREAM_UPLOAD else "💾 Disk Queue"
    if active_count and TASK_QUEUE:
        status_line = f"🟡 Busy ({active_count} running · {len(TASK_QUEUE)} queued)"
    elif active_count:
        status_line = f"🟡 Busy ({active_count} active)"
    else:
        status_line = "🟢 Online & MTProto Ready"
    temp_size_mb = 0
    if os.path.exists(DOWNLOAD_DIR):
        try:
            def _calc_dir_mb() -> float:
                total_b = sum(f.stat().st_size for f in Path(DOWNLOAD_DIR).glob('**/*') if f.is_file())
                return round(total_b / (1024 * 1024), 1)
            temp_size_mb = await asyncio.to_thread(_calc_dir_mb)
        except Exception:
            pass

    lines = [
        "✨ <b>Ultimate Media Downloader &amp; Archiver</b> ✨",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        "📊 <b>Live Status &amp; Key Info:</b>",
        f"• <b>Status:</b> {status_line}",
        f"• <b>Active Users:</b> {_get_admins_summary(live_tasks)}",
        f"• <b>Videos Uploaded:</b> <code>{total_idx}</code>",
        f"• <b>Active Tasks:</b> <code>{active_count}</code>  ·  <b>Left:</b> <code>{total_left}</code>  ·  <b>Upcoming Queue:</b> <code>{len(TASK_QUEUE)}</code>",
        f"• <b>Pipeline:</b> {mode_label} (<code>{MTPROTO_CONNECTIONS}</code> MTProto conns)",
        f"• <b>Storage Channels:</b> <code>{', '.join(str(c) for c in STORAGE_CHANNELS) or 'Not set'}</code>",
        f"• <b>Saved Topics:</b> <code>{topics_count}</code>",
        f"• <b>Temp Cache:</b> <code>{temp_size_mb} MB</code>",
        f"• <b>Supabase Auto-Index:</b> {'🟢 Enabled' if supabase_client else '⚪ Disabled'}",
        f"• <b>Mistral AI:</b> {'⚡ Active' if MISTRAL_API_KEY else '⚪ Disabled'}",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
    ]
    if task_lines:
        lines.append("🚀 <b>Current Running Task(s):</b>")
        lines.extend(task_lines)
    else:
        lines.append("<i>No active uploads right now.</i>")
    if queued_job_lines:
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━━")
        lines.append(f"🕒 <b>Upcoming Download Queue ({len(TASK_QUEUE)}):</b>")
        lines.extend(queued_job_lines)
    lines.extend([
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        "",
        "🚀 <b>Quick Start:</b>",
        "Simply <b>paste any URL directly into this chat</b>, or click <b>New Download</b> below.",
    ])
    text = "\n".join(lines)

    buttons = [
        [Button.inline("🚀 New Download", b"new_download")],
    ]

    # Add Resume button if exists
    if event.sender_id in LAST_TASK_INFO:
        buttons.append([Button.inline("⏯ Resume Last Task", b"resume_last")])

    buttons.append([
        Button.inline(f"👥 Active ({active_count}) · Queue ({len(TASK_QUEUE)})", b"status_refresh"),
    ])
    buttons.append([
        Button.inline("📊 Storage Stats", b"stats_info"),
        Button.inline(f"📋 Queue ({len(TASK_QUEUE)})", b"queue_view:0"),
        Button.inline("📜 Logs", b"logs_view:ALL"),
    ])
    buttons.append([
        Button.inline("🧹 Clear Temp", b"clear_temp"),
        Button.inline("🔄 Refresh", b"main_menu"),
        Button.inline("❓ Help Guide", b"help"),
    ])
    buttons.append([
        Button.inline("🔁 Restart Bot", b"restart_prompt"),
    ])

    # Safe storage channel buttons
    for idx, cid in enumerate(STORAGE_CHANNELS):
        if cid and str(cid).startswith("-100"):
            clean_id = str(abs(cid))[3:]
            label = f"📂 Storage Channel {idx+1}" if len(STORAGE_CHANNELS) > 1 else "📂 View Storage Channel"
            buttons.append([Button.url(label, f"https://t.me/c/{clean_id}")])

    await event.respond(text, parse_mode='html', buttons=buttons)


async def show_topic_options(event, user_id, dest_id):
    USER_STATES[user_id]['dest'] = dest_id
    text = (
        "🧵 <b>Forum Topic Selection</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📍 <b>Destination Group:</b> <code>{dest_id}</code>\n\n"
        "Where should the files be uploaded?\n"
        "• <b>➕ Create New Topic:</b> Start a new topic (bot creates it in group)\n"
        "• <b>📑 Choose Existing Topic:</b> Pick from active topics in this group\n"
        "• <b>💬 General Chat:</b> Upload without a specific topic"
    )
    buttons = [
        [Button.inline("➕ Create New Topic", b"topic_create")],
        [Button.inline("📑 Choose Existing Topic", b"topic_existing_0")],
        [Button.inline("💬 General / Main Chat", b"topic_general")],
        [Button.inline("❌ Cancel", b"cancel_flow")]
    ]
    try:
        await event.edit(text, parse_mode='html', buttons=buttons)
    except Exception:
        await event.respond(text, parse_mode='html', buttons=buttons)


async def handle_dest_selected(event, user_id, dest_id):
    USER_STATES[user_id]['dest'] = dest_id
    if await is_forum_chat(dest_id):
        await show_topic_options(event, user_id, dest_id)
    else:
        USER_STATES[user_id]['topic_id'] = None
        USER_STATES[user_id]['topic_title'] = None
        await start_confirmed_download(event, user_id)


@client.on(events.CallbackQuery())
async def callback_handler(event):
    if not is_admin(event.sender_id):
        await event.answer("⛔ Unauthorized.", alert=True)
        return
    _record_active_user(event.sender_id, sender=getattr(event, "sender", None))

    data = event.data.decode()
    user_id = event.sender_id

    if data == "new_download":
        USER_STATES[user_id] = {'state': 'WAITING_URL'}
        await event.respond(
            "🔗 <b>Step 1: From Where?</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Please send the XMoviesForYou, UXSeries, HDMaal, Viralchut, Coomer, or Bunkr URL you want to scrape.\n\n"
            "💡 <i>Examples:</i>\n"
            "• <code>https://xmoviesforyou.com/page/7</code>\n"
            "• <code>https://xmoviesforyou.com/devilsfilm-serena-sterling-deepthroat-diagnosis</code>\n"
            "• <code>https://uxseries.co/actress/bharti-jha/</code>\n"
            "• <code>https://hdmaal.movie/model/bharti-jha/</code>\n"
            "• <code>https://hdmaal.movie/jaan-bujh-kar-s2-episode-5/</code>\n"
            "• <code>https://uxseries.co/series/shatir/</code>\n"
            "• <code>https://viralchut.com/video-slug/</code>\n"
            "• <code>https://bunkr.cr/a/album_id</code>\n"
            "• <code>https://coomer.st/onlyfans/user/example</code>",
            parse_mode='html',
            buttons=[Button.inline("❌ Cancel", b"cancel_flow")]
        )
        await event.answer()

    elif data == "cancel_flow":
        USER_STATES.pop(user_id, None)
        await _edit_callback_msg(event, "❌ <b>Process Cancelled.</b>")
        await event.answer("Cancelled", alert=False)

    elif data == "clear_temp":
        if _get_live_active_tasks():
            await event.answer("⚠️ Active tasks are running. Cancel them first.", alert=True)
            return
        if os.path.exists(DOWNLOAD_DIR):
            shutil.rmtree(DOWNLOAD_DIR)
            os.makedirs(DOWNLOAD_DIR, exist_ok=True)
            await event.answer("🧹 Temporary files cleared!", alert=True)
        else:
            await event.answer("Temp folder is already empty.")

    elif data == "stats_info":
        stat_text, buttons = await _build_status_view(
            header="📊 <b>Uploader & Storage Overview</b>",
            refresh_data=b"stats_info",
        )
        await event.respond(stat_text, parse_mode='html', buttons=buttons)
        await event.answer()

    elif data == "status_refresh":
        status_text, buttons = await _build_status_view()
        await _edit_callback_msg(event, status_text, buttons=buttons)
        await event.answer("Refreshed")

    elif data.startswith("logs_view:"):
        level_filter = data.split(":", 1)[1]
        log_text, buttons = _build_logs_view(level_filter)
        await _edit_callback_msg(event, log_text, buttons=buttons)
        await event.answer("Logs updated")

    elif data == "logs_file":
        if LOG_FILE.exists() and LOG_FILE.stat().st_size > 0:
            chat_id = getattr(event, "chat_id", None) or user_id
            await client.send_file(chat_id, str(LOG_FILE), caption="📜 <b>bot.log</b>", parse_mode='html')
            await event.answer("Sent bot.log")
        elif _LOG_BUFFER:
            snapshot = "\n".join(msg for _, msg in _LOG_BUFFER)
            tmp_log = Path(DOWNLOAD_DIR) / f"bot_logs_{uuid.uuid4().hex[:6]}.log"
            try:
                tmp_log.write_text(snapshot, encoding="utf-8")
                chat_id = getattr(event, "chat_id", None) or user_id
                await client.send_file(chat_id, str(tmp_log), caption="📜 <b>Live Bot Logs</b>", parse_mode='html')
            finally:
                tmp_log.unlink(missing_ok=True)
            await event.answer("Sent live logs")
        else:
            await event.answer("ℹ️ No logs recorded yet.", alert=True)

    elif data == "main_menu":
        USER_STATES.pop(user_id, None)
        await start_handler(event)
        await event.answer()

    elif data == "restart_prompt":
        text, buttons = _build_restart_prompt()
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer()

    elif data == "restart_confirm":
        await event.answer("🔁 Restarting bot...")
        await _perform_bot_restart(event)

    elif data.startswith("topics_sync:"):
        try:
            dest_id = int(data.split(":", 1)[1])
        except ValueError:
            await event.answer("Invalid group ID.", alert=True)
            return
        await event.answer("🔄 Syncing topics from Telegram...")
        try:
            await event.edit(
                f"⏳ <b>Syncing topics from Telegram for</b> <code>{dest_id}</code>...",
                parse_mode='html',
            )
        except Exception:
            pass
        discovered = await discover_topics_from_chat(dest_id)
        topics = discovered[:50] if discovered else await get_forum_topics_list(dest_id, limit=50)
        text, buttons = await _build_topics_view(dest_id, topics)
        await _edit_callback_msg(event, text, buttons=buttons)

    elif data.startswith("topics_picker_sync:"):
        if user_id not in USER_STATES:
            await event.answer("Session expired. Please start again.", alert=True)
            return
        try:
            dest_id = int(data.split(":", 1)[1])
        except ValueError:
            await event.answer("Invalid group ID.", alert=True)
            return
        await event.answer("🔄 Syncing topics from Telegram...")
        try:
            await event.edit(
                f"⏳ <b>Syncing topics from Telegram for</b> <code>{dest_id}</code>...",
                parse_mode='html',
            )
        except Exception:
            pass
        discovered = await discover_topics_from_chat(dest_id)
        topics = discovered[:50] if discovered else await get_forum_topics_list(dest_id, limit=50)
        text, buttons = _build_topic_picker_view(dest_id, topics, page_num=0)
        await _edit_callback_msg(event, text, buttons=buttons)

    elif data == "help":
        help_text = (
            "📖 <b>Premium Help Guide</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "<b>Commands:</b>\n"
            "• /start - 🚀 Open main menu\n"
            "• /download [url] - 📥 Quick download\n"
            "• /pimpbunny [url] - 🐰 Quick PimpBunny scraper\n"
        "• /beeg [url] - 🔞 Quick Beeg scraper\n"
        "• /hqporner [url] - 🎬 Quick HQPorner scraper\n"
        "• /pornhub [url] - 🔥 Quick PornHub scraper\n"
        "• /gofile [url] - 📦 Quick Gofile folder scraper\n"
        "• /viralchut [url] - 🔥 Quick Viralchut scraper\n"
            "• /bunkr [url] - ⚡ Quick Bunkr scraper\n"
            "• /logs - 📜 View recent bot logs\n"
            "• /help - ❓ Show this guide\n\n"
            "<b>Interactive Flow:</b>\n"
            "1. Click 'New Download' or paste link\n"
            "2. Select 'Browse & Select Files' to pick items\n"
            "3. Choose destination channel\n"
            "4. Monitor real-time upload progress bars!"
        )
        await event.respond(help_text, parse_mode='html')
        await event.answer()

    elif data == "cancel_task":
        live = _get_live_active_tasks()
        target = RUNNING_TASKS.get(user_id)
        if not target or target.done():
            target = live[0]["task"] if live else None
        if target and not target.done():
            target.cancel()
            await event.answer("🛑 Cancelling running task...", alert=False)
        else:
            await event.answer("ℹ️ No active task to cancel.")

    elif data.startswith("cancel_active:"):
        tid = data.split(":", 1)[1]
        info = ACTIVE_TASKS.get(tid)
        task = info.get("task") if info else None
        if task and not task.done():
            task.cancel()
            await event.answer("🛑 Cancelling running task...", alert=False)
        elif tid in DB_ACTIVE_TASKS:
            DB_ACTIVE_TASKS.pop(tid, None)
            _RECENTLY_FINISHED_TASKS[tid] = time.time()
            await _delete_task_from_db(tid)
            await event.answer("🛑 Cleared database task entry.", alert=False)
        else:
            await event.answer("ℹ️ Task already finished or cancelled.")

    elif data == "resume_last":
        info = LAST_TASK_INFO.get(user_id)
        if info:
            is_queued, pos, job = await enqueue_download_task(
                event,
                info['url'],
                info['range'],
                info['dest'],
                selected_videos=info.get('selected_videos'),
                topic_id=info.get('topic_id'),
            )
            if is_queued:
                await event.answer(f"🕒 Queued at #{pos}")
                q_text, q_btns = _format_queued_reply(job, pos)
                await event.respond(q_text, parse_mode='html', buttons=q_btns)
            else:
                await event.answer("⏯ Resuming last task...")
                await event.respond(f"⏯ <b>Resuming Last Task...</b>\n🔗 Source: {_esc(info['url'])}", parse_mode='html')
        else:
            await event.answer("❌ No previous task found.")

    elif data.startswith("queue_view:"):
        try:
            page = int(data.split(":", 1)[1])
        except ValueError:
            page = 0
        await _refresh_queue_from_db()
        text, buttons = _build_queue_view(page)
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer()

    elif data.startswith("q_item:"):
        qid = data.split(":", 1)[1]
        await _refresh_queue_from_db()
        text, buttons = _build_queue_item_view(qid)
        if text is None:
            await event.answer("⚠️ Queued task already started or removed.", alert=True)
            q_text, q_btns = _build_queue_view(0)
            await _edit_callback_msg(event, q_text, buttons=q_btns)
            return
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer()

    elif data.startswith(("q_up:", "q_down:", "q_top:")):
        op, qid = data.split(":", 1)
        await _refresh_queue_from_db()
        idx, job = _find_queued_job(qid)
        if job is None:
            await event.answer("⚠️ Queued task already started or removed.", alert=True)
            q_text, q_btns = _build_queue_view(0)
            await _edit_callback_msg(event, q_text, buttons=q_btns)
            return
        if op == "q_up":
            if idx > 0:
                TASK_QUEUE[idx - 1], TASK_QUEUE[idx] = TASK_QUEUE[idx], TASK_QUEUE[idx - 1]
                msg = f"⬆️ Moved to #{idx}"
            else:
                msg = "Already first in queue"
        elif op == "q_down":
            if idx < len(TASK_QUEUE) - 1:
                TASK_QUEUE[idx], TASK_QUEUE[idx + 1] = TASK_QUEUE[idx + 1], TASK_QUEUE[idx]
                msg = f"⬇️ Moved to #{idx + 2}"
            else:
                msg = "Already last in queue"
        else:
            if idx > 0:
                TASK_QUEUE.insert(0, TASK_QUEUE.pop(idx))
                msg = "⏫ Moved to front (#1 next)"
            else:
                msg = "Already #1 next in queue"
        await _sync_queue_order_to_db()
        text, buttons = _build_queue_item_view(qid)
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer(msg)

    elif data.startswith("q_range:"):
        qid = data.split(":", 1)[1]
        await _refresh_queue_from_db()
        idx, job = _find_queued_job(qid)
        if job is None:
            await event.answer("⚠️ Queued task already started or removed.", alert=True)
            return
        USER_STATES[user_id] = {'state': 'WAITING_QUEUE_RANGE', 'queue_id': qid}
        await event.respond(
            f"📄 <b>Edit Page Range for Queued Task #{idx + 1}</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Current: {_format_job_items(job)}\n"
            "Send a new page range (e.g. <code>1-3</code> or <code>5</code>) or type <code>all</code>.",
            parse_mode='html',
            buttons=[Button.inline("❌ Cancel", b"cancel_flow")]
        )
        await event.answer()

    elif data.startswith("q_url:"):
        qid = data.split(":", 1)[1]
        await _refresh_queue_from_db()
        idx, job = _find_queued_job(qid)
        if job is None:
            await event.answer("⚠️ Queued task already started or removed.", alert=True)
            return
        USER_STATES[user_id] = {'state': 'WAITING_QUEUE_URL', 'queue_id': qid}
        await event.respond(
            f"🔗 <b>Edit URL for Queued Task #{idx + 1}</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Current: <code>{_esc(job.get('url', ''))}</code>\n"
            "Send the updated URL to replace it.",
            parse_mode='html',
            buttons=[Button.inline("❌ Cancel", b"cancel_flow")]
        )
        await event.answer()

    elif data.startswith("q_del:"):
        qid = data.split(":", 1)[1]
        await _refresh_queue_from_db()
        idx, job = _find_queued_job(qid)
        if job is None:
            await event.answer("⚠️ Queued task already started or removed.", alert=True)
        else:
            _RECENTLY_FINISHED_TASKS[qid] = time.time()
            TASK_QUEUE.pop(idx)
            await _delete_task_from_db(qid)
            await _sync_queue_order_to_db()
            await event.answer("🗑️ Removed from queue")
        q_text, q_btns = _build_queue_view(0)
        await _edit_callback_msg(event, q_text, buttons=q_btns)

    elif data == "q_clear":
        for j in TASK_QUEUE:
            if j.get("queue_id"):
                _RECENTLY_FINISHED_TASKS[j["queue_id"]] = time.time()
        cleared = len(TASK_QUEUE)
        TASK_QUEUE.clear()
        await _clear_queued_jobs_in_db()
        await event.answer(f"🧹 Cleared {cleared} queued task(s)")
        q_text, q_btns = _build_queue_view(0)
        await _edit_callback_msg(event, q_text, buttons=q_btns)

    elif data == "sel_all_items":
        if user_id not in USER_STATES or 'videos' not in USER_STATES[user_id]:
            await event.answer("ℹ️ Session expired. Please resend the link.", alert=True)
            return
        videos = USER_STATES[user_id]['videos']
        USER_STATES[user_id]['selected'] = set(range(len(videos)))
        text, buttons = render_album_browser(user_id)
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer(f"✅ Selected all {len(videos)} files!", alert=False)

    elif data == "crawl_album":
        if user_id not in USER_STATES:
            await event.answer("ℹ️ Session expired. Please send the link again.", alert=True)
            return
        if USER_STATES[user_id].get('_crawling'):
            await event.answer("⏳ Already crawling, please wait...")
            return

        url = USER_STATES[user_id].get('url', '')
        USER_STATES[user_id]['_crawling'] = True
        await event.answer("⏳ Crawling...")
        await _edit_callback_msg(
            event,
            "⏳ <b>Crawling Album Files...</b>\nScanning source and extracting file list, please wait...",
        )

        try:
            domain, service, cur_id, post_id = parse_media_url(url)
            posts = await fetch_all_posts(domain, service, cur_id, page_range=None, post_id=post_id)
            if not posts:
                await _edit_callback_msg(event, "❌ <b>No posts or items found in this album.</b>", buttons=[[Button.inline("❌ Close", b"cancel_flow")]])
                return

            videos = extract_video_urls(domain, posts)
            if not videos:
                await _edit_callback_msg(event, "⚠️ <b>No downloadable videos found in this album.</b>", buttons=[[Button.inline("❌ Close", b"cancel_flow")]])
                return

            USER_STATES[user_id]['videos'] = videos
            USER_STATES[user_id]['selected'] = set()
            USER_STATES[user_id]['browser_page'] = 0

            text, buttons = render_album_browser(user_id)
            await _edit_callback_msg(event, text, buttons=buttons)
        except Exception as e:
            logger.error(f"Error crawling album: {e}")
            await _edit_callback_msg(event, f"❌ <b>Error crawling album:</b> {_esc(e)}", buttons=[[Button.inline("❌ Close", b"cancel_flow")]])
        finally:
            if user_id in USER_STATES:
                USER_STATES[user_id].pop('_crawling', None)

    elif data.startswith("sel_tog:"):
        if user_id not in USER_STATES or 'videos' not in USER_STATES[user_id]:
            await event.answer("ℹ️ Session expired. Please resend the link.", alert=True)
            return
        try:
            idx = int(data.split(":", 1)[1])
        except ValueError:
            await event.answer("Invalid item.", alert=True)
            return
        videos = USER_STATES[user_id]['videos']
        if idx < 0 or idx >= len(videos):
            await event.answer("Item out of range.", alert=True)
            return
        selected = USER_STATES[user_id].setdefault('selected', set())
        if idx in selected:
            selected.remove(idx)
        else:
            selected.add(idx)
        text, buttons = render_album_browser(user_id)
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer()

    elif data.startswith("sel_pg:"):
        if user_id not in USER_STATES or 'videos' not in USER_STATES[user_id]:
            await event.answer("ℹ️ Session expired.", alert=True)
            return
        try:
            pg = int(data.split(":", 1)[1])
        except ValueError:
            await event.answer()
            return
        USER_STATES[user_id]['browser_page'] = pg
        text, buttons = render_album_browser(user_id)
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer()

    elif data.startswith("sel_all_pg:"):
        if user_id not in USER_STATES or 'videos' not in USER_STATES[user_id]:
            await event.answer("ℹ️ Session expired.", alert=True)
            return
        try:
            pg = int(data.split(":", 1)[1])
        except ValueError:
            await event.answer()
            return
        page_size = 5
        videos = USER_STATES[user_id]['videos']
        selected = USER_STATES[user_id].setdefault('selected', set())
        start = max(0, pg) * page_size
        end = min(len(videos), start + page_size)
        for i in range(start, end):
            selected.add(i)
        text, buttons = render_album_browser(user_id)
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer(f"Selected {max(0, end - start)} items.")

    elif data == "sel_clear":
        if user_id not in USER_STATES or 'videos' not in USER_STATES[user_id]:
            await event.answer("ℹ️ Session expired.", alert=True)
            return
        USER_STATES[user_id]['selected'] = set()
        text, buttons = render_album_browser(user_id)
        await _edit_callback_msg(event, text, buttons=buttons)
        await event.answer("Selection cleared.")

    elif data == "sel_confirm":
        if user_id not in USER_STATES or 'videos' not in USER_STATES[user_id]:
            await event.answer("ℹ️ Session expired.", alert=True)
            return
        selected = USER_STATES[user_id].get('selected', set())
        if not selected:
            await event.answer("⚠️ Please select at least one file first.", alert=True)
            return
        videos = USER_STATES[user_id]['videos']
        chosen = [videos[i] for i in sorted(selected) if 0 <= i < len(videos)]
        USER_STATES[user_id]['selected_videos'] = chosen
        USER_STATES[user_id]['range'] = None
        await ask_destination(event, user_id)
        await event.answer()

    elif data == "sel_all_download":
        if user_id not in USER_STATES or 'videos' not in USER_STATES[user_id]:
            await event.answer("ℹ️ Session expired.", alert=True)
            return
        USER_STATES[user_id]['selected_videos'] = USER_STATES[user_id]['videos']
        USER_STATES[user_id]['range'] = None
        await ask_destination(event, user_id)
        await event.answer()

    elif data == "noop":
        await event.answer()

    elif data == "quick_download_confirm":
        if user_id in USER_STATES:
            await handle_dest_selected(event, user_id, STORAGE_CHANNEL_ID)
        else:
            await event.answer("Session expired, please paste the link again.", alert=True)

    elif data == "quick_choose_dest":
        if user_id in USER_STATES:
            await ask_destination(event, user_id)
            await event.answer()
        else:
            await event.answer("Session expired, please paste the link again.", alert=True)

    elif data == "quick_dest_topic":
        if user_id in USER_STATES:
            await show_topic_options(event, user_id, STORAGE_CHANNEL_ID)
        else:
            await event.answer("Session expired, please paste the link again.", alert=True)

    elif data.startswith("dest_pick:"):
        if user_id not in USER_STATES:
            await event.answer("Session expired.", alert=True)
            return
        try:
            cid = int(data.split(":", 1)[1])
        except ValueError:
            await event.answer("Invalid channel.", alert=True)
            return
        await handle_dest_selected(event, user_id, cid)
        await event.answer()

    elif data.startswith("dest_topic_pick:"):
        if user_id not in USER_STATES:
            await event.answer("Session expired.", alert=True)
            return
        try:
            cid = int(data.split(":", 1)[1])
        except ValueError:
            await event.answer("Invalid channel.", alert=True)
            return
        await show_topic_options(event, user_id, cid)
        await event.answer()

    elif data in ("range_all", "range_custom", "dest_default", "dest_default_topic", "dest_custom"):
        if user_id not in USER_STATES:
            await event.answer("ℹ️ Session expired. Start again.", alert=True)
            return

        if data == "range_all":
            USER_STATES[user_id]['range'] = None
            await ask_destination(event, user_id)
            await event.answer()

        elif data == "range_custom":
            USER_STATES[user_id]['state'] = 'WAITING_RANGE_INPUT'
            await event.respond("🔢 Please send the page range (e.g., <code>1-3</code> or <code>1</code>).", parse_mode='html', buttons=[Button.inline("❌ Cancel", b"cancel_flow")])
            await event.answer()

        elif data == "dest_default":
            await handle_dest_selected(event, user_id, STORAGE_CHANNEL_ID)
            await event.answer()

        elif data == "dest_default_topic":
            await show_topic_options(event, user_id, STORAGE_CHANNEL_ID)
            await event.answer()

        elif data == "dest_custom":
            USER_STATES[user_id]['state'] = 'WAITING_DEST_INPUT'
            await event.respond("🆔 Please send the numeric Channel ID (e.g., <code>-100123456789</code>).", parse_mode='html', buttons=[Button.inline("❌ Cancel", b"cancel_flow")])
            await event.answer()

    elif data == "topic_create":
        if user_id not in USER_STATES:
            await event.answer("Session expired. Please start again.", alert=True)
            return
        USER_STATES[user_id]['state'] = 'WAITING_TOPIC_TITLE'
        prompt_text = (
            "✏️ <b>Enter New Topic Title:</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Please send the title/name for the new forum topic in your group.\n\n"
            "💡 <i>Example:</i> <code>Serena Sterling Collection</code> or <code>Bunkr - Vacation</code>\n"
            "The bot will create the topic in your group and upload into it."
        )
        await event.respond(prompt_text, parse_mode='html', buttons=[[Button.inline("❌ Cancel", b"cancel_flow")]])
        await event.answer()

    elif data.startswith("topic_existing"):
        if user_id not in USER_STATES:
            await event.answer("Session expired. Please start again.", alert=True)
            return
        dest_id = USER_STATES[user_id].get('dest', STORAGE_CHANNEL_ID)
        page_num = 0
        try:
            parts = data.split("_")
            if len(parts) >= 3:
                page_num = max(0, int(parts[2]))
        except Exception:
            page_num = 0

        topics = await get_forum_topics_list(dest_id, limit=50)
        if not topics:
            await event.edit(
                "⚠️ <b>No Topics Found in this Group</b>\n"
                "━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"No saved topics yet for group <code>{dest_id}</code>.\n\n"
                "• Tap <b>🔄 Sync from Telegram</b> to scan the group for all topics.\n"
                "• Tap <b>➕ Create New Topic</b> to have the bot create one.\n"
                "• Tap <b>🔢 Enter Topic ID</b> to enter an existing topic ID.\n"
                "• Or run <code>/addtopic &lt;id&gt; &lt;name&gt;</code>.",
                parse_mode='html',
                buttons=[
                    [Button.inline("🔄 Sync from Telegram", f"topics_picker_sync:{dest_id}".encode())],
                    [Button.inline("➕ Create New Topic", b"topic_create")],
                    [Button.inline("🔢 Enter Topic ID Manually", b"topic_manual")],
                    [Button.inline("💬 General / Main Chat", b"topic_general")],
                    [Button.inline("🔙 Back", f"dest_topic_pick:{dest_id}".encode())]
                ]
            )
            await event.answer()
            return

        text, buttons = _build_topic_picker_view(dest_id, topics, page_num=page_num)
        await event.edit(text, parse_mode='html', buttons=buttons)
        await event.answer()

    elif data.startswith("top_pick:"):
        if user_id not in USER_STATES:
            await event.answer("Session expired. Please start again.", alert=True)
            return
        parts = data.split(":", 2)
        try:
            topic_id = int(parts[1])
        except (IndexError, ValueError):
            await event.answer("Invalid topic.", alert=True)
            return
        dest_id = USER_STATES[user_id].get('dest', STORAGE_CHANNEL_ID)
        stored_title = await get_forum_topic_title(dest_id, topic_id)
        topic_title = stored_title if stored_title != f"Topic #{topic_id}" else (parts[2] if len(parts) > 2 else stored_title)
        USER_STATES[user_id]['topic_id'] = topic_id
        USER_STATES[user_id]['topic_title'] = topic_title
        await event.edit(f"✅ Selected Topic: <b>{_esc(topic_title)}</b> (ID: <code>{topic_id}</code>).\nStarting upload...", parse_mode='html')
        await start_confirmed_download(event, user_id)
        await event.answer()

    elif data == "topic_manual":
        if user_id not in USER_STATES:
            await event.answer("Session expired. Please start again.", alert=True)
            return
        USER_STATES[user_id]['state'] = 'WAITING_TOPIC_ID'
        await event.respond(
            "🔢 <b>Enter Numeric Topic ID:</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Send the numeric Topic ID (Thread ID) to upload into (e.g. <code>2</code> or <code>12345</code>).\n\n"
            "💡 <i>Tip: Copy link to any message inside that topic. The number after the group ID is the topic ID.</i>",
            parse_mode='html',
            buttons=[[Button.inline("❌ Cancel", b"cancel_flow")]]
        )
        await event.answer()

    elif data == "topic_general":
        if user_id not in USER_STATES:
            await event.answer("Session expired. Please start again.", alert=True)
            return
        USER_STATES[user_id]['topic_id'] = None
        USER_STATES[user_id]['topic_title'] = "General / Main"
        await event.edit("💬 Selected <b>General / Main Chat</b>. Starting...", parse_mode='html')
        await start_confirmed_download(event, user_id)
        await event.answer()


@client.on(events.NewMessage(incoming=True))
async def message_handler(event):
    if getattr(event, "out", False) or (BOT_USER_ID is not None and event.sender_id == BOT_USER_ID):
        return
    text = (event.text or "").strip()
    if not text or text.startswith('/'):
        return  # Ignore empty or command messages here

    user_id = event.sender_id
    is_url = text.startswith('http://') or text.startswith('https://')
    if getattr(event, "is_group", False) and user_id not in USER_STATES and not is_url:
        return

    if not await check_admin_or_notify(event):
        return

    if user_id in USER_STATES:
        state = USER_STATES[user_id].get('state')
        if (
            is_url
            and state not in ('WAITING_URL', 'WAITING_QUEUE_URL', 'WAITING_TOPIC_TITLE')
            and parse_media_url(text)[0]
        ):
            USER_STATES.pop(user_id, None)

    if user_id in USER_STATES:
        state = USER_STATES[user_id].get('state')

        if state == 'WAITING_URL':
            if text.startswith('http'):
                USER_STATES[user_id]['url'] = text
                domain, service, cur_id, post_id = parse_media_url(text)
                if post_id:
                    # Single item detected, skip range prompt
                    USER_STATES[user_id]['range'] = None
                    await ask_destination(event, user_id)
                else:
                    USER_STATES[user_id]['state'] = 'WAITING_RANGE'
                    await event.respond(
                        "📑 <b>Step 2: Choose Download Mode</b>\n"
                        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
                        "Do you want to browse and pick files, download all, or specify a page range?",
                        parse_mode='html',
                        buttons=[
                            [Button.inline("📋 Browse & Select Files", b"crawl_album")],
                            [Button.inline("📄 All Pages / Videos", b"range_all")],
                            [Button.inline("🔢 Custom Range", b"range_custom")],
                            [Button.inline("❌ Cancel", b"cancel_flow")]
                        ]
                    )
            else:
                await event.respond("❌ <b>Invalid URL.</b>\nPlease send a valid link starting with <code>http</code>.", parse_mode='html')

        elif state == 'WAITING_RANGE_INPUT':
            if not parse_page_range(text):
                await event.respond("❌ <b>Invalid Range.</b>\nPlease send a page or range (e.g., <code>1-3</code> or <code>1</code>).", parse_mode='html')
                return
            USER_STATES[user_id]['range'] = text
            await ask_destination(event, user_id)

        elif state == 'WAITING_DEST_INPUT':
            try:
                channel_id = int(text)
                await handle_dest_selected(event, user_id, channel_id)
            except ValueError:
                await event.respond("❌ <b>Invalid ID.</b>\nPlease send a numeric Channel ID.", parse_mode='html')

        elif state == 'WAITING_TOPIC_TITLE':
            topic_title = text.strip()
            dest_id = USER_STATES[user_id].get('dest', STORAGE_CHANNEL_ID)
            status_m = await event.respond(f"⏳ Creating topic <b>{_esc(topic_title)}</b> in group...", parse_mode='html')
            try:
                topic_id = await create_forum_topic_helper(dest_id, topic_title)
                if topic_id:
                    await status_m.edit(f"✅ Created topic <b>{_esc(topic_title)}</b> (ID: <code>{topic_id}</code>)!")
                    USER_STATES[user_id]['topic_id'] = topic_id
                    USER_STATES[user_id]['topic_title'] = topic_title
                    await start_confirmed_download(event, user_id)
                else:
                    await status_m.edit(
                        "⚠️ Failed to obtain topic ID.\n"
                        "Please verify bot has 'Manage Topics' admin permission in the group.",
                        buttons=[
                            [Button.inline("➕ Try Again", b"topic_create")],
                            [Button.inline("📑 Choose Existing Topic", b"topic_existing_0")],
                            [Button.inline("💬 General / Main Chat", b"topic_general")],
                            [Button.inline("❌ Cancel", b"cancel_flow")]
                        ]
                    )
            except Exception as e:
                logger.error(f"Error creating topic: {e}")
                await status_m.edit(
                    f"❌ <b>Error creating topic:</b> <code>{_esc(e)}</code>\n\n"
                    "<i>Make sure the bot has Admin rights with 'Manage Topics' enabled in the group.</i>",
                    parse_mode='html',
                    buttons=[
                        [Button.inline("➕ Try Again", b"topic_create")],
                        [Button.inline("📑 Choose Existing Topic", b"topic_existing_0")],
                        [Button.inline("💬 General / Main Chat", b"topic_general")],
                        [Button.inline("❌ Cancel", b"cancel_flow")]
                    ]
                )

        elif state == 'WAITING_TOPIC_ID':
            try:
                raw_parts = text.strip().split(maxsplit=1)
                topic_id = int(raw_parts[0])
                dest_id = USER_STATES[user_id].get('dest', STORAGE_CHANNEL_ID)
                if len(raw_parts) > 1 and raw_parts[1].strip():
                    topic_title = raw_parts[1].strip()
                    await save_forum_topic(dest_id, topic_id, topic_title)
                else:
                    topic_title = await get_forum_topic_title(dest_id, topic_id)
                    await save_forum_topic(dest_id, topic_id, topic_title, overwrite=False)
                USER_STATES[user_id]['topic_id'] = topic_id
                USER_STATES[user_id]['topic_title'] = topic_title
                await event.respond(f"✅ Selected Topic: <b>{_esc(topic_title)}</b> (ID: <code>{topic_id}</code>).\nStarting upload...", parse_mode='html')
                await start_confirmed_download(event, user_id)
            except ValueError:
                await event.respond("❌ <b>Invalid ID.</b>\nPlease send a valid numeric Topic ID (e.g. <code>8</code> or <code>8 My Topic</code>).", parse_mode='html')

        elif state == 'WAITING_QUEUE_RANGE':
            qid = USER_STATES[user_id].get('queue_id')
            await _refresh_queue_from_db()
            idx, job = _find_queued_job(qid)
            if job is None:
                USER_STATES.pop(user_id, None)
                await event.respond("⚠️ <b>Queued task already started or was removed.</b>", parse_mode='html')
                return
            if text.strip().lower() == 'all':
                job['page_range'] = None
                job['selected_videos'] = None
            elif parse_page_range(text):
                job['page_range'] = text.strip()
                job['selected_videos'] = None
            else:
                await event.respond("❌ <b>Invalid Range.</b>\nPlease send a page or range (e.g., <code>1-3</code> or <code>1</code>), or type <code>all</code>.", parse_mode='html')
                return
            await _persist_queued_job_to_db(job, idx + 1)
            USER_STATES.pop(user_id, None)
            q_text, q_btns = _build_queue_item_view(qid)
            if q_text is None:
                await event.respond("⚠️ <b>Queued task already started or was removed.</b>", parse_mode='html')
                return
            await event.respond(f"✅ <b>Updated Queue Pages!</b>\n\n{q_text}", parse_mode='html', buttons=q_btns)

        elif state == 'WAITING_QUEUE_URL':
            qid = USER_STATES[user_id].get('queue_id')
            await _refresh_queue_from_db()
            idx, job = _find_queued_job(qid)
            if job is None:
                USER_STATES.pop(user_id, None)
                await event.respond("⚠️ <b>Queued task already started or was removed.</b>", parse_mode='html')
                return
            if not is_url or not parse_media_url(text)[0]:
                await event.respond("❌ <b>Invalid URL.</b>\nPlease send a valid link starting with <code>http</code>.", parse_mode='html')
                return
            job['url'] = text.strip()
            job['selected_videos'] = None
            await _persist_queued_job_to_db(job, idx + 1)
            USER_STATES.pop(user_id, None)
            q_text, q_btns = _build_queue_item_view(qid)
            if q_text is None:
                await event.respond("⚠️ <b>Queued task already started or was removed.</b>", parse_mode='html')
                return
            await event.respond(f"✅ <b>Updated Queue URL!</b>\n\n{q_text}", parse_mode='html', buttons=q_btns)
    else:
        # Direct URL pasting support without pressing buttons first
        if is_url:
            domain, service, cur_id, post_id = parse_media_url(text)
            if domain:
                if post_id:
                    # Single video / file
                    USER_STATES[user_id] = {
                        'url': text,
                        'range': None,
                        'dest': STORAGE_CHANNEL_ID
                    }
                    if len(STORAGE_CHANNELS) > 1:
                        buttons = [
                            [Button.inline("🚀 Quick Download (Default)", b"quick_download_confirm")],
                            [Button.inline("📍 Select Destination / Topic", b"quick_choose_dest")],
                            [Button.inline("❌ Cancel", b"cancel_flow")]
                        ]
                    else:
                        buttons = [
                            [Button.inline("🚀 Download Now", b"quick_download_confirm")],
                            [Button.inline("🧵 Topic Options", b"quick_dest_topic")],
                            [Button.inline("📍 Custom Channel", b"dest_custom")],
                            [Button.inline("❌ Cancel", b"cancel_flow")]
                        ]
                    await event.respond(
                        f"🎬 <b>Single Media Detected!</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"• <b>Platform:</b> {_esc(service.capitalize())}\n"
                        f"• <b>ID:</b> <code>{_esc(cur_id)}</code>\n"
                        f"• <b>Destination:</b> Storage Channel\n\n"
                        f"Start download & upload to Telegram?",
                        parse_mode='html',
                        buttons=buttons
                    )
                else:
                    # Album or creator profile
                    USER_STATES[user_id] = {'url': text, 'state': 'WAITING_RANGE'}
                    await event.respond(
                        f"📁 <b>{_esc(service.capitalize())} Album/Profile Detected!</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"• <b>Source:</b> <code>{_esc(text[:60])}...</code>\n\n"
                        f"Do you want to browse files, download all, or specify a page range?",
                        parse_mode='html',
                        buttons=[
                            [Button.inline("📋 Browse & Select Files", b"crawl_album")],
                            [Button.inline("📄 All Pages / Videos", b"range_all")],
                            [Button.inline("🔢 Custom Range", b"range_custom")],
                            [Button.inline("❌ Cancel", b"cancel_flow")]
                        ]
                    )
            else:
                await event.respond(
                    "❌ <b>Unsupported URL format.</b>\n"
                    "Supported formats:\n"
                    "• <code>https://xmoviesforyou.com/page/7</code>\n"
                    "• <code>https://xmoviesforyou.com/devilsfilm-serena-sterling-deepthroat-diagnosis</code>\n"
                    "• <code>https://uxseries.co/actress/bharti-jha/</code>\n"
                    "• <code>https://hdmaal.movie/model/bharti-jha/</code>\n"
                    "• <code>https://hdmaal.movie/jaan-bujh-kar-s2-episode-5/</code>\n"
                    "• <code>https://uxseries.co/series/shatir/</code>\n"
                    "• <code>https://uxseries.co/episode/shatir-episode-1/</code>\n"
                    "• <code>https://viralchut.com/video-slug/</code>\n"
                    "• <code>https://viralchut.com/category/name/</code>\n"
                    "• <code>https://bunkr.cr/a/album_id</code>\n"
                    "• <code>https://bunkr.cr/v/video_id</code>\n"
                    "• <code>https://coomer.st/onlyfans/user/...</code>",
                    parse_mode='html'
                )


async def ask_destination(event, user_id):
    USER_STATES[user_id]['state'] = 'WAITING_CHANNEL'
    buttons = []
    if len(STORAGE_CHANNELS) <= 1:
        buttons.append([Button.inline("📌 Default Group/Channel", b"dest_default")])
        buttons.append([Button.inline("🧵 Topic in Default Group", b"dest_default_topic")])
    else:
        for idx, cid in enumerate(STORAGE_CHANNELS):
            name = await get_chat_title_cached(cid)
            is_forum = await is_forum_chat(cid)
            label = f"📌 {name[:20]}" if name else f"📌 Channel {idx+1}"
            row = [Button.inline(label, f"dest_pick:{cid}".encode())]
            if is_forum:
                row.append(Button.inline("🧵 Topics", f"dest_topic_pick:{cid}".encode()))
            buttons.append(row)

    buttons.append([Button.inline("🆔 Custom Channel ID", b"dest_custom")])
    buttons.append([Button.inline("❌ Cancel", b"cancel_flow")])

    desc_text = "Where should I upload the videos?\n"
    if len(STORAGE_CHANNELS) > 1:
        desc_text += "• <b>Configured Channels:</b> Select one from the buttons below\n"
    else:
        desc_text += "• <b>Default:</b> Auto-detects if group has topics\n• <b>Topic:</b> Create or choose topic in default group\n"
    desc_text += "• <b>Custom:</b> Enter another channel or group ID"

    await event.respond(
        "📍 <b>Step 3: Choose Destination</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n" + desc_text,
        parse_mode='html',
        buttons=buttons
    )


async def start_confirmed_download(event, user_id):
    info = USER_STATES.pop(user_id, None)
    if not info:
        return
    url = info['url']
    page_range = info.get('range')
    dest = info.get('dest', STORAGE_CHANNEL_ID)
    selected_videos = info.get('selected_videos')
    topic_id = info.get('topic_id')
    topic_title = info.get('topic_title')

    is_queued, pos, job = await enqueue_download_task(
        event,
        url,
        page_range,
        dest,
        selected_videos=selected_videos,
        topic_id=topic_id,
        topic_title=topic_title,
    )
    if is_queued:
        q_text, q_btns = _format_queued_reply(job, pos)
        await event.respond(q_text, parse_mode='html', buttons=q_btns)
        return

    topic_info = f"\n🧵 <b>Topic:</b> {_esc(topic_title)} (<code>{topic_id}</code>)" if topic_id else ""
    if selected_videos:
        await event.respond(
            f"✅ <b>Starting Download!</b>\n\n"
            f"🔗 <b>Source:</b> {_esc(url)}\n"
            f"📦 <b>Selected Files:</b> {len(selected_videos)} items\n"
            f"📍 <b>Destination:</b> <code>{dest}</code>{topic_info}",
            parse_mode='html'
        )
    else:
        await event.respond(
            f"✅ <b>Starting Download!</b>\n\n"
            f"🔗 <b>Source:</b> {_esc(url)}\n"
            f"📄 <b>Range:</b> {_esc(page_range or 'All')}\n"
            f"📍 <b>Destination:</b> <code>{dest}</code>{topic_info}",
            parse_mode='html'
        )


async def _dispatch_url_command(event, url: str | None, page_range: str | None, usage_text: str):
    if not await check_admin_or_notify(event):
        return
    if not url:
        await event.respond(usage_text, parse_mode='html')
        return
    dest_id, topic_id = _extract_target_and_topic(event)
    is_queued, pos, job = await enqueue_download_task(
        event, url, page_range, dest_id, topic_id=topic_id
    )
    if is_queued:
        q_text, q_btns = _format_queued_reply(job, pos)
        await event.respond(q_text, parse_mode='html', buttons=q_btns)


@client.on(events.NewMessage(incoming=True, pattern=r"^/download(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def download_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "📥 <b>How to Download:</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Simply <b>paste any link</b> directly into this chat, or use:\n\n"
        "• <code>/download &lt;url&gt;</code> - Download all items\n"
        "• <code>/download &lt;url&gt; &lt;pages&gt;</code> - Download specific pages (e.g. <code>1-3</code>)\n"
        "• <code>/crawl &lt;url&gt;</code> - Crawl & select videos from any webpage\n\n"
        "<b>Supported Platforms:</b>\n"
        "• <b>Universal Web:</b> Any website, tube, blog, gallery, or direct media\n"
        "• <b>Viralchut:</b> Single videos, Categories, Tags, Search\n"
        "• <b>Bunkr:</b> Albums (<code>/a/</code>) & Videos (<code>/v/</code>, <code>/f/</code>)\n"
        "• <b>Coomer / Kemono:</b> Creator profiles & single posts",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/gofile(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def gofile_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "📦 <b>Gofile Scraper</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Scrape public Gofile folders &amp; videos (including multi-page folders) via Scrapling!\n\n"
        "<b>Usage:</b>\n"
        "• <code>/gofile https://gofile.io/d/KV9cYA</code>\n"
        "• <code>/gofile https://gofile.io/d/KV9cYA 1-2</code>\n\n"
        "Or simply paste any Gofile link directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/pornhub(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def pornhub_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "🔥 <b>PornHub Scraper</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Scrape Models, Pornstars, Channels, Playlists & Videos from PornHub!\n\n"
        "<b>Usage:</b>\n"
        "• <code>/pornhub https://www.pornhub.org/model/sweetfantassy</code>\n"
        "• <code>/pornhub https://www.pornhub.org/model/sweetfantassy 1-2</code>\n"
        "• <code>/pornhub https://www.pornhub.org/view_video.php?viewkey=ph...</code>\n"
        "• <code>/pornhub https://www.pornhub.com/pornstar/name</code>\n\n"
        "Or simply paste any PornHub link directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/hqporner(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def hqporner_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "🎬 <b>HQPorner Scraper</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Scrape Search, Categories, Actresses, Top &amp; Single Videos from HQPorner (with direct 1080p/720p RAM streaming)!\n\n"
        "<b>Usage:</b>\n"
        "• <code>/hqporner https://hqporner.com/?q=digital+playground</code>\n"
        "• <code>/hqporner https://hqporner.com/?q=digital+playground 1-2</code>\n"
        "• <code>/hqporner https://hqporner.com/hdporn/99585-Captain_America_a_XXX_parody.html</code>\n\n"
        "Or simply paste any HQPorner link directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/beeg(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def beeg_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "🔞 <b>Beeg Scraper</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Scrape Creators, Tags, Homepage &amp; Single Videos from Beeg!\n\n"
        "<b>Usage:</b>\n"
        "• <code>/beeg https://beeg.com/AnnyWalker</code>\n"
        "• <code>/beeg https://beeg.com/AnnyWalker 1-2</code>\n"
        "• <code>/beeg https://beeg.com/-0607475819055914</code>\n\n"
        "Or simply paste any Beeg link directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/pimpbunny(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def pimpbunny_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "🐰 <b>PimpBunny Scraper</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Usage:\n"
        "• <code>/pimpbunny https://pimpbunny.com/videos/video-slug/</code>\n"
        "• <code>/pimpbunny https://pimpbunny.com/onlyfans-creators/model-slug/</code>\n"
        "• <code>/pimpbunny https://pimpbunny.com/categories/bbc/</code>\n"
        "• <code>/pimpbunny https://pimpbunny.com/ 1-3</code>\n\n"
        "Or simply paste any PimpBunny link directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/uxseries(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def uxseries_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "✨ <b>UXSeries Scraper</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Scrape HD Web Series, Actresses, Episodes & Platforms from UXSeries!\n\n"
        "<b>Usage:</b>\n"
        "• <code>/uxseries https://uxseries.co/actress/bharti-jha/</code>\n"
        "• <code>/uxseries https://uxseries.co/actress/bharti-jha/ 1-2</code>\n"
        "• <code>/uxseries https://uxseries.co/series/shatir/</code>\n"
        "• <code>/uxseries https://uxseries.co/episode/shatir-episode-1/</code>\n"
        "• <code>/uxseries https://uxseries.co/platform/ullu/</code>\n\n"
        "Or simply paste any UXSeries link directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/hdmaal(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def hdmaal_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "🎬 <b>HDMaal Scraper</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Scrape 18+ Web Series, Models, Episodes & OTTs from HDMaal!\n\n"
        "<b>Usage:</b>\n"
        "• <code>/hdmaal https://hdmaal.movie/model/bharti-jha/</code>\n"
        "• <code>/hdmaal https://hdmaal.movie/model/bharti-jha/ 1-2</code>\n"
        "• <code>/hdmaal https://hdmaal.movie/jaan-bujh-kar-s2-episode-5/</code>\n"
        "• <code>/hdmaal https://hdmaal.movie/ott/voovi/</code>\n\n"
        "Or simply paste any HDMaal link directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/xmovies(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def xmovies_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "🎬 <b>XMoviesForYou Scraper</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Scrape HD Videos, Studios, Pornstars, Categories & Playlists from XMoviesForYou!\n\n"
        "<b>Usage:</b>\n"
        "• <code>/xmovies https://xmoviesforyou.com/page/7</code>\n"
        "• <code>/xmovies https://xmoviesforyou.com/page/7 7-8</code>\n"
        "• <code>/xmovies https://xmoviesforyou.com/devilsfilm-serena-sterling-deepthroat-diagnosis</code>\n"
        "• <code>/xmovies https://xmoviesforyou.com/studio/devilsfilm</code>\n"
        "• <code>/xmovies https://xmoviesforyou.com/pornstar/serena-sterling</code>\n\n"
        "Or simply paste any XMoviesForYou link directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/crawl(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def crawl_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    url = event.pattern_match.group(1)
    page_range = event.pattern_match.group(2)
    if not url:
        await event.respond(
            "🕷️ <b>Universal Web Video Crawler</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Crawl and scrape video links from <b>any</b> website, gallery, blog, tube, or profile!\n\n"
            "<b>Usage:</b>\n"
            "• <code>/crawl https://example.com/gallery/</code>\n"
            "• <code>/crawl https://example.com/videos/ 1-3</code>\n\n"
            "Or simply paste any URL directly into this chat!",
            parse_mode='html'
        )
        return

    user_id = event.sender_id
    dest_id, topic_id = _extract_target_and_topic(event)
    USER_STATES[user_id] = {
        'url': url,
        'range': page_range,
        'dest': dest_id,
        'topic_id': topic_id,
    }
    status_m = await event.respond("⏳ <b>Crawling Webpage for Videos...</b>\nScanning source and extracting file list, please wait...", parse_mode='html')
    try:
        domain, service, cur_id, post_id = parse_media_url(url)
        pr = parse_page_range(page_range) if page_range else None
        posts = await fetch_all_posts(domain, service, cur_id, page_range=pr, post_id=post_id)
        if not posts:
            await status_m.edit("❌ <b>No videos found on this webpage.</b>", parse_mode='html')
            return
        videos = extract_video_urls(domain, posts)
        if not videos:
            await status_m.edit("⚠️ <b>No downloadable videos found on this webpage.</b>", parse_mode='html')
            return
        USER_STATES[user_id]['videos'] = videos
        USER_STATES[user_id]['selected'] = set()
        USER_STATES[user_id]['browser_page'] = 0
        text, buttons = render_album_browser(user_id)
        await status_m.edit(text, parse_mode='html', buttons=buttons)
    except Exception as e:
        logger.error(f"Error crawling webpage: {e}")
        await status_m.edit(f"❌ <b>Error crawling webpage:</b> {_esc(str(e) or type(e).__name__)}", parse_mode='html')


@client.on(events.NewMessage(incoming=True, pattern=r"^/bunkr(?:@\S+)?(?:\s+(https?://\S+)(?:\s+([\d-]+))?)?$"))
async def bunkr_command_handler(event):
    await _dispatch_url_command(
        event,
        event.pattern_match.group(1),
        event.pattern_match.group(2),
        "⚡ <b>Bunkr Downloader</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Usage:\n"
        "• <code>/bunkr https://bunkr.cr/a/album_id</code>\n"
        "• <code>/bunkr https://bunkr.cr/v/video_id</code>\n\n"
        "Or simply paste any Bunkr URL directly into this chat!",
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/stats(?:@\S+)?$"))
async def stats_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    stat_text, buttons = await _build_status_view(
        header="📊 <b>Uploader & Storage Overview</b>",
        refresh_data=b"stats_info",
    )
    await event.respond(stat_text, parse_mode='html', buttons=buttons)


@client.on(events.NewMessage(incoming=True, pattern=r"^/status(?:@\S+)?$"))
async def status_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    status_text, buttons = await _build_status_view()
    await event.respond(status_text, parse_mode='html', buttons=buttons)


@client.on(events.NewMessage(incoming=True, pattern=r"^/logs(?:@\S+)?(?:\s+(warn|err|errors|all))?$"))
async def logs_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    arg = (event.pattern_match.group(1) or "").strip().lower()
    level_filter = "WARN" if arg in ("warn", "err", "errors") else "ALL"
    log_text, buttons = _build_logs_view(level_filter)
    await event.respond(log_text, parse_mode='html', buttons=buttons)


@client.on(events.NewMessage(incoming=True, pattern=r"^/queue(?:@\S+)?$"))
async def queue_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    await _refresh_queue_from_db()
    q_text, buttons = _build_queue_view(0)
    await event.respond(q_text, parse_mode='html', buttons=buttons)


@client.on(events.NewMessage(incoming=True, pattern=r"^/newtopic(?:@\S+)?(?:\s+(.+))?$"))
async def newtopic_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    title = event.pattern_match.group(1)
    if not title:
        await event.respond(
            "ℹ️ <b>Usage:</b> <code>/newtopic &lt;Title&gt;</code>\n\n"
            "Creates a new forum topic in your forum group.\n"
            "<i>Example:</i> <code>/newtopic Serena Sterling</code>",
            parse_mode='html'
        )
        return

    dest_id = await _resolve_forum_dest(event)
    status_m = await event.respond(f"⏳ Creating topic <b>{_esc(title)}</b> in group <code>{dest_id}</code>...", parse_mode='html')
    try:
        topic_id = await create_forum_topic_helper(dest_id, title)
        if topic_id:
            clean_id = str(abs(dest_id))
            if clean_id.startswith("100"):
                clean_id = clean_id[3:]
            topic_link = f"https://t.me/c/{clean_id}/{topic_id}"
            await status_m.edit(
                f"✅ <b>Topic Created Successfully!</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"• <b>Title:</b> {_esc(title)}\n"
                f"• <b>Topic ID:</b> <code>{topic_id}</code>\n"
                f"• <b>Group:</b> <code>{dest_id}</code>\n"
                f"• <b>Link:</b> <a href=\"{topic_link}\">Open Topic</a>\n\n"
                "Saved! It will now appear in 📑 <b>Choose Existing Topic</b>.",
                parse_mode='html'
            )
        else:
            await status_m.edit("❌ Failed to obtain topic ID. Check bot permissions in the group.")
    except Exception as e:
        await status_m.edit(
            f"❌ <b>Error creating topic:</b> <code>{_esc(e)}</code>\n\n"
            "<i>Ensure the bot is an Admin with 'Manage Topics' permission in the group.</i>",
            parse_mode='html'
        )


@client.on(events.NewMessage(incoming=True, pattern=r"^/addtopic(?:@\S+)?(?:\s+(\d+)(?:\s+(.+))?)?$"))
async def addtopic_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    topic_id_str = event.pattern_match.group(1)
    topic_title = event.pattern_match.group(2)
    if not topic_id_str:
        await event.respond(
            "ℹ️ <b>Usage:</b> <code>/addtopic &lt;Topic_ID&gt; [Title]</code>\n\n"
            "Registers an existing forum topic so it appears in the bot's topic selector.\n"
            "<i>Example:</i> <code>/addtopic 8 Charli O</code>",
            parse_mode='html'
        )
        return

    topic_id = int(topic_id_str)
    topic_title = topic_title.strip() if topic_title else f"Topic #{topic_id}"
    dest_id = await _resolve_forum_dest(event)

    await save_forum_topic(dest_id, topic_id, topic_title)
    await event.respond(
        f"✅ <b>Topic Registered!</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Group:</b> <code>{dest_id}</code>\n"
        f"• <b>Topic ID:</b> <code>{topic_id}</code>\n"
        f"• <b>Title:</b> {_esc(topic_title)}\n\n"
        "It will now appear in the 📑 <b>Choose Existing Topic</b> menu!",
        parse_mode='html'
    )


@client.on(events.NewMessage(incoming=True, pattern=r"^/deltopic(?:@\S+)?(?:\s+(\d+))?$"))
async def deltopic_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    topic_id_str = event.pattern_match.group(1)
    if not topic_id_str:
        await event.respond(
            "ℹ️ <b>Usage:</b> <code>/deltopic &lt;Topic_ID&gt;</code>\n\n"
            "Removes a topic from the bot's selector list.\n"
            "<i>Example:</i> <code>/deltopic 8</code>",
            parse_mode='html'
        )
        return

    topic_id = int(topic_id_str)
    dest_id = await _resolve_forum_dest(event)

    await delete_forum_topic(dest_id, topic_id)
    await event.respond(
        f"🗑️ Removed Topic ID <code>{topic_id}</code> from group <code>{dest_id}</code>.",
        parse_mode='html'
    )


async def _build_topics_view(dest_id: int, topics: list[dict] | None = None) -> tuple[str, list]:
    if topics is None:
        topics = await get_forum_topics_list(dest_id, limit=50)
    sync_btn = Button.inline("🔄 Sync from Telegram", f"topics_sync:{dest_id}".encode())
    if not topics:
        text = (
            f"⚠️ <b>No topics found for group <code>{dest_id}</code>.</b>\n\n"
            "• Tap <b>🔄 Sync from Telegram</b> to scan the group for all topics.\n"
            "• Use <code>/addtopic &lt;id&gt; &lt;name&gt;</code> to register an existing topic.\n"
            "• Or use <code>/newtopic &lt;title&gt;</code> to create a new one."
        )
        return text, [[sync_btn, Button.inline("🏠 Main Menu", b"main_menu")]]

    chat_name = await get_chat_title_cached(dest_id)
    clean_id = str(abs(dest_id))
    if clean_id.startswith("100"):
        clean_id = clean_id[3:]

    lines = [
        f"📑 <b>Forum Topics in {_esc(chat_name)} (<code>{dest_id}</code>) · {len(topics)} total:</b>",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
    ]
    footer = (
        "\n💡 <i>Commands:</i>\n"
        "• <code>/addtopic &lt;id&gt; &lt;title&gt;</code> - Register existing topic\n"
        "• <code>/newtopic &lt;title&gt;</code> - Create new topic\n"
        "• <code>/deltopic &lt;id&gt;</code> - Remove from list"
    )
    char_budget = 3700 - len("\n".join(lines)) - len(footer)
    shown = 0
    for t in topics:
        link = f"https://t.me/c/{clean_id}/{t['id']}"
        status = "🔒 Closed" if t.get('closed') else "🟢 Active"
        entry_line = f"• <a href=\"{link}\"><b>{_esc(t['title'])}</b></a> (ID: <code>{t['id']}</code>) - {status}"
        if char_budget - (len(entry_line) + 1) < 0:
            lines.append(f"<i>...and {len(topics) - shown} more topic(s).</i>")
            break
        lines.append(entry_line)
        char_budget -= len(entry_line) + 1
        shown += 1

    text = "\n".join(lines) + "\n" + footer
    buttons = [[sync_btn, Button.inline("🏠 Main Menu", b"main_menu")]]
    return text, buttons


def _build_topic_picker_view(dest_id: int, topics: list[dict], page_num: int = 0) -> tuple[str, list]:
    if not topics:
        return (
            "⚠️ <b>No Topics Found in this Group</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"No saved topics yet for group <code>{dest_id}</code>.",
            [
                [Button.inline("🔄 Sync from Telegram", f"topics_picker_sync:{dest_id}".encode())],
                [Button.inline("➕ Create New Topic", b"topic_create")],
                [Button.inline("🔢 Enter Topic ID Manually", b"topic_manual")],
                [Button.inline("💬 General / Main Chat", b"topic_general")],
                [Button.inline("🔙 Back", f"dest_topic_pick:{dest_id}".encode())],
            ],
        )

    page_size = 5
    total_pages = max(1, (len(topics) + page_size - 1) // page_size)
    page_num = max(0, min(page_num, total_pages - 1))
    start_idx = page_num * page_size
    end_idx = min(len(topics), start_idx + page_size)
    cur_topics = topics[start_idx:end_idx]

    buttons = []
    for t in cur_topics:
        title_disp = (t['title'][:22] + "...") if len(t['title']) > 22 else t['title']
        buttons.append([Button.inline(f"📑 {title_disp}", f"top_pick:{t['id']}".encode())])

    nav_row = []
    if page_num > 0:
        nav_row.append(Button.inline("⬅️ Prev", f"topic_existing_{page_num - 1}".encode()))
    if end_idx < len(topics):
        nav_row.append(Button.inline("Next ➡️", f"topic_existing_{page_num + 1}".encode()))
    if nav_row:
        buttons.append(nav_row)

    buttons.append([
        Button.inline("➕ Create New", b"topic_create"),
        Button.inline("🔢 Manual ID", b"topic_manual"),
        Button.inline("🔄 Sync Telegram", f"topics_picker_sync:{dest_id}".encode()),
    ])
    buttons.append([
        Button.inline("💬 General", b"topic_general"),
        Button.inline("❌ Cancel", b"cancel_flow")
    ])

    text = (
        f"📑 <b>Select Topic ({start_idx + 1}-{end_idx} of {len(topics)}):</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "Click a topic to upload into it:"
    )
    return text, buttons


@client.on(events.NewMessage(incoming=True, pattern=r"^/topics(?:@\S+)?$"))
async def topics_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    dest_id = await _resolve_forum_dest(event)

    status_m = await event.respond(f"⏳ Fetching topics from group <code>{dest_id}</code>...", parse_mode='html')
    try:
        topics = await get_forum_topics_list(dest_id, limit=50)
        text, buttons = await _build_topics_view(dest_id, topics)
        await status_m.edit(text, parse_mode='html', buttons=buttons)
    except Exception as e:
        await status_m.edit(f"❌ <b>Error fetching topics:</b> <code>{_esc(e)}</code>", parse_mode='html')


@client.on(events.NewMessage(incoming=True, pattern=r"^/id(?:@\S+)?$"))
async def id_command_handler(event):
    if getattr(event, "out", False) or (BOT_USER_ID is not None and event.sender_id == BOT_USER_ID):
        return
    chat = await event.get_chat()
    chat_title = getattr(chat, 'title', None) or getattr(chat, 'first_name', 'Private Chat')
    chat_id = event.chat_id
    user_id = event.sender_id
    is_group = event.is_group
    is_forum = getattr(chat, 'forum', False)

    reply_to = getattr(event.message, 'reply_to', None)
    topic_id = None
    if reply_to:
        topic_id = getattr(reply_to, 'reply_to_top_id', None) or getattr(reply_to, 'reply_to_msg_id', None)
        if topic_id and is_group and is_forum:
            real_title, is_closed = await _resolve_topic_title_from_telegram(chat_id, topic_id)
            if real_title:
                await save_forum_topic(chat_id, topic_id, real_title, closed=is_closed, overwrite=True)
            else:
                await save_forum_topic(chat_id, topic_id, f"Topic #{topic_id}", overwrite=False)

    text = (
        "🆔 <b>Chat & ID Information</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Chat Name:</b> {_esc(chat_title)}\n"
        f"• <b>Chat ID:</b> <code>{chat_id}</code>\n"
        f"• <b>Chat Type:</b> {'Supergroup / Channel' if is_group else 'Private Chat'}\n"
        f"• <b>Forum Topics Enabled:</b> {'🟢 Yes' if is_forum else '⚪ No'}\n"
    )
    if topic_id:
        text += f"• <b>Current Topic ID:</b> <code>{topic_id}</code>\n"
    text += (
        f"• <b>Your User ID:</b> <code>{user_id}</code>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "💡 <i>Copy the Chat ID above to use in <code>STORAGE_CHANNEL_ID</code> in <code>.env</code>.</i>"
    )
    await event.respond(text, parse_mode='html')


@client.on(events.NewMessage())
async def auto_track_topics_in_groups(event):
    if not event.is_group:
        return
    chat_id = event.chat_id
    action = getattr(event.message, 'action', None)
    if isinstance(action, types.MessageActionTopicCreate):
        await save_forum_topic(chat_id, event.message.id, action.title)
        logger.info(f"Auto-saved forum topic in {chat_id}: '{action.title}' (ID: {event.message.id})")
    elif isinstance(action, types.MessageActionTopicEdit):
        rt = getattr(event.message, 'reply_to', None)
        top_id = (
            getattr(rt, 'reply_to_top_id', None) or getattr(rt, 'reply_to_msg_id', None)
        ) if rt else None
        tid = int(top_id or event.message.id)
        if getattr(action, 'title', None):
            await save_forum_topic(
                chat_id,
                tid,
                action.title,
                closed=bool(getattr(action, 'closed', False)),
                overwrite=True,
            )
    elif getattr(event.message, 'reply_to', None) and getattr(event.message.reply_to, 'forum_topic', False):
        top_id = getattr(event.message.reply_to, 'reply_to_top_id', None) or getattr(event.message.reply_to, 'reply_to_msg_id', None)
        if top_id:
            existing_title = await get_forum_topic_title(chat_id, top_id)
            if not existing_title or existing_title == f"Topic #{top_id}":
                real_title, is_closed = await _resolve_topic_title_from_telegram(chat_id, top_id)
                if real_title:
                    await save_forum_topic(chat_id, top_id, real_title, closed=is_closed, overwrite=True)
                    return
            await save_forum_topic(chat_id, top_id, f"Topic #{top_id}", overwrite=False)


@client.on(events.NewMessage(incoming=True, pattern=r"^/help(?:@\S+)?$"))
async def help_command_handler(event):
    if not await check_admin_or_notify(event):
        return
    help_text = (
        "📖 <b>Help Guide</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "<b>Commands:</b>\n"
        "• /start - 🚀 Open main menu & status\n"
        "• /download [url] - 📥 Download all items\n"
        "• /crawl [url] - 🕷️ Crawl & select videos from any webpage\n"
        "• /newtopic &lt;title&gt; - ➕ Create a new forum topic in group\n"
        "• /addtopic &lt;id&gt; [title] - 📌 Register an existing topic in group\n"
        "• /deltopic &lt;id&gt; - 🗑️ Remove topic from list\n"
        "• /topics - 📑 List active forum topics in group\n"
        "• /id - 🆔 Get chat ID, topic ID & user ID\n"
        "• /uxseries [url] - ✨ Quick UXSeries scraper\n"
        "• /hdmaal [url] - 🎬 Quick HDMaal scraper\n"
        "• /xmovies [url] - 🎥 Quick XMoviesForYou scraper\n"
        "• /pimpbunny [url] - 🐰 Quick PimpBunny scraper\n"
        "• /beeg [url] - 🔞 Quick Beeg scraper\n"
        "• /hqporner [url] - 🎬 Quick HQPorner scraper\n"
        "• /pornhub [url] - 🔥 Quick PornHub scraper\n"
        "• /gofile [url] - 📦 Quick Gofile folder scraper\n"
        "• /viralchut [url] - 🔥 Quick Viralchut scraper\n"
        "• /bunkr [url] - ⚡ Quick Bunkr scraper\n"
        "• /status - 📡 Active tasks, admin, remaining & queue\n"
        "• /queue - 📋 View and edit upcoming download queue\n"
        "• /stats - 📊 Storage & bot stats\n"
        "• /logs - 📜 View recent bot logs & warnings\n"
        "• /help - ❓ Show this guide\n\n"
        "<b>Topic Support:</b>\n"
        "When uploading to a Telegram group with topics enabled, you can choose to create a new topic, pick an existing one, or upload to General chat."
    )
    await event.respond(help_text, parse_mode='html')


# ── Main ─────────────────────────────────────────────────────────────────────

async def set_bot_commands():
    commands = [
        BotCommand(command="start", description="🚀 Open main menu & status"),
        BotCommand(command="download", description="📥 Download from any URL"),
        BotCommand(command="crawl", description="🕷️ Crawl & select from any webpage"),
        BotCommand(command="newtopic", description="➕ Create a new topic in group"),
        BotCommand(command="addtopic", description="📌 Register an existing topic in group"),
        BotCommand(command="deltopic", description="🗑️ Remove topic from list"),
        BotCommand(command="topics", description="📑 List forum topics in group"),
        BotCommand(command="id", description="🆔 Get chat ID, topic ID & user ID"),
        BotCommand(command="xmovies", description="🎥 Quick XMoviesForYou scraper"),
        BotCommand(command="uxseries", description="✨ Quick UXSeries scraper"),
        BotCommand(command="hdmaal", description="🎬 Quick HDMaal scraper"),
        BotCommand(command="pimpbunny", description="🐰 Quick PimpBunny scraper"),
        BotCommand(command="beeg", description="🔞 Quick Beeg scraper"),
        BotCommand(command="hqporner", description="🎬 Quick HQPorner scraper"),
        BotCommand(command="pornhub", description="🔥 Quick PornHub scraper"),
        BotCommand(command="gofile", description="📦 Quick Gofile folder scraper"),
        BotCommand(command="viralchut", description="🔥 Quick Viralchut scraper"),
        BotCommand(command="bunkr", description="⚡ Quick Bunkr downloader"),
        BotCommand(command="status", description="📡 Active tasks, queue & bot status"),
        BotCommand(command="queue", description="📋 View and edit download queue"),
        BotCommand(command="stats", description="📊 Show uploader & storage stats"),
        BotCommand(command="logs", description="📜 View recent bot logs"),
        BotCommand(command="help", description="❓ Show help guide"),
    ]
    await client(functions.bots.SetBotCommandsRequest(
        scope=BotCommandScopeDefault(),
        lang_code='en',
        commands=commands
    ))

async def main():
    global _RESTART_REQUESTED
    _RESTART_REQUESTED = False
    _setup_file_logging()
    _acquire_instance_lock()
    try:
        print("🚀 Starting Bot...")
        if MISTRAL_API_KEY:
            logger.info("Mistral AI naming & metadata: active")
        else:
            logger.info("Mistral AI naming & metadata: inactive (MISTRAL_API_KEY not set)")
        await client.connect()
        expected_bot_id = int(_raw_bot_id) if _raw_bot_id.isdigit() else None
        authorized = await client.is_user_authorized()
        me = await client.get_me() if authorized else None
        if authorized and expected_bot_id and me and int(getattr(me, "id", 0) or 0) != expected_bot_id:
            logger.warning(
                f"Session '{SESSION_NAME}' belongs to bot {getattr(me, 'id', None)} "
                f"(@{getattr(me, 'username', None)}), but BOT_TOKEN is for {expected_bot_id}; "
                "resetting session and restarting for the new bot..."
            )
            await client.disconnect()
            if getattr(client, "session", None) is not None:
                client.session.close()
                client.session.delete()
            _RESTART_REQUESTED = True
            return
        if not authorized:
            await client.sign_in(bot_token=BOT_TOKEN)
            me = await client.get_me()
        if me and getattr(me, "id", None):
            global BOT_USER_ID
            BOT_USER_ID = int(me.id)
        print("✅ Setting commands...")
        await set_bot_commands()
        if supabase_client:
            try:
                existing_db_topics = await supabase_client.count(FORUM_TOPICS_TABLE, select_col="topic_id")
                if existing_db_topics == 0:
                    await sync_forum_topics_to_supabase()
            except Exception as e:
                _log_supabase_topic_error("startup_check", e)
        await sync_download_queue_on_startup()
        await _notify_post_restart()
        print("✅ Online.")
        await client.run_until_disconnected()
    finally:
        try:
            if getattr(client, "session", None) is not None:
                client.session.close()
        except Exception:
            pass
        if supabase_client is not None:
            try:
                await supabase_client.close()
            except Exception as e:
                logger.debug(f"Could not close Supabase HTTP client: {e}")
        if not _RESTART_REQUESTED:
            _release_instance_lock()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except RuntimeError as startup_err:
        print(f"❌ {startup_err}")
        logger.error(startup_err)
        sys.exit(1)
    if _RESTART_REQUESTED:
        _exec_restart()
