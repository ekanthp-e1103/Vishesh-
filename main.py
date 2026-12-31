import asyncio
import json
import logging
import os
import re
import sqlite3
import sys
import time
import urllib.request
from collections import defaultdict, deque
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


def ensure_pyrogram_errors_compat() -> None:
    try:
        import pyrogram.errors as pg_errors

        if not hasattr(pg_errors, "GroupcallForbidden"):
            class GroupcallForbidden(pg_errors.RPCError):
                CODE = 403
                NAME = "GROUPCALL_FORBIDDEN"

            pg_errors.GroupcallForbidden = GroupcallForbidden  # type: ignore[attr-defined]
    except Exception:
        pass


ensure_pyrogram_errors_compat()

import yt_dlp
from pyrogram import Client, filters, idle
from pyrogram.errors import FloodWait, InputUserDeactivated, PeerIdInvalid, UserIsBlocked
from pyrogram.enums import ChatAction, ChatMemberStatus, ChatType
from pyrogram.types import CallbackQuery, ChatPermissions, InlineKeyboardButton, InlineKeyboardMarkup, Message
from pytgcalls import PyTgCalls
from pytgcalls.types import AudioQuality, MediaStream, StreamEnded, Update, VideoQuality

import config

# ==================== PLATFORM EVENT LOOP POLICY ====================
if sys.platform.startswith("win"):
    asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())

# ==================== LOGGING ====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
log = logging.getLogger("epic_music_bot")

BASE_DIR = Path(__file__).resolve().parent


def get_api_id() -> int:
    env_val = os.getenv("API_ID")
    if env_val and env_val.isdigit():
        return int(env_val)
    return int(config.API_ID)


def get_api_hash() -> str:
    return os.getenv("API_HASH") or config.API_HASH


def get_bot_token() -> str:
    return os.getenv("BOT_TOKEN") or config.BOT_TOKEN


def get_string_session() -> str:
    return os.getenv("STRING_SESSION") or config.STRING_SESSION


def get_owner_ids() -> set[int]:
    raw = os.getenv("OWNER_ID")
    if raw:
        return {int(x.strip()) for x in raw.split(",") if x.strip().isdigit()}
    val = getattr(config, "OWNER_IDS", None)
    if isinstance(val, (set, list, tuple)):
        return {int(x) for x in val}
    single = getattr(config, "OWNER_ID", 0)
    return {int(single)} if single else set()


def is_owner(user_id: int) -> bool:
    return user_id in get_owner_ids()


DB_NAME = os.getenv("DB_FILENAME") or getattr(config, "DB_FILENAME", "musicbot.db")
JSON_NAME = os.getenv("AUTH_JSON_FILENAME") or getattr(config, "AUTH_JSON_FILENAME", "auth_backup.json")
BRAND_TAG = (os.getenv("BRAND_TAG") or getattr(config, "BRAND_TAG", "") or "").strip()

VOLUME_PATH = os.getenv("RAILWAY_VOLUME_MOUNT_PATH")
DATA_DIR = Path(VOLUME_PATH) if VOLUME_PATH else BASE_DIR
DATA_DIR.mkdir(parents=True, exist_ok=True)

DB_PATH = DATA_DIR / DB_NAME
JSON_PATH = DATA_DIR / JSON_NAME


def to_small_caps(text: str) -> str:
    mapping = {
        "a": "ᴀ", "b": "ʙ", "c": "ᴄ", "d": "ᴅ", "e": "ᴇ", "f": "ꜰ", "g": "ɢ",
        "h": "ʜ", "i": "ɪ", "j": "ᴊ", "k": "ᴋ", "l": "ʟ", "m": "ᴍ", "n": "ɴ",
        "o": "ᴏ", "p": "ᴘ", "q": "ǫ", "r": "ʀ", "s": "ꜱ", "t": "ᴛ", "u": "ᴜ",
        "v": "ᴠ", "w": "ᴡ", "x": "x", "y": "ʏ", "z": "ᴢ",
    }
    return "".join(mapping.get(ch, ch) for ch in text)


def with_brand(text: str) -> str:
    return f"{text}\n\n{BRAND_TAG}" if BRAND_TAG else text


def resolve_cookies_file() -> Optional[str]:
    env_cookie = os.getenv("YTDL_COOKIES_FILE") or getattr(config, "YTDL_COOKIES_FILE", "")
    candidates: list[Path] = []
    if env_cookie:
        candidates.append(Path(env_cookie))
    candidates.append(DATA_DIR / "cookies.txt")
    candidates.append(BASE_DIR / "cookies.txt")

    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)
    return None


def validate_config() -> None:
    api_id = get_api_id()
    api_hash = get_api_hash()
    bot_token = get_bot_token()
    string_session = get_string_session()

    missing: list[str] = []
    if not isinstance(api_id, int) or api_id <= 0:
        missing.append("API_ID")
    if not api_hash or "your_api_hash" in api_hash:
        missing.append("API_HASH")
    if not bot_token or "your_bot_token" in bot_token or ":" not in bot_token:
        missing.append("BOT_TOKEN")
    if not string_session or "your_pyrogram_session" in string_session:
        missing.append("STRING_SESSION")
    if missing:
        raise ValueError(
            "Ye credentials missing ya placeholder hain: " + ", ".join(missing)
        )


# ==================== DATABASE + JSON SYNC (GROUPS & AUTH IDS) ====================
class AuthStore:
    def __init__(self, db_path: Path, json_path: Path) -> None:
        self.db_path = db_path
        self.json_path = json_path
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.cur = self.conn.cursor()
        self._init_schema()
        self._restore_from_json_if_empty()
        self.sync_json()

    def _init_schema(self) -> None:
        self.cur.execute(
            """
            CREATE TABLE IF NOT EXISTS known_groups (
                chat_id INTEGER PRIMARY KEY
            )
            """
        )
        self.cur.execute(
            """
            CREATE TABLE IF NOT EXISTS auth_users (
                chat_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                PRIMARY KEY (chat_id, user_id)
            )
            """
        )
        self.conn.commit()

    def register_group(self, chat_id: int) -> None:
        self.cur.execute(
            "INSERT OR IGNORE INTO known_groups (chat_id) VALUES (?)",
            (chat_id,),
        )
        self.conn.commit()
        self.sync_json()

    def add_auth_user(self, chat_id: int, user_id: int) -> None:
        self.cur.execute(
            "INSERT OR IGNORE INTO known_groups (chat_id) VALUES (?)",
            (chat_id,),
        )
        self.cur.execute(
            "INSERT OR IGNORE INTO auth_users (chat_id, user_id) VALUES (?, ?)",
            (chat_id, user_id),
        )
        self.conn.commit()
        self.sync_json()

    def remove_auth_user(self, chat_id: int, user_id: int) -> bool:
        self.cur.execute(
            "DELETE FROM auth_users WHERE chat_id = ? AND user_id = ?",
            (chat_id, user_id),
        )
        removed = self.cur.rowcount > 0
        self.conn.commit()
        self.sync_json()
        return removed

    def is_authorized(self, chat_id: int, user_id: int) -> bool:
        row = self.cur.execute(
            "SELECT 1 FROM auth_users WHERE chat_id = ? AND user_id = ?",
            (chat_id, user_id),
        ).fetchone()
        return row is not None

    def get_snapshot(self) -> dict:
        group_rows = self.cur.execute(
            "SELECT chat_id FROM known_groups ORDER BY chat_id ASC"
        ).fetchall()
        auth_rows = self.cur.execute(
            "SELECT chat_id, user_id FROM auth_users ORDER BY chat_id ASC, user_id ASC"
        ).fetchall()

        groups_list: list[int] = [int(r[0]) for r in group_rows]
        auth_map: dict[str, list[int]] = {}

        for g_id in groups_list:
            auth_map[str(g_id)] = []

        for chat_id, user_id in auth_rows:
            key = str(int(chat_id))
            auth_map.setdefault(key, []).append(int(user_id))
            if int(chat_id) not in groups_list:
                groups_list.append(int(chat_id))

        groups_list.sort()
        return {
            "groups": groups_list,
            "auth_users": auth_map,
        }

    def sync_json(self) -> None:
        payload = self.get_snapshot()
        tmp_path = self.json_path.with_suffix(".json.tmp")
        try:
            tmp_path.write_text(
                json.dumps(payload, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
            os.replace(tmp_path, self.json_path)
        except Exception:
            log.exception("JSON backup sync karte waqt error aaya: %s", self.json_path)
            try:
                tmp_path.unlink(missing_ok=True)
            except Exception:
                pass

    def _restore_from_json_if_empty(self) -> None:
        if not self.json_path.exists():
            return
        db_group_count = self.cur.execute("SELECT COUNT(*) FROM known_groups").fetchone()[0]
        db_auth_count = self.cur.execute("SELECT COUNT(*) FROM auth_users").fetchone()[0]
        if db_group_count > 0 or db_auth_count > 0:
            return

        try:
            data = json.loads(self.json_path.read_text(encoding="utf-8"))
        except Exception:
            log.warning("Existing JSON backup parse nahi ho saka: %s", self.json_path)
            return

        groups = data.get("groups") if isinstance(data, dict) else []
        auth_users = data.get("auth_users") if isinstance(data, dict) else {}

        if isinstance(groups, list):
            for gid in groups:
                if isinstance(gid, int):
                    self.cur.execute(
                        "INSERT OR IGNORE INTO known_groups (chat_id) VALUES (?)",
                        (gid,),
                    )

        if isinstance(auth_users, dict):
            for chat_key, uid_list in auth_users.items():
                try:
                    cid = int(chat_key)
                except ValueError:
                    continue
                self.cur.execute(
                    "INSERT OR IGNORE INTO known_groups (chat_id) VALUES (?)",
                    (cid,),
                )
                if isinstance(uid_list, list):
                    for uid in uid_list:
                        if isinstance(uid, int):
                            self.cur.execute(
                                "INSERT OR IGNORE INTO auth_users (chat_id, user_id) VALUES (?, ?)",
                                (cid, uid),
                            )

        self.conn.commit()
        log.info("Groups aur Auth IDs JSON backup se restore kiye gaye.")

    def close(self) -> None:
        try:
            self.sync_json()
        finally:
            try:
                self.conn.close()
            except Exception:
                log.exception("Database close karte waqt error aaya")


auth_store = AuthStore(DB_PATH, JSON_PATH)


# ==================== DATA MODELS & STATE ====================
@dataclass
class Track:
    title: str
    stream_url: str
    is_video: bool
    requested_by: int
    requested_name: str = ""
    thumbnail: Optional[str] = None
    duration_sec: Optional[int] = None
    started_at: float = 0.0
    paused_accum: float = 0.0
    paused_at: Optional[float] = None

    @property
    def media_type(self) -> str:
        return "Video" if self.is_video else "Audio"

    def elapsed_sec(self, paused: bool = False) -> int:
        if self.started_at <= 0:
            return 0
        now = time.monotonic()
        if paused and self.paused_at is not None:
            elapsed = max(0.0, self.paused_at - self.started_at - self.paused_accum)
        else:
            elapsed = max(0.0, now - self.started_at - self.paused_accum)
        if self.duration_sec and self.duration_sec > 0:
            return min(int(elapsed), int(self.duration_sec))
        return int(elapsed)


queues: dict[int, deque[Track]] = defaultdict(deque)
now_playing: dict[int, Optional[Track]] = defaultdict(lambda: None)
is_paused: dict[int, bool] = defaultdict(lambda: False)
chat_locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
now_playing_msg_id: dict[int, Optional[int]] = defaultdict(lambda: None)

bot: Optional[Client] = None
assistant: Optional[Client] = None
calls: Optional[PyTgCalls] = None

PLAY_TIMEOUT = int(os.getenv("PLAY_TIMEOUT", "45"))
PLAY_ATTEMPTS = 2
last_play_at: dict[int, float] = defaultdict(float)


# ==================== YT-DLP & THUMBNAIL HELPERS ====================
def build_ytdl_opts(is_video: bool) -> dict:
    fmt = (
        "best[ext=mp4][height<=720]/bestvideo[height<=720]+bestaudio/best[height<=720]/best"
        if is_video
        else "bestaudio[ext=m4a]/bestaudio/best/worst"
    )
    opts: dict = {
        "format": fmt,
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "default_search": "ytsearch",
        "http_headers": {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            )
        },
    }
    cookiefile = resolve_cookies_file()
    if cookiefile:
        opts["cookiefile"] = cookiefile
    return opts


def pick_thumbnail(info: dict) -> Optional[str]:
    thumb = info.get("thumbnail")
    if isinstance(thumb, str) and thumb.startswith(("http://", "https://")):
        return thumb

    thumbs = info.get("thumbnails")
    if isinstance(thumbs, list) and thumbs:
        for item in reversed(thumbs):
            url = item.get("url") if isinstance(item, dict) else None
            if isinstance(url, str) and url.startswith(("http://", "https://")):
                return url

    video_id = info.get("id")
    if isinstance(video_id, str) and video_id.strip():
        return f"https://i.ytimg.com/vi/{video_id.strip()}/hqdefault.jpg"

    return None


def _download_thumbnail_sync(url: str, dest_path: Path) -> Optional[Path]:
    try:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = resp.read()
        if not data:
            return None
        dest_path.write_bytes(data)
        return dest_path
    except Exception:
        return None


# ==================== DM WELCOME, ABOUT, HELP & START KEYBOARD ====================
WELCOME_CONFIG_PATH = DATA_DIR / "welcome_config.json"
WELCOME_MEDIA_DIR = DATA_DIR / "welcome_media"
BOT_INFO_PATH = DATA_DIR / "bot_info_config.json"

DEFAULT_WELCOME_TEXT = (
    f"✦ {to_small_caps('welcome')} ✦\n\n"
    f"🎧 {to_small_caps('your personal music & video companion')}.\n"
    f"✦ {to_small_caps('send any song name or link for mp3 / mp4')}\n"
    f"✦ {to_small_caps('add me to a group for voice chat streaming')}"
)

DEFAULT_ABOUT_TEXT = (
    f"✦ {to_small_caps('about')} ✦\n\n"
    f"• {to_small_caps('high-quality voice chat audio & video streaming')}\n"
    f"• {to_small_caps('instant dm mp3 / mp4 downloads')}\n"
    f"• {to_small_caps('group moderation & auth controls')}"
)

HELP_TEXT = (
    "This is music player bot which sings in your group chat's VC.\n"
    "Any problems ? Contact : @E_admi_n"
)

THANKS_TEXT = f"✨ {to_small_caps('thank you')} 😌"
DM_MAX_BYTES = 500 * 1024 * 1024
WELCOMED_PATH = DATA_DIR / "welcomed_users.json"
_welcomed: set[int] = set()
try:
    _welcomed = set(json.loads(WELCOMED_PATH.read_text(encoding="utf-8")))
except Exception:
    _welcomed = set()


def _load_welcome_config() -> dict:
    try:
        data = json.loads(WELCOME_CONFIG_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return {"text": DEFAULT_WELCOME_TEXT, "media_type": None, "media_file": None}


def _save_welcome_config(cfg: dict) -> None:
    WELCOME_MEDIA_DIR.mkdir(parents=True, exist_ok=True)
    tmp = WELCOME_CONFIG_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(WELCOME_CONFIG_PATH)


def _get_about_text() -> str:
    try:
        data = json.loads(BOT_INFO_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("about"), str) and data["about"].strip():
            return data["about"].strip()
    except Exception:
        pass
    return DEFAULT_ABOUT_TEXT


def _set_about_text(text: str) -> None:
    tmp = BOT_INFO_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps({"about": text}, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(BOT_INFO_PATH)


def _mark_welcomed(user_id: int) -> None:
    _welcomed.add(user_id)
    try:
        WELCOMED_PATH.write_text(json.dumps(sorted(_welcomed)), encoding="utf-8")
    except Exception:
        log.exception("welcomed_users save failed")


USERS_PATH = DATA_DIR / "dm_users.json"
_dm_users: dict[str, dict] = {}
try:
    _dm_users = json.loads(USERS_PATH.read_text(encoding="utf-8"))
except Exception:
    _dm_users = {}


def _save_dm_users() -> None:
    try:
        tmp = USERS_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(_dm_users, ensure_ascii=False, indent=1), encoding="utf-8")
        tmp.replace(USERS_PATH)
    except Exception:
        log.exception("dm_users save failed")


def _track_dm_user(user) -> None:
    key = str(user.id)
    if key in _dm_users:
        return
    _dm_users[key] = {
        "name": " ".join(x for x in (user.first_name, user.last_name) if x) or "User",
        "username": user.username or "",
        "first_seen": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
    }
    _save_dm_users()


async def build_start_keyboard(client: Client) -> InlineKeyboardMarkup:
    me = await client.get_me()
    bot_username = (me.username or "").strip()
    add_url = (
        f"https://t.me/{bot_username}?startgroup=true"
        if bot_username
        else "https://t.me"
    )
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(f"✦ {to_small_caps('about')}", callback_data="dm:about"),
                InlineKeyboardButton(f"✦ {to_small_caps('help')}", callback_data="dm:help"),
            ],
            [
                InlineKeyboardButton(f"➕ {to_small_caps('add to your group')}", url=add_url),
            ],
        ]
    )


async def send_welcome_message(client: Client, chat_id: int) -> None:
    cfg = _load_welcome_config()
    text = (cfg.get("text") or DEFAULT_WELCOME_TEXT).strip()
    media_type = cfg.get("media_type")
    media_file = cfg.get("media_file")
    kb = await build_start_keyboard(client)

    media_path = Path(media_file) if media_file else None
    if media_type and media_path and media_path.is_file():
        try:
            if media_type == "photo":
                await client.send_photo(chat_id, str(media_path), caption=text, reply_markup=kb)
                return
            if media_type == "video":
                await client.send_video(chat_id, str(media_path), caption=text, reply_markup=kb)
                return
            if media_type == "animation":
                await client.send_animation(chat_id, str(media_path), caption=text, reply_markup=kb)
                return
            if media_type == "document":
                await client.send_document(chat_id, str(media_path), caption=text, reply_markup=kb)
                return
        except Exception:
            log.exception("Custom welcome media send failed; falling back to text")

    await client.send_message(chat_id, text, reply_markup=kb)


def _download_mp4_sync(query: str) -> tuple[Path, str]:
    out_dir = DATA_DIR / "dm_downloads"
    out_dir.mkdir(parents=True, exist_ok=True)
    opts = build_ytdl_opts(is_video=True)
    opts.update(
        {
            "format": (
                "best[ext=mp4][height<=720]/"
                "bestvideo[ext=mp4][height<=720]+bestaudio[ext=m4a]/best[ext=mp4]/best"
            ),
            "merge_output_format": "mp4",
            "outtmpl": str(out_dir / "%(id)s.%(ext)s"),
        }
    )
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(query, download=True)
        if info and info.get("entries"):
            info = next((e for e in info["entries"] if e), None)
        if not info:
            raise RuntimeError("Koi result nahi mila.")
        path = Path(ydl.prepare_filename(info)).with_suffix(".mp4")
        if not path.exists():
            raise RuntimeError("MP4 file nahi ban saki.")
        title = re.sub(r'[\\/:*?"<>|]+', " ", str(info.get("title") or path.stem)).strip() or path.stem
        named = path.with_name(title[:100] + ".mp4")
        path.rename(named)
        return named, title


def _probe_video_sync(src: Path) -> tuple[int, int, int]:
    import subprocess
    try:
        out = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
             "stream=width,height:format=duration", "-of", "json", str(src)],
            capture_output=True, text=True, check=True,
        )
        info = json.loads(out.stdout)
        return (
            int(info["streams"][0]["width"]),
            int(info["streams"][0]["height"]),
            int(float(info.get("format", {}).get("duration") or 0)),
        )
    except Exception:
        return 0, 0, 0


def _download_mp3_sync(query: str) -> tuple[Path, str]:
    out_dir = DATA_DIR / "dm_downloads"
    out_dir.mkdir(parents=True, exist_ok=True)
    opts = build_ytdl_opts(is_video=False)
    opts.update(
        {
            "format": "bestaudio/best",
            "outtmpl": str(out_dir / "%(id)s.%(ext)s"),
            "postprocessors": [
                {"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "192"}
            ],
        }
    )
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(query, download=True)
        if info and info.get("entries"):
            info = next((e for e in info["entries"] if e), None)
        if not info:
            raise RuntimeError("Koi result nahi mila.")
        path = out_dir / f"{info['id']}.mp3"
        if not path.exists():
            raise RuntimeError("MP3 file nahi ban saki.")
        title = re.sub(r'[\\/:*?"<>|]+', " ", str(info.get("title") or path.stem)).strip() or path.stem
        named = path.with_name(title[:100] + ".mp3")
        path.rename(named)
        return named, title


dm_pending: dict[tuple[int, int], str] = {}


def _load_font(size: int, bold: bool = False):
    from PIL import ImageFont
    names = ["DejaVuSans-Bold.ttf", "FreeSansBold.ttf"] if bold else ["DejaVuSans.ttf", "FreeSans.ttf"]
    for n in names:
        for base in ("", "/usr/share/fonts/truetype/dejavu/", "/usr/share/fonts/truetype/freefont/"):
            try:
                return ImageFont.truetype(base + n, size)
            except Exception:
                continue
    return ImageFont.load_default()


def _fmt_dur(sec: Optional[int]) -> str:
    if sec is None:
        return "LIVE"
    m, s = divmod(max(0, int(sec)), 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def _render_modern_card_sync(
    src: Path,
    title: str,
    requested_by_name: str,
    duration: Optional[int],
    elapsed: int,
    media_type: str,
) -> Optional[Path]:
    """Blurred-glass now-playing card (no branding). Shows photo, requester, elapsed & duration."""
    try:
        from PIL import Image, ImageDraw, ImageFilter, ImageEnhance

        W, H = 1280, 720
        cover = Image.open(src).convert("RGB")
        if abs(cover.width / cover.height - 4 / 3) < 0.02:
            bar = cover.height // 8
            cover = cover.crop((0, bar, cover.width, cover.height - bar))
        bg = cover.resize((W, H), Image.LANCZOS).filter(ImageFilter.GaussianBlur(40))
        bg = ImageEnhance.Brightness(bg).enhance(0.45)
        bg = ImageEnhance.Color(bg).enhance(1.4)
        card = bg.convert("RGBA")

        panel = Image.new("RGBA", (W, H), (0, 0, 0, 0))
        pd = ImageDraw.Draw(panel)
        pd.rounded_rectangle(
            (60, 60, W - 60, H - 60),
            48,
            fill=(255, 255, 255, 38),
            outline=(255, 255, 255, 90),
            width=2,
        )
        card = Image.alpha_composite(card, panel)

        size = 480
        side = min(cover.size)
        l, t = (cover.width - side) // 2, (cover.height - side) // 2
        art = cover.crop((l, t, l + side, t + side)).resize((size, size), Image.LANCZOS).convert("RGBA")
        mask = Image.new("L", (size, size), 0)
        ImageDraw.Draw(mask).rounded_rectangle((0, 0, size, size), 40, fill=255)
        shadow = Image.new("RGBA", (W, H), (0, 0, 0, 0))
        ImageDraw.Draw(shadow).rounded_rectangle((120, 150, 120 + size, 150 + size), 40, fill=(0, 0, 0, 170))
        card = Image.alpha_composite(card, shadow.filter(ImageFilter.GaussianBlur(25)))
        card.paste(art, (110, 120), mask)

        ov = Image.new("RGBA", (W, H), (0, 0, 0, 0))
        od = ImageDraw.Draw(ov)
        x = 650
        od.rounded_rectangle((x, 125, x + 235, 171), 23, fill=(255, 255, 255, 60))
        bw = W - x - 100
        by = 540
        od.rounded_rectangle((x, by, x + bw, by + 10), 5, fill=(255, 255, 255, 70))
        card = Image.alpha_composite(card, ov)

        d = ImageDraw.Draw(card)
        d.text((x + 22, 134), "NOW PLAYING", font=_load_font(24, True), fill="white")

        tf = _load_font(48, True)
        words, lines, cur = title.split(), [], ""
        for w in words:
            trial = (cur + " " + w).strip()
            if d.textlength(trial, font=tf) <= bw:
                cur = trial
            else:
                lines.append(cur)
                cur = w
        lines.append(cur)
        if len(lines) > 3:
            lines = lines[:3]
            lines[2] = lines[2][:-1].rstrip() + "…"
        y = 202
        for ln in lines:
            d.text((x, y), ln, font=tf, fill="white")
            y += 62

        req_label = f"Requested by: {(requested_by_name or 'User')[:32]}"
        d.text((x, 422), req_label, font=_load_font(28, True), fill=(255, 255, 255, 235))
        d.text((x, 466), media_type.upper(), font=_load_font(25), fill=(255, 255, 255, 190))

        ratio = 0.0
        if duration and duration > 0:
            ratio = max(0.0, min(1.0, elapsed / float(duration)))
        fill_w = int(bw * ratio)
        if fill_w > 0:
            d.rounded_rectangle((x, by, x + max(10, fill_w), by + 10), 5, fill="white")
        knob_x = x + fill_w
        d.ellipse((knob_x - 10, by - 7, knob_x + 10, by + 17), fill="white")

        sf = _load_font(25)
        cur_txt = _fmt_dur(elapsed)
        dur_txt = _fmt_dur(duration)
        d.text((x, by + 28), cur_txt, font=sf, fill=(255, 255, 255, 225))
        d.text((x + bw - d.textlength(dur_txt, font=sf), by + 28), dur_txt, font=sf, fill=(255, 255, 255, 225))

        out = src.with_suffix(".card.jpg")
        card.convert("RGB").save(out, "JPEG", quality=92)
        return out
    except Exception:
        log.exception("modern thumbnail render failed")
        return None


async def extract_track(query: str, is_video: bool, requested_by: int) -> Track:
    loop = asyncio.get_running_loop()
    opts = build_ytdl_opts(is_video=is_video)

    def _to_track(info: dict, as_video: bool) -> Track:
        if "entries" in info and info["entries"]:
            entries = [e for e in info["entries"] if e]
            if not entries:
                raise RuntimeError("Koi matching video/song nahi mila.")
            info = entries[0]

        url = info.get("url")
        if not url and info.get("formats"):
            for fmt in reversed(info["formats"]):
                if fmt.get("url"):
                    url = fmt["url"]
                    break

        if not url:
            raise RuntimeError("Playable stream URL extract nahi ho saka.")

        return Track(
            title=str(info.get("title") or "Untitled Track"),
            stream_url=str(url),
            is_video=as_video,
            requested_by=requested_by,
            thumbnail=pick_thumbnail(info),
            duration_sec=info.get("duration"),
        )

    def _youtube() -> Track:
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(query, download=False)
            if not info:
                raise RuntimeError("Search result khali aaya.")
            return _to_track(info, is_video)

    def _fallback_query() -> str:
        if query.startswith(("http://", "https://")):
            import urllib.parse

            api = "https://www.youtube.com/oembed?format=json&url=" + urllib.parse.quote(query, safe="")
            with urllib.request.urlopen(api, timeout=10) as r:
                return str(json.load(r).get("title") or "")
        return query

    def _soundcloud() -> Track:
        q = _fallback_query()
        if not q:
            raise RuntimeError("Fallback search ke liye title nahi mila.")
        fb = {k: v for k, v in opts.items() if k not in ("cookiefile", "format", "default_search")}
        fb["format"] = "bestaudio/best"
        cache = DATA_DIR / "audio_cache"
        cache.mkdir(parents=True, exist_ok=True)
        files = sorted(cache.glob("*"), key=lambda f: f.stat().st_mtime)
        for old in files[:-15]:
            old.unlink(missing_ok=True)
        fb["outtmpl"] = str(cache / "%(id)s.%(ext)s")
        with yt_dlp.YoutubeDL(fb) as ydl:
            info = ydl.extract_info(f"scsearch1:{q}", download=True)
            if not info:
                raise RuntimeError("Fallback search khali aaya.")
            if info.get("entries"):
                info = next((e for e in info["entries"] if e), None)
                if not info:
                    raise RuntimeError("Fallback mein koi gaana nahi mila.")
            path = None
            for d in info.get("requested_downloads") or []:
                path = d.get("filepath") or path
            if not path or not Path(path).is_file():
                path = ydl.prepare_filename(info)
            if not Path(path).is_file():
                raise RuntimeError("Downloaded audio file nahi mili.")
            info = dict(info)
            info["url"] = path
            return _to_track(info, False)

    def _extract() -> Track:
        try:
            return _youtube()
        except Exception as yt_err:
            log.warning("YouTube extract fail (%s); SoundCloud fallback try kar raha hoon", str(yt_err)[:200])
            try:
                return _soundcloud()
            except Exception:
                log.exception("fallback bhi fail")
                raise yt_err

    return await loop.run_in_executor(None, _extract)


def build_stream(track: Track) -> MediaStream:
    if track.is_video:
        return MediaStream(
            track.stream_url,
            audio_parameters=AudioQuality.HIGH,
            video_parameters=VideoQuality.HD_720p,
        )
    return MediaStream(
        track.stream_url,
        audio_parameters=AudioQuality.HIGH,
    )


def build_now_playing_keyboard(paused: bool = False) -> InlineKeyboardMarkup:
    pause_btn = (
        InlineKeyboardButton(f"▶️ {to_small_caps('resume')}", callback_data="ctrl:resume")
        if paused
        else InlineKeyboardButton(f"⏸️ {to_small_caps('pause')}", callback_data="ctrl:pause")
    )
    return InlineKeyboardMarkup(
        [
            [
                pause_btn,
                InlineKeyboardButton(f"⏭️ {to_small_caps('skip')}", callback_data="ctrl:skip"),
                InlineKeyboardButton(f"⏹️ {to_small_caps('stop')}", callback_data="ctrl:stop"),
            ],
            [
                InlineKeyboardButton(f"🗑️ {to_small_caps('delete card')}", callback_data="ctrl:del_thumb"),
            ],
        ]
    )


# ==================== PERMISSIONS & MESSAGE HELPERS ====================
async def invite_assistant(client: Client, chat) -> tuple[bool, str]:
    from pyrogram.errors import UserAlreadyParticipant
    try:
        a_me = await assistant.get_me()
        try:
            await client.get_chat_member(chat.id, a_me.id)
            return True, f"✅ {to_small_caps('assistant is already here. use /play')}."
        except Exception:
            pass
        try:
            link = chat.username and f"https://t.me/{chat.username}" or await client.export_chat_invite_link(chat.id)
        except Exception:
            return False, (
                "👋 Please make me an admin with \"Invite users via link\" permission, "
                "and I'll invite my assistant automatically."
            )
        try:
            await assistant.join_chat(link)
        except UserAlreadyParticipant:
            pass
        return True, f"✅ {to_small_caps('assistant joined. use /play <song>')}."
    except Exception as exc:
        log.exception("invite_assistant failed chat=%s", getattr(chat, "id", None))
        return False, f"⚠️ Assistant invite failed ({str(exc)[:80]})."


def is_group_chat(message: Optional[Message]) -> bool:
    return bool(
        message
        and message.chat
        and message.chat.type in {ChatType.GROUP, ChatType.SUPERGROUP}
    )


async def delete_command_message(message: Message) -> None:
    try:
        await message.delete()
    except Exception:
        pass


async def is_chat_admin(client: Client, chat_id: int, user_id: int) -> bool:
    if is_owner(user_id):
        return True
    try:
        member = await client.get_chat_member(chat_id, user_id)
        return member.status in {ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER}
    except Exception:
        log.exception("Admin status check failed in chat=%s user=%s", chat_id, user_id)
        return False


AUTH_ACTIONS = {"skip", "stop"}


async def can_control_playback(
    client: Client, chat_id: int, user_id: int, action: str = ""
) -> bool:
    """Owners: everything in all groups. Admins: everything. /auth users: skip and stop."""
    if is_owner(user_id) or await is_chat_admin(client, chat_id, user_id):
        return True
    return action in AUTH_ACTIONS and auth_store.is_authorized(chat_id, user_id)


def extract_query(message: Message) -> str:
    parts = message.text.split(maxsplit=1) if message.text else []
    if len(parts) > 1 and parts[1].strip():
        return parts[1].strip()
    if message.reply_to_message:
        replied = (
            message.reply_to_message.text
            or message.reply_to_message.caption
            or ""
        ).strip()
        if replied:
            return replied
    return ""


def parse_target_user_id(message: Message) -> Optional[int]:
    if message.reply_to_message and message.reply_to_message.from_user:
        return message.reply_to_message.from_user.id
    if message.text:
        match = re.search(r"\b(\d{5,})\b", message.text)
        if match:
            return int(match.group(1))
    return None


async def safe_leave_call(chat_id: int) -> None:
    if calls is None:
        return
    try:
        await calls.leave_call(chat_id)
    except Exception:
        pass


def mention(user_id: int, name: str = "") -> str:
    name = (name or "User").replace("[", "").replace("]", "")[:40]
    return f"[{name}](tg://user?id={user_id})"


async def resolve_target(client: Client, message: Message):
    if message.reply_to_message and message.reply_to_message.from_user:
        return message.reply_to_message.from_user
    for ent in message.entities or []:
        if ent.user:
            return ent.user
    parts = (message.text or "").split()[1:]
    for p in parts:
        p = p.strip()
        if p.lstrip("-").isdigit() or p.startswith("@"):
            try:
                return await client.get_users(int(p) if p.lstrip("-").isdigit() else p)
            except Exception:
                return None
    return None


async def send_now_playing_card(chat_id: int, track: Track) -> None:
    paused = is_paused[chat_id]
    elapsed = track.elapsed_sec(paused=paused)
    caption = (
        f"▶️ **{to_small_caps('now playing')}** ({to_small_caps(track.media_type)})\n\n"
        f"🎵 **{to_small_caps('title')}:** {track.title}\n"
        f"👤 **{to_small_caps('requested by')}:** {mention(track.requested_by, track.requested_name)}\n"
        f"⏱️ **{to_small_caps('duration')}:** `{_fmt_dur(elapsed)}` / `{_fmt_dur(track.duration_sec)}`"
    )
    caption = with_brand(caption)
    keyboard = build_now_playing_keyboard(paused=paused)
    if bot is None:
        return

    sent: Optional[Message] = None
    tmp_thumb: Optional[Path] = None

    if track.thumbnail:
        loop = asyncio.get_running_loop()
        candidate = BASE_DIR / f"thumb_{abs(chat_id)}.jpg"
        tmp_thumb = await loop.run_in_executor(
            None, _download_thumbnail_sync, track.thumbnail, candidate
        )
        if tmp_thumb and tmp_thumb.exists():
            card_path = await loop.run_in_executor(
                None,
                _render_modern_card_sync,
                tmp_thumb,
                track.title,
                track.requested_name,
                track.duration_sec,
                elapsed,
                track.media_type,
            )
            if card_path:
                tmp_thumb.unlink(missing_ok=True)
                tmp_thumb = card_path

    if tmp_thumb and tmp_thumb.exists():
        try:
            sent = await bot.send_photo(
                chat_id=chat_id,
                photo=str(tmp_thumb),
                caption=caption,
                reply_markup=keyboard,
            )
        except Exception as exc:
            log.warning("Thumbnail photo send failed for %s: %s", track.title, exc)
        finally:
            try:
                tmp_thumb.unlink(missing_ok=True)
            except Exception:
                pass

    if sent is None:
        sent = await bot.send_message(
            chat_id=chat_id,
            text=caption,
            reply_markup=keyboard,
        )

    if sent:
        now_playing_msg_id[chat_id] = sent.id


# ==================== PLAYBACK & QUEUE ENGINE ====================
async def play_with_retry(chat_id: int, stream) -> None:
    assert calls is not None
    last_exc: Optional[BaseException] = None
    for attempt in range(PLAY_ATTEMPTS):
        try:
            await asyncio.wait_for(calls.play(chat_id, stream), timeout=PLAY_TIMEOUT)
            return
        except asyncio.TimeoutError as exc:
            last_exc = exc
            log.warning("calls.play timed out chat=%s attempt=%s", chat_id, attempt + 1)
            await safe_leave_call(chat_id)
            await asyncio.sleep(1)
    raise TimeoutError("Voice chat join timed out, dobara try karein") from last_exc


async def play_next_in_chat(chat_id: int) -> None:
    if calls is None:
        return

    async with chat_locks[chat_id]:
        while True:
            q = queues[chat_id]
            if not q:
                now_playing[chat_id] = None
                is_paused[chat_id] = False
                now_playing_msg_id[chat_id] = None
                await safe_leave_call(chat_id)
                return

            track = q.popleft()
            track.started_at = time.monotonic()
            track.paused_accum = 0.0
            track.paused_at = None
            now_playing[chat_id] = track
            is_paused[chat_id] = False
            stream = build_stream(track)

            try:
                await play_with_retry(chat_id, stream)
                last_play_at[chat_id] = time.monotonic()
                await send_now_playing_card(chat_id, track)
                return
            except Exception as exc:
                log.exception("Playback failed in chat=%s track=%s", chat_id, track.title)
                now_playing[chat_id] = None
                if bot is not None:
                    try:
                        await bot.send_message(
                            chat_id=chat_id,
                            text=with_brand(f"❌ **{track.title}** play nahi ho saka: `{exc}`"),
                        )
                    except Exception:
                        pass


async def perform_pause(chat_id: int) -> tuple[bool, str]:
    if calls is None:
        return False, "Voice call service ready nahi hai."
    track = now_playing[chat_id]
    if track is None:
        return False, "Abhi kuch play nahi ho raha."
    if is_paused[chat_id]:
        return False, "Stream pehle se pause hai."
    await calls.pause_stream(chat_id)
    is_paused[chat_id] = True
    track.paused_at = time.monotonic()
    return True, f"⏸️ {to_small_caps('playback paused')}."


async def perform_resume(chat_id: int) -> tuple[bool, str]:
    if calls is None:
        return False, "Voice call service ready nahi hai."
    track = now_playing[chat_id]
    if track is None:
        return False, "Resume karne ke liye koi active track nahi hai."
    if not is_paused[chat_id]:
        return False, "Stream pehle se chal raha hai."
    await calls.resume_stream(chat_id)
    if track.paused_at is not None:
        track.paused_accum += max(0.0, time.monotonic() - track.paused_at)
        track.paused_at = None
    is_paused[chat_id] = False
    return True, f"▶️ {to_small_caps('playback resumed')}."


async def perform_stop(chat_id: int) -> str:
    async with chat_locks[chat_id]:
        queues[chat_id].clear()
        now_playing[chat_id] = None
        is_paused[chat_id] = False
        now_playing_msg_id[chat_id] = None
        await safe_leave_call(chat_id)
    return f"⏹️ {to_small_caps('playback stopped & queue cleared')}."


async def handle_play_request(client: Client, message: Message, is_video: bool) -> None:
    if not is_group_chat(message):
        await message.reply_text(with_brand("Ye command sirf group mein kaam karegi."))
        return

    chat_id = message.chat.id
    user_id = message.from_user.id if message.from_user else 0
    query = extract_query(message)
    cmd_name = "/vplay" if is_video else "/play"

    auth_store.register_group(chat_id)
    await delete_command_message(message)

    if not query:
        await client.send_message(
            chat_id=chat_id,
            text=with_brand(f"Usage: `{cmd_name} <song name or YouTube link>`"),
        )
        return

    status = await client.send_message(chat_id=chat_id, text=f"🔎 {to_small_caps('searching')}...")

    try:
        track = await extract_track(query=query, is_video=is_video, requested_by=user_id)
        track.requested_name = message.from_user.first_name if message.from_user else ""
    except Exception as exc:
        log.exception("Search/extract error in chat=%s query=%s", chat_id, query)
        await status.edit_text(with_brand(f"❌ Track nahi mila: `{exc}`"))
        return

    async with chat_locks[chat_id]:
        is_idle = now_playing[chat_id] is None and len(queues[chat_id]) == 0
        queues[chat_id].append(track)
        position = len(queues[chat_id])

    if is_idle:
        try:
            await status.delete()
        except Exception:
            pass
        await play_next_in_chat(chat_id)
    else:
        await status.edit_text(
            with_brand(f"➕ **{to_small_caps('queued')} #{position}:** {track.title}")
        )


async def handle_skip_request(client: Client, message: Message, cmd_label: str) -> None:
    if not is_group_chat(message):
        return

    chat_id = message.chat.id
    user_id = message.from_user.id if message.from_user else 0
    auth_store.register_group(chat_id)
    await delete_command_message(message)

    if not user_id or not await can_control_playback(client, chat_id, user_id, "skip"):
        await client.send_message(
            chat_id=chat_id,
            text=with_brand(f"⛔ Sirf Owner, Group Admins ya Authorized users hi `{cmd_label}` kar sakte hain."),
        )
        return

    if now_playing[chat_id] is None and not queues[chat_id]:
        await client.send_message(
            chat_id=chat_id,
            text=with_brand("Queue khali hai, kuch play nahi ho raha."),
        )
        return

    await client.send_message(
        chat_id=chat_id,
        text=with_brand(f"⏭️ {to_small_caps('moving to next track')}..."),
    )
    await play_next_in_chat(chat_id)


_seen_updates: "deque[tuple[int, int]]" = deque(maxlen=500)


async def _first_delivery(_, __, message: Message) -> bool:
    key = (message.chat.id if message.chat else 0, message.id)
    if key in _seen_updates:
        return False
    _seen_updates.append(key)
    return True


once = filters.create(_first_delivery)


def cmd(name: str):
    return filters.command(name) & once


COOKIES_SAVE_PATH = DATA_DIR / "cookies.txt"
_awaiting_cookies: set[int] = set()


def _looks_like_cookies(text: str) -> bool:
    lines = [l for l in text.splitlines() if l.strip() and not l.startswith("#")]
    good = sum(1 for l in lines if l.count("\t") >= 6)
    return good >= 3 and "youtube.com" in text


def save_cookies_text(text: str) -> None:
    tmp = COOKIES_SAVE_PATH.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(COOKIES_SAVE_PATH)


def register_handlers() -> None:
    assert bot is not None
    assert calls is not None

    @bot.on_message(filters.private & ~filters.me, group=-1)
    async def track_dm_users(client: Client, message: Message) -> None:
        if message.from_user and not message.from_user.is_bot:
            _track_dm_user(message.from_user)
        message.continue_propagation()

    @bot.on_message(filters.private & filters.command("setwelcome") & once)
    async def cmd_setwelcome(client: Client, message: Message) -> None:
        if not message.from_user or not is_owner(message.from_user.id):
            return

        parts = (message.text or message.caption or "").split(maxsplit=1)
        arg_text = parts[1].strip() if len(parts) > 1 else ""
        src = message.reply_to_message or message

        media_type = None
        media_obj = None
        ext = ""
        if src.photo:
            media_type, media_obj, ext = "photo", src.photo, ".jpg"
        elif src.video:
            media_type, media_obj, ext = "video", src.video, ".mp4"
        elif src.animation:
            media_type, media_obj, ext = "animation", src.animation, ".mp4"
        elif src.document:
            media_type, media_obj, ext = "document", src.document, Path(src.document.file_name or "file.bin").suffix or ".bin"

        reply_caption = (src.caption or src.text or "").strip() if message.reply_to_message else ""
        final_text = arg_text or reply_caption
        if not final_text and not media_obj:
            await message.reply_text(
                "Usage: Kisi photo/video/file ko reply karke `/setwelcome <text>` bhejo, "
                "ya media ke caption mein `/setwelcome <text>` likho."
            )
            return

        saved_media_path = None
        if media_obj is not None:
            WELCOME_MEDIA_DIR.mkdir(parents=True, exist_ok=True)
            for old in WELCOME_MEDIA_DIR.glob("welcome_*"):
                old.unlink(missing_ok=True)
            dest = WELCOME_MEDIA_DIR / f"welcome_{media_type}{ext}"
            dl = await client.download_media(src, file_name=str(dest))
            if dl:
                saved_media_path = str(dl)

        cfg = _load_welcome_config()
        if final_text:
            cfg["text"] = final_text
        if saved_media_path:
            cfg["media_type"] = media_type
            cfg["media_file"] = saved_media_path
        _save_welcome_config(cfg)
        await message.reply_text(f"✅ {to_small_caps('welcome media + text saved')}.")

    @bot.on_message(filters.private & filters.command("setabout") & once)
    async def cmd_setabout(client: Client, message: Message) -> None:
        if not message.from_user or not is_owner(message.from_user.id):
            return
        parts = (message.text or "").split(maxsplit=1)
        about_text = parts[1].strip() if len(parts) > 1 else ""
        if not about_text and message.reply_to_message:
            about_text = (message.reply_to_message.text or message.reply_to_message.caption or "").strip()
        if not about_text:
            await message.reply_text("Usage: `/setabout <about text>`")
            return
        _set_about_text(about_text)
        await message.reply_text(f"✅ {to_small_caps('about updated')}.")

    @bot.on_message(filters.private & filters.command("help") & once)
    async def cmd_help(client: Client, message: Message) -> None:
        await message.reply_text(HELP_TEXT)

    @bot.on_message(filters.private & filters.command("users") & once)
    async def cmd_users(client: Client, message: Message) -> None:
        if not message.from_user or not is_owner(message.from_user.id):
            return
        if not _dm_users:
            await message.reply_text("Abhi koi user nahi hai.")
            return
        lines = [f"👥 Total users: {len(_dm_users)}\n"]
        for i, (uid, u) in enumerate(_dm_users.items(), 1):
            uname = f" @{u['username']}" if u.get("username") else ""
            lines.append(f"{i}. {u['name']}{uname} ({uid}) — {u['first_seen']}")
        text = "\n".join(lines)
        for i in range(0, len(text), 4000):
            await message.reply_text(text[i:i + 4000])

    @bot.on_message(filters.private & filters.command("broadcast") & once)
    async def cmd_broadcast(client: Client, message: Message) -> None:
        if not message.from_user or not is_owner(message.from_user.id):
            return
        parts = (message.text or "").split(None, 1)
        note = parts[1].strip() if len(parts) > 1 else ""
        if not note:
            await message.reply_text("Use: /broadcast your note")
            return
        sent = failed = 0
        for uid in list(_dm_users):
            try:
                await client.send_message(int(uid), note)
                sent += 1
            except FloodWait as fw:
                await asyncio.sleep(fw.value + 1)
                try:
                    await client.send_message(int(uid), note)
                    sent += 1
                except Exception:
                    failed += 1
            except (UserIsBlocked, InputUserDeactivated, PeerIdInvalid):
                _dm_users.pop(uid, None)
                failed += 1
            except Exception:
                log.exception("broadcast to %s failed", uid)
                failed += 1
            await asyncio.sleep(0.05)
        _save_dm_users()
        await message.reply_text(f"📣 Broadcast done. Sent: {sent}, Failed/removed: {failed}")

    @bot.on_message(filters.private & filters.command("add") & once)
    async def cmd_add(client: Client, message: Message) -> None:
        if not get_owner_ids():
            await message.reply_text("OWNER_ID set nahi hai.")
            return
        if not message.from_user or not is_owner(message.from_user.id):
            return
        _awaiting_cookies.add(message.from_user.id)
        await message.reply_text(
            "YouTube cookies.txt (Netscape format) ki file yahan bhejo, ya uska text paste karo."
        )

    @bot.on_message(
        filters.private & (filters.document | filters.text)
        & ~filters.command(["add", "users", "broadcast", "setwelcome", "setabout", "help"]) & once
    )
    async def on_cookie_payload(client: Client, message: Message) -> None:
        if not message.from_user or not is_owner(message.from_user.id):
            return
        uid = message.from_user.id
        if uid not in _awaiting_cookies:
            return
        try:
            if message.document:
                if (message.document.file_size or 0) > 1_000_000:
                    await message.reply_text("File bahut badi hai.")
                    return
                path = await message.download(in_memory=True)
                text = bytes(path.getbuffer()).decode("utf-8", errors="ignore")
            else:
                text = message.text or ""
            if not _looks_like_cookies(text):
                await message.reply_text("Yeh valid cookies.txt nahi lag raha.")
                return
            save_cookies_text(text)
            _awaiting_cookies.discard(uid)
            await message.reply_text("Cookies save ho gayi. Ab /play try karo.")
        except Exception:
            log.exception("cookies save failed")
            await message.reply_text("Cookies save nahi hui, logs dekho.")

    @bot.on_message(
        filters.private & filters.text
        & ~filters.command(["add", "play", "vplay", "users", "broadcast", "setwelcome", "setabout", "help"]) & ~filters.me,
        group=1,
    )
    async def on_dm_song(client: Client, message: Message) -> None:
        if os.getenv("DM_VIDEO_ENABLED", "1").lower() not in ("1", "true", "yes", "on"):
            return
        user = message.from_user
        if not user or user.is_bot:
            return
        if is_owner(user.id) and user.id in _awaiting_cookies:
            return
        text = (message.text or "").strip()
        first_time = user.id not in _welcomed
        if first_time:
            _mark_welcomed(user.id)
        is_start = text.lower().startswith("/start")
        if first_time or is_start:
            await send_welcome_message(client, message.chat.id)
        if is_start or not text or text.startswith("/"):
            return
        kb = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(f"🎵 {to_small_caps('mp3')}", callback_data="dm:mp3"),
                    InlineKeyboardButton(f"🎬 {to_small_caps('mp4')}", callback_data="dm:mp4"),
                ]
            ]
        )
        sent = await message.reply_text(f"🔎 {text[:200]}\n\n{to_small_caps('choose format')}:", reply_markup=kb)
        dm_pending[(sent.chat.id, sent.id)] = text

    @bot.on_callback_query(filters.regex(r"^dm:(about|help)$"))
    async def on_dm_info(client: Client, query: CallbackQuery) -> None:
        action = query.data.split(":")[1]
        await query.answer()
        txt = _get_about_text() if action == "about" else HELP_TEXT
        if query.message:
            await query.message.reply_text(txt)

    @bot.on_callback_query(filters.regex(r"^dm:(mp3|mp4)$"))
    async def on_dm_format(client: Client, query: CallbackQuery) -> None:
        msg = query.message
        if not msg:
            return
        key = (msg.chat.id, msg.id)
        text = dm_pending.pop(key, None)
        if not text:
            await query.answer("Request expire ho gayi, dobara bhejo.", show_alert=True)
            return
        fmt = query.data.split(":")[1]
        await query.answer()
        try:
            await msg.delete()
        except Exception:
            pass
        processing = await client.send_message(msg.chat.id, f"⏳ {to_small_caps('processing your query')}...")
        path: Optional[Path] = None
        try:
            loop = asyncio.get_running_loop()
            if fmt == "mp3":
                await client.send_chat_action(msg.chat.id, ChatAction.UPLOAD_AUDIO)
                path, title = await loop.run_in_executor(None, _download_mp3_sync, text)
            else:
                await client.send_chat_action(msg.chat.id, ChatAction.UPLOAD_VIDEO)
                path, title = await loop.run_in_executor(None, _download_mp4_sync, text)
            if path.stat().st_size > DM_MAX_BYTES:
                await client.send_message(msg.chat.id, "File is too large 🙏")
                return
            if fmt == "mp3":
                await client.send_audio(msg.chat.id, str(path), title=title)
            else:
                vw, vh, vdur = await loop.run_in_executor(None, _probe_video_sync, path)
                await client.send_video(
                    msg.chat.id, str(path), caption=title, width=vw, height=vh,
                    duration=vdur, supports_streaming=True, file_name=title[:100] + ".mp4",
                )
            await client.send_message(msg.chat.id, THANKS_TEXT)
        except Exception as exc:
            log.exception("dm song failed")
            await client.send_message(msg.chat.id, f"Song nahi mila, dobara try karo. ({str(exc)[:100]})")
        finally:
            try:
                await processing.delete()
            except Exception:
                pass
            if path:
                try:
                    path.unlink()
                except OSError:
                    pass

    @bot.on_chat_member_updated(filters.group)
    async def on_bot_added(client: Client, update) -> None:
        new = update.new_chat_member
        me = await client.get_me()
        if not new or not new.user or new.user.id != me.id:
            return
        if new.status not in (ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR):
            return
        if update.old_chat_member and update.old_chat_member.status in (
            ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR
        ):
            return
        chat = update.chat
        auth_store.register_group(chat.id)
        _, note = await invite_assistant(client, chat)
        try:
            await client.send_message(chat.id, with_brand(note))
        except Exception:
            log.exception("on_bot_added notify failed")

    @bot.on_message(cmd("play"))
    async def cmd_play(client: Client, message: Message) -> None:
        await handle_play_request(client, message, is_video=False)

    @bot.on_message(cmd("vplay"))
    async def cmd_vplay(client: Client, message: Message) -> None:
        await handle_play_request(client, message, is_video=True)

    @bot.on_message(cmd("skip"))
    async def cmd_skip(client: Client, message: Message) -> None:
        await handle_skip_request(client, message, "/skip")

    @bot.on_message(cmd("next"))
    async def cmd_next(client: Client, message: Message) -> None:
        await handle_skip_request(client, message, "/next")

    @bot.on_message(cmd("pause"))
    async def cmd_pause(client: Client, message: Message) -> None:
        if not is_group_chat(message):
            return
        chat_id = message.chat.id
        user_id = message.from_user.id if message.from_user else 0
        auth_store.register_group(chat_id)
        await delete_command_message(message)

        if not user_id or not await can_control_playback(client, chat_id, user_id, "pause"):
            await client.send_message(
                chat_id=chat_id,
                text=with_brand("⛔ Sirf Owner ya Group Admins hi `/pause` kar sakte hain."),
            )
            return

        try:
            _, status_text = await perform_pause(chat_id)
            await client.send_message(chat_id=chat_id, text=with_brand(status_text))
        except Exception as exc:
            log.exception("Pause failed in chat=%s", chat_id)
            await client.send_message(chat_id=chat_id, text=with_brand(f"❌ Pause nahi ho saka: `{exc}`"))

    @bot.on_message(cmd("resume"))
    async def cmd_resume(client: Client, message: Message) -> None:
        if not is_group_chat(message):
            return
        chat_id = message.chat.id
        user_id = message.from_user.id if message.from_user else 0
        auth_store.register_group(chat_id)
        await delete_command_message(message)

        if not user_id or not await can_control_playback(client, chat_id, user_id, "resume"):
            await client.send_message(
                chat_id=chat_id,
                text=with_brand("⛔ Sirf Owner ya Group Admins hi `/resume` kar sakte hain."),
            )
            return

        try:
            _, status_text = await perform_resume(chat_id)
            await client.send_message(chat_id=chat_id, text=with_brand(status_text))
        except Exception as exc:
            log.exception("Resume failed in chat=%s", chat_id)
            await client.send_message(chat_id=chat_id, text=with_brand(f"❌ Resume nahi ho saka: `{exc}`"))

    @bot.on_message(cmd("stop"))
    async def cmd_stop(client: Client, message: Message) -> None:
        if not is_group_chat(message):
            return
        chat_id = message.chat.id
        user_id = message.from_user.id if message.from_user else 0
        auth_store.register_group(chat_id)
        await delete_command_message(message)

        if not user_id or not await can_control_playback(client, chat_id, user_id, "stop"):
            await client.send_message(
                chat_id=chat_id,
                text=with_brand("⛔ Sirf Owner, Group Admins ya Authorized users hi `/stop` kar sakte hain."),
            )
            return

        status_text = await perform_stop(chat_id)
        await client.send_message(chat_id=chat_id, text=with_brand(status_text))

    @bot.on_message(cmd("auth"))
    async def cmd_auth(client: Client, message: Message) -> None:
        if not is_group_chat(message):
            return
        chat_id = message.chat.id
        user_id = message.from_user.id if message.from_user else 0
        target_user_id = parse_target_user_id(message)
        auth_store.register_group(chat_id)
        await delete_command_message(message)

        if not user_id or not await is_chat_admin(client, chat_id, user_id):
            await client.send_message(
                chat_id=chat_id,
                text=with_brand("⛔ Sirf Owner ya Group Admins hi kisi user ko `/auth` kar sakte hain."),
            )
            return

        if not target_user_id:
            await client.send_message(
                chat_id=chat_id,
                text=with_brand("Usage: Reply karke `/auth` likhein ya `/auth <user_id>` bhejein."),
            )
            return

        auth_store.add_auth_user(chat_id, target_user_id)
        await client.send_message(
            chat_id=chat_id,
            text=with_brand(f"✅ User `{target_user_id}` ko **Authorized** kar diya gaya."),
        )

    @bot.on_message(cmd("unauth"))
    async def cmd_unauth(client: Client, message: Message) -> None:
        if not is_group_chat(message):
            return
        chat_id = message.chat.id
        user_id = message.from_user.id if message.from_user else 0
        target_user_id = parse_target_user_id(message)
        auth_store.register_group(chat_id)
        await delete_command_message(message)

        if not user_id or not await is_chat_admin(client, chat_id, user_id):
            await client.send_message(
                chat_id=chat_id,
                text=with_brand("⛔ Sirf Owner ya Group Admins hi kisi user ko `/unauth` kar sakte hain."),
            )
            return

        if not target_user_id:
            await client.send_message(
                chat_id=chat_id,
                text=with_brand("Usage: Reply karke `/unauth` likhein ya `/unauth <user_id>` bhejein."),
            )
            return

        removed = auth_store.remove_auth_user(chat_id, target_user_id)
        status_text = (
            f"🗑️ User `{target_user_id}` ko Authorized list se hata diya gaya."
            if removed
            else f"ℹ️ User `{target_user_id}` pehle se Authorized list mein nahi tha."
        )
        await client.send_message(chat_id=chat_id, text=with_brand(status_text))

    # ---------- Moderation ----------
    async def _mod(client: Client, message: Message, name: str) -> None:
        if not is_group_chat(message):
            return
        chat_id = message.chat.id
        actor = message.from_user.id if message.from_user else 0
        await delete_command_message(message)
        if not actor or not await is_chat_admin(client, chat_id, actor):
            await client.send_message(chat_id, with_brand(f"⛔ Sirf Owner ya Group Admins `/{name}` use kar sakte hain."))
            return
        user = await resolve_target(client, message)
        if not user:
            await client.send_message(
                chat_id,
                with_brand(f"Usage: `/{name}` reply karke, ya mention / user_id / @username ke saath."),
            )
            return
        if is_owner(user.id) or (not is_owner(actor) and await is_chat_admin(client, chat_id, user.id)):
            await client.send_message(chat_id, with_brand(f"⚠️ Is user par `/{name}` nahi chalega."))
            return
        who = mention(user.id, user.first_name)
        try:
            if name == "ban":
                await client.ban_chat_member(chat_id, user.id)
                text = f"🔨 {who} ko **ban** kar diya gaya."
            elif name == "unban":
                await client.unban_chat_member(chat_id, user.id)
                text = f"✅ {who} ko **unban** kar diya gaya."
            elif name == "kick":
                await client.ban_chat_member(chat_id, user.id)
                await client.unban_chat_member(chat_id, user.id)
                text = f"👢 {who} ko group se **kick** kar diya gaya."
            elif name == "mute":
                await client.restrict_chat_member(chat_id, user.id, ChatPermissions())
                text = f"🔇 {who} ko **mute** kar diya gaya."
            else:
                await client.restrict_chat_member(
                    chat_id, user.id,
                    ChatPermissions(
                        can_send_messages=True, can_send_media_messages=True,
                        can_send_other_messages=True, can_send_polls=True,
                        can_add_web_page_previews=True, can_invite_users=True,
                    ),
                )
                text = f"🔊 {who} ko **unmute** kar diya gaya."
        except Exception as exc:
            text = f"❌ `/{name}` fail hua: `{exc}`"
        await client.send_message(chat_id, with_brand(text))

    for _name in ("ban", "unban", "kick", "mute", "unmute"):
        def _make(n):
            async def handler(client: Client, message: Message) -> None:
                await _mod(client, message, n)
            return handler
        bot.on_message(cmd(_name))(_make(_name))

    @bot.on_message(cmd("stream"))
    async def cmd_stream(client: Client, message: Message) -> None:
        if not is_group_chat(message):
            await message.reply_text(with_brand("Ye command sirf group mein kaam karegi."))
            return
        chat_id = message.chat.id
        user_id = message.from_user.id if message.from_user else 0
        src = message.reply_to_message or message
        media = (
            src.audio or src.voice or src.video or src.video_note
            or src.animation or src.document
        )
        if not media or (src.document and not (src.document.mime_type or "").startswith(("audio/", "video/"))):
            await message.reply_text(with_brand("Usage: kisi audio / voice note / video ko reply karke `/stream` likho."))
            return
        is_video = bool(
            src.video or src.video_note or src.animation
            or (src.document and (src.document.mime_type or "").startswith("video/"))
        )
        auth_store.register_group(chat_id)
        await delete_command_message(message)
        status = await client.send_message(chat_id, f"⬇️ {to_small_caps('downloading media')}...")
        try:
            cache = DATA_DIR / "audio_cache"
            cache.mkdir(parents=True, exist_ok=True)
            for old in sorted(cache.glob("*"), key=lambda f: f.stat().st_mtime)[:-15]:
                old.unlink(missing_ok=True)
            path = await client.download_media(src, file_name=str(cache) + "/")
            if not path:
                raise RuntimeError("Download fail hua.")
        except Exception as exc:
            log.exception("stream download failed chat=%s", chat_id)
            await status.edit_text(with_brand(f"❌ Media download nahi hua: `{exc}`"))
            return
        title = (
            getattr(media, "title", None) or getattr(media, "file_name", None)
            or ("Voice Note" if src.voice else "Telegram Media")
        )
        track = Track(
            title=str(title), stream_url=str(path), is_video=is_video, requested_by=user_id,
            requested_name=message.from_user.first_name if message.from_user else "",
            duration_sec=getattr(media, "duration", None),
        )
        async with chat_locks[chat_id]:
            is_idle = now_playing[chat_id] is None and len(queues[chat_id]) == 0
            queues[chat_id].append(track)
            position = len(queues[chat_id])
        if is_idle:
            try:
                await status.delete()
            except Exception:
                pass
            await play_next_in_chat(chat_id)
        else:
            await status.edit_text(with_brand(f"➕ **{to_small_caps('queued')} #{position}:** {track.title}"))

    @bot.on_callback_query(filters.regex(r"^ctrl:"))
    async def on_control_callback(client: Client, query: CallbackQuery) -> None:
        msg = query.message
        if not is_group_chat(msg) or not query.from_user:
            await query.answer("Ye button sirf group mein kaam karta hai.", show_alert=True)
            return

        assert msg is not None
        chat_id = msg.chat.id
        user_id = query.from_user.id
        auth_store.register_group(chat_id)

        action = (query.data or "").split(":", maxsplit=1)[-1]

        if not await can_control_playback(client, chat_id, user_id, action):
            await query.answer(
                "Authorized users sirf Skip aur Stop use kar sakte hain. Baaki buttons sirf Owner ya Group Admins ke liye hain!",
                show_alert=True,
            )
            return

        if action == "del_thumb":
            try:
                await msg.delete()
                if now_playing_msg_id[chat_id] == msg.id:
                    now_playing_msg_id[chat_id] = None
                await query.answer("Card delete kar diya gaya.")
            except Exception:
                await query.answer("Card delete nahi ho saka.", show_alert=True)
            return

        if action == "skip":
            if now_playing[chat_id] is None and not queues[chat_id]:
                await query.answer("Queue khali hai.", show_alert=True)
                return
            await query.answer("Skipping...")
            await client.send_message(chat_id=chat_id, text=with_brand(f"⏭️ {to_small_caps('moving to next track')}..."))
            await play_next_in_chat(chat_id)
            return

        if action == "pause":
            try:
                changed, status_text = await perform_pause(chat_id)
                if changed:
                    try:
                        await msg.edit_reply_markup(reply_markup=build_now_playing_keyboard(paused=True))
                    except Exception:
                        pass
                await query.answer(status_text, show_alert=not changed)
            except Exception as exc:
                await query.answer(f"Error: {exc}", show_alert=True)
            return

        if action == "resume":
            try:
                changed, status_text = await perform_resume(chat_id)
                if changed:
                    try:
                        await msg.edit_reply_markup(reply_markup=build_now_playing_keyboard(paused=False))
                    except Exception:
                        pass
                await query.answer(status_text, show_alert=not changed)
            except Exception as exc:
                await query.answer(f"Error: {exc}", show_alert=True)
            return

        if action == "stop":
            status_text = await perform_stop(chat_id)
            await query.answer("Stopped.")
            await client.send_message(chat_id=chat_id, text=with_brand(status_text))
            return

    @calls.on_update()
    async def on_call_update(_: PyTgCalls, update: Update) -> None:
        if isinstance(update, StreamEnded):
            chat_id = update.chat_id
            if time.monotonic() - last_play_at[chat_id] < 3:
                return
            log.info("Stream ended in chat=%s, moving to next track", chat_id)
            await play_next_in_chat(chat_id)


# ==================== LIFECYCLE & RUNNER ====================
async def start_with_floodwait(client_obj: Client, label: str) -> None:
    from pyrogram.errors import AuthKeyDuplicated, FloodWait

    while True:
        try:
            await client_obj.start()
            return
        except AuthKeyDuplicated:
            log.error(
                "%s: AUTH_KEY_DUPLICATED - yeh session kisi doosri jagah chal raha hai. 60s baad retry.",
                label,
            )
            try:
                await client_obj.disconnect()
            except Exception:
                pass
            await asyncio.sleep(60)
        except FloodWait as exc:
            wait = int(getattr(exc, "value", 0) or 60) + 5
            log.warning("%s login FloodWait: sleeping %ss", label, wait)
            try:
                await client_obj.disconnect()
            except Exception:
                pass
            await asyncio.sleep(wait)


async def run_services() -> None:
    global bot, assistant, calls

    bot = Client(
        name="epic_music_bot_client",
        api_id=get_api_id(),
        api_hash=get_api_hash(),
        bot_token=get_bot_token(),
        in_memory=True,
    )
    assistant = Client(
        name="epic_music_assistant_client",
        api_id=get_api_id(),
        api_hash=get_api_hash(),
        session_string=get_string_session(),
        in_memory=True,
    )
    calls = PyTgCalls(assistant)

    register_handlers()

    try:
        await start_with_floodwait(assistant, "assistant")
        await calls.start()
        await start_with_floodwait(bot, "bot")
        me = await bot.get_me()
        log.info("Music Bot online as @%s", me.username or me.first_name)
        await idle()
    finally:
        for chat_id in list(now_playing.keys()):
            if now_playing[chat_id] is not None:
                await safe_leave_call(chat_id)
                now_playing[chat_id] = None
                is_paused[chat_id] = False
                now_playing_msg_id[chat_id] = None
        for client_obj in (assistant, bot):
            if client_obj is not None:
                try:
                    await client_obj.stop()
                except ConnectionError:
                    pass
                except Exception:
                    log.exception("Client stop karte waqt error aaya")
        auth_store.close()


def main() -> None:
    validate_config()
    try:
        asyncio.run(run_services())
    except KeyboardInterrupt:
        log.info("Shutdown signal mila (Ctrl+C). Bot band ho raha hai...")


if __name__ == "__main__":
    main()
