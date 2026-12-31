import os


def _get_int(name: str, default: int = 0) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


def _get_int_set(name: str) -> set[int]:
    raw = os.getenv(name, "")
    return {int(p.strip()) for p in raw.split(",") if p.strip().isdigit()}


def _get_str(name: str, default: str = "") -> str:
    val = os.getenv(name)
    return val.strip() if val is not None else default


API_ID: int = _get_int("API_ID", 0)
API_HASH: str = _get_str("API_HASH", "")
BOT_TOKEN: str = _get_str("BOT_TOKEN", "")
STRING_SESSION: str = _get_str("STRING_SESSION", "")

# Comma-separated owner IDs supported: e.g. OWNER_ID=123456789,987654321
OWNER_IDS: set[int] = _get_int_set("OWNER_ID")
OWNER_ID: int = next(iter(OWNER_IDS), 0)

BRAND_TAG: str = _get_str("BRAND_TAG", "")
DB_FILENAME: str = _get_str("DB_FILENAME", "musicbot.db")
AUTH_JSON_FILENAME: str = _get_str("AUTH_JSON_FILENAME", "auth_backup.json")
YTDL_COOKIES_FILE: str = _get_str("YTDL_COOKIES_FILE", "")
PLAY_TIMEOUT: int = _get_int("PLAY_TIMEOUT", 45)
