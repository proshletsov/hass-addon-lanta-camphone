import hashlib
import hmac
import html
import json
import logging
import os
import re
import ssl
import time
import urllib.parse
from datetime import datetime, timedelta, timezone

from aiohttp import web

from . import VERSION  # noqa: F401  (пакетная версия доступна как config.VERSION)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("lanta-proxy")

api_ssl = ssl.create_default_context()

stream_ssl = ssl.create_default_context()
stream_ssl.check_hostname = False
stream_ssl.verify_mode = ssl.CERT_NONE

API_HOST = "mobile.lanta-net.ru"
API_IP = "37.128.241.40"
API_BASE = f"https://{API_HOST}"

PHONE_CFG = os.environ.get("LANTA_PHONE", "").strip()
TOKEN_CFG = os.environ.get("LANTA_TOKEN", "").strip()
HOUSE_CFG = os.environ.get("LANTA_HOUSE_ID", "").strip()
FLAT_CFG = os.environ.get("LANTA_FLAT_ID", "").strip()
API_TOKEN = os.environ.get("API_TOKEN", "").strip()
API_COOKIE_NAME = "lanta_api_session"
API_SESSION_TTL = 30 * 24 * 60 * 60
REFRESH_INT = int(os.environ.get("TOKEN_REFRESH_INTERVAL", "5400"))
PORT = int(os.environ.get("PORT", "8199"))
DATA_DIR = os.environ.get("LANTA_DATA_DIR", "/data").rstrip("/") or "/data"
STATE_FILE = f"{DATA_DIR}/lanta_auth.json"
GUEST_MODE_FILE = f"{DATA_DIR}/lanta_guest_mode.json"
WATERMARK_FILE = (
    "/data/plog_watermark.json"
    if DATA_DIR == "/data"
    else f"{DATA_DIR}/plog_watermark.json"
)

# MQTT / домофон
MQTT_HOST = os.environ.get("MQTT_HOST", "").strip()
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883") or 1883)
MQTT_USER = os.environ.get("MQTT_USER", "")
MQTT_PASS = os.environ.get("MQTT_PASS", "")
PLOG_POLL_INTERVAL = int(os.environ.get("PLOG_POLL_INTERVAL", "5"))
DEDUP_WINDOW = int(os.environ.get("DEDUP_WINDOW", "180"))
INTERCOM_POLL_INTERVAL = int(os.environ.get("INTERCOM_POLL_INTERVAL", "30"))

# Люди / лица / неизвестные лица
FACE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
PEOPLE_FILE = f"{DATA_DIR}/lanta_people.json"
FACES_IMG_DIR = f"{DATA_DIR}/faces_img"
UNKNOWN_FACES_FILE = f"{DATA_DIR}/unknown_faces.json"
UNKNOWN_IMG_DIR = f"{DATA_DIR}/unknown_img"


# Архив фото/логов событий — опции читаются напрямую из /data/options.json
def _load_options() -> dict:
    try:
        with open(f"{DATA_DIR}/options.json", "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


_options = _load_options()
ARCHIVE_ENABLED = bool(_options.get("archive_enabled", True))
AUTO_SAVE_DVR_CLIP = bool(_options.get("auto_save_dvr_clip", True))
STORAGE_MODE = str(_options.get("storage_mode", "external") or "external")
EXTERNAL_STORAGE_PATH = str(_options.get("external_storage_path", "/media/Lanta_Archive") or "/media/Lanta_Archive")
ARCHIVE_RETENTION_DAYS = int(_options.get("archive_retention_days", 90) or 0)

MSK = timezone(timedelta(hours=3))

EVENT_TYPES = {
    "1": "Звонок в домофон",
    "2": "Звонок в домофон",
    "3": "Открытие ключом",
    "4": "Открытие из приложения",
    "5": "Распознано лицо",
    "6": "Открытие по коду",
}

EVENT_SHORT = {"1": "звонок", "2": "звонок", "3": "ключ", "4": "приложение", "5": "лицо", "6": "код"}

DOOR_KEYWORDS = ("лифт", "двор", "подъезд", "лестница", "вход", "улица")

# Строгий маппинг objectId -> ID камеры (для записи ролика через go2rtc: cam_<id>)
DOOR_CAM_MAP = {
    "1063": 3986,   # Подъезд / двор
    "1059": 3987,   # Подъезд / лестница
    "1061": 3988,   # Лифт
}

DOOR_OBJECT_SLUG = {
    "1063": "двор",
    "1059": "лестница",
    "1061": "лифт",
}

DOOR_ALIAS = {
    "dvor": "1063",
    "lestnica": "1059",
    "lestnitsa": "1059",
    "lift": "1061",
}

PHONE_KEYS = {"phone", "userphone", "phonenumber", "mobilephone", "mobile", "phonestr"}


def norm_phone(p: str) -> str:
    d = "".join(c for c in (p or "") if c.isdigit())
    if len(d) == 11 and d.startswith("8"):
        return "7" + d[1:]
    return ("7" + d) if len(d) == 10 else d


def parse_dt(s) -> "datetime | None":
    if not s:
        return None
    try:
        return datetime.strptime(str(s), "%Y-%m-%d %H:%M:%S").replace(tzinfo=MSK)
    except Exception:
        return None


def _event_sort_key(ev: dict):
    return (str(ev.get("date") or ""), str(ev.get("uuid") or ""))


def _event_epoch(ev: dict) -> int:
    dt = parse_dt(ev.get("date"))
    return int(dt.timestamp()) if dt else 0


def _detailx(ev: dict) -> dict:
    dx = ev.get("detailX")
    return dx if isinstance(dx, dict) else {}


def esc(s) -> str:
    return html.escape(str(s), quote=True)


_URL_REDACT_RE = re.compile(r"(?i)([?&](?:token|access_token|key)=)[^&#\s\"']+")


def redact_url(url) -> str:
    if not url:
        return ""
    try:
        return _URL_REDACT_RE.sub(r"\1[REDACTED]", str(url))
    except Exception:
        return "[REDACTED_URL]"


def _parse_int(value, name: str = "value", default=None, min_value=None, max_value=None):
    if value is None or (isinstance(value, str) and value.strip() == ""):
        if default is not None:
            return default
        raise web.HTTPBadRequest(text=f"invalid {name}")
    try:
        num = int(str(value).strip())
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(text=f"invalid {name}")
    if min_value is not None and num < min_value:
        raise web.HTTPBadRequest(text=f"invalid {name}")
    if max_value is not None and num > max_value:
        raise web.HTTPBadRequest(text=f"invalid {name}")
    return num


def _parse_local_start(s):
    """datetime-local в MSK -> Unix timestamp."""
    if not s:
        return None
    try:
        dt = datetime.strptime(str(s), "%Y-%m-%dT%H:%M").replace(tzinfo=MSK)
        return int(dt.timestamp())
    except Exception:
        return None


def _slugify(s) -> str:
    """Строгая очистка сегмента имени файла: только буквы/цифры/дефис/подчёркивание."""
    out = []
    for ch in (s or ""):
        if ch.isalpha() or ch.isdigit() or ch in "-_":
            out.append(ch)
        else:
            out.append("_")
    res = re.sub(r"_+", "_", "".join(out)).strip("_")
    return res or "unknown"


def _door_slug(door: str, obj_id: str = "") -> str:
    """Короткое имя двери для файла: objectId -> скобки [...] -> очищенный door."""
    if obj_id in DOOR_OBJECT_SLUG:
        return DOOR_OBJECT_SLUG[obj_id]
    m = re.search(r"\[([^\]]+)\]", door or "")
    text = m.group(1) if m else (door or "")
    if "/" in text:
        text = text.rsplit("/", 1)[-1]
    return _slugify(text)[:25].lower()


def _who_label(person, is_known, code) -> str:
    if person and is_known:
        return person
    if code == "5" and not is_known:
        return person or "Неизвестный"
    if code == "6":
        return "По коду"
    if code in ("1", "2"):
        return "Гость"
    return "Посетитель"


def _make_recent_entry(dt_str, code, person, is_known, door, obj_id) -> dict:
    return {
        "dt": dt_str,
        "ev": EVENT_TYPES.get(code, code),
        "code": str(code),
        "who": _who_label(person, is_known, code),
        "door": _door_slug(door, obj_id),
    }


def _fmt_dt(ts_str) -> str:
    try:
        return datetime.fromisoformat(str(ts_str)).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return str(ts_str)


def find_phones(node, out=None):
    if out is None:
        out = set()
    if isinstance(node, list):
        for x in node:
            find_phones(x, out)
    elif isinstance(node, dict):
        for k, v in node.items():
            if k.lower() in PHONE_KEYS and isinstance(v, str):
                p = norm_phone(v)
                if len(p) >= 10:
                    out.add(p)
            if isinstance(v, (list, dict)):
                find_phones(v, out)
    return out


def _valid_face_id(fid) -> bool:
    return isinstance(fid, str) and bool(FACE_ID_RE.fullmatch(fid))


def _safe_face_path(base_dir: str, fid: str) -> str:
    if not _valid_face_id(fid):
        return ""
    base = os.path.realpath(base_dir)
    path = os.path.realpath(os.path.join(base, f"{fid}.jpg"))
    if not path.startswith(base + os.sep):
        return ""
    return path


# ---------------------------------------------------------------------------
# Авторизация HTTP API: Bearer/X-API-Key, подписанные cookie и Origin/Referer
# ---------------------------------------------------------------------------
PROTECTED_PATH_PREFIXES = (
    "/open_door",
    "/guest_access",
    "/dvr_clip",
    "/auth/tok",
    "/auth/req",
    "/auth/chk",
    "/refresh",
    "/debug_api",
    "/door_events",
    "/people",
    "/archive",
    "/face_img",
    "/unknown_img",
    "/event_preview",
)


def _is_protected_path(path: str) -> bool:
    for prefix in PROTECTED_PATH_PREFIXES:
        if path == prefix or path.startswith(prefix + "/"):
            return True
    return False


def _header_api_token(request) -> str:
    auth = (request.headers.get("Authorization") or "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    api_key = (request.headers.get("X-API-Key") or "").strip()
    if api_key:
        return api_key
    return ""


def _cookie_api_token(request) -> str:
    return (request.cookies.get(API_COOKIE_NAME) or "").strip()


def _request_api_token(request) -> str:
    return _header_api_token(request) or _cookie_api_token(request)


def _api_token_matches(value) -> bool:
    if not value or not API_TOKEN:
        return False
    try:
        return hmac.compare_digest(str(value).encode("utf-8"), API_TOKEN.encode("utf-8"))
    except Exception:
        return False


def _session_signature(exp_ts: int) -> str:
    return hmac.new(
        API_TOKEN.encode("utf-8"),
        str(exp_ts).encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _make_api_session_cookie() -> str:
    exp_ts = int(time.time()) + API_SESSION_TTL
    return f"{exp_ts}.{_session_signature(exp_ts)}"


def _verify_api_session_cookie(value) -> bool:
    if not value or not API_TOKEN or not isinstance(value, str):
        return False
    try:
        exp_raw, sig = value.split(".", 1)
        exp_ts = int(exp_raw)
    except (ValueError, AttributeError):
        return False
    if exp_ts < int(time.time()):
        return False
    try:
        expected = _session_signature(exp_ts)
        return hmac.compare_digest(sig.encode("utf-8"), expected.encode("utf-8"))
    except Exception:
        return False


def _origin_referer_matches_host(request) -> bool:
    host = (request.host or "").strip().lower()
    if not host:
        return False
    origin = (request.headers.get("Origin") or "").strip()
    referer = (request.headers.get("Referer") or "").strip()
    if not origin and not referer:
        return False
    for value in (origin, referer):
        if not value:
            continue
        netloc = urllib.parse.urlsplit(value).netloc.lower()
        if not netloc or netloc != host:
            return False
    return True


def _url_without_token(request) -> str:
    pairs = urllib.parse.parse_qsl(request.rel_url.raw_query_string, keep_blank_values=True)
    filtered = [(k, v) for k, v in pairs if k not in ("token", "api_token")]
    location = request.rel_url.raw_path or "/"
    if filtered:
        location = f"{location}?{urllib.parse.urlencode(filtered)}"
    return location


def _add_security_headers(resp):
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("X-Frame-Options", "DENY")
    return resp
