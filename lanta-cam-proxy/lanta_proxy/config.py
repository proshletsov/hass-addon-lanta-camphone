import hashlib
import hmac
import html
import ipaddress
import json
import logging
import os
import re
import secrets
import ssl
import tempfile
import time
import urllib.parse
from datetime import datetime, timedelta, timezone

from aiohttp import web

from . import VERSION  # noqa: F401  (пакетная версия доступна как config.VERSION)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("lanta-proxy")

api_ssl = ssl.create_default_context()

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
API_TOKEN_FILE = f"{DATA_DIR}/api_token"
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


def _opt_bool(value, default=False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    return str(value).strip().lower() in ("1", "true", "yes", "on")


_options = _load_options()
ARCHIVE_ENABLED = _opt_bool(_options.get("archive_enabled", True), True)
AUTO_SAVE_DVR_CLIP = _opt_bool(_options.get("auto_save_dvr_clip", True), True)
STORAGE_MODE = str(_options.get("storage_mode", "external") or "external")
EXTERNAL_STORAGE_PATH = str(_options.get("external_storage_path", "/media/Lanta_Archive") or "/media/Lanta_Archive")
ARCHIVE_RETENTION_DAYS = int(_options.get("archive_retention_days", 90) or 0)
ALLOW_UNAUTHENTICATED = _opt_bool(_options.get("allow_unauthenticated", False), False)
INSECURE_MEDIA_TLS = _opt_bool(_options.get("insecure_media_tls", False), False)
PUBLIC_BASE_URL = str(_options.get("public_base_url", "") or "").strip()
ALLOW_LEGACY_MUTATING_GET = _opt_bool(_options.get("allow_legacy_mutating_get", False), False)


def _make_media_ssl(insecure: bool):
    ctx = ssl.create_default_context()
    if insecure:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    return ctx


# Медиа-сессия по умолчанию проверяет TLS; ослабление — только явной опцией.
stream_ssl = _make_media_ssl(INSECURE_MEDIA_TLS)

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


_TLS_ERROR_NAMES = {
    "ClientConnectorCertificateError",
    "ClientConnectorSSLError",
    "ClientSSLError",
    "ServerFingerprintMismatch",
}


def _is_tls_error(exc, depth: int = 0) -> bool:
    if exc is None or depth > 4:
        return False
    if isinstance(exc, (ssl.SSLError, ssl.CertificateError)):
        return True
    if type(exc).__name__ in _TLS_ERROR_NAMES:
        return True
    cause = getattr(exc, "__cause__", None) or getattr(exc, "__context__", None)
    if cause is not None and cause is not exc:
        return _is_tls_error(cause, depth + 1)
    return False


def tls_error_hint(exc) -> str:
    """Подсказка в лог при ошибке TLS-сертификата (без деталей/секретов)."""
    if _is_tls_error(exc):
        return (
            " (TLS certificate verification failed; check the camera certificate "
            "or set insecure_media_tls: true for media streams)"
        )
    return ""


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


# ---------------------------------------------------------------------------
# Автогенерация API-токена и проверка публичного адреса/Host
# ---------------------------------------------------------------------------
_unauth_warning_logged = False
_insecure_tls_warning_logged = False
_public_base_warning_logged = False


def _atomic_write_secret(path: str, value: str):
    """Атомарно записать секрет в файл с правами 0600."""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        prefix=f".{os.path.basename(path)}.", suffix=".tmp", dir=directory
    )
    try:
        os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(value)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def ensure_api_token() -> str:
    """Загрузить/сгенерировать API-токен при старте (или оставить auth выключенным явно)."""
    global API_TOKEN, _unauth_warning_logged
    if ALLOW_UNAUTHENTICATED:
        if not _unauth_warning_logged:
            log.warning(
                "allow_unauthenticated=true: HTTP API authentication is DISABLED"
            )
            _unauth_warning_logged = True
        return API_TOKEN
    if API_TOKEN:
        return API_TOKEN
    tok = ""
    try:
        with open(API_TOKEN_FILE, "r", encoding="utf-8") as f:
            tok = f.read().strip()
    except FileNotFoundError:
        tok = ""
    except Exception as e:
        log.warning(
            "API token file %s read failed (%s); generating a new token",
            API_TOKEN_FILE,
            type(e).__name__,
        )
        tok = ""
    if tok:
        API_TOKEN = tok
        try:
            os.chmod(API_TOKEN_FILE, 0o600)
        except OSError:
            pass
        log.info("API token loaded from %s", API_TOKEN_FILE)
        return tok
    tok = secrets.token_urlsafe(32)
    try:
        _atomic_write_secret(API_TOKEN_FILE, tok)
        log.info("Generated API token and saved to %s (mode 0600)", API_TOKEN_FILE)
    except Exception as e:
        log.warning(
            "Failed to persist generated API token to %s (%s)",
            API_TOKEN_FILE,
            type(e).__name__,
        )
    API_TOKEN = tok
    return tok


def log_security_warnings():
    """Однократные предупреждения о выбранных политиках безопасности."""
    global _insecure_tls_warning_logged, _public_base_warning_logged
    if INSECURE_MEDIA_TLS and not _insecure_tls_warning_logged:
        log.warning(
            "insecure_media_tls=true: TLS certificate verification is DISABLED for media streams"
        )
        _insecure_tls_warning_logged = True
    if PUBLIC_BASE_URL and not _valid_public_base_url(PUBLIC_BASE_URL) and not _public_base_warning_logged:
        log.warning("public_base_url is invalid; falling back to validated Host header")
        _public_base_warning_logged = True


def _valid_public_base_url(value) -> bool:
    if not isinstance(value, str) or not value:
        return False
    v = value.strip()
    if v != value or any(ord(c) < 32 or c.isspace() for c in v):
        return False
    if any(ch in v for ch in '\\"\'<>`'):
        return False
    try:
        parts = urllib.parse.urlsplit(v)
        if parts.scheme not in ("http", "https"):
            return False
        if not parts.netloc or not parts.hostname:
            return False
        if parts.username or parts.password:
            return False
        if parts.query or parts.fragment:
            return False
        port = parts.port
        if port is not None and not (1 <= port <= 65535):
            return False
    except (ValueError, TypeError):
        return False
    return True


_HOSTNAME_LABEL_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$")


def _valid_host_header(host) -> bool:
    """Строгий Host: hostname[:port] или [ipv6][:port]."""
    if not isinstance(host, str) or not host or len(host) > 255:
        return False
    if any(ord(ch) < 33 or ord(ch) == 127 for ch in host):
        return False
    if any(ch in host for ch in ' \t\r\n@/\\?#"\'<>`'):
        return False
    if host.startswith("["):
        m = re.fullmatch(r"\[([0-9A-Fa-f:.]+)\](?::(\d{1,5}))?", host)
        if not m:
            return False
        try:
            ipaddress.IPv6Address(m.group(1))
        except ValueError:
            return False
        if m.group(2) is not None:
            port = int(m.group(2))
            if not (1 <= port <= 65535):
                return False
        return True
    if host.count(":") > 1:
        return False
    name, sep, port_s = host.partition(":")
    if sep:
        if not port_s.isdigit():
            return False
        port = int(port_s)
        if not (1 <= port <= 65535):
            return False
    if not name or len(name) > 253:
        return False
    labels = name.split(".")
    for label in labels:
        if not label or len(label) > 63 or not _HOSTNAME_LABEL_RE.fullmatch(label):
            return False
    return True
