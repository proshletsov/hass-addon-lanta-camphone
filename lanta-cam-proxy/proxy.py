import asyncio, glob, hashlib, hmac, html, json, logging, os, re, shutil, signal, socket, ssl, tempfile, time, uuid
import urllib.parse
from bisect import bisect_left, bisect_right
from collections import deque
import aiohttp
import aiomqtt
from datetime import datetime, timezone, timedelta
from aiohttp import web
from aiohttp.abc import AbstractResolver

FFMPEG = os.environ.get("FFMPEG_PATH", "ffmpeg")
FFMPEG_BG_SEM = asyncio.Semaphore(3)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("lanta-proxy")

VERSION = "2.8.0"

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

cameras = {}
last_refresh = 0
_api_session = None
_stream_session = None
_api_resolver = None


class LantaResolver(AbstractResolver):
    def __init__(self):
        self._fallback_until = 0.0

    def mark_failure(self):
        if time.monotonic() >= self._fallback_until:
            log.warning(
                "LantaResolver: pin %s failed, fallback to system DNS for 300s",
                API_IP,
            )
        self._fallback_until = time.monotonic() + 300.0

    async def resolve(self, host, port=0, family=socket.AF_INET):
        if host == API_HOST and time.monotonic() >= self._fallback_until:
            return [{
                "hostname": host,
                "host": API_IP,
                "port": port or 443,
                "family": socket.AF_INET,
                "proto": 0,
                "flags": socket.AI_NUMERICHOST,
            }]
        loop = asyncio.get_running_loop()
        infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        return [{
            "hostname": host,
            "host": info[4][0],
            "port": info[4][1],
            "family": info[0],
            "proto": info[2],
            "flags": 0,
        } for info in infos]

    async def close(self):
        pass


MSK = timezone(timedelta(hours=3))


def _atomic_write_json(path: str, data, indent: int | None = 2):
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        prefix=f".{os.path.basename(path)}.", suffix=".tmp", dir=directory
    )
    try:
        os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=indent, ensure_ascii=False)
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


FACE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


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
# База имён людей (faces / keys / phones)
# ---------------------------------------------------------------------------
PEOPLE_FILE = f"{DATA_DIR}/lanta_people.json"
FACES_IMG_DIR = f"{DATA_DIR}/faces_img"
os.makedirs(FACES_IMG_DIR, exist_ok=True)
UNKNOWN_FACES_FILE = f"{DATA_DIR}/unknown_faces.json"
UNKNOWN_IMG_DIR = f"{DATA_DIR}/unknown_img"
os.makedirs(UNKNOWN_IMG_DIR, exist_ok=True)
people = {"faces": {}, "keys": {}, "phones": {}}
unknown_faces = {}   # faceId -> {face_id, uuid, date, door, img}


def load_people() -> dict:
    if os.path.exists(PEOPLE_FILE):
        try:
            with open(PEOPLE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            for sec in ("faces", "keys", "phones"):
                if isinstance(d.get(sec), dict):
                    people[sec] = {str(k): str(v) for k, v in d[sec].items()}
        except Exception as e:
            log.warning("people read error: %s", e)
    return people


def save_people():
    try:
        _atomic_write_json(PEOPLE_FILE, people)
    except Exception as e:
        log.warning("people write error: %s", e)


def load_unknown_faces() -> dict:
    if os.path.exists(UNKNOWN_FACES_FILE):
        try:
            with open(UNKNOWN_FACES_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict):
                for k, v in d.items():
                    if isinstance(v, dict):
                        unknown_faces[str(k)] = v
        except Exception as e:
            log.warning("unknown faces read error: %s", e)
    return unknown_faces


def save_unknown_faces():
    try:
        _atomic_write_json(UNKNOWN_FACES_FILE, unknown_faces)
    except Exception as e:
        log.warning("unknown faces write error: %s", e)


load_people()
load_unknown_faces()

# ---------------------------------------------------------------------------
# Глобальное состояние домофона / MQTT
# ---------------------------------------------------------------------------
door_state = {
    "settings": {},
    "last_event": None,
    "events": [],
    "last_uuid": "",
    "last_preview_bytes": b"",
    "last_preview_url": "",
}
faces_cache = {}          # faceId -> image url
flat_id_cache = ""
mqtt_client = None
mqtt_out = asyncio.Queue(maxsize=200)
last_seen = {}            # person -> {"ts": epoch, "objectId": str}
last_known_door = {}      # objectId -> timestamp последнего прохода СВОЕГО (is_known=True)
last_unknown_door = {}    # objectId -> timestamp последнего НЕИЗВЕСТНОГО лица на этой двери
token_status = {"valid": None, "reason": ""}
_plog_initialized = False
plog_watermark = {"last_uuid": "", "last_ts": 0, "day": ""}
_mqtt_subscribed_flat = ""
_mqtt_switch_cache = {}
_fast_poll_until = 0.0          # до этого момента plog опрашивается в быстром режиме (звонок)
recent_events = deque(maxlen=20)   # компактная история: [{dt, ev, code, who, door}]
_seen_uuids = deque(maxlen=100)    # защита от повторного добавления одного uuid
_last_seen_cleanup_at = 0.0

EVENT_TYPES = {
    "1": "Звонок в домофон",
    "2": "Звонок в домофон",
    "3": "Открытие ключом",
    "4": "Открытие из приложения",
    "5": "Распознано лицо",
    "6": "Открытие по коду",
}


# ---------------------------------------------------------------------------
# Вспомогательные функции
# ---------------------------------------------------------------------------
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


def load_plog_watermark() -> bool:
    global plog_watermark
    if not os.path.exists(WATERMARK_FILE):
        return False
    try:
        with open(WATERMARK_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        if not isinstance(d, dict):
            return False
        last_uuid = str(d.get("last_uuid") or "")
        try:
            last_ts = int(d.get("last_ts") or 0)
        except (TypeError, ValueError):
            last_ts = 0
        day = str(d.get("day") or "")
        if not last_uuid and last_ts <= 0:
            return False
        plog_watermark = {"last_uuid": last_uuid, "last_ts": last_ts, "day": day}
        door_state["last_uuid"] = last_uuid
        log.info(
            "plog watermark loaded: day=%s last_uuid=%s last_ts=%s",
            day, last_uuid, last_ts,
        )
        return True
    except Exception as e:
        log.warning("plog watermark read error: %s", e)
        return False


def save_plog_watermark() -> bool:
    try:
        _atomic_write_json(WATERMARK_FILE, plog_watermark)
        return True
    except Exception as e:
        log.warning("plog watermark write error: %s", e)
        return False


def _set_plog_watermark(ev: dict, day: str, persist: bool = True):
    global plog_watermark
    last_uuid = str(ev.get("uuid") or "")
    last_ts = _event_epoch(ev)
    plog_watermark = {"last_uuid": last_uuid, "last_ts": last_ts, "day": day}
    door_state["last_uuid"] = last_uuid
    if persist:
        save_plog_watermark()


guest_mode = {"mode": None, "until": ""}
guest_req_seq = 0
_guest_lock = asyncio.Lock()


def load_guest_mode():
    global guest_mode
    if os.path.exists(GUEST_MODE_FILE):
        try:
            with open(GUEST_MODE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict) and d.get("mode") in (None, "1h", "3h"):
                guest_mode = {"mode": d.get("mode"), "until": str(d.get("until") or "")}
        except Exception as e:
            log.warning("guest_mode read error: %s", e)
    return guest_mode


def save_guest_mode(mode, until=""):
    global guest_mode
    guest_mode = {"mode": mode, "until": until if mode else ""}
    try:
        _atomic_write_json(GUEST_MODE_FILE, guest_mode, indent=None)
    except Exception as e:
        log.warning("guest_mode write error: %s", e)


load_guest_mode()
_plog_initialized = load_plog_watermark()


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


def _ffmpeg_env():
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}


def _kill_process_group(proc):
    if proc is None or proc.returncode is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.kill()
        except ProcessLookupError:
            pass


async def _terminate_ffmpeg(proc):
    _kill_process_group(proc)
    if proc is not None and proc.returncode is None:
        try:
            await proc.wait()
        except Exception:
            pass


PHONE_KEYS = {"phone", "userphone", "phonenumber", "mobilephone", "mobile", "phonestr"}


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


def save_state(st: dict):
    try:
        _atomic_write_json(STATE_FILE, st)
    except Exception as e:
        log.warning("state write error: %s", e)


def load_state() -> dict:
    st = {"token": "", "device_token": str(uuid.uuid4()), "phone": norm_phone(PHONE_CFG)}
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                st.update(json.load(f))
        except Exception as e:
            log.warning("State read error: %s", e)
    if TOKEN_CFG:
        clean = TOKEN_CFG.replace("Bearer ", "").strip()
        if clean and st.get("token") != clean:
            st["token"] = clean
    if PHONE_CFG and not st.get("phone"):
        st["phone"] = norm_phone(PHONE_CFG)
    save_state(st)
    return st


state = load_state()


def set_token_status(valid: bool, reason: str = ""):
    if token_status.get("valid") != valid or token_status.get("reason") != reason:
        token_status["valid"] = valid
        token_status["reason"] = reason


# ---------------------------------------------------------------------------
# HTTP-сессии и API
# ---------------------------------------------------------------------------
async def api_sess() -> aiohttp.ClientSession:
    global _api_session, _api_resolver
    if _api_session is None or _api_session.closed:
        if _api_resolver is None:
            _api_resolver = LantaResolver()
        conn = aiohttp.TCPConnector(ssl=api_ssl, resolver=_api_resolver)
        _api_session = aiohttp.ClientSession(
            connector=conn,
            headers={
                "Host": API_HOST,
                "Origin": API_BASE,
                "Referer": f"{API_BASE}/addresses",
                "Accept": "application/json, text/plain, */*",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130.0.0.0",
            },
        )
    return _api_session


async def http_sess() -> aiohttp.ClientSession:
    global _stream_session
    if _stream_session is None or _stream_session.closed:
        _stream_session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=stream_ssl),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130.0.0.0"},
        )
    return _stream_session


async def api_post(path: str, payload=None):
    tok = state.get("token", "").strip()
    if not tok:
        set_token_status(False, "no_token")
    hdr = {"Authorization": f"Bearer {tok}" if tok else "Bearer"}
    s = await api_sess()
    try:
        if payload is None:
            req_kw = {"headers": hdr, "data": b""}
        else:
            hdr["Content-Type"] = "application/json"
            req_kw = {"headers": hdr, "json": payload}
        timeout = aiohttp.ClientTimeout(total=6 if path == "/api/address/plog" else 10)
        async with s.post(f"{API_BASE}{path}", timeout=timeout, **req_kw) as r:
            txt = await r.text()
            if r.status == 401:
                set_token_status(False, "unauthorized")
            elif r.status < 400:
                set_token_status(True, "")
            try:
                return r.status, (json.loads(txt) if txt else {})
            except Exception:
                return r.status, {"raw": txt[:300]}
    except Exception as e:
        if _api_resolver is not None:
            _api_resolver.mark_failure()
        log.error("api_post %s error: %s", path, e)
        return -1, {}


async def _get_flat_id() -> str:
    if FLAT_CFG:
        return FLAT_CFG
    for ep in ("/api/address/getSettingsList", "/api/address/getAddressList"):
        st, d = await api_post(ep, None)
        if st == 200 and isinstance(d, dict) and isinstance(d.get("data"), list):
            for f in d["data"]:
                if f.get("flatId"):
                    return str(f["flatId"])
    return ""


async def get_flat_id_cached() -> str:
    global flat_id_cache
    if not flat_id_cache:
        try:
            flat_id_cache = await _get_flat_id()
        except Exception as e:
            log.warning("flat_id resolve error: %s", e)
    return flat_id_cache


async def guest_access(request):
    flat_id = request.query.get("flatId") or await get_flat_id_cached()
    if not flat_id:
        return web.json_response(
            {
                "is_active": False,
                "error": "flatId not found. Set flat_id in add-on configuration or pass ?flatId=...",
            },
            status=400,
        )

    if request.method == "POST":
        body = await _read_input(request) if request.can_read_body else {}
        enable = body.get("enable", True)
        if isinstance(enable, str):
            enable = enable.lower() not in ("false", "0", "off", "no")
        hours_raw = body.get("hours", request.query.get("hours", 1))
        hours = _parse_int(hours_raw, "hours", default=1)
        if hours not in (1, 3):
            return web.json_response(
                {"is_active": False, "error": "hours must be 1 or 3"},
                status=400,
            )
        verified, actual_auto, st = await set_guest_access(hours, bool(enable))
        data = door_state.get("settings") or {}
        auto_str = str(data.get("autoOpen") or actual_auto or "")
        return web.json_response({
            "is_active": _guest_active(data) if data else bool(verified),
            "autoOpen": auto_str,
            "flatId": str(flat_id),
            "status": st,
            "verified": bool(verified),
            "hours": hours,
        })

    st, d = await api_post("/api/address/intercom", {"flatId": str(flat_id)})
    data = d.get("data", {}) if isinstance(d, dict) else {}
    auto_str = data.get("autoOpen", "") if isinstance(data, dict) else ""
    is_active = False
    if auto_str:
        try:
            exp = datetime.strptime(auto_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=MSK)
            is_active = exp > datetime.now(MSK)
        except Exception:
            pass

    return web.json_response({
        "is_active": is_active,
        "autoOpen": auto_str,
        "flatId": str(flat_id),
        "status": st,
    })


def extract_cams(node, prefix="", out=None):
    if out is None:
        out = []
    if isinstance(node, list):
        for x in node:
            extract_cams(x, prefix, out)
    elif isinstance(node, dict):
        u = node.get("url") or node.get("hls") or node.get("link_video")
        if isinstance(u, str) and u.startswith("http"):
            u_clean = u.rstrip("/")
            cam_tok = node.get("token", "")
            cid = node.get("id") or node.get("cameraId")
            nm = node.get("name") or node.get("title") or f"Cam {cid}"
            if ".m3u8" in u_clean:
                vid = u_clean
            elif cam_tok:
                vid = f"{u_clean}/index.m3u8?token={cam_tok}"
            else:
                vid = f"{u_clean}/index.m3u8"
            prv = node.get("shot") or node.get("preview") or node.get("screenshot") or ""
            if not prv:
                prv = f"{u_clean}/preview.jpg?token={cam_tok}" if cam_tok else f"{u_clean}/preview.jpg"
            out.append({
                "id": cid,
                "title": f"{prefix} {nm}".strip(),
                "video": vid,
                "preview": prv,
                "cam_url": u_clean,
                "cam_token": cam_tok,
            })
        else:
            grp = node.get("groupName") or node.get("name") or ""
            np = f"{prefix} {grp}".strip() if grp else prefix
            for k in ("cameras", "childGroups", "data", "items", "list"):
                if k in node:
                    extract_cams(node[k], np, out)
    return out


async def refresh_cameras():
    global cameras, last_refresh
    if not state.get("token"):
        log.warning("No token! Open /auth or set bearer_token in config.")
        return
    try:
        found, hids = [], []
        if HOUSE_CFG:
            for h in HOUSE_CFG.split(","):
                if h.strip():
                    hids.append(h.strip())
        for ep in ("/api/address/getSettingsList", "/api/address/getAddressList"):
            st, d = await api_post(ep, None)
            if st == 401:
                log.error("Token unauthorized (401). Update token at /auth.")
                return
            if st == 200 and isinstance(d, dict) and isinstance(d.get("data"), list):
                for a in d["data"]:
                    hid = a.get("houseId")
                    if hid and str(hid) not in hids:
                        hids.append(str(hid))
                if hids:
                    break
        for hid in hids:
            st, cd = await api_post("/api/cctv/all", {"houseId": str(hid)})
            if st == 200 and cd:
                found.extend(extract_cams(cd))
        if not found:
            log.warning("0 cameras returned. Check /debug_api (hids=%s)", hids)
            return

        new_cams = {}
        for i, it in enumerate(found, 1):
            cid = int(it["id"]) if str(it["id"]).isdigit() else i
            new_cams[cid] = {
                "title": it["title"],
                "link_video": it["video"],
                "preview_url": it["preview"],
                "cam_url": it.get("cam_url", ""),
                "cam_token": it.get("cam_token", ""),
            }
        cameras = new_cams
        last_refresh = time.time()
        log.info("Loaded %d cameras (houses: %s)", len(cameras), hids)
    except Exception as e:
        log.error("Refresh error: %s", e)


async def bg_loop():
    while True:
        try:
            await refresh_cameras()
        except Exception as e:
            log.error("bg_loop error: %s", e)
        await asyncio.sleep(REFRESH_INT)


# ---------------------------------------------------------------------------
# Авторизация /auth
# ---------------------------------------------------------------------------
async def auth_ui(request):
    tok_ok = "ДА" if state.get("token") else "НЕТ"
    ph = esc(state.get("phone", ""))
    msg = esc(request.query.get("msg", ""))
    lines = [
        '<!doctype html><meta charset="utf-8"><title>LanTa Auth</title>',
        '<body style="font-family:sans-serif;max-width:520px;margin:30px auto">',
        f"<h3>LanTa Proxy | Токен: {tok_ok} | Камер: {len(cameras)}</h3>",
        '<p><a href="/cameras">/cameras</a> | <a href="/go2rtc.yaml">/go2rtc.yaml</a> | <a href="/people">/people</a> | <a href="/archive">/archive</a> | <a href="/door_events">/door_events</a> | <a href="/debug_api">/debug_api</a></p>',
        f'<p style="background:#eef;padding:8px">{msg}</p>' if msg else "",
        "<hr><h4>Способ 1: Вход по звонку</h4>",
        '<form method="post" action="/auth/req">',
        f'Телефон: <input name="phone" value="{ph}" placeholder="79001234567"> ',
        '<button type="submit">1. Запросить звонок</button></form>',
        "<p>Позвоните на <b>88002220668</b>, дождитесь сброса и нажмите:</p>",
        '<form method="post" action="/auth/chk">',
        f'<input type="hidden" name="phone" value="{ph}">',
        '<button type="submit">2. Я позвонил — получить токен</button></form>',
        "<hr><h4>Способ 2: Готовый токен</h4>",
        '<form method="post" action="/auth/tok">',
        '<input name="token" placeholder="UUID без Bearer" style="width:70%"> ',
        '<button type="submit">Сохранить</button></form></body>',
    ]
    return web.Response(text="\n".join(lines), content_type="text/html")


async def _read_input(request):
    if "json" in (request.content_type or ""):
        try:
            data = await request.json()
        except Exception:
            raise web.HTTPBadRequest(text="invalid json")
        if not isinstance(data, dict):
            raise web.HTTPBadRequest(text="json object expected")
        return data
    try:
        return dict(await request.post())
    except Exception:
        raise web.HTTPBadRequest(text="invalid form data")


async def auth_req(request):
    b = await _read_input(request)
    state["phone"] = norm_phone(b.get("phone", ""))
    save_state(state)
    st, d = await api_post("/api/user/requestCode", {"userPhone": state["phone"]})
    raise web.HTTPFound(f"/auth?msg=Код_ответа_{st}_Звоните_на_88002220668")


async def auth_chk(request):
    b = await _read_input(request)
    ph = norm_phone(b.get("phone") or state.get("phone", ""))
    payload = {"userPhone": ph, "deviceToken": state["device_token"], "code": ""}
    st, d = await api_post("/api/user/checkPhone", payload)
    inner = d.get("data") if isinstance(d, dict) else None
    tok = ""
    if isinstance(inner, dict):
        tok = inner.get("accessToken") or inner.get("token") or ""
    elif isinstance(inner, str):
        tok = inner
    if not tok and isinstance(d, dict):
        tok = d.get("accessToken") or ""
    if tok:
        state["token"], state["phone"] = tok, ph
        save_state(state)
        set_token_status(True, "")
        await refresh_cameras()
        raise web.HTTPFound(f"/auth?msg=Токен_сохранен_Камер_{len(cameras)}")
    raise web.HTTPFound(f"/auth?msg=Ошибка_{st}_Проверьте_звонок")


async def auth_tok(request):
    b = await _read_input(request)
    tok = (b.get("token") or "").replace("Bearer ", "").strip()
    if tok:
        state["token"] = tok
        save_state(state)
        set_token_status(True, "")
        await refresh_cameras()
        raise web.HTTPFound(f"/auth?msg=Токен_сохранен_Камер_{len(cameras)}")
    raise web.HTTPFound("/auth?msg=Пустой_токен")


async def debug_api(request):
    res = {}
    st1, d1 = await api_post("/api/address/getSettingsList", None)
    res["getSettingsList"] = {"status": st1, "data": d1}
    st2, d2 = await api_post("/api/address/getAddressList", None)
    res["getAddressList"] = {"status": st2, "data": d2}
    return web.json_response(res)


async def list_cams(request):
    h = request.headers.get("Host", f"0.0.0.0:{PORT}")
    res = []
    for k, v in cameras.items():
        res.append({
            "id": k,
            "title": v["title"],
            "stream": f"http://{h}/stream/{k}/index.m3u8",
            "ts": f"http://{h}/ts/{k}",
            "preview": f"http://{h}/preview/{k}",
        })
    return web.json_response({
        "cameras": res,
        "last_refresh": last_refresh,
        "auth_url": f"http://{h}/auth",
    })


async def go2rtc_cfg(request):
    h = request.headers.get("Host", f"0.0.0.0:{PORT}")
    lines = ["streams:"]
    for k, v in cameras.items():
        # MPEG-TS с выровненными таймстампами: стабильная запись роликов уведомлений
        # и плавный WebRTC/MSE в Home Assistant.
        title = re.sub(r"[\r\n]+", " ", str(v.get("title") or ""))
        lines.append(f"  cam_{k}: http://{h}/ts/{k} # {title}")
    return web.Response(text="\n".join(lines) + "\n", content_type="text/yaml")


def _valid_stream_path(path: str) -> bool:
    if not path or len(path) > 512:
        return False
    low = path.lower()
    if ".." in path or "?" in path or "#" in path or "\\" in path:
        return False
    if path.startswith("/") or "%2e" in low or "%2f" in low or "%5c" in low:
        return False
    if any(ord(ch) < 32 for ch in path):
        return False
    return True


async def proxy_stream(request):
    try:
        cid = int(request.match_info["cam_id"])
    except (TypeError, ValueError):
        return web.Response(status=400, text="bad cam id")
    path = request.match_info.get("path", "index.m3u8")
    if not _valid_stream_path(path):
        return web.Response(status=400, text="bad path")
    if cid not in cameras:
        return web.Response(status=404, text="Not found")

    def _build_url():
        u_path, _, qs = cameras[cid]["link_video"].partition("?")
        base = os.path.dirname(u_path)
        return (f"{base}/{path}?{qs}" if qs else f"{base}/{path}"), base

    s = await http_sess()
    url, base = _build_url()
    status = 200
    ct = "application/vnd.apple.mpegurl"
    body = b""
    async with s.get(url) as r:
        status = r.status
        ct = r.headers.get("Content-Type", "application/vnd.apple.mpegurl")
        if status == 403:
            pass
        else:
            body = await r.read()
    if status == 403:
        await refresh_cameras()
        if cid not in cameras:
            return web.Response(status=404, text="Lost after refresh")
        url, base = _build_url()
        async with s.get(url) as r:
            status = r.status
            ct = r.headers.get("Content-Type", "application/vnd.apple.mpegurl")
            body = await r.read()
    if "mpegurl" in ct or path.endswith(".m3u8"):
        decoded = body.decode("utf-8", "replace").replace(base, f"/stream/{cid}")
        txt = re.sub(r'\?token=[^\s"]+', "", decoded)
        body = txt.encode("utf-8")
    hdrs = {"Content-Type": ct, "Access-Control-Allow-Origin": "*", "Cache-Control": "no-cache"}
    return web.Response(body=body, status=status, headers=hdrs)


async def proxy_preview(request):
    try:
        cid = int(request.match_info["cam_id"])
    except (TypeError, ValueError):
        return web.Response(status=400, text="bad cam id")
    cam = cameras.get(cid)
    if not cam:
        return web.Response(status=404)
    data = await grab_cam_jpeg(cam)
    if not data:
        return web.Response(status=404)
    return web.Response(body=data, content_type="image/jpeg")


async def proxy_ts(request):
    try:
        cid = int(request.match_info["cam_id"])
    except (TypeError, ValueError):
        return web.Response(status=400, text="bad cam id")
    if cid not in cameras:
        return web.Response(status=404)
    hdrs = {
        "Content-Type": "video/mp2t",
        "Cache-Control": "no-cache",
        "Access-Control-Allow-Origin": "*",
    }
    resp = web.StreamResponse(status=200, headers=hdrs)
    await resp.prepare(request)
    cmd = [
        FFMPEG, "-hide_banner", "-loglevel", "error",
        "-re", "-fflags", "nobuffer+genpts", "-flags", "low_delay",
        "-i", cameras[cid]["link_video"],
        "-c:v", "copy", "-c:a", "aac",
        "-f", "mpegts", "-flush_packets", "1", "-",
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env=_ffmpeg_env(),
        start_new_session=True,
    )
    try:
        while chunk := await proc.stdout.read(32768):
            await resp.write(chunk)
    except Exception:
        pass
    finally:
        await _terminate_ffmpeg(proc)
    return resp


async def force_ref(request):
    await refresh_cameras()
    return web.json_response({"ok": True, "cameras": len(cameras)})


# ---------------------------------------------------------------------------
# DVR-архив (Flussonic) — выгрузка MP4-отрезков
# ---------------------------------------------------------------------------
async def download_dvr_clip(cam_id, start_ts: int, duration_sec: int, out_path: str) -> bool:
    """Собирает MP4-клип из облачного DVR. Возвращает True при успехе."""
    cid = int(cam_id)
    cam = cameras.get(cid)
    if not cam:
        return False
    token = cam.get("cam_token") or ""
    # токен: <h1>-<h2>-<ts_from>-<ts_to>; если до ts_to < 180 с — обновляем камеры
    if token:
        parts = token.split("-")
        if len(parts) >= 4:
            try:
                ts_to = int(parts[-1])
                if ts_to - time.time() < 180:
                    await refresh_cameras()
                    cam = cameras.get(cid)
                    if not cam:
                        return False
                    token = cam.get("cam_token") or ""
            except (ValueError, IndexError):
                pass
    base_url = cam.get("cam_url") or ""
    if not base_url or not token:
        return False
    m3u8_url = f"{base_url}/archive-{int(start_ts)}-{int(duration_sec)}.m3u8?token={token}"
    cmd = [FFMPEG, "-y", "-hide_banner", "-loglevel", "error",
           "-i", m3u8_url, "-c", "copy", "-movflags", "+faststart", out_path]
    proc = None
    async with FFMPEG_BG_SEM:
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
                env=_ffmpeg_env(),
                start_new_session=True,
            )
            await asyncio.wait_for(proc.communicate(), timeout=40)
        except asyncio.TimeoutError:
            log.warning("dvr clip ffmpeg timeout: %s", redact_url(m3u8_url))
            await _terminate_ffmpeg(proc)
            return False
        except Exception as e:
            log.warning("dvr clip ffmpeg error: %s", e)
            await _terminate_ffmpeg(proc)
            return False
    if proc is not None and proc.returncode != 0:
        log.warning("dvr clip ffmpeg exit code %s: %s", proc.returncode, redact_url(m3u8_url))
        return False
    return os.path.exists(out_path) and os.path.getsize(out_path) > 0


def _parse_local_start(s):
    """datetime-local в MSK -> Unix timestamp."""
    if not s:
        return None
    try:
        dt = datetime.strptime(str(s), "%Y-%m-%dT%H:%M").replace(tzinfo=MSK)
        return int(dt.timestamp())
    except Exception:
        return None


def _load_archive_recent_sync(limit=40):
    """Последние N записей локального архива (текущий + прошлый месяц), новые сверху."""
    base = _archive_base()
    now = datetime.now(MSK)
    months = [now.strftime("%Y-%m"), (now.replace(day=1) - timedelta(days=1)).strftime("%Y-%m")]
    entries = []
    for month in months:
        path = os.path.join(base, "logs", f"{month}.jsonl")
        if not os.path.exists(path):
            continue
        try:
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        entries.append(json.loads(line))
                    except Exception:
                        continue
        except Exception as e:
            log.warning("archive recent read failed %s: %s", path, e)
    return entries[-limit:][::-1]


def _ts_from_log(ts_str):
    try:
        return int(datetime.fromisoformat(str(ts_str)).timestamp())
    except Exception:
        return None


async def archive_photo(request):
    """Отдача фото из локального архива с защитой от path traversal."""
    p = request.query.get("path", "")
    if not p:
        return web.Response(status=404)
    photos = os.path.realpath(os.path.join(_archive_base(), "photos"))
    rp = os.path.realpath(p)
    if not rp.startswith(photos + os.sep):
        return web.Response(status=403, text="forbidden")
    if not rp.lower().endswith((".jpg", ".jpeg")):
        return web.Response(status=403, text="forbidden")
    if not os.path.isfile(rp):
        return web.Response(status=404)
    try:
        data = await asyncio.to_thread(_read_file, rp)
    except Exception as e:
        log.warning("archive_photo read failed: %s", e)
        return web.Response(status=404)
    return web.Response(body=data, content_type="image/jpeg")


async def archive_page(request):
    cam_options = []
    for cid in sorted(cameras.keys()):
        cam = cameras[cid]
        cam_options.append(f'<option value="{cid}">{esc(cid)} — {esc(cam.get("title", ""))}</option>')
    default_start = (datetime.now(MSK) - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M")
    msg = request.query.get("msg", "")
    parts = [
        '<!doctype html><meta charset="utf-8"><title>LanTa Архив</title>',
        '<body style="font-family:sans-serif;max-width:720px;margin:30px auto">',
        '<h3>LanTa Proxy | DVR-архив</h3>',
        '<p><a href="/auth">/auth</a> | <a href="/people">/people</a> | <a href="/cameras">/cameras</a></p>',
        f'<p style="background:#eef;padding:8px">{esc(msg)}</p>' if msg else "",
        '<h4>Открыть дверь</h4>',
        '<form method="post" action="/open_door" style="margin-bottom:16px">',
        '<button name="door" value="dvor" type="submit">Открыть: Двор</button> ',
        '<button name="door" value="lestnica" type="submit">Открыть: Лестница</button> ',
        '<button name="door" value="lift" type="submit">Открыть: Лифт</button>',
        '</form>',
        '<form method="post" action="/archive/download">',
        'Камера: <select name="cam">' + "".join(cam_options) + '</select><br><br>',
        f'Начало (МСК): <input type="datetime-local" name="start" value="{default_start}"><br><br>',
        'Длительность (5–300 с): <input type="number" name="duration" value="30" min="5" max="300"><br><br>',
        '<button type="submit" formaction="/archive/download">Скачать MP4</button> ',
        '<button type="submit" formaction="/archive/save">Сохранить в архив HA</button>',
        '</form>',
    ]
    # Лента последних событий локального архива
    parts.append('<h4>Последние события из локального архива</h4>')
    recent = await asyncio.to_thread(_load_archive_recent_sync, 40)
    if recent:
        for rec in recent:
            ts_str = str(rec.get("timestamp") or "")
            ts = _ts_from_log(ts_str)
            door = _door_slug(str(rec.get("door") or ""), str(rec.get("objectId") or ""))
            ev_name = str(rec.get("event_name") or rec.get("event_code") or "")
            who = str(rec.get("person") or rec.get("detail") or "")
            photo = str(rec.get("saved_photo_path") or "")
            cam_id = rec.get("cam_id")
            parts.append('<div style="border:1px solid #ccc;border-radius:6px;padding:8px;margin:8px 0;display:flex;align-items:center;gap:12px">')
            if photo and os.path.isfile(photo):
                parts.append(f'<img src="/archive/photo?path={esc(photo)}" width="64" height="64" style="object-fit:cover">')
            else:
                parts.append('<span style="display:inline-block;width:64px;height:64px;background:#eee"></span>')
            parts.append('<div style="flex:1">')
            parts.append(f'<b>{esc(ev_name)}</b> · {esc(ts_str[:16].replace("T", " "))}<br>')
            parts.append(f'<small>{esc(door)} · {esc(who)}</small>')
            parts.append('</div>')
            if cam_id is not None and ts is not None:
                parts.append(f'<a href="/dvr_clip?cam={int(cam_id)}&start={ts - 4}&duration=15&save_archive=1" style="white-space:nowrap">Клип 15с</a>')
            parts.append('</div>')
    else:
        parts.append('<p><i>Записей в локальном архиве пока нет.</i></p>')
    parts.append('</body>')
    return web.Response(text="\n".join(parts), content_type="text/html")


async def _archive_form_params(request):
    try:
        data = await request.post()
    except Exception:
        raise web.HTTPBadRequest(text="invalid form data")

    def _v(k):
        v = data.get(k)
        if isinstance(v, (list, tuple)):
            v = v[0] if v else ""
        return str(v).strip()

    cam_id = _parse_int(_v("cam") or 0, "cam", default=0)
    duration = _parse_int(_v("duration") or 30, "duration", default=30)
    duration = max(5, min(300, duration))
    start_ts = _parse_local_start(_v("start"))
    return cam_id, start_ts, duration


def _remove_temp_file(path: str):
    if not path:
        return
    try:
        os.remove(path)
    except OSError:
        pass


def _cleanup_stale_dvr_temps():
    removed = 0
    for path in glob.glob("/tmp/lanta_dvr_*.mp4"):
        try:
            os.remove(path)
            removed += 1
        except OSError:
            pass
    if removed:
        log.info("removed %d stale DVR temp file(s) from /tmp", removed)


class _TempFileResponse(web.FileResponse):
    def __init__(self, path, *args, **kwargs):
        super().__init__(path, *args, **kwargs)
        self._cleanup_path = path

    def _cleanup_temp(self):
        path = getattr(self, "_cleanup_path", "")
        if path:
            self._cleanup_path = ""
            _remove_temp_file(path)

    async def prepare(self, request):
        try:
            await super().prepare(request)
        except BaseException:
            self._cleanup_temp()
            raise

    async def write_eof(self, data=b""):
        try:
            return await super().write_eof(data)
        finally:
            self._cleanup_temp()


async def archive_download(request):
    cam_id, start_ts, duration = await _archive_form_params(request)
    if cam_id <= 0 or start_ts is None:
        raise web.HTTPFound("/archive?msg=Ошибка_параметров")
    out_path = f"/tmp/lanta_dvr_{cam_id}_{int(time.time())}_{uuid.uuid4().hex}.mp4"
    try:
        ok = await download_dvr_clip(cam_id, start_ts, duration, out_path)
        if not ok:
            raise web.HTTPFound("/archive?msg=Не_удалось_собрать_клип")
        filename = f"lanta_cam{cam_id}_{datetime.fromtimestamp(start_ts, MSK).strftime('%Y-%m-%d_%H-%M-%S')}.mp4"
        return _TempFileResponse(
            out_path,
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )
    except BaseException:
        try:
            os.remove(out_path)
        except OSError:
            pass
        raise


async def archive_save(request):
    cam_id, start_ts, duration = await _archive_form_params(request)
    if cam_id <= 0 or start_ts is None:
        raise web.HTTPFound("/archive?msg=Ошибка_параметров")
    base = _archive_base()
    dt = datetime.fromtimestamp(start_ts, MSK)
    dirpath = os.path.join(base, "videos", f"{dt.year:04d}", f"{dt.month:02d}", f"{dt.day:02d}")
    os.makedirs(dirpath, exist_ok=True)
    out_path = os.path.join(dirpath, f"{dt.strftime('%H-%M-%S')}_cam_{cam_id}_dvr.mp4")
    ok = await download_dvr_clip(cam_id, start_ts, duration, out_path)
    if not ok:
        try:
            os.remove(out_path)
        except Exception:
            pass
        raise web.HTTPFound("/archive?msg=Не_удалось_собрать_клип")
    raise web.HTTPFound(f"/archive?msg=Сохранено_{out_path}")


async def dvr_clip(request):
    cam_id = _parse_int(request.query.get("cam", "0") or 0, "cam", default=0)
    start = _parse_int(request.query.get("start", "0") or 0, "start", default=0)
    duration = _parse_int(request.query.get("duration", "15") or 15, "duration", default=15)
    save_archive = request.query.get("save_archive", "0") == "1"
    duration = max(1, min(600, duration))
    if cam_id <= 0 or start <= 0:
        return web.Response(status=400, text="bad params")
    out_path = f"/tmp/lanta_dvr_{cam_id}_{int(time.time())}_{uuid.uuid4().hex}.mp4"
    try:
        ok = await download_dvr_clip(cam_id, start, duration, out_path)
        if not ok:
            try:
                os.remove(out_path)
            except OSError:
                pass
            return web.Response(status=404, text="clip failed")
        if save_archive:
            try:
                base = _archive_base()
                dt = datetime.fromtimestamp(start, MSK)
                dirpath = os.path.join(base, "videos", f"{dt.year:04d}", f"{dt.month:02d}", f"{dt.day:02d}")
                os.makedirs(dirpath, exist_ok=True)
                ap = os.path.join(dirpath, f"{dt.strftime('%H-%M-%S')}_cam_{cam_id}_dvr.mp4")
                await asyncio.to_thread(shutil.copyfile, out_path, ap)
            except Exception as e:
                log.warning("dvr clip archive save failed: %s", e)
        return _TempFileResponse(out_path)
    except BaseException:
        try:
            os.remove(out_path)
        except OSError:
            pass
        raise


async def open_door_http(request):
    """Открыть дверь: ?door=dvor|lestnica|lift или ?domophoneId=...&doorId=... (JSON); форма -> редирект."""
    is_form = request.method == "POST" and "application/x-www-form-urlencoded" in (request.headers.get("Content-Type") or "")
    if request.method == "POST":
        try:
            data = await request.post()
        except Exception:
            raise web.HTTPBadRequest(text="invalid form data")
    else:
        data = request.query

    def _g(k):
        v = data.get(k)
        if isinstance(v, (list, tuple)):
            v = v[0] if v else ""
        return str(v).strip()

    dom = _g("domophoneId")
    alias = _g("door").lower()
    door_id = _parse_int(_g("doorId") or 0, "doorId", default=0)
    if not dom and alias in DOOR_ALIAS:
        dom = DOOR_ALIAS[alias]
    if not dom:
        if is_form:
            raise web.HTTPFound("/archive?msg=Нужен_domophoneId_или_door")
        return web.json_response({"ok": False, "error": "domophoneId or door alias required"}, status=400)
    ok, msg = await open_door(dom, door_id)
    if is_form:
        raise web.HTTPFound(f"/archive?msg={'Дверь_открыта' if ok else 'Ошибка_' + msg}")
    return web.json_response({"ok": ok, "message": msg, "domophoneId": dom, "doorId": door_id})


# ---------------------------------------------------------------------------
# /people — имена людей (лица / ключи / телефоны)
# ---------------------------------------------------------------------------
def local_face_path(fid: str) -> str:
    return _safe_face_path(FACES_IMG_DIR, fid)


async def ensure_local_face(fid: str, url: str) -> str:
    path = local_face_path(fid)
    if not path:
        return ""
    if os.path.exists(path) and os.path.getsize(path) > 0:
        return path
    if not url:
        return ""
    full = url if url.startswith("http") else f"{API_BASE}{url}"
    try:
        s = await http_sess()
        async with s.get(full, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status == 200:
                data = await r.read()
                if data:
                    await asyncio.to_thread(_write_file, path, data)
                    return path
    except Exception as e:
        log.warning("ensure_local_face %s error: %s", fid, e)
    return ""


async def _find_face_preview_in_events(fid: str) -> str:
    evs = list(door_state.get("events", []))
    if not evs:
        flat = await get_flat_id_cached()
        if flat:
            now = datetime.now(MSK)
            for day in (now.strftime("%Y-%m-%d"), (now - timedelta(days=1)).strftime("%Y-%m-%d")):
                evs.extend(await fetch_plog(flat, day))
    for ev in evs:
        if str(ev.get("event") or "") == "5":
            dx = _detailx(ev)
            if str(dx.get("faceId") or "") == fid:
                p = ev.get("preview") or ""
                if p:
                    return p
    return ""


async def load_faces() -> dict:
    flat = await get_flat_id_cached()
    out = {}
    if flat:
        try:
            st, d = await api_post("/api/frs/listFaces", {"flatId": flat})
            arr = d.get("data") if isinstance(d, dict) else d
            if st == 200 and isinstance(arr, list):
                for f in arr:
                    if isinstance(f, dict):
                        fid = str(f.get("faceId") or "")
                        img = f.get("image") or ""
                        if fid:
                            out[fid] = img
                            faces_cache[fid] = img
        except Exception as e:
            log.warning("load_faces error: %s", e)

    # лица, перенесённые с основного аккаунта: есть в people, но нет в listFaces
    for fid in people.get("faces", {}):
        if fid and fid not in out:
            out[fid] = ""
            faces_cache[fid] = ""

    # для fid без локального файла и без ссылки ищем preview в журнале событий
    for fid, img_url in list(out.items()):
        if img_url:
            continue
        lp = local_face_path(fid)
        if os.path.exists(lp) and os.path.getsize(lp) > 0:
            continue
        preview = await _find_face_preview_in_events(fid)
        if preview:
            out[fid] = preview
            faces_cache[fid] = preview

    # сохраняем эталонные фото локально на диск
    for fid, img_url in list(out.items()):
        await ensure_local_face(fid, img_url)

    return out


def _unknown_img_path(fid: str) -> str:
    return _safe_face_path(UNKNOWN_IMG_DIR, fid)


async def _save_unknown_face_bg(ev, face_id: str):
    """Фоновая загрузка превью неизвестного лица (событие 5) + сохранение в очередь/на диск."""
    if not _valid_face_id(face_id):
        return
    preview_url = ev.get("preview") or ""
    img_bytes = b""
    if preview_url:
        try:
            url = preview_url if preview_url.startswith("http") else f"{API_BASE}{preview_url}"
            s = await http_sess()
            async with s.get(url, timeout=aiohttp.ClientTimeout(total=8)) as r:
                if r.status == 200:
                    img_bytes = await r.read()
        except Exception as e:
            log.warning("unknown face preview download failed: %s", e)

    entry = {
        "face_id": face_id,
        "uuid": str(ev.get("uuid") or ""),
        "date": ev.get("date") or "",
        "door": ev.get("mechanizmaDescription") or str(ev.get("objectId") or ""),
        "img": f"{face_id}.jpg",
    }
    unknown_faces[face_id] = entry
    # держим не более 25 карточек, удаляя самые старые
    while len(unknown_faces) > 25:
        oldest = next(iter(unknown_faces))
        del unknown_faces[oldest]
        try:
            os.remove(_unknown_img_path(oldest))
        except Exception:
            pass

    if img_bytes:
        try:
            await asyncio.to_thread(_write_file, _unknown_img_path(face_id), img_bytes)
        except Exception as e:
            log.warning("unknown face image save failed: %s", e)

    await asyncio.to_thread(save_unknown_faces)


async def _companion_archive_bg(ev, code, person, face_id, obj_id, ev_dt):
    """Архив события-«попутчика» (без пуша): качаем превью и сохраняем фото/лог в фоне."""
    try:
        door = ev.get("mechanizmaDescription") or obj_id
        matched_cid, _ = await _match_door_camera(door, obj_id)
        preview_bytes = b""
        preview_url = ev.get("preview") or ""
        if preview_url:
            try:
                url = preview_url if preview_url.startswith("http") else f"{API_BASE}{preview_url}"
                s = await http_sess()
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=4)) as r:
                    if r.status == 200:
                        preview_bytes = await r.read()
            except Exception as e:
                log.warning("companion preview download failed: %s", e)
        await save_event_archive(
            ev_dt, str(ev.get("uuid") or ""), code, EVENT_TYPES.get(code, code),
            door, obj_id, matched_cid, person, False, face_id, preview_bytes,
        )
    except Exception as e:
        log.warning("companion archive failed: %s", e)


def _collect_keys_from(events, keys):
    for ev in events:
        if str(ev.get("event")) == "3":
            dx = _detailx(ev)
            k = str(dx.get("key") or ev.get("detail") or "")
            if k:
                keys.add(k)


async def collect_keys():
    keys = set(people.get("keys", {}).keys())
    evs = door_state.get("events", [])
    if not evs:
        # журнал ещё не накоплен (например, сразу после старта) — подтягиваем сегодня и вчера
        flat = await get_flat_id_cached()
        if flat:
            now = datetime.now(MSK)
            for day in (now.strftime("%Y-%m-%d"), (now - timedelta(days=1)).strftime("%Y-%m-%d")):
                fetched = await fetch_plog(flat, day)
                _collect_keys_from(fetched, keys)
    else:
        _collect_keys_from(evs, keys)
    return sorted(keys)


async def collect_phones():
    phones = set(people.get("phones", {}).keys())
    flat = await get_flat_id_cached()
    if flat:
        try:
            st, d = await api_post("/api/address/getSettingsList", None)
            if st == 200:
                find_phones(d, phones)
        except Exception as e:
            log.warning("collect_phones error: %s", e)
    return sorted(phones)


async def people_page(request):
    faces = await load_faces()
    keys = await collect_keys()
    phones = await collect_phones()
    msg = request.query.get("msg", "")
    parts = [
        '<!doctype html><meta charset="utf-8"><title>LanTa Люди</title>',
        '<body style="font-family:sans-serif;max-width:720px;margin:30px auto">',
        '<h3>LanTa Proxy | Имена людей</h3>',
        '<p><a href="/auth">/auth</a> | <a href="/cameras">/cameras</a> | <a href="/archive">/archive</a> | <a href="/door_events">/door_events</a></p>',
        f'<p style="background:#eef;padding:8px">{esc(msg)}</p>' if msg else "",
    ]
    # Блок неопознанных лиц
    parts.append('<h4>Новые / неопознанные лица</h4>')
    if unknown_faces:
        for fid, uf in sorted(unknown_faces.items(), key=lambda x: x[1].get("date", ""), reverse=True):
            uf_date = uf.get("date", "")
            uf_door = _door_slug(uf.get("door", ""), "")
            uf_uuid = uf.get("uuid", "")
            parts.append('<div style="border:1px solid #ccc;border-radius:6px;padding:10px;margin:8px 0">')
            parts.append(f'<img src="/unknown_img/{esc(fid)}" width="72" height="72" style="object-fit:cover;vertical-align:middle">')
            parts.append('<div style="display:inline-block;vertical-align:middle;margin-left:10px">')
            parts.append(f'<b>faceId {esc(fid)}</b><br><small>{esc(uf_date)} · {esc(uf_door)}</small>')
            parts.append('</div>')
            parts.append('<form method="post" action="/people/add_face" style="margin-top:8px">')
            parts.append(f'<input type="hidden" name="face_id" value="{esc(fid)}">')
            parts.append(f'<input type="hidden" name="uuid" value="{esc(uf_uuid)}">')
            parts.append('<input name="name" placeholder="Имя человека"> ')
            parts.append('<button type="submit">Добавить</button> ')
            parts.append(f'<a href="/people/hide_face?face_id={esc(fid)}" style="color:#888;text-decoration:none">Скрыть</a>')
            parts.append('</form>')
            parts.append('</div>')
    else:
        parts.append('<p><i>Неопознанных лиц нет.</i></p>')
    parts.append('<form method="post" action="/people/save">')
    parts.append('<h4>Лица (распознавание)</h4>')
    if faces:
        parts.append('<table cellpadding="4">')
        for fid, img in sorted(faces.items()):
            name = people.get("faces", {}).get(fid, "")
            lp = local_face_path(fid)
            has_local = os.path.exists(lp) and os.path.getsize(lp) > 0
            has_img = has_local or bool(img)
            parts.append('<tr>')
            if has_img:
                parts.append(f'<td><img src="/face_img/{esc(fid)}" width="72" height="72" style="object-fit:cover"></td>')
            else:
                parts.append('<td><span style="display:inline-block;width:72px;height:72px;background:#eee;text-align:center;line-height:72px;color:#888">Нет фото</span></td>')
            parts.append(f'<td>faceId<br><small>{esc(fid)}</small></td>')
            parts.append(f'<td><input name="face_{esc(fid)}" value="{esc(name)}" placeholder="Имя"></td>')
            parts.append(f'<td><a href="/people/remove_face?face_id={esc(fid)}" style="color:#c00;text-decoration:none">Удалить</a></td>')
            parts.append('</tr>')
        parts.append('</table>')
    else:
        parts.append('<p><i>Список лиц пуст (нет ответа /api/frs/listFaces или нет зарегистрированных лиц).</i></p>')
    parts.append('<h4>Ключи / брелоки (RFID)</h4>')
    if keys:
        for k in keys:
            name = people.get("keys", {}).get(k, "")
            parts.append(f'<div>Ключ <b>{esc(k)}</b>: <input name="key_{esc(k)}" value="{esc(name)}" placeholder="Имя"></div>')
    else:
        parts.append('<p><i>Ключи не найдены в журнале (события "Открытие ключом").</i></p>')
    parts.append('<h4>Телефоны (открытие из приложения)</h4>')
    if phones:
        for p in phones:
            name = people.get("phones", {}).get(p, "")
            parts.append(f'<div>Телефон <b>{esc(p)}</b>: <input name="phone_{esc(p)}" value="{esc(name)}" placeholder="Имя"></div>')
    else:
        parts.append('<p><i>Телефоны не найдены (getSettingsList → roommates).</i></p>')
    parts.append('<h4>Добавить вручную (ключ / телефон)</h4>')
    parts.append('<div>RFID-ключ: <input name="addkey_id" placeholder="0000006E12CD98"> — имя <input name="addkey_name" placeholder="Имя"></div>')
    parts.append('<div>Телефон: <input name="addphone_id" placeholder="79001234567"> — имя <input name="addphone_name" placeholder="Имя"></div>')
    parts.append('<p><button type="submit">Сохранить имена</button></p></form>')
    parts.append('</body>')
    return web.Response(text="\n".join(parts), content_type="text/html")


async def people_save(request):
    try:
        data = await request.post()
    except Exception:
        raise web.HTTPBadRequest(text="invalid form data")

    def _val(k):
        v = data.get(k)
        if isinstance(v, (list, tuple)):
            v = v[0] if v else ""
        return str(v).strip()

    # ручное добавление ключа / телефона
    ak_id = _val("addkey_id")
    ak_name = _val("addkey_name")
    if ak_id and ak_name:
        people.setdefault("keys", {})[ak_id] = ak_name
    ap_id = norm_phone(_val("addphone_id"))
    ap_name = _val("addphone_name")
    if ap_id and ap_name:
        people.setdefault("phones", {})[ap_id] = ap_name

    for k, v in data.items():
        if isinstance(v, (list, tuple)):
            v = v[0] if v else ""
        v = str(v).strip()
        if k.startswith("face_"):
            fid = k[len("face_"):]
            if v:
                people.setdefault("faces", {})[fid] = v
            else:
                people.setdefault("faces", {}).pop(fid, None)
        elif k.startswith("key_"):
            kid = k[len("key_"):]
            if v:
                people.setdefault("keys", {})[kid] = v
            else:
                people.setdefault("keys", {}).pop(kid, None)
        elif k.startswith("phone_"):
            pid = k[len("phone_"):]
            if v:
                people.setdefault("phones", {})[pid] = v
            else:
                people.setdefault("phones", {}).pop(pid, None)
    await asyncio.to_thread(save_people)
    raise web.HTTPFound("/people?msg=Сохранено")


async def face_img(request):
    fid = request.match_info["face_id"]
    if not _valid_face_id(fid):
        return web.Response(status=400, text="bad face id")
    path = local_face_path(fid)
    if not path:
        return web.Response(status=400, text="bad face id")
    if os.path.exists(path) and os.path.getsize(path) > 0:
        try:
            data = await asyncio.to_thread(_read_file, path)
            return web.Response(body=data, content_type="image/jpeg")
        except Exception as e:
            log.warning("face_img local read %s error: %s", fid, e)
    img = faces_cache.get(fid)
    if not img:
        await load_faces()
        img = faces_cache.get(fid)
    if not img:
        return web.Response(status=404, text="not found")
    url = img if img.startswith("http") else f"{API_BASE}{img}"
    try:
        s = await http_sess()
        async with s.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status != 200:
                return web.Response(status=r.status)
            data = await r.read()
            try:
                await asyncio.to_thread(_write_file, path, data)
            except Exception:
                pass
            return web.Response(body=data, content_type=r.headers.get("Content-Type", "image/jpeg"))
    except Exception as e:
        log.warning("face_img %s error: %s", fid, e)
        return web.Response(status=502, text="fetch error")


async def unknown_img(request):
    fid = request.match_info["face_id"]
    if not _valid_face_id(fid):
        return web.Response(status=400, text="bad face id")
    path = _unknown_img_path(fid)
    if not path:
        return web.Response(status=400, text="bad face id")
    if os.path.exists(path) and os.path.getsize(path) > 0:
        try:
            data = await asyncio.to_thread(_read_file, path)
            return web.Response(body=data, content_type="image/jpeg")
        except Exception as e:
            log.warning("unknown_img read %s error: %s", fid, e)
    return web.Response(status=404, text="not found")


async def people_add_face(request):
    try:
        data = await request.post()
    except Exception:
        raise web.HTTPBadRequest(text="invalid form data")

    def _val(k):
        v = data.get(k)
        if isinstance(v, (list, tuple)):
            v = v[0] if v else ""
        return str(v).strip()

    face_id = _val("face_id")
    uuid_val = _val("uuid")
    name = _val("name")
    if not name:
        raise web.HTTPFound("/people?msg=Укажите_имя")
    if not face_id:
        raise web.HTTPFound("/people?msg=Нет_faceId")
    if not _valid_face_id(face_id):
        return web.Response(status=400, text="bad face id")

    # 1) привязка события в облачном FRS — забираем присвоенный сервером faceId
    new_face_id = face_id
    if uuid_val:
        try:
            st, d = await asyncio.wait_for(
                api_post("/api/frs/like", {"event": uuid_val, "comment": name}),
                timeout=12,
            )
            if st == 200 and isinstance(d, dict) and isinstance(d.get("data"), dict):
                fid = d["data"].get("faceId")
                if fid is not None and _valid_face_id(str(fid)):
                    new_face_id = str(fid)
                    log.info("frs/like: %s -> faceId=%s (uuid=%s)", name, new_face_id, uuid_val)
                elif fid is not None:
                    log.warning("frs/like returned invalid faceId: %r", fid)
            else:
                log.warning("frs/like вернул статус %s для uuid=%s", st, uuid_val)
        except Exception as e:
            log.warning("frs/like ошибка для uuid=%s: %s", uuid_val, e)

    # 2) сохраняем в базу имён под присвоенным faceId
    people.setdefault("faces", {})[new_face_id] = name
    await asyncio.to_thread(save_people)

    # 2б) мгновенно переименовываем карточку в HA (без нового uuid, чтобы не было повторного пуша)
    old_labels = {f"Неизвестный ({face_id})", f"Неизвестный ({new_face_id})"}
    for entry in recent_events:
        if entry.get("who") in old_labels:
            entry["who"] = name
    last_ev = door_state.get("last_event")
    if last_ev and last_ev.get("face_id") in (face_id, new_face_id):
        last_ev["person"] = name
        last_ev["is_known"] = True
        last_ev["face_id"] = new_face_id
        last_ev["recent_events"] = list(recent_events)
    await publish_sensor_state()

    # 3) переносим кадр из unknown_img в faces_img
    src = _unknown_img_path(face_id)
    dst = local_face_path(new_face_id)
    if src and dst and os.path.exists(src) and os.path.getsize(src) > 0:
        try:
            await asyncio.to_thread(shutil.copyfile, src, dst)
        except Exception as e:
            log.warning("face image copy failed: %s", e)

    # 4) удаляем обработанную запись из очереди неопознанных
    unknown_faces.pop(face_id, None)
    if face_id != new_face_id:
        unknown_faces.pop(new_face_id, None)
    if src:
        try:
            os.remove(src)
        except Exception:
            pass
    await asyncio.to_thread(save_unknown_faces)

    raise web.HTTPFound(f"/people?msg=Добавлен_{name}_faceId_{new_face_id}")


async def people_hide_face(request):
    fid = request.query.get("face_id", "")
    if fid and not _valid_face_id(fid):
        return web.Response(status=400, text="bad face id")
    if fid:
        unknown_faces.pop(fid, None)
        path = _unknown_img_path(fid)
        if path:
            try:
                os.remove(path)
            except Exception:
                pass
        await asyncio.to_thread(save_unknown_faces)
    raise web.HTTPFound("/people?msg=Скрыто")


async def people_remove_face(request):
    """Удаляет ошибочно привязанное имя лица из people['faces'] и локальный файл."""
    fid = request.query.get("face_id", "")
    if fid and not _valid_face_id(fid):
        return web.Response(status=400, text="bad face id")
    if fid:
        people.get("faces", {}).pop(fid, None)
        path = local_face_path(fid)
        if path:
            try:
                os.remove(path)
            except Exception:
                pass
        await asyncio.to_thread(save_people)
    raise web.HTTPFound("/people?msg=Лицо_удалено")


# ---------------------------------------------------------------------------
# Парсер plog: склейка фото, определение человека, дедупликация
# ---------------------------------------------------------------------------
def _find_face_candidates(ev: dict, all_events, window=35):
    code = str(ev.get("event") or "")
    if code not in ("1", "2", "3", "6"):
        return []
    ev_dt = parse_dt(ev.get("date"))
    obj = str(ev.get("objectId") or "")
    if ev_dt is None:
        return []
    out = []
    for f in all_events:
        if str(f.get("event") or "") != "5":
            continue
        if str(f.get("objectId") or "") != obj:
            continue
        ft = parse_dt(f.get("date"))
        if ft is None:
            continue
        delta = abs((ev_dt - ft).total_seconds())
        if delta <= window:
            out.append((delta, f))
    return out


def _face_tier(f: dict) -> int:
    dx = _detailx(f)
    fid = str(dx.get("faceId") or "")
    flags = dx.get("flags")
    flags = flags if isinstance(flags, list) else []
    if fid in people.get("faces", {}):
        return 3
    if "liked" in flags:
        return 2
    return 1


def match_known_face(ev: dict, all_events) -> str:
    """Для события 6 (код): ищем знакомое лицо в окне ±35с на той же двери."""
    cands = _find_face_candidates(ev, all_events)
    best_name = ""
    best_delta = None
    for delta, f in cands:
        dx = _detailx(f)
        fid = str(dx.get("faceId") or "")
        nm = people.get("faces", {}).get(fid, "")
        if nm and (best_delta is None or delta < best_delta):
            best_name = nm
            best_delta = delta
    return best_name


# ---------------------------------------------------------------------------
# Индексная выборка лиц (O(N) построение + O(log N) поиск вместо O(N^2))
# ---------------------------------------------------------------------------
def _build_face_index(all_events):
    """Индекс лиц по objectId: {objectId: [(ts, ev), ...]} отсортированный по ts."""
    idx = {}
    for ev in all_events:
        if str(ev.get("event") or "") != "5":
            continue
        obj = str(ev.get("objectId") or "")
        if not obj:
            continue
        dt = parse_dt(ev.get("date"))
        if dt is None:
            continue
        idx.setdefault(obj, []).append((dt.timestamp(), ev))
    for obj, lst in idx.items():
        lst.sort(key=lambda p: p[0])
    return idx


def _indexed_face_candidates(idx, ev_ts: float, obj_id: str, window: float = 35):
    """Кандидаты-лица на той же двери в окне ±window секунд (бинарный поиск)."""
    lst = idx.get(obj_id)
    if not lst:
        return []
    tss = [p[0] for p in lst]
    lo = bisect_left(tss, ev_ts - window)
    hi = bisect_right(tss, ev_ts + window)
    return [(abs(ev_ts - ts), f) for ts, f in lst[lo:hi]]


def _face_result_from(idx, ev: dict, ev_ts: float):
    """Один проход по кандидатам: (best_face_event, face_id, known_name, preview_url)."""
    code = str(ev.get("event") or "")
    if code not in ("1", "2", "3", "6"):
        return None, "", "", ""
    cands = _indexed_face_candidates(idx, ev_ts, str(ev.get("objectId") or ""))
    if not cands:
        return None, "", "", ""
    best = None
    best_tier = -1
    best_delta = None
    best_name = ""
    best_name_delta = None
    for delta, f in cands:
        tier = _face_tier(f)
        if tier > best_tier or (tier == best_tier and (best_delta is None or delta < best_delta)):
            best = f
            best_tier = tier
            best_delta = delta
        fid = str(_detailx(f).get("faceId") or "")
        nm = people.get("faces", {}).get(fid, "")
        if nm and (best_name_delta is None or delta < best_name_delta):
            best_name = nm
            best_name_delta = delta
    fid = str(_detailx(best).get("faceId") or "") if best else ""
    preview = (best.get("preview") or "") if best else ""
    return best, fid, best_name, preview


async def fetch_plog(flat: str, day: str):
    try:
        st, d = await api_post("/api/address/plog", {"flatId": flat, "day": day})
    except Exception as e:
        log.warning("plog fetch error: %s", e)
        return []
    if st == 204:
        log.debug("plog fetch: нет событий (day=%s)", day)
        return []
    if st != 200:
        log.warning("plog fetch: неожиданный статус %s (day=%s)", st, day)
        return []
    arr = d.get("data") if isinstance(d, dict) else d
    if not isinstance(arr, list):
        log.warning("plog fetch: неожиданная структура ответа (day=%s)", day)
        return []
    out = [dict(x) for x in arr if isinstance(x, dict)]
    # API отдаёт события уже упорядоченными — проверяем направление по краям,
    # полную сортировку делаем только при неопределённом порядке.
    if len(out) >= 2:
        def _k(x):
            return (str(x.get("date") or ""), str(x.get("uuid") or ""))
        first, last = _k(out[0]), _k(out[-1])
        if first < last:
            out.reverse()  # восходящий -> нисходящий
        elif first == last:
            out.sort(key=_k, reverse=True)
    return out


_flash_tasks = {}


async def flash_binary(topic: str, seconds=15):
    old = _flash_tasks.get(topic)
    if old and not old.done():
        old.cancel()
    await mqtt_publish(topic, "ON", retain=True)
    t = asyncio.create_task(_flash_off(topic, seconds))
    _flash_tasks[topic] = t

    def _cleanup_flash(done_task, top=topic):
        if _flash_tasks.get(top) is done_task:
            _flash_tasks.pop(top, None)

    t.add_done_callback(_cleanup_flash)


async def _flash_off(topic: str, seconds: int):
    await asyncio.sleep(seconds)
    await mqtt_publish(topic, "OFF", retain=True)


# Фоновые задачи (догрузка медиа и т.п.) — держим ссылки, чтобы избежать GC
_bg_tasks: set = set()


def _on_bg_task_done(task):
    _bg_tasks.discard(task)
    if task.cancelled():
        return
    try:
        exc = task.exception()
    except asyncio.CancelledError:
        return
    if exc is not None:
        log.error(
            "background task %s failed: %s",
            task.get_name(),
            exc,
            exc_info=(type(exc), exc, exc.__traceback__),
        )


def _spawn_bg_task(coro) -> asyncio.Task:
    t = asyncio.create_task(coro)
    _bg_tasks.add(t)
    t.add_done_callback(_on_bg_task_done)
    return t


DOOR_KEYWORDS = ("лифт", "двор", "подъезд", "лестница", "вход", "улица")

# Строгий маппинг objectId -> ID камеры (для записи ролика через go2rtc: cam_<id>)
DOOR_CAM_MAP = {
    "1063": 3986,   # Подъезд / двор
    "1059": 3987,   # Подъезд / лестница
    "1061": 3988,   # Лифт
}


def _lookup_door_camera(obj_id: str, door: str = ""):
    """Синхронный поиск камеры по уже загруженному кэшу (без сетевых запросов).

    Нужен, чтобы не блокировать публикацию события в MQTT ожиданием
    refresh_cameras()/API. Если камеры ещё не загружены — вернёт (None, None),
    а фоновая задача _event_media_pipeline уточнит камеру и догрузит медиа.
    """
    cid = DOOR_CAM_MAP.get(str(obj_id or ""))
    if cid is not None:
        return cid, cameras.get(cid)

    dl = (door or "").lower()
    for cam_id, cam in cameras.items():
        title = (cam.get("title") or "").lower()
        if any(kw in dl and kw in title for kw in DOOR_KEYWORDS):
            return cam_id, cam
    for cam_id, cam in cameras.items():
        if "подъезд" in (cam.get("title") or "").lower():
            return cam_id, cam
    if cameras:
        cam_id = next(iter(cameras))
        return cam_id, cameras[cam_id]
    return None, None


async def grab_cam_jpeg(cam: dict) -> bytes:
    """Живой JPEG-кадр камеры: сначала preview_url, затем кадр из HLS через ffmpeg."""
    prev = cam.get("preview_url") or ""
    if prev:
        try:
            s = await http_sess()
            async with s.get(prev, timeout=aiohttp.ClientTimeout(total=4)) as r:
                if r.status == 200:
                    ct = (r.headers.get("Content-Type") or "").lower()
                    if "image" in ct:
                        data = await r.read()
                        if len(data) > 1000:
                            return data
        except Exception as e:
            log.warning("grab_cam_jpeg preview failed (%s): %s", redact_url(prev), e)

    link = cam.get("link_video") or ""
    if not link:
        return b""
    cmd = [FFMPEG, "-hide_banner", "-loglevel", "error", "-y",
           "-analyzeduration", "500000", "-probesize", "500000",
           "-i", link, "-frames:v", "1", "-q:v", "3",
           "-f", "image2pipe", "-vcodec", "mjpeg", "-"]
    proc = None
    async with FFMPEG_BG_SEM:
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env=_ffmpeg_env(),
                start_new_session=True,
            )
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=8)
        except asyncio.TimeoutError:
            log.warning("grab_cam_jpeg ffmpeg timeout: %s", redact_url(link))
            await _terminate_ffmpeg(proc)
            return b""
        except Exception as e:
            log.warning("grab_cam_jpeg ffmpeg error: %s", e)
            await _terminate_ffmpeg(proc)
            return b""
    if out and len(out) > 1000 and out[:2] == b"\xff\xd8":
        return out
    return b""


async def grab_dvr_jpeg(cam_id, cam: dict, event_ts: int) -> bytes:
    """Стоп-кадр из облачного DVR по точному времени события (archive-{ts}-2.m3u8)."""
    try:
        cid = int(cam_id)
    except (TypeError, ValueError):
        cid = None
    token = cam.get("cam_token") or ""
    # токен: <h1>-<h2>-<ts_from>-<ts_to>; если до ts_to < 180 с — обновляем камеры
    if token:
        parts = token.split("-")
        if len(parts) >= 4:
            try:
                ts_to = int(parts[-1])
                if ts_to - time.time() < 180:
                    await refresh_cameras()
                    if cid is not None and cid in cameras:
                        cam = cameras[cid]
                    token = cam.get("cam_token") or ""
            except (ValueError, IndexError):
                pass
    base_url = cam.get("cam_url") or ""
    if not base_url or not token:
        return b""
    m3u8_url = f"{base_url}/archive-{int(event_ts)}-2.m3u8?token={token}"
    cmd = [FFMPEG, "-hide_banner", "-loglevel", "error", "-y",
           "-analyzeduration", "500000", "-probesize", "500000",
           "-i", m3u8_url, "-frames:v", "1", "-q:v", "3",
           "-f", "image2pipe", "-vcodec", "mjpeg", "-"]
    proc = None
    async with FFMPEG_BG_SEM:
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env=_ffmpeg_env(),
                start_new_session=True,
            )
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=8)
        except asyncio.TimeoutError:
            log.warning("grab_dvr_jpeg ffmpeg timeout: %s", redact_url(m3u8_url))
            await _terminate_ffmpeg(proc)
            return b""
        except Exception as e:
            log.warning("grab_dvr_jpeg ffmpeg error: %s", e)
            await _terminate_ffmpeg(proc)
            return b""
    if out and len(out) > 1000 and out[:2] == b"\xff\xd8":
        return out
    return b""


async def _match_door_camera(door: str, obj_id: str = ""):
    """Возвращает (cam_id, cam) для двери события; при пустом списке — обновляет камеры."""
    if not cameras:
        try:
            await refresh_cameras()
        except Exception as e:
            log.warning("refresh_cameras error (door match): %s", e)
    if not cameras:
        return None, None

    # 0) строгий маппинг objectId -> cam_id
    if obj_id in DOOR_CAM_MAP:
        cid = DOOR_CAM_MAP[obj_id]
        if cid in cameras:
            return cid, cameras[cid]

    dl = (door or "").lower()
    best_id, best = None, None
    # 1) совпадение ключевого слова из door с названием камеры
    for cid, cam in cameras.items():
        title = (cam.get("title") or "").lower()
        if any(kw in dl and kw in title for kw in DOOR_KEYWORDS):
            best_id, best = cid, cam
            break
    # 2) первая камера подъезда
    if best is None:
        for cid, cam in cameras.items():
            if "подъезд" in (cam.get("title") or "").lower():
                best_id, best = cid, cam
                break
    # 3) первая доступная камера
    if best is None:
        for cid, cam in cameras.items():
            best_id, best = cid, cam
            break
    return best_id, best


# ---------------------------------------------------------------------------
# Архив фото и логов событий
# ---------------------------------------------------------------------------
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


DOOR_OBJECT_SLUG = {
    "1063": "двор",
    "1059": "лестница",
    "1061": "лифт",
}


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


EVENT_SHORT = {"1": "звонок", "2": "звонок", "3": "ключ", "4": "приложение", "5": "лицо", "6": "код"}


def _archive_base() -> str:
    if STORAGE_MODE == "external" and EXTERNAL_STORAGE_PATH:
        p = EXTERNAL_STORAGE_PATH
        try:
            if os.path.ismount(p) or (os.path.isdir(p) and os.access(p, os.W_OK)):
                return p
        except Exception:
            pass
        log.warning("external storage %s недоступен — fallback на /media/lanta", p)
    return "/media/lanta"


def _write_file(path: str, data: bytes):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)


def _read_file(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def _append_jsonl(path: str, entry: dict):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")


async def save_event_archive(dt, ev_uuid, code, event_name, door, obj_id, cam_id,
                             person, is_known, detail, preview_bytes) -> str:
    """Сохраняет фото и лог события; возвращает путь к фото (или '')."""
    if not ARCHIVE_ENABLED:
        return ""
    base = _archive_base()
    now = dt or datetime.now(MSK)
    saved = ""
    if preview_bytes:
        try:
            ts = now.strftime("%H-%M-%S")
            door_slug = _door_slug(door, obj_id)
            ev_slug = EVENT_SHORT.get(code, code)
            det_slug = _slugify(person if person else detail)
            short_uuid = re.sub(r"[^0-9a-fA-F]", "", str(ev_uuid))[:8] or "00000000"
            filename = f"{ts}_{door_slug}_{ev_slug}_{det_slug}_{short_uuid}.jpg"
            photo_path = os.path.join(
                base, "photos", f"{now.year:04d}", f"{now.month:02d}", f"{now.day:02d}", filename)
            await asyncio.to_thread(_write_file, photo_path, preview_bytes)
            saved = photo_path
        except Exception as e:
            log.warning("photo archive save failed: %s", e)

    try:
        entry = {
            "timestamp": now.isoformat(),
            "uuid": str(ev_uuid or ""),
            "event_code": code,
            "event_name": event_name,
            "door": door,
            "objectId": obj_id,
            "cam_id": cam_id,
            "person": person,
            "is_known": is_known,
            "detail": detail,
            "saved_photo_path": saved,
        }
        log_path = os.path.join(base, "logs", f"{now.strftime('%Y-%m')}.jsonl")
        await asyncio.to_thread(_append_jsonl, log_path, entry)
    except Exception as e:
        log.warning("event log append failed: %s", e)

    return saved


def _cleanup_archive_sync():
    # очистка «осиротевших» .jpg неопознанных лиц (faceId уже нет в unknown_faces)
    try:
        if os.path.isdir(UNKNOWN_IMG_DIR):
            for fn in os.listdir(UNKNOWN_IMG_DIR):
                if not fn.lower().endswith(".jpg"):
                    continue
                if fn[:-4] not in unknown_faces:
                    try:
                        os.remove(os.path.join(UNKNOWN_IMG_DIR, fn))
                    except Exception as e:
                        log.warning("orphan unknown face remove failed %s: %s", fn, e)
    except Exception as e:
        log.warning("unknown face cleanup error: %s", e)

    if ARCHIVE_RETENTION_DAYS <= 0:
        return
    base = _archive_base()
    cutoff = time.time() - ARCHIVE_RETENTION_DAYS * 86400
    for sub in ("photos", "videos"):
        root = os.path.join(base, sub)
        if not os.path.isdir(root):
            continue
        for dirpath, dirnames, filenames in os.walk(root, topdown=False):
            for fn in filenames:
                fp = os.path.join(dirpath, fn)
                try:
                    if os.path.getmtime(fp) < cutoff:
                        os.remove(fp)
                except Exception as e:
                    log.warning("cleanup remove failed %s: %s", fp, e)
            # подчищаем опустевшие папки DD/MM/YYYY, не трогая корень photos/videos
            if dirpath != root:
                try:
                    os.rmdir(dirpath)
                except OSError:
                    pass


async def cleanup_loop():
    # первая очистка через пару минут после старта, далее — раз в сутки
    await asyncio.sleep(120)
    while True:
        try:
            await asyncio.to_thread(_cleanup_archive_sync)
        except Exception as e:
            log.error("archive cleanup error: %s", e)
        await asyncio.sleep(86400)


def _load_recent_from_log_sync() -> list:
    """Читает последние события из архивного лога (текущий и прошлый месяц)."""
    base = _archive_base()
    now = datetime.now(MSK)
    months = [now.strftime("%Y-%m"), (now.replace(day=1) - timedelta(days=1)).strftime("%Y-%m")]
    entries = []
    seen = set()
    for month in months:
        path = os.path.join(base, "logs", f"{month}.jsonl")
        if not os.path.exists(path):
            continue
        try:
            with open(path, "r", encoding="utf-8") as f:
                lines = f.readlines()
        except Exception as e:
            log.warning("recent log read failed %s: %s", path, e)
            continue
        for line in reversed(lines):
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            code = str(rec.get("event_code") or "")
            if code not in EVENT_TYPES:
                continue
            person = str(rec.get("person") or "")
            is_known = bool(rec.get("is_known"))
            # если неизвестное лицо уже добавлено в people["faces"] — подставляем актуальное имя
            if code == "5" and not is_known:
                fid = str(rec.get("detail") or "")
                if fid and fid in people.get("faces", {}):
                    person = people["faces"][fid]
                    is_known = True
            u = str(rec.get("uuid") or "")
            if u and u in seen:
                continue
            if u:
                seen.add(u)
            entries.append(_make_recent_entry(
                _fmt_dt(rec.get("timestamp") or ""),
                code, person, is_known,
                str(rec.get("door") or ""),
                str(rec.get("objectId") or ""),
            ))
            if len(entries) >= 20:
                return entries
    return entries


def _collect_recent_from_events(events) -> list:
    """Из списка событий plog (новые → старые) собирает до 20 компактных записей."""
    entries = []
    seen_uuid = set()
    last_door = {}  # (objectId, who_key) -> timestamp
    for ev in events:
        code = str(ev.get("event") or "")
        if code not in EVENT_TYPES:
            continue
        dx = _detailx(ev)
        obj = str(ev.get("objectId") or "")
        u = str(ev.get("uuid") or "")
        dt = parse_dt(ev.get("date"))
        ts = dt.timestamp() if dt else time.time()
        person = ""
        is_known = False
        who_key = ""
        if code == "5":
            fid = str(dx.get("faceId") or "")
            person = people.get("faces", {}).get(fid, "")
            is_known = bool(person)
            if not is_known:
                # попутчик: рядом (±20с) на той же двери был СВОЙ — пропускаем
                if _known_nearby(obj, ts, events, events):
                    continue
                person = f"Неизвестный ({fid})" if fid else "Неизвестный"
            who_key = f"face:{fid}"
        elif code == "3":
            key = str(dx.get("key") or ev.get("detail") or "")
            person = people.get("keys", {}).get(key, "")
            is_known = bool(person)
            who_key = f"key:{key}"
        elif code == "4":
            phone = norm_phone(str(dx.get("phone") or ""))
            person = people.get("phones", {}).get(phone, "")
            is_known = bool(person)
            who_key = f"phone:{phone}"
        elif code == "6":
            person = match_known_face(ev, events)
            is_known = bool(person)
            who_key = f"code:{str(dx.get('code') or ev.get('detail') or '')}"
        else:  # 1, 2 — звонки
            who_key = f"call:{code}"

        if u and u in seen_uuid:
            continue
        dk = (obj, who_key)
        if dk in last_door and abs(ts - last_door[dk]) < 35:
            continue  # дубликат склейки на одной двери
        last_door[dk] = ts
        if u:
            seen_uuid.add(u)
        entries.append(_make_recent_entry(
            ev.get("date") or "",
            code, person, is_known,
            ev.get("mechanizmaDescription") or obj,
            obj,
        ))
        if len(entries) >= 20:
            break
    return entries


async def publish_sensor_state():
    """Публикует состояние и атрибуты сенсора последнего события (включая recent_events)."""
    if not MQTT_HOST:
        return
    flat = flat_id_cache or await get_flat_id_cached()
    if not flat:
        return
    root = f"lanta/{flat}"
    ev = door_state.get("last_event")
    attrs = dict(ev) if ev else {}
    attrs["recent_events"] = list(recent_events)
    state_val = ev.get("event_type") if ev else (recent_events[0]["ev"] if recent_events else "")
    await mqtt_publish(f"{root}/sensor/last_event/state", state_val, retain=True)
    await mqtt_publish(f"{root}/sensor/last_event/attributes", json.dumps(attrs, ensure_ascii=False), retain=True)


async def init_recent_events():
    """Инициализация истории из архивного лога при старте."""
    try:
        entries = await asyncio.to_thread(_load_recent_from_log_sync)
    except Exception as e:
        log.warning("recent events log init failed: %s", e)
        entries = []
    if entries:
        recent_events.clear()
        for entry in entries:
            recent_events.append(entry)
        log.info("recent_events инициализированы из лога: %d событий", len(recent_events))
        await publish_sensor_state()


async def finalize_event(ev, code, person, is_known, is_dup, face_id, key, phone, preview_url, dx, preloaded_bytes=b""):
    obj_id = str(ev.get("objectId") or "")
    door = ev.get("mechanizmaDescription") or obj_id
    date_str = ev.get("date") or ""
    dt = parse_dt(date_str)
    iso = dt.isoformat() if dt else ""
    received_at = datetime.now(MSK)
    lag_seconds = round((received_at - dt).total_seconds(), 1) if dt else None
    code_val = str(dx.get("code") or ev.get("detail") or "")
    door_code = str((door_state.get("settings") or {}).get("doorCode", "") or "")

    # деталь события для имени файла и лога
    if code == "6":
        detail = code_val
    elif code == "3":
        detail = key
    elif code == "4":
        detail = phone
    elif code == "5":
        detail = face_id
    else:
        detail = ""

    # cam_id для известных дверей берём синхронно, без await: публикация в MQTT
    # не должна ждать refresh_cameras()/API. Если камеры ещё нет в кэше,
    # _event_media_pipeline уточнит её в фоне и догрузит медиа.
    matched_cam_id, matched_cam = _lookup_door_camera(obj_id, door)

    # обновляем компактную историю recent_events (без дублей прохода и uuid)
    ev_uuid = str(ev.get("uuid") or "")
    if not is_dup and (not ev_uuid or ev_uuid not in _seen_uuids):
        if ev_uuid:
            _seen_uuids.append(ev_uuid)
        recent_events.appendleft(_make_recent_entry(date_str, code, person, is_known, door, obj_id))

    # Собираем событие и публикуем его в MQTT СРАЗУ (фото ещё не скачано — has_frame=False).
    # Это убирает задержку скачивания превью (~до 15 с) из критического пути пуша:
    # пуш о входе уходит мгновенно, а фото/кадр догружаются вторым апдейтом.
    event_data = {
        "uuid": ev_uuid,
        "event_code": code,
        "event_type": EVENT_TYPES.get(code, code),
        "person": person,
        "is_known": is_known,
        "is_duplicate_pass": is_dup,
        "door": door,
        "objectId": obj_id,
        "cam_id": matched_cam_id,
        "code": code_val,
        "key": key,
        "phone": phone,
        "face_id": face_id,
        "face_preview": f"/face_img/{face_id}" if face_id else "",
        "has_frame": bool(preloaded_bytes),
        "date": date_str,
        "iso_date": iso,
        "received_at": received_at.isoformat(),
        "lag_seconds": lag_seconds,
        "preview_url": preview_url,
        "local_preview": "/event_preview",
        "door_code": door_code,
        "saved_photo": "",
        "recent_events": list(recent_events),
    }
    door_state["last_event"] = event_data

    if lag_seconds is not None and lag_seconds > 10:
        log.warning("event %s lag %.1fs (date=%s)", ev_uuid, lag_seconds, date_str)

    if MQTT_HOST:
        flat = flat_id_cache
        if flat:
            root = f"lanta/{flat}"
            if preloaded_bytes:
                await mqtt_publish(f"{root}/camera/last_frame", preloaded_bytes, retain=True)
            await mqtt_publish(f"{root}/sensor/last_event/state", event_data["event_type"], retain=True)
            await mqtt_publish(f"{root}/sensor/last_event/attributes", json.dumps(event_data, ensure_ascii=False), retain=True)
            if code == "6":
                await flash_binary(f"{root}/binary_sensor/door_code/state")
            elif code in ("1", "2"):
                await flash_binary(f"{root}/binary_sensor/call/state")

    # Фоновая задача: при необходимости уточняет камеру, затем грузит фото/клип.
    _spawn_bg_task(_event_media_pipeline(
        ev_uuid, code, detail, door, obj_id, dt, matched_cam_id, matched_cam,
        person, is_known, is_dup, preview_url, face_id, preloaded_bytes,
    ))
    log.info("event %s type=%s person=%r dup=%s", event_data["uuid"], event_data["event_type"], person, is_dup)


async def _load_event_media(ev_uuid, code, detail, door, obj_id, dt, matched_cam_id,
                            matched_cam, person, is_known, preview_url, face_id,
                            preloaded_bytes):
    """Фоновая догрузка фото/кадра/архива события после мгновенной публикации."""
    try:
        preview_bytes = b""
        if preloaded_bytes:
            preview_bytes = preloaded_bytes
        elif preview_url:
            try:
                url = preview_url if preview_url.startswith("http") else f"{API_BASE}{preview_url}"
                s = await http_sess()
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=4)) as r:
                    if r.status == 200:
                        preview_bytes = await r.read()
            except Exception as e:
                log.warning("preview download failed (%s): %s", redact_url(preview_url), e)

        # не удалось скачать живой кадр — подставляем локальное эталонное фото лица
        if not preview_bytes and face_id:
            src = None
            lp = local_face_path(face_id)
            if os.path.exists(lp) and os.path.getsize(lp) > 0:
                src = lp
            else:
                up = _unknown_img_path(face_id)
                if os.path.exists(up) and os.path.getsize(up) > 0:
                    src = up
            if src:
                try:
                    preview_bytes = await asyncio.to_thread(_read_file, src)
                except Exception as e:
                    log.warning("local face read %s error: %s", face_id, e)

        # кадра нет и известна камера двери: сначала стоп-кадр из DVR по точному
        # времени события, и только если он не записался — живой кадр камеры.
        if not preview_bytes and matched_cam is not None:
            if dt is not None:
                preview_bytes = await grab_dvr_jpeg(matched_cam_id, matched_cam, int(dt.timestamp()))
            if not preview_bytes:
                preview_bytes = await grab_cam_jpeg(matched_cam)

        # сохраняем фото и лог события в архив (не блокируя event loop)
        saved_photo_path = await save_event_archive(
            dt, ev_uuid, code, EVENT_TYPES.get(code, code),
            door, obj_id, matched_cam_id, person, is_known, detail, preview_bytes,
        )

        # второй апдейт — только если событие всё ещё актуально (uuid совпадает),
        # чтобы запоздалое фото старого события не перезаписало кадр нового.
        cur = door_state.get("last_event")
        if not (cur and str(cur.get("uuid") or "") == ev_uuid):
            return
        cur["saved_photo"] = saved_photo_path
        if not preview_bytes:
            return
        cur["has_frame"] = True
        door_state["last_preview_bytes"] = preview_bytes
        door_state["last_preview_url"] = preview_url
        if MQTT_HOST:
            flat = flat_id_cache
            if flat:
                root = f"lanta/{flat}"
                await mqtt_publish(f"{root}/camera/last_frame", preview_bytes, retain=True)
                await mqtt_publish(f"{root}/sensor/last_event/attributes", json.dumps(cur, ensure_ascii=False), retain=True)
    except Exception as e:
        log.warning("event media load failed (uuid=%s): %s", ev_uuid, e)


async def _auto_save_dvr_bg(ev_uuid, code, detail, door, obj_id, dt, cam_id, person, is_known):
    """Фоновая выгрузка 15-сек MP4-клипа из DVR ЛанТы для события домофона."""
    try:
        # ждём, пока облачный DVR запишет сегменты после момента события
        await asyncio.sleep(12)
        base = _archive_base()
        ts = int(dt.timestamp())
        door_slug = _door_slug(door, obj_id)
        ev_slug = EVENT_SHORT.get(code, code)
        det_slug = _slugify(person if person else detail)
        short_uuid = re.sub(r"[^0-9a-fA-F]", "", str(ev_uuid))[:8] or "00000000"
        dirpath = os.path.join(base, "videos", f"{dt.year:04d}", f"{dt.month:02d}", f"{dt.day:02d}")
        os.makedirs(dirpath, exist_ok=True)
        filename = f"{dt.strftime('%H-%M-%S')}_{door_slug}_{ev_slug}_{det_slug}_{short_uuid}.mp4"
        video_path = os.path.join(dirpath, filename)
        ok = await download_dvr_clip(cam_id, ts - 4, 15, video_path)
        if not ok:
            try:
                os.remove(video_path)
            except Exception:
                pass
            return
        cur = door_state.get("last_event")
        if cur and str(cur.get("uuid") or "") == ev_uuid:
            cur["saved_video"] = video_path
            if MQTT_HOST:
                flat = flat_id_cache
                if flat:
                    root = f"lanta/{flat}"
                    await mqtt_publish(f"{root}/sensor/last_event/attributes", json.dumps(cur, ensure_ascii=False), retain=True)
        log.info("event %s dvr clip saved: %s", ev_uuid, video_path)
    except Exception as e:
        log.warning("auto save dvr clip failed (uuid=%s): %s", ev_uuid, e)


async def _event_media_pipeline(ev_uuid, code, detail, door, obj_id, dt, cam_id, cam,
                                person, is_known, is_dup, preview_url, face_id,
                                preloaded_bytes):
    """Фоновая задача: уточняет камеру (если её нет в кэше) и грузит медиа.

    Публикация события в MQTT уже выполнена в finalize_event(), поэтому
    сетевой refresh_cameras() здесь не задерживает ни сенсор, ни автоматизации.
    """
    if cam is None:
        try:
            resolved_id, resolved_cam = await _match_door_camera(door, obj_id)
            if resolved_id is not None or resolved_cam is not None:
                cam_id, cam = resolved_id, resolved_cam
                cur = door_state.get("last_event")
                if cur and str(cur.get("uuid") or "") == ev_uuid:
                    cur["cam_id"] = cam_id
                    flat = flat_id_cache or await get_flat_id_cached()
                    if MQTT_HOST and flat:
                        await mqtt_publish(
                            f"lanta/{flat}/sensor/last_event/attributes",
                            json.dumps(cur, ensure_ascii=False),
                            retain=True,
                        )
        except Exception as e:
            log.warning("event camera resolve failed (uuid=%s): %s", ev_uuid, e)

    tasks = [
        _load_event_media(
            ev_uuid, code, detail, door, obj_id, dt, cam_id, cam,
            person, is_known, preview_url, face_id, preloaded_bytes,
        )
    ]
    if ARCHIVE_ENABLED and AUTO_SAVE_DVR_CLIP and not is_dup \
            and code in ("1", "3", "4", "5", "6") and cam_id and dt:
        tasks.append(_auto_save_dvr_bg(
            ev_uuid, code, detail, door, obj_id, dt, cam_id, person, is_known,
        ))
    await asyncio.gather(*tasks, return_exceptions=True)


def _cleanup_last_seen() -> int:
    cutoff = time.time() - max(1, DEDUP_WINDOW) * 2
    stale = []
    for key, val in list(last_seen.items()):
        ts = val.get("ts", 0) if isinstance(val, dict) else 0
        if ts < cutoff:
            stale.append(key)
    for key in stale:
        last_seen.pop(key, None)
    return len(stale)


def _known_nearby(obj_id, ev_ts, batch, all_events, idx=None):
    """Есть ли проход СВОЕГО (is_known=True) на той же двери в окне ±20с."""
    if obj_id in last_known_door and abs(ev_ts - last_known_door[obj_id]) <= 20:
        return True
    for other in batch:
        if str(other.get("objectId") or "") != obj_id:
            continue
        o_code = str(other.get("event") or "")
        o_dx = _detailx(other)
        o_person = ""
        if o_code == "5":
            o_person = people.get("faces", {}).get(str(o_dx.get("faceId") or ""), "")
        elif o_code == "3":
            o_person = people.get("keys", {}).get(str(o_dx.get("key") or other.get("detail") or ""), "")
        elif o_code == "6":
            if idx is not None:
                o_dt = parse_dt(other.get("date"))
                o_ts = o_dt.timestamp() if o_dt else time.time()
                _, _, o_person, _ = _face_result_from(idx, other, o_ts)
            else:
                o_person = match_known_face(other, all_events)
        if not o_person:
            continue
        o_dt = parse_dt(other.get("date"))
        o_ts = o_dt.timestamp() if o_dt else time.time()
        if abs(ev_ts - o_ts) <= 20:
            return True
    return False


async def process_events(all_events, new_events):
    global _fast_poll_until
    idx = _build_face_index(all_events)
    for ev in new_events:
        code = str(ev.get("event") or "")
        if code not in ("1", "2", "3", "4", "5", "6"):
            continue
        dx = _detailx(ev)
        obj_id = str(ev.get("objectId") or "")
        ev_dt = parse_dt(ev.get("date"))
        ev_ts = ev_dt.timestamp() if ev_dt else time.time()
        person = ""
        is_known = False
        face_id = ""
        key = ""
        phone = ""

        # одно обращение к индексу лиц на событие (для кодов 1/2/3/6)
        _, best_face_id, known_name, stitched_preview = _face_result_from(idx, ev, ev_ts)

        if code == "5":
            face_id = str(dx.get("faceId") or "")
            person = people.get("faces", {}).get(face_id, "")
            is_known = bool(person)
            if not is_known:
                # сохраняем лицо + кадр в фоне (не блокируем отправку пуша)
                _spawn_bg_task(_save_unknown_face_bg(ev, face_id))
                person = f"Неизвестный ({face_id})" if face_id else "Неизвестный"
                # защита от попутчиков: свой прошёл на этой двери ±20с -> только в архив
                if _known_nearby(obj_id, ev_ts, new_events, all_events, idx):
                    _spawn_bg_task(_companion_archive_bg(ev, code, person, face_id, obj_id, ev_dt))
                    continue
        elif code == "3":
            key = str(dx.get("key") or ev.get("detail") or "")
            person = people.get("keys", {}).get(key, "")
            is_known = bool(person)
            face_id = best_face_id
        elif code == "4":
            phone = norm_phone(str(dx.get("phone") or ""))
            person = people.get("phones", {}).get(phone, "")
            is_known = bool(person)
        elif code == "6":
            person = known_name
            is_known = bool(person)
            if not is_known:
                person = "Неизвестный (по коду)"
            face_id = best_face_id
        elif code in ("1", "2"):
            face_id = best_face_id

        # адаптивный опрос plog: входящий звонок (1) -> быстрый режим 45 с,
        # ответ/сброс (2) или открытие двери (3/4/6) -> штатный интервал
        if code == "1":
            _fast_poll_until = time.time() + 45
        elif code in ("2", "3", "4", "6"):
            _fast_poll_until = 0.0

        # отметка прохода СВОЕГО (для защиты от попутчиков)
        if is_known and code in ("3", "5", "6"):
            last_known_door[obj_id] = ev_ts

        # дедупликация проходов
        is_dup = False
        if code in ("3", "5"):
            if is_known:
                prev = last_seen.get(person)
                if prev and (ev_ts - prev.get("ts", 0)) <= DEDUP_WINDOW:
                    is_dup = True
                last_seen[person] = {"ts": ev_ts, "objectId": obj_id}
            elif code == "5" and not is_known:
                # 1) один незнакомец через двор->лестницу->лифт (по face_id)
                fkey = f"face:{face_id}" if face_id else None
                if fkey:
                    prev = last_seen.get(fkey)
                    if prev and (ev_ts - prev.get("ts", 0)) <= DEDUP_WINDOW:
                        is_dup = True
                    last_seen[fkey] = {"ts": ev_ts, "objectId": obj_id}
                # 2) два разных faceId подряд на одной двери (по last_unknown_door, 15 с)
                if obj_id in last_unknown_door and abs(ev_ts - last_unknown_door[obj_id]) <= 15:
                    is_dup = True
                else:
                    last_unknown_door[obj_id] = ev_ts

        preview_url = ev.get("preview") or ""
        if not preview_url:
            preview_url = stitched_preview

        await finalize_event(ev, code, person, is_known, is_dup, face_id, key, phone, preview_url, dx)


async def poll_plog():
    global _plog_initialized
    flat = await get_flat_id_cached()
    if not flat:
        log.warning("poll_plog: flatId не определён, опрос пропущен")
        return
    now = datetime.now(MSK)
    day = now.strftime("%Y-%m-%d")
    events = await fetch_plog(flat, day)

    # Первый запуск без сохранённого watermark: фиксируем самый свежий event,
    # не рассылая старые события.
    if not _plog_initialized:
        if events:
            _set_plog_watermark(events[0], day)
        else:
            yday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
            yev = await fetch_plog(flat, yday)
            if yev:
                _set_plog_watermark(yev[0], yday)
                events = yev
        _plog_initialized = True
        log.info("plog initialized: day=%s last_uuid=%s events=%d recent_events=%d",
                 day, door_state.get("last_uuid"), len(events), len(recent_events))
        # инициализация истории из plog, если архивный лог не дал данных
        if not recent_events and events:
            for entry in _collect_recent_from_events(events):
                recent_events.append(entry)
            if recent_events:
                log.info("recent_events инициализированы из plog: %d событий", len(recent_events))
                await publish_sensor_state()
        return

    if not events:
        return

    last_uuid = door_state.get("last_uuid") or plog_watermark.get("last_uuid") or ""
    try:
        last_ts = int(plog_watermark.get("last_ts") or 0)
    except (TypeError, ValueError):
        last_ts = 0
    new_events = []
    last_uuid_found = False
    if last_uuid:
        for ev in events:
            if str(ev.get("uuid") or "") == last_uuid:
                last_uuid_found = True
                break
            new_events.append(ev)
    if not last_uuid_found:
        if last_ts > 0:
            # Журнал усечён/хранит только часть дня: не переигрываем всё,
            # берём только события новее сохранённого watermark.
            new_events = [ev for ev in events if _event_epoch(ev) > last_ts]
        elif last_uuid:
            log.warning(
                "plog watermark uuid %s not found and last_ts missing; skip replay",
                last_uuid,
            )
            new_events = []
        else:
            # Валидного watermark ещё не было (например, первый опрос был пустым).
            new_events = list(events)

    if new_events:
        merged = list(door_state.get("events", [])) + [dict(e) for e in new_events]
    else:
        merged = list(door_state.get("events", []))
    if merged:
        merged.sort(key=_event_sort_key, reverse=True)
        door_state["events"] = merged[:300]
    if new_events:
        newest_event = new_events[0]
        new_events.reverse()  # обрабатываем от старых к новым
        await process_events(events, new_events)
        _set_plog_watermark(newest_event, day)


async def plog_loop():
    global _last_seen_cleanup_at
    next_at = time.monotonic()
    while True:
        started = time.monotonic()
        try:
            await poll_plog()
        except Exception:
            log.exception("plog loop error")
        if time.time() - _last_seen_cleanup_at >= 60:
            _last_seen_cleanup_at = time.time()
            removed = _cleanup_last_seen()
            if removed:
                log.info("last_seen cleanup: удалено %d устаревших записей", removed)
        interval = 2.5 if (_fast_poll_until and time.time() < _fast_poll_until) else PLOG_POLL_INTERVAL
        # дедлайн от старта итерации, а не от её окончания: при таймауте
        # сетевого запроса интервал не удваивается
        next_at = max(next_at + interval, started + 1.0)
        await asyncio.sleep(max(0.0, next_at - time.monotonic()))


# ---------------------------------------------------------------------------
# Управление домофоном / опрос состояния
# ---------------------------------------------------------------------------
def _guest_active(s: dict) -> bool:
    auto = s.get("autoOpen", "")
    if not auto:
        return False
    try:
        exp = datetime.strptime(auto, "%Y-%m-%d %H:%M:%S").replace(tzinfo=MSK)
        return exp > datetime.now(MSK)
    except Exception:
        return False


def _guest_mode(s: dict):
    auto = str(s.get("autoOpen") or "")
    dt = parse_dt(auto)
    if not dt or dt <= datetime.now(MSK):
        if guest_mode.get("mode"):
            save_guest_mode(None)
        return None
    if guest_mode.get("mode") and guest_mode.get("until") == auto:
        return guest_mode["mode"]
    rem = (dt - datetime.now(MSK)).total_seconds()
    mode = "3h" if rem > 3600 else "1h"
    save_guest_mode(mode, auto)
    return mode


async def set_intercom(key: str, val: str) -> bool:
    flat = await get_flat_id_cached()
    if not flat:
        return False
    try:
        st, d = await api_post("/api/address/intercom", {"flatId": flat, "settings": {key: val}})
        log.info("set_intercom %s=%s -> status %s", key, val, st)
        return st == 200
    except Exception as e:
        log.error("set_intercom error: %s", e)
        return False


def _guest_target_matches(data: dict, hours: int, enable: bool, target: datetime) -> bool:
    exp = parse_dt(str(data.get("autoOpen") or ""))
    if enable:
        return bool(exp and exp > datetime.now(MSK) and abs((exp - target).total_seconds()) <= 15)
    return not (exp and exp > datetime.now(MSK))


async def _verify_guest_access(seq: int, hours: int, enable: bool, target: datetime, dt_str: str, st: int):
    """Фоновая проверка: LanTa применяет autoOpen с задержкой до ~1 минуты."""
    flat = await get_flat_id_cached()
    last_auto = ""
    for _ in range(30):  # до ~2 минут
        await asyncio.sleep(4)
        if seq != guest_req_seq or not flat:
            return
        vst, vd = await api_post("/api/address/intercom", {"flatId": flat})
        data = vd.get("data") if isinstance(vd, dict) else None
        if vst != 200 or not isinstance(data, dict):
            continue
        last_auto = str(data.get("autoOpen") or "")
        if not _guest_target_matches(data, hours, enable, target):
            continue
        async with _guest_lock:
            if seq != guest_req_seq:
                return
            door_state["settings"] = data
            if enable:
                save_guest_mode("3h" if hours == 3 else "1h", last_auto)
            else:
                save_guest_mode(None)
            log.info(
                "set_guest_access verified: hours=%s enable=%s status=%s server_autoOpen=%s",
                hours, enable, st, last_auto or "-",
            )
            await publish_switches()
        return
    if seq == guest_req_seq:
        log.warning(
            "set_guest_access verify timeout: hours=%s enable=%s target=%s actual=%s",
            hours, enable, dt_str, last_auto or "-",
        )


async def set_guest_access(hours: int = 1, enable: bool = True):
    """Ставит autoOpen на сервере и проверяет фактический ответ GET-запросом."""
    global guest_req_seq
    flat = await get_flat_id_cached()
    if not flat:
        return False, "", -1
    async with _guest_lock:
        guest_req_seq += 1
        seq = guest_req_seq
        now = datetime.now(MSK)
        target = now + (timedelta(hours=hours) if enable else timedelta(seconds=-5))
        dt_str = target.strftime("%Y-%m-%d %H:%M:%S")
        st, _ = await api_post(
            "/api/address/intercom",
            {"flatId": flat, "settings": {"autoOpen": dt_str}},
        )
        if seq != guest_req_seq:
            log.warning("set_guest_access stale after POST: seq=%s current=%s", seq, guest_req_seq)
            return False, "", st
        if st != 200:
            log.warning("set_guest_access hours=%s enable=%s -> status %s", hours, enable, st)
            return False, dt_str, st

        # первичная проверка: если сервер применил сразу — фиксируем; иначе ждём в фоне
        vst, vd = await api_post("/api/address/intercom", {"flatId": flat})
        if seq != guest_req_seq:
            log.warning("set_guest_access stale after GET: seq=%s current=%s", seq, guest_req_seq)
            return False, "", vst
        data = vd.get("data") if isinstance(vd, dict) else None
        if vst == 200 and isinstance(data, dict):
            door_state["settings"] = data
            auto = str(data.get("autoOpen") or "")
            if _guest_target_matches(data, hours, enable, target):
                if enable:
                    save_guest_mode("3h" if hours == 3 else "1h", auto)
                else:
                    save_guest_mode(None)
                log.info(
                    "set_guest_access verified: hours=%s enable=%s status=%s server_autoOpen=%s",
                    hours, enable, st, auto or "-",
                )
                await publish_switches()
                return True, auto, st
        else:
            auto = ""
        log.info(
            "set_guest_access accepted: hours=%s enable=%s status=%s target=%s, waiting for server...",
            hours, enable, st, dt_str,
        )
        _spawn_bg_task(_verify_guest_access(seq, hours, enable, target, dt_str, st))
        return False, auto, st


DOOR_ALIAS = {
    "dvor": "1063",
    "lestnica": "1059",
    "lestnitsa": "1059",
    "lift": "1061",
}


async def open_door(domophone_id, door_id=0):
    """Открывает дверь домофона. Возвращает (ok, message)."""
    try:
        st, d = await api_post(
            "/api/address/openDoor",
            {"domophoneId": str(domophone_id), "doorId": int(door_id)},
        )
        if st in (200, 204):
            log.info("open_door domophoneId=%s doorId=%s -> status %s", domophone_id, door_id, st)
            return True, "ok"
        msg = f"status {st}"
        log.warning("open_door domophoneId=%s doorId=%s -> %s", domophone_id, door_id, msg)
        return False, msg
    except Exception as e:
        log.warning("open_door error: %s", e)
        return False, str(e)


async def poll_intercom():
    flat = await get_flat_id_cached()
    if not flat:
        return
    try:
        st, d = await api_post("/api/address/intercom", {"flatId": flat})
        if st == 200 and isinstance(d, dict) and isinstance(d.get("data"), dict):
            door_state["settings"] = d["data"]
    except Exception as e:
        log.warning("poll_intercom error: %s", e)
    await publish_switches()


def _mqtt_enqueue(item) -> bool:
    if mqtt_out.full():
        dropped = None
        try:
            dropped = mqtt_out.get_nowait()
        except asyncio.QueueEmpty:
            pass
        if dropped is not None:
            log.warning(
                "mqtt_out queue full (maxsize=%s), dropping oldest message for %s",
                mqtt_out.maxsize,
                dropped[0],
            )
    try:
        mqtt_out.put_nowait(item)
        return True
    except asyncio.QueueFull:
        log.warning("mqtt_out queue full, dropping message for %s", item[0])
        return False


async def _publish_switch_topic(topic: str, payload: str):
    if _mqtt_switch_cache.get(topic) == payload:
        return
    queued = await mqtt_publish(topic, payload, retain=True)
    if queued:
        _mqtt_switch_cache[topic] = payload


async def publish_switches():
    if not MQTT_HOST:
        return
    flat = flat_id_cache
    if not flat:
        return
    root = f"lanta/{flat}"
    s = door_state.get("settings") or {}
    mode = _guest_mode(s)
    auto = str(s.get("autoOpen") or "")
    dt = parse_dt(auto)
    attrs = json.dumps({"auto_open": auto, "auto_open_until": dt.isoformat() if dt else ""}, ensure_ascii=False)
    tok_ok = token_status.get("valid") is not False and bool(state.get("token"))
    values = (
        (f"{root}/switch/guest_access/state", "ON" if mode == "1h" else "OFF"),
        (f"{root}/switch/guest_access/attributes", attrs),
        (f"{root}/switch/guest_access_3h/state", "ON" if mode == "3h" else "OFF"),
        (f"{root}/switch/guest_access_3h/attributes", attrs),
        (f"{root}/switch/cms/state", "ON" if s.get("CMS") == "t" else "OFF"),
        (f"{root}/switch/voip/state", "ON" if s.get("VoIP") == "t" else "OFF"),
        (f"{root}/switch/allow_door_code/state", "ON" if s.get("allowDoorCode") == "t" else "OFF"),
        (f"{root}/switch/white_rabbit/state", "OFF" if str(s.get("whiteRabbit") or "0") == "0" else "ON"),
        (f"{root}/binary_sensor/token/state", "OFF" if tok_ok else "ON"),
    )
    for topic, payload in values:
        await _publish_switch_topic(topic, payload)


async def intercom_loop():
    while True:
        try:
            await poll_intercom()
        except Exception as e:
            log.error("intercom loop error: %s", e)
        await asyncio.sleep(INTERCOM_POLL_INTERVAL)


# ---------------------------------------------------------------------------
# MQTT Auto-Discovery
# ---------------------------------------------------------------------------
async def mqtt_publish(topic: str, payload, retain=False) -> bool:
    if not MQTT_HOST:
        return False
    return _mqtt_enqueue((topic, payload, retain))


async def publish_discovery(client, flat: str):
    root = f"lanta/{flat}"
    uid = f"lanta_intercom_{flat}"
    dev = {
        "identifiers": [uid],
        "name": "Домофон LanTa",
        "manufacturer": "LanTa (SmartYard)",
        "model": f"Domophone Proxy v{VERSION}",
    }

    def sw(name, entity, icon):
        return {
            "name": name,
            "unique_id": f"{uid}_{entity}",
            "device": dev,
            "command_topic": f"{root}/switch/{entity}/set",
            "state_topic": f"{root}/switch/{entity}/state",
            "payload_on": "ON", "payload_off": "OFF",
            "state_on": "ON", "state_off": "OFF",
            "icon": icon,
        }

    def bin_(name, entity, devclass, icon=None):
        c = {
            "name": name,
            "unique_id": f"{uid}_{entity}",
            "device": dev,
            "state_topic": f"{root}/binary_sensor/{entity}/state",
            "payload_on": "ON", "payload_off": "OFF",
            "device_class": devclass,
        }
        if icon:
            c["icon"] = icon
        return c

    def btn(name, object_id, entity, icon):
        return {
            "name": name,
            "object_id": object_id,
            "unique_id": f"{uid}_{entity}",
            "device": dev,
            "command_topic": f"{root}/button/{entity}/set",
            "payload_press": "PRESS",
            "icon": icon,
        }

    configs = {
        f"homeassistant/switch/{uid}/guest_access/config": sw("Гостевой доступ (1 час)", "guest_access", "mdi:account-clock-outline"),
        f"homeassistant/switch/{uid}/guest_access_3h/config": sw("Гостевой доступ (3 часа)", "guest_access_3h", "mdi:account-clock-outline"),
        f"homeassistant/switch/{uid}/cms/config": sw("Трубка в квартире (КМС)", "cms", "mdi:phone-classic"),
        f"homeassistant/switch/{uid}/voip/config": sw("Видеозвонки в приложение", "voip", "mdi:video"),
        f"homeassistant/switch/{uid}/allow_door_code/config": sw("Вход по коду", "allow_door_code", "mdi:numeric"),
        f"homeassistant/switch/{uid}/white_rabbit/config": sw("Белый кролик — автооткрытие калитки", "white_rabbit", "mdi:rabbit"),
        f"homeassistant/button/{uid}/open_dvor/config": btn("Открыть: Двор", "domofon_lanta_otkryt_dvor", "open_dvor", "mdi:gate-open"),
        f"homeassistant/button/{uid}/open_lestnitsa/config": btn("Открыть: Лестница", "domofon_lanta_otkryt_lestnitsa", "open_lestnitsa", "mdi:door-open"),
        f"homeassistant/button/{uid}/open_lift/config": btn("Открыть: Лифт", "domofon_lanta_otkryt_lift", "open_lift", "mdi:elevator-passenger-outline"),
        f"homeassistant/button/{uid}/open_last/config": btn("Открыть последнюю дверь", "domofon_lanta_otkryt_aktivnuyu_dver", "open_last", "mdi:door"),
        f"homeassistant/sensor/{uid}/last_event/config": {
            "name": "Последнее событие домофона",
            "unique_id": f"{uid}_last_event",
            "device": dev,
            "state_topic": f"{root}/sensor/last_event/state",
            "json_attributes_topic": f"{root}/sensor/last_event/attributes",
            "icon": "mdi:doorbell",
            "force_update": True,
        },
        f"homeassistant/binary_sensor/{uid}/door_code/config": bin_("Открытие по коду", "door_code", "opening", "mdi:door-open"),
        f"homeassistant/binary_sensor/{uid}/call/config": bin_("Звонок в домофон", "call", "sound", "mdi:phone-ring"),
        f"homeassistant/binary_sensor/{uid}/token/config": bin_("Статус токена LanTa", "token", "problem"),
        f"homeassistant/camera/{uid}/last_frame/config": {
            "name": "Последний кадр домофона",
            "unique_id": f"{uid}_last_frame",
            "device": dev,
            "topic": f"{root}/camera/last_frame",
        },
    }
    configs[f"homeassistant/switch/{uid}/guest_access/config"]["json_attributes_topic"] = f"{root}/switch/guest_access/attributes"
    cfg_3h = configs[f"homeassistant/switch/{uid}/guest_access_3h/config"]
    cfg_3h["object_id"] = "domofon_lanta_gostevoi_dostup_3_chasa"
    cfg_3h["json_attributes_topic"] = f"{root}/switch/guest_access_3h/attributes"
    for topic, cfg in configs.items():
        await client.publish(topic, json.dumps(cfg, ensure_ascii=False), qos=1, retain=True)
    log.info("MQTT discovery published (%s entities) for flat %s", len(configs), flat)


async def handle_command(topic: str, payload):
    flat = flat_id_cache or await get_flat_id_cached()
    if not flat:
        return
    topic = str(topic)
    if not topic.startswith(f"lanta/{flat}/"):
        log.warning("MQTT command ignored for foreign topic: %s", topic)
        return
    p = ""
    if isinstance(payload, (bytes, bytearray)):
        p = payload.decode("utf-8", "replace").strip().upper()
    else:
        p = str(payload).strip().upper()
    on = p in ("ON", "1", "TRUE", "OPEN")

    if topic.endswith("/switch/guest_access/set"):
        await set_guest_access(1, on)
    elif topic.endswith("/switch/guest_access_3h/set"):
        await set_guest_access(3, on)
    elif topic.endswith("/switch/cms/set"):
        await set_intercom("CMS", "t" if on else "f")
        await poll_intercom()
    elif topic.endswith("/switch/voip/set"):
        await set_intercom("VoIP", "t" if on else "f")
        await poll_intercom()
    elif topic.endswith("/switch/allow_door_code/set"):
        await set_intercom("allowDoorCode", "t" if on else "f")
        await poll_intercom()
    elif topic.endswith("/switch/white_rabbit/set"):
        await set_intercom("whiteRabbit", "3" if on else "0")
        await poll_intercom()
    elif topic.endswith("/button/open_dvor/set"):
        await open_door("1063", 0)
    elif topic.endswith("/button/open_lestnitsa/set"):
        await open_door("1059", 0)
    elif topic.endswith("/button/open_lift/set"):
        await open_door("1061", 0)
    elif topic.endswith("/button/open_last/set"):
        last_obj = (door_state.get("last_event") or {}).get("objectId") or "1063"
        await open_door(last_obj, 0)


async def mqtt_publisher(client):
    while True:
        topic, payload, retain = await mqtt_out.get()
        try:
            await client.publish(topic, payload, qos=1, retain=retain)
        except aiomqtt.MqttError:
            # вернуть сообщение в очередь и переподключиться
            _mqtt_enqueue((topic, payload, retain))
            raise


async def mqtt_receiver(client):
    async for message in client.messages:
        try:
            topic = getattr(message.topic, "value", message.topic)
            await handle_command(str(topic), message.payload)
        except Exception as e:
            log.warning("MQTT command error: %s", e)


async def _mqtt_initial_setup(client) -> bool:
    global _mqtt_subscribed_flat
    flat = await get_flat_id_cached()
    if not flat:
        log.warning("flat_id unknown; MQTT discovery/subscription postponed")
        return False
    root = f"lanta/{flat}"
    await publish_discovery(client, flat)
    await client.publish(f"{root}/binary_sensor/door_code/state", "OFF", qos=1, retain=True)
    await client.publish(f"{root}/binary_sensor/call/state", "OFF", qos=1, retain=True)
    await client.subscribe(f"lanta/{flat}/+/+/set")
    await poll_intercom()
    await publish_switches()
    await publish_sensor_state()
    last_frame = door_state.get("last_preview_bytes")
    if last_frame:
        await mqtt_publish(f"{root}/camera/last_frame", last_frame, retain=True)
    _mqtt_subscribed_flat = flat
    log.info("MQTT subscribed to lanta/%s/+/+/set", flat)
    return True


async def discovery_repeater(client):
    next_discovery = time.monotonic() + 600
    while True:
        if not _mqtt_subscribed_flat:
            try:
                await _mqtt_initial_setup(client)
            except Exception as e:
                log.warning("MQTT late setup error: %s", e)
            await asyncio.sleep(10)
            continue
        sleep_for = next_discovery - time.monotonic()
        await asyncio.sleep(sleep_for if sleep_for > 0 else 600)
        flat = await get_flat_id_cached()
        if flat and _mqtt_subscribed_flat == flat:
            try:
                _mqtt_switch_cache.clear()
                await publish_discovery(client, flat)
                await publish_switches()
            except Exception as e:
                log.warning("discovery republish error: %s", e)
        next_discovery = time.monotonic() + 600


async def mqtt_loop():
    global mqtt_client, _mqtt_subscribed_flat
    if not MQTT_HOST:
        log.info("MQTT not configured; Auto-Discovery disabled")
        return
    while True:
        try:
            client = aiomqtt.Client(
                hostname=MQTT_HOST,
                port=MQTT_PORT,
                username=MQTT_USER or None,
                password=MQTT_PASS or None,
            )
            async with client:
                mqtt_client = client
                _mqtt_subscribed_flat = ""
                _mqtt_switch_cache.clear()
                log.info("MQTT connected to %s:%s", MQTT_HOST, MQTT_PORT)
                try:
                    await _mqtt_initial_setup(client)
                except Exception as e:
                    log.error("MQTT initial setup error: %s", e)
                pub = asyncio.create_task(mqtt_publisher(client))
                recv = asyncio.create_task(mqtt_receiver(client))
                rep = asyncio.create_task(discovery_repeater(client))
                try:
                    await asyncio.gather(pub, recv, rep)
                finally:
                    for t in (pub, recv, rep):
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(pub, recv, rep, return_exceptions=True)
        except aiomqtt.MqttError as e:
            log.error("MQTT connection error: %s", e)
        except Exception as e:
            log.error("MQTT loop error: %s", e)
        mqtt_client = None
        _mqtt_subscribed_flat = ""
        await asyncio.sleep(5)


# ---------------------------------------------------------------------------
# Отладочные HTTP-эндпоинты
# ---------------------------------------------------------------------------
async def health(request):
    return web.json_response({"ok": True, "version": VERSION, "cameras": len(cameras)})


async def door_events(request):
    return web.json_response({
        "flat_id": flat_id_cache,
        "settings": door_state.get("settings"),
        "last_event": door_state.get("last_event"),
        "events": door_state.get("events", []),
        "people": people,
        "token_ok": bool(state.get("token")),
        "token_status": token_status,
    })


async def event_preview(request):
    if door_state.get("last_preview_bytes"):
        return web.Response(body=door_state["last_preview_bytes"], content_type="image/jpeg")
    url = door_state.get("last_preview_url")
    if url:
        try:
            s = await http_sess()
            async with s.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status != 200:
                    return web.Response(status=404)
                return web.Response(body=await r.read(), content_type=r.headers.get("Content-Type", "image/jpeg"))
        except Exception as e:
            log.warning("event_preview error: %s", e)
    return web.Response(status=404)


# ---------------------------------------------------------------------------
# Запуск
# ---------------------------------------------------------------------------
async def on_start(app):
    try:
        await asyncio.to_thread(_cleanup_stale_dvr_temps)
    except Exception as e:
        log.warning("stale DVR temp cleanup failed: %s", e)
    app["bg"] = _spawn_bg_task(bg_loop())
    app["plog"] = _spawn_bg_task(plog_loop())
    app["intercom"] = _spawn_bg_task(intercom_loop())
    app["mqtt"] = _spawn_bg_task(mqtt_loop())
    app["cleanup"] = _spawn_bg_task(cleanup_loop())
    _spawn_bg_task(get_flat_id_cached())
    _spawn_bg_task(init_recent_events())


async def on_stop(app):
    tasks = []
    seen = set()
    for name in ("bg", "plog", "intercom", "mqtt", "cleanup"):
        t = app.get(name)
        if t and id(t) not in seen:
            seen.add(id(t))
            tasks.append(t)
    for t in list(_bg_tasks) + list(_flash_tasks.values()):
        if t and id(t) not in seen:
            seen.add(id(t))
            tasks.append(t)
    for t in tasks:
        if not t.done():
            t.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    for s in (_api_session, _stream_session):
        if s and not s.closed:
            await s.close()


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


@web.middleware
async def security_middleware(request, handler):
    if API_TOKEN:
        if request.method == "GET":
            query_tokens = (request.query.get("token"), request.query.get("api_token"))
            if any(_api_token_matches(tok) for tok in query_tokens if tok):
                resp = web.Response(
                    status=302,
                    headers={"Location": _url_without_token(request), "Cache-Control": "no-store"},
                )
                resp.set_cookie(
                    API_COOKIE_NAME,
                    _make_api_session_cookie(),
                    httponly=True,
                    samesite="Strict",
                    path="/",
                    max_age=API_SESSION_TTL,
                )
                return _add_security_headers(resp)
        if _is_protected_path(request.path):
            header_token = _header_api_token(request)
            used_cookie = False
            if header_token:
                authorized = _api_token_matches(header_token)
            else:
                authorized = _verify_api_session_cookie(_cookie_api_token(request))
                used_cookie = authorized
            if not authorized:
                return _add_security_headers(
                    web.json_response(
                        {"ok": False, "error": "unauthorized"},
                        status=401,
                        headers={"WWW-Authenticate": "Bearer"},
                    )
                )
            if used_cookie and request.method in ("POST", "PUT", "PATCH", "DELETE"):
                if not _origin_referer_matches_host(request):
                    return _add_security_headers(
                        web.json_response(
                            {"ok": False, "error": "invalid origin"},
                            status=403,
                        )
                    )
    try:
        resp = await handler(request)
    except web.HTTPException as ex:
        raise _add_security_headers(ex)
    return _add_security_headers(resp)


app = web.Application(middlewares=[security_middleware])
app.add_routes([
    web.get("/", list_cams),
    web.get("/health", health),
    web.get("/cameras", list_cams),
    web.get("/go2rtc.yaml", go2rtc_cfg),
    web.get("/auth", auth_ui),
    web.post("/auth/req", auth_req),
    web.post("/auth/chk", auth_chk),
    web.post("/auth/tok", auth_tok),
    web.get("/debug_api", debug_api),
    web.post("/refresh", force_ref),
    web.get("/guest_access", guest_access),
    web.post("/guest_access", guest_access),
    web.get("/preview/{cam_id}", proxy_preview),
    web.get("/ts/{cam_id}", proxy_ts),
    web.get("/stream/{cam_id}/{path:.+}", proxy_stream),
    web.get("/people", people_page),
    web.post("/people/save", people_save),
    web.get("/face_img/{face_id}", face_img),
    web.get("/unknown_img/{face_id}", unknown_img),
    web.post("/people/add_face", people_add_face),
    web.get("/people/hide_face", people_hide_face),
    web.get("/people/remove_face", people_remove_face),
    web.get("/archive", archive_page),
    web.get("/archive/photo", archive_photo),
    web.post("/archive/download", archive_download),
    web.post("/archive/save", archive_save),
    web.get("/dvr_clip", dvr_clip),
    web.get("/open_door", open_door_http),
    web.post("/open_door", open_door_http),
    web.get("/door_events", door_events),
    web.get("/event_preview", event_preview),
])
app.on_startup.append(on_start)
app.on_cleanup.append(on_stop)

if __name__ == "__main__":
    log.info("Starting Lanta Camera Proxy v%s on port %d", VERSION, PORT)
    web.run_app(app, host="0.0.0.0", port=PORT)
