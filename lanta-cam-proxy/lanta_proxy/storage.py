"""Атомарное хранение JSON, архив событий и файловые операции."""

import asyncio
import json
import os
import re
import tempfile
import time
import uuid
from datetime import datetime, timedelta

from . import config as C
from . import state as S
from .config import (
    DOOR_OBJECT_SLUG,  # noqa: F401
    EVENT_SHORT,
    _door_slug,
    _event_epoch,
    _parse_local_start,  # noqa: F401
    _slugify,
    _valid_face_id,
    log,
)


# ---------------------------------------------------------------------------
# Атомарная запись JSON 0600
# ---------------------------------------------------------------------------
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


# ---------------------------------------------------------------------------
# Файлы лиц / неизвестных лиц
# ---------------------------------------------------------------------------
def local_face_path(fid: str) -> str:
    return C._safe_face_path(C.FACES_IMG_DIR, fid)


def _unknown_img_path(fid: str) -> str:
    return C._safe_face_path(C.UNKNOWN_IMG_DIR, fid)


def load_people() -> dict:
    if os.path.exists(C.PEOPLE_FILE):
        try:
            with open(C.PEOPLE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            for sec in ("faces", "keys", "phones"):
                if isinstance(d.get(sec), dict):
                    S.people[sec] = {str(k): str(v) for k, v in d[sec].items()}
        except Exception as e:
            log.warning("people read error: %s", e)
    return S.people


def save_people():
    try:
        _atomic_write_json(C.PEOPLE_FILE, S.people)
    except Exception as e:
        log.warning("people write error: %s", e)


def load_unknown_faces() -> dict:
    if os.path.exists(C.UNKNOWN_FACES_FILE):
        try:
            with open(C.UNKNOWN_FACES_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict):
                for k, v in d.items():
                    if isinstance(v, dict):
                        S.unknown_faces[str(k)] = v
        except Exception as e:
            log.warning("unknown faces read error: %s", e)
    return S.unknown_faces


def save_unknown_faces():
    try:
        _atomic_write_json(C.UNKNOWN_FACES_FILE, S.unknown_faces)
    except Exception as e:
        log.warning("unknown faces write error: %s", e)


# ---------------------------------------------------------------------------
# Watermark plog
# ---------------------------------------------------------------------------
def load_plog_watermark() -> bool:
    if not os.path.exists(C.WATERMARK_FILE):
        return False
    try:
        with open(C.WATERMARK_FILE, "r", encoding="utf-8") as f:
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
        S.plog_watermark = {"last_uuid": last_uuid, "last_ts": last_ts, "day": day}
        S.door_state["last_uuid"] = last_uuid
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
        _atomic_write_json(C.WATERMARK_FILE, S.plog_watermark)
        return True
    except Exception as e:
        log.warning("plog watermark write error: %s", e)
        return False


def _set_plog_watermark(ev: dict, day: str, persist: bool = True):
    last_uuid = str(ev.get("uuid") or "")
    last_ts = _event_epoch(ev)
    S.plog_watermark = {"last_uuid": last_uuid, "last_ts": last_ts, "day": day}
    S.door_state["last_uuid"] = last_uuid
    if persist:
        save_plog_watermark()


# ---------------------------------------------------------------------------
# Гостевой режим / авторизация
# ---------------------------------------------------------------------------
def load_guest_mode():
    if os.path.exists(C.GUEST_MODE_FILE):
        try:
            with open(C.GUEST_MODE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict) and d.get("mode") in (None, "1h", "3h"):
                S.guest_mode = {"mode": d.get("mode"), "until": str(d.get("until") or "")}
        except Exception as e:
            log.warning("guest_mode read error: %s", e)
    return S.guest_mode


def save_guest_mode(mode, until=""):
    S.guest_mode = {"mode": mode, "until": until if mode else ""}
    try:
        _atomic_write_json(C.GUEST_MODE_FILE, S.guest_mode, indent=None)
    except Exception as e:
        log.warning("guest_mode write error: %s", e)


def save_state(st: dict):
    try:
        _atomic_write_json(C.STATE_FILE, st)
    except Exception as e:
        log.warning("state write error: %s", e)


def load_state() -> dict:
    st = {"token": "", "device_token": str(uuid.uuid4()), "phone": C.norm_phone(C.PHONE_CFG)}
    if os.path.exists(C.STATE_FILE):
        try:
            with open(C.STATE_FILE, "r", encoding="utf-8") as f:
                st.update(json.load(f))
        except Exception as e:
            log.warning("State read error: %s", e)
    if C.TOKEN_CFG:
        clean = C.TOKEN_CFG.replace("Bearer ", "").strip()
        if clean and st.get("token") != clean:
            st["token"] = clean
    if C.PHONE_CFG and not st.get("phone"):
        st["phone"] = C.norm_phone(C.PHONE_CFG)
    save_state(st)
    return st


# ---------------------------------------------------------------------------
# Файловые helpers
# ---------------------------------------------------------------------------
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


# ---------------------------------------------------------------------------
# Архив фото/видео/логов событий
# ---------------------------------------------------------------------------
_archive_fallback_active = None  # None — ещё не определяли, True — fallback, False — основное


def _archive_base() -> str:
    global _archive_fallback_active
    if C.STORAGE_MODE == "external" and C.EXTERNAL_STORAGE_PATH:
        p = C.EXTERNAL_STORAGE_PATH
        try:
            available = os.path.ismount(p) or (os.path.isdir(p) and os.access(p, os.W_OK))
        except Exception:
            available = False
        if available:
            if _archive_fallback_active is True:
                log.info("external storage %s снова доступен — возврат с fallback /media/lanta", p)
            elif _archive_fallback_active is False:
                log.debug("external storage %s доступен (основное хранилище)", p)
            _archive_fallback_active = False
            return p
        if _archive_fallback_active is not True:
            log.warning("external storage %s недоступен — fallback на /media/lanta", p)
            _archive_fallback_active = True
        else:
            log.debug("external storage %s недоступен — fallback на /media/lanta", p)
        return "/media/lanta"
    if _archive_fallback_active is True:
        log.info("возврат к основному хранилищу /media/lanta")
    _archive_fallback_active = False
    return "/media/lanta"


async def save_event_archive(dt, ev_uuid, code, event_name, door, obj_id, cam_id,
                             person, is_known, detail, preview_bytes) -> str:
    """Сохраняет фото и лог события; возвращает путь к фото (или '')."""
    if not C.ARCHIVE_ENABLED:
        return ""
    base = _archive_base()
    now = dt or datetime.now(C.MSK)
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


def _load_archive_recent_sync(limit=40):
    """Последние N записей локального архива (текущий + прошлый месяц), новые сверху."""
    base = _archive_base()
    now = datetime.now(C.MSK)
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


def _cleanup_archive_sync():
    # очистка «осиротевших» .jpg неопознанных лиц (faceId уже нет в unknown_faces)
    try:
        if os.path.isdir(C.UNKNOWN_IMG_DIR):
            for fn in os.listdir(C.UNKNOWN_IMG_DIR):
                if not fn.lower().endswith(".jpg"):
                    continue
                if fn[:-4] not in S.unknown_faces:
                    try:
                        os.remove(os.path.join(C.UNKNOWN_IMG_DIR, fn))
                    except Exception as e:
                        log.warning("orphan unknown face remove failed %s: %s", fn, e)
    except Exception as e:
        log.warning("unknown face cleanup error: %s", e)

    if C.ARCHIVE_RETENTION_DAYS <= 0:
        return
    base = _archive_base()
    cutoff = time.time() - C.ARCHIVE_RETENTION_DAYS * 86400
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
