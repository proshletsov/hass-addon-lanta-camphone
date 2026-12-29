"""Клиент LanTa API: DNS-пиннинг, HTTP-сессии, камеры, plog, домофон."""

import asyncio
import json
import re
import socket
import time
from datetime import datetime, timedelta

import aiohttp
from aiohttp.abc import AbstractResolver

from . import config as C
from . import state as S
from . import storage
from .config import log


class LantaResolver(AbstractResolver):
    def __init__(self):
        self._fallback_until = 0.0

    def mark_failure(self):
        if time.monotonic() >= self._fallback_until:
            log.warning(
                "LantaResolver: pin %s failed, fallback to system DNS for 300s",
                C.API_IP,
            )
        self._fallback_until = time.monotonic() + 300.0

    async def resolve(self, host, port=0, family=socket.AF_INET):
        if host == C.API_HOST and time.monotonic() >= self._fallback_until:
            return [{
                "hostname": host,
                "host": C.API_IP,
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


# ---------------------------------------------------------------------------
# HTTP-сессии и API
# ---------------------------------------------------------------------------
_api_session = None
_stream_session = None  # основная медиа-сессия (превью/лица/события) — TLS проверяется
_media_session = None   # отдельная сессия для потоков (TLS ослабляется только insecure_media_tls)
_api_resolver = None


async def api_sess() -> aiohttp.ClientSession:
    global _api_session, _api_resolver
    if _api_session is None or _api_session.closed:
        if _api_resolver is None:
            _api_resolver = LantaResolver()
        conn = aiohttp.TCPConnector(ssl=C.api_ssl, resolver=_api_resolver)
        _api_session = aiohttp.ClientSession(
            connector=conn,
            headers={
                "Host": C.API_HOST,
                "Origin": C.API_BASE,
                "Referer": f"{C.API_BASE}/addresses",
                "Accept": "application/json, text/plain, */*",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130.0.0.0",
            },
        )
    return _api_session


async def http_sess() -> aiohttp.ClientSession:
    """Основная сессия для превью, фото лиц, событий и остальных медиа-ассетов."""
    global _stream_session
    if _stream_session is None or _stream_session.closed:
        _stream_session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=C.api_ssl),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130.0.0.0"},
        )
    return _stream_session


async def media_sess() -> aiohttp.ClientSession:
    """Отдельная сессия для потоков камер; ssl=C.stream_ssl (по умолчанию проверка TLS)."""
    global _media_session
    if _media_session is None or _media_session.closed:
        _media_session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=C.stream_ssl),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130.0.0.0"},
        )
    return _media_session


async def close_sessions():
    for s in (_api_session, _stream_session, _media_session):
        if s and not s.closed:
            await s.close()


async def api_post(path: str, payload=None):
    tok = S.auth.get("token", "").strip()
    if not tok:
        S.set_token_status(False, "no_token")
    hdr = {"Authorization": f"Bearer {tok}" if tok else "Bearer"}
    s = await api_sess()
    try:
        if payload is None:
            req_kw = {"headers": hdr, "data": b""}
        else:
            hdr["Content-Type"] = "application/json"
            req_kw = {"headers": hdr, "json": payload}
        timeout = aiohttp.ClientTimeout(total=6 if path == "/api/address/plog" else 10)
        async with s.post(f"{C.API_BASE}{path}", timeout=timeout, **req_kw) as r:
            txt = await r.text()
            if r.status == 401:
                S.set_token_status(False, "unauthorized")
            elif r.status < 400:
                S.set_token_status(True, "")
            try:
                return r.status, (json.loads(txt) if txt else {})
            except Exception:
                return r.status, {"raw": txt[:300]}
    except Exception as e:
        if _api_resolver is not None:
            _api_resolver.mark_failure()
        log.error(
            "api_post %s error: %s: %s%s",
            path,
            type(e).__name__,
            C.redact_url(str(e)),
            C.tls_error_hint(e),
        )
        return -1, {}


async def _get_flat_id() -> str:
    if C.FLAT_CFG:
        return C.FLAT_CFG
    if not str(S.auth.get("token") or "").strip():
        return ""
    for ep in ("/api/address/getSettingsList", "/api/address/getAddressList"):
        st, d = await api_post(ep, None)
        if st == 200 and isinstance(d, dict) and isinstance(d.get("data"), list):
            for f in d["data"]:
                if f.get("flatId"):
                    return str(f["flatId"])
    return ""


async def get_flat_id_cached() -> str:
    if not S.flat_id_cache:
        try:
            S.flat_id_cache = await _get_flat_id()
        except Exception as e:
            log.warning("flat_id resolve error: %s", e)
    return S.flat_id_cache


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
    if not S.auth.get("token"):
        log.warning("No token! Open /auth or set bearer_token in config.")
        return
    try:
        found, hids = [], []
        if C.HOUSE_CFG:
            for h in C.HOUSE_CFG.split(","):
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
        S.cameras = new_cams
        S.last_refresh = time.time()
        log.info("Loaded %d cameras (houses: %s)", len(S.cameras), hids)
    except Exception as e:
        log.error("Refresh error: %s", e)


async def bg_loop():
    while True:
        try:
            await refresh_cameras()
        except Exception as e:
            log.error("bg_loop error: %s", e)
        await asyncio.sleep(C.REFRESH_INT)


_PLOG_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_PLOG_EVENT_TYPES = frozenset(("1", "2", "3", "4", "5", "6", "7"))


def _valid_plog_day(value) -> bool:
    if not isinstance(value, str) or not _PLOG_DAY_RE.fullmatch(value):
        return False
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        return False
    return True


async def fetch_plog_days(flat_id, events=None):
    """Возвращает дни с событиями домофона (POST /api/address/plogDays)."""
    flat = "" if flat_id is None else str(flat_id).strip()
    if not flat:
        return []
    payload = {"flatId": flat}
    ev = "" if events is None else str(events).strip()
    if ev in _PLOG_EVENT_TYPES:
        payload["events"] = ev
    try:
        st, d = await api_post("/api/address/plogDays", payload)
    except Exception as e:
        log.warning("plogDays fetch error: %s", type(e).__name__)
        return []
    if st == 204:
        log.debug("plogDays fetch: нет дней")
        return []
    if st != 200:
        log.warning("plogDays fetch: неожиданный статус %s", st)
        return []
    arr = d.get("data") if isinstance(d, dict) else None
    if not isinstance(arr, list):
        log.warning("plogDays fetch: неожиданная структура ответа")
        return []
    out = []
    seen = set()
    for item in arr:
        if not isinstance(item, dict):
            continue
        day = item.get("day")
        if not _valid_plog_day(day) or day in seen:
            continue
        seen.add(day)
        out.append(dict(item))
    out.sort(key=lambda x: x["day"], reverse=True)
    return out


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


# ---------------------------------------------------------------------------
# Управление домофоном / гостевым доступом
# ---------------------------------------------------------------------------
def _guest_active(s: dict) -> bool:
    auto = s.get("autoOpen", "")
    if not auto:
        return False
    try:
        exp = datetime.strptime(auto, "%Y-%m-%d %H:%M:%S").replace(tzinfo=C.MSK)
        return exp > datetime.now(C.MSK)
    except Exception:
        return False


def _guest_mode(s: dict):
    auto = str(s.get("autoOpen") or "")
    dt = C.parse_dt(auto)
    if not dt or dt <= datetime.now(C.MSK):
        if S.guest_mode.get("mode"):
            storage.save_guest_mode(None)
        return None
    if S.guest_mode.get("mode") and S.guest_mode.get("until") == auto:
        return S.guest_mode["mode"]
    rem = (dt - datetime.now(C.MSK)).total_seconds()
    mode = "3h" if rem > 3600 else "1h"
    storage.save_guest_mode(mode, auto)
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
    exp = C.parse_dt(str(data.get("autoOpen") or ""))
    if enable:
        return bool(exp and exp > datetime.now(C.MSK) and abs((exp - target).total_seconds()) <= 15)
    return not (exp and exp > datetime.now(C.MSK))


async def _verify_guest_access(seq: int, hours: int, enable: bool, target: datetime, dt_str: str, st: int):
    """Фоновая проверка: LanTa применяет autoOpen с задержкой до ~1 минуты."""
    flat = await get_flat_id_cached()
    last_auto = ""
    for _ in range(30):  # до ~2 минут
        await asyncio.sleep(4)
        if seq != S.guest_req_seq or not flat:
            return
        vst, vd = await api_post("/api/address/intercom", {"flatId": flat})
        data = vd.get("data") if isinstance(vd, dict) else None
        if vst != 200 or not isinstance(data, dict):
            continue
        last_auto = str(data.get("autoOpen") or "")
        if not _guest_target_matches(data, hours, enable, target):
            continue
        async with S.guest_lock:
            if seq != S.guest_req_seq:
                return
            S.door_state["settings"] = data
            if enable:
                storage.save_guest_mode("3h" if hours == 3 else "1h", last_auto)
            else:
                storage.save_guest_mode(None)
            log.info(
                "set_guest_access verified: hours=%s enable=%s status=%s server_autoOpen=%s",
                hours, enable, st, last_auto or "-",
            )
            from . import mqtt_bridge
            await mqtt_bridge.publish_switches()
        return
    if seq == S.guest_req_seq:
        log.warning(
            "set_guest_access verify timeout: hours=%s enable=%s target=%s actual=%s",
            hours, enable, dt_str, last_auto or "-",
        )


async def set_guest_access(hours: int = 1, enable: bool = True):
    """Ставит autoOpen на сервере и проверяет фактический ответ GET-запросом."""
    flat = await get_flat_id_cached()
    if not flat:
        return False, "", -1
    async with S.guest_lock:
        S.guest_req_seq += 1
        seq = S.guest_req_seq
        now = datetime.now(C.MSK)
        target = now + (timedelta(hours=hours) if enable else timedelta(seconds=-5))
        dt_str = target.strftime("%Y-%m-%d %H:%M:%S")
        st, _ = await api_post(
            "/api/address/intercom",
            {"flatId": flat, "settings": {"autoOpen": dt_str}},
        )
        if seq != S.guest_req_seq:
            log.warning("set_guest_access stale after POST: seq=%s current=%s", seq, S.guest_req_seq)
            return False, "", st
        if st != 200:
            log.warning("set_guest_access hours=%s enable=%s -> status %s", hours, enable, st)
            return False, dt_str, st

        # первичная проверка: если сервер применил сразу — фиксируем; иначе ждём в фоне
        vst, vd = await api_post("/api/address/intercom", {"flatId": flat})
        if seq != S.guest_req_seq:
            log.warning("set_guest_access stale after GET: seq=%s current=%s", seq, S.guest_req_seq)
            return False, "", vst
        data = vd.get("data") if isinstance(vd, dict) else None
        if vst == 200 and isinstance(data, dict):
            S.door_state["settings"] = data
            auto = str(data.get("autoOpen") or "")
            if _guest_target_matches(data, hours, enable, target):
                if enable:
                    storage.save_guest_mode("3h" if hours == 3 else "1h", auto)
                else:
                    storage.save_guest_mode(None)
                log.info(
                    "set_guest_access verified: hours=%s enable=%s status=%s server_autoOpen=%s",
                    hours, enable, st, auto or "-",
                )
                from . import mqtt_bridge
                await mqtt_bridge.publish_switches()
                return True, auto, st
        else:
            auto = ""
        log.info(
            "set_guest_access accepted: hours=%s enable=%s status=%s target=%s, waiting for server...",
            hours, enable, st, dt_str,
        )
        S.spawn_bg_task(_verify_guest_access(seq, hours, enable, target, dt_str, st))
        return False, auto, st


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
            S.door_state["settings"] = d["data"]
    except Exception as e:
        log.warning("poll_intercom error: %s", e)
    from . import mqtt_bridge
    await mqtt_bridge.publish_switches()


async def intercom_loop():
    while True:
        try:
            await poll_intercom()
        except Exception as e:
            log.error("intercom loop error: %s", e)
        await asyncio.sleep(C.INTERCOM_POLL_INTERVAL)
