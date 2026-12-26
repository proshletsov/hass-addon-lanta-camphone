"""События домофона: plog, лица, дедупликация, архивная догрузка медиа."""

import asyncio
import json
import os
import re
import time
from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta

import aiohttp

from . import config as C
from . import lanta_api
from . import media
from . import mqtt_bridge
from . import state as S
from . import storage
from .config import (
    EVENT_SHORT,
    EVENT_TYPES,
    _detailx,
    _door_slug,
    _event_epoch,
    _event_sort_key,
    _fmt_dt,
    _make_recent_entry,
    _slugify,
    log,
    norm_phone,
    parse_dt,
)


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
    if fid in S.people.get("faces", {}):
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
        nm = S.people.get("faces", {}).get(fid, "")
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
        nm = S.people.get("faces", {}).get(fid, "")
        if nm and (best_name_delta is None or delta < best_name_delta):
            best_name = nm
            best_name_delta = delta
    fid = str(_detailx(best).get("faceId") or "") if best else ""
    preview = (best.get("preview") or "") if best else ""
    return best, fid, best_name, preview


# ---------------------------------------------------------------------------
# Камера двери
# ---------------------------------------------------------------------------
def _lookup_door_camera(obj_id: str, door: str = ""):
    """Синхронный поиск камеры по уже загруженному кэшу (без сетевых запросов).

    Нужен, чтобы не блокировать публикацию события в MQTT ожиданием
    refresh_cameras()/API. Если камеры ещё не загружены — вернёт (None, None),
    а фоновая задача _event_media_pipeline уточнит камеру и догрузит медиа.
    """
    cid = C.DOOR_CAM_MAP.get(str(obj_id or ""))
    if cid is not None:
        return cid, S.cameras.get(cid)

    dl = (door or "").lower()
    for cam_id, cam in S.cameras.items():
        title = (cam.get("title") or "").lower()
        if any(kw in dl and kw in title for kw in C.DOOR_KEYWORDS):
            return cam_id, cam
    for cam_id, cam in S.cameras.items():
        if "подъезд" in (cam.get("title") or "").lower():
            return cam_id, cam
    if S.cameras:
        cam_id = next(iter(S.cameras))
        return cam_id, S.cameras[cam_id]
    return None, None


async def _match_door_camera(door: str, obj_id: str = ""):
    """Возвращает (cam_id, cam) для двери события; при пустом списке — обновляет камеры."""
    if not S.cameras:
        try:
            await lanta_api.refresh_cameras()
        except Exception as e:
            log.warning("refresh_cameras error (door match): %s", e)
    if not S.cameras:
        return None, None

    # 0) строгий маппинг objectId -> cam_id
    if obj_id in C.DOOR_CAM_MAP:
        cid = C.DOOR_CAM_MAP[obj_id]
        if cid in S.cameras:
            return cid, S.cameras[cid]

    dl = (door or "").lower()
    best_id, best = None, None
    # 1) совпадение ключевого слова из door с названием камеры
    for cid, cam in S.cameras.items():
        title = (cam.get("title") or "").lower()
        if any(kw in dl and kw in title for kw in C.DOOR_KEYWORDS):
            best_id, best = cid, cam
            break
    # 2) первая камера подъезда
    if best is None:
        for cid, cam in S.cameras.items():
            if "подъезд" in (cam.get("title") or "").lower():
                best_id, best = cid, cam
                break
    # 3) первая доступная камера
    if best is None:
        for cid, cam in S.cameras.items():
            best_id, best = cid, cam
            break
    return best_id, best


# ---------------------------------------------------------------------------
# /people — лица, ключи, телефоны
# ---------------------------------------------------------------------------
async def ensure_local_face(fid: str, url: str) -> str:
    path = storage.local_face_path(fid)
    if not path:
        return ""
    if os.path.exists(path) and os.path.getsize(path) > 0:
        return path
    if not url:
        return ""
    full = url if url.startswith("http") else f"{C.API_BASE}{url}"
    try:
        s = await lanta_api.http_sess()
        async with s.get(full, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status == 200:
                data = await r.read()
                if data:
                    await asyncio.to_thread(storage._write_file, path, data)
                    return path
    except Exception as e:
        log.warning("ensure_local_face %s error: %s", fid, e)
    return ""


async def _find_face_preview_in_events(fid: str) -> str:
    evs = list(S.door_state.get("events", []))
    if not evs:
        flat = await lanta_api.get_flat_id_cached()
        if flat:
            now = datetime.now(C.MSK)
            for day in (now.strftime("%Y-%m-%d"), (now - timedelta(days=1)).strftime("%Y-%m-%d")):
                evs.extend(await lanta_api.fetch_plog(flat, day))
    for ev in evs:
        if str(ev.get("event") or "") == "5":
            dx = _detailx(ev)
            if str(dx.get("faceId") or "") == fid:
                p = ev.get("preview") or ""
                if p:
                    return p
    return ""


async def load_faces() -> dict:
    flat = await lanta_api.get_flat_id_cached()
    out = {}
    if flat:
        try:
            st, d = await lanta_api.api_post("/api/frs/listFaces", {"flatId": flat})
            arr = d.get("data") if isinstance(d, dict) else d
            if st == 200 and isinstance(arr, list):
                for f in arr:
                    if isinstance(f, dict):
                        fid = str(f.get("faceId") or "")
                        img = f.get("image") or ""
                        if fid:
                            out[fid] = img
                            S.faces_cache[fid] = img
        except Exception as e:
            log.warning("load_faces error: %s", e)

    # лица, перенесённые с основного аккаунта: есть в people, но нет в listFaces
    for fid in S.people.get("faces", {}):
        if fid and fid not in out:
            out[fid] = ""
            S.faces_cache[fid] = ""

    # для fid без локального файла и без ссылки ищем preview в журнале событий
    for fid, img_url in list(out.items()):
        if img_url:
            continue
        lp = storage.local_face_path(fid)
        if os.path.exists(lp) and os.path.getsize(lp) > 0:
            continue
        preview = await _find_face_preview_in_events(fid)
        if preview:
            out[fid] = preview
            S.faces_cache[fid] = preview

    # сохраняем эталонные фото локально на диск
    for fid, img_url in list(out.items()):
        await ensure_local_face(fid, img_url)

    return out


async def _save_unknown_face_bg(ev, face_id: str):
    """Фоновая загрузка превью неизвестного лица (событие 5) + сохранение в очередь/на диск."""
    if not C._valid_face_id(face_id):
        return
    preview_url = ev.get("preview") or ""
    img_bytes = b""
    if preview_url:
        try:
            url = preview_url if preview_url.startswith("http") else f"{C.API_BASE}{preview_url}"
            s = await lanta_api.http_sess()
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
    S.unknown_faces[face_id] = entry
    # держим не более 25 карточек, удаляя самые старые
    while len(S.unknown_faces) > 25:
        oldest = next(iter(S.unknown_faces))
        del S.unknown_faces[oldest]
        try:
            os.remove(storage._unknown_img_path(oldest))
        except Exception:
            pass

    if img_bytes:
        try:
            await asyncio.to_thread(storage._write_file, storage._unknown_img_path(face_id), img_bytes)
        except Exception as e:
            log.warning("unknown face image save failed: %s", e)

    await asyncio.to_thread(storage.save_unknown_faces)


async def _companion_archive_bg(ev, code, person, face_id, obj_id, ev_dt):
    """Архив события-«попутчика» (без пуша): качаем превью и сохраняем фото/лог в фоне."""
    try:
        door = ev.get("mechanizmaDescription") or obj_id
        matched_cid, _ = await _match_door_camera(door, obj_id)
        preview_bytes = b""
        preview_url = ev.get("preview") or ""
        if preview_url:
            try:
                url = preview_url if preview_url.startswith("http") else f"{C.API_BASE}{preview_url}"
                s = await lanta_api.http_sess()
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=4)) as r:
                    if r.status == 200:
                        preview_bytes = await r.read()
            except Exception as e:
                log.warning("companion preview download failed: %s", e)
        await storage.save_event_archive(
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
    keys = set(S.people.get("keys", {}).keys())
    evs = S.door_state.get("events", [])
    if not evs:
        # журнал ещё не накоплен (например, сразу после старта) — подтягиваем сегодня и вчера
        flat = await lanta_api.get_flat_id_cached()
        if flat:
            now = datetime.now(C.MSK)
            for day in (now.strftime("%Y-%m-%d"), (now - timedelta(days=1)).strftime("%Y-%m-%d")):
                fetched = await lanta_api.fetch_plog(flat, day)
                _collect_keys_from(fetched, keys)
    else:
        _collect_keys_from(evs, keys)
    return sorted(keys)


async def collect_phones():
    phones = set(S.people.get("phones", {}).keys())
    flat = await lanta_api.get_flat_id_cached()
    if flat:
        try:
            st, d = await lanta_api.api_post("/api/address/getSettingsList", None)
            if st == 200:
                C.find_phones(d, phones)
        except Exception as e:
            log.warning("collect_phones error: %s", e)
    return sorted(phones)


# ---------------------------------------------------------------------------
# История событий (recent_events)
# ---------------------------------------------------------------------------
def _load_recent_from_log_sync() -> list:
    """Читает последние события из архивного лога (текущий и прошлый месяц)."""
    base = storage._archive_base()
    now = datetime.now(C.MSK)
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
                if fid and fid in S.people.get("faces", {}):
                    person = S.people["faces"][fid]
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
            person = S.people.get("faces", {}).get(fid, "")
            is_known = bool(person)
            if not is_known:
                # попутчик: рядом (±20с) на той же двери был СВОЙ — пропускаем
                if _known_nearby(obj, ts, events, events):
                    continue
                person = f"Неизвестный ({fid})" if fid else "Неизвестный"
            who_key = f"face:{fid}"
        elif code == "3":
            key = str(dx.get("key") or ev.get("detail") or "")
            person = S.people.get("keys", {}).get(key, "")
            is_known = bool(person)
            who_key = f"key:{key}"
        elif code == "4":
            phone = norm_phone(str(dx.get("phone") or ""))
            person = S.people.get("phones", {}).get(phone, "")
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


async def init_recent_events():
    """Инициализация истории из архивного лога при старте."""
    try:
        entries = await asyncio.to_thread(_load_recent_from_log_sync)
    except Exception as e:
        log.warning("recent events log init failed: %s", e)
        entries = []
    if entries:
        S.recent_events.clear()
        for entry in entries:
            S.recent_events.append(entry)
        log.info("recent_events инициализированы из лога: %d событий", len(S.recent_events))
        await mqtt_bridge.publish_sensor_state()


# ---------------------------------------------------------------------------
# Обработка событий, финализация, фоновая догрузка медиа
# ---------------------------------------------------------------------------
async def finalize_event(ev, code, person, is_known, is_dup, face_id, key, phone, preview_url, dx, preloaded_bytes=b""):
    obj_id = str(ev.get("objectId") or "")
    door = ev.get("mechanizmaDescription") or obj_id
    date_str = ev.get("date") or ""
    dt = parse_dt(date_str)
    iso = dt.isoformat() if dt else ""
    received_at = datetime.now(C.MSK)
    lag_seconds = round((received_at - dt).total_seconds(), 1) if dt else None
    code_val = str(dx.get("code") or ev.get("detail") or "")
    door_code = str((S.door_state.get("settings") or {}).get("doorCode", "") or "")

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
    if not is_dup and (not ev_uuid or ev_uuid not in S._seen_uuids):
        if ev_uuid:
            S._seen_uuids.append(ev_uuid)
        S.recent_events.appendleft(_make_recent_entry(date_str, code, person, is_known, door, obj_id))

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
        "recent_events": list(S.recent_events),
    }
    S.door_state["last_event"] = event_data

    if lag_seconds is not None and lag_seconds > 10:
        log.warning("event %s lag %.1fs (date=%s)", ev_uuid, lag_seconds, date_str)

    if C.MQTT_HOST:
        flat = S.flat_id_cache
        if flat:
            root = f"lanta/{flat}"
            if preloaded_bytes:
                await mqtt_bridge.mqtt_publish(f"{root}/camera/last_frame", preloaded_bytes, retain=True)
            await mqtt_bridge.mqtt_publish(f"{root}/sensor/last_event/state", event_data["event_type"], retain=True)
            await mqtt_bridge.mqtt_publish(f"{root}/sensor/last_event/attributes", json.dumps(event_data, ensure_ascii=False), retain=True)
            if code == "6":
                await mqtt_bridge.flash_binary(f"{root}/binary_sensor/door_code/state")
            elif code in ("1", "2"):
                await mqtt_bridge.flash_binary(f"{root}/binary_sensor/call/state")

    # Фоновая задача: при необходимости уточняет камеру, затем грузит фото/клип.
    S.spawn_bg_task(_event_media_pipeline(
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
                url = preview_url if preview_url.startswith("http") else f"{C.API_BASE}{preview_url}"
                s = await lanta_api.http_sess()
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=4)) as r:
                    if r.status == 200:
                        preview_bytes = await r.read()
            except Exception as e:
                log.warning("preview download failed (%s): %s", C.redact_url(preview_url), e)

        # не удалось скачать живой кадр — подставляем локальное эталонное фото лица
        if not preview_bytes and face_id:
            src = None
            lp = storage.local_face_path(face_id)
            if os.path.exists(lp) and os.path.getsize(lp) > 0:
                src = lp
            else:
                up = storage._unknown_img_path(face_id)
                if os.path.exists(up) and os.path.getsize(up) > 0:
                    src = up
            if src:
                try:
                    preview_bytes = await asyncio.to_thread(storage._read_file, src)
                except Exception as e:
                    log.warning("local face read %s error: %s", face_id, e)

        # кадра нет и известна камера двери: сначала стоп-кадр из DVR по точному
        # времени события, и только если он не записался — живой кадр камеры.
        if not preview_bytes and matched_cam is not None:
            if dt is not None:
                preview_bytes = await media.grab_dvr_jpeg(matched_cam_id, matched_cam, int(dt.timestamp()))
            if not preview_bytes:
                preview_bytes = await media.grab_cam_jpeg(matched_cam)

        # сохраняем фото и лог события в архив (не блокируя event loop)
        saved_photo_path = await storage.save_event_archive(
            dt, ev_uuid, code, EVENT_TYPES.get(code, code),
            door, obj_id, matched_cam_id, person, is_known, detail, preview_bytes,
        )

        # второй апдейт — только если событие всё ещё актуально (uuid совпадает),
        # чтобы запоздалое фото старого события не перезаписало кадр нового.
        cur = S.door_state.get("last_event")
        if not (cur and str(cur.get("uuid") or "") == ev_uuid):
            return
        cur["saved_photo"] = saved_photo_path
        if not preview_bytes:
            return
        cur["has_frame"] = True
        S.door_state["last_preview_bytes"] = preview_bytes
        S.door_state["last_preview_url"] = preview_url
        if C.MQTT_HOST:
            flat = S.flat_id_cache
            if flat:
                root = f"lanta/{flat}"
                await mqtt_bridge.mqtt_publish(f"{root}/camera/last_frame", preview_bytes, retain=True)
                await mqtt_bridge.mqtt_publish(f"{root}/sensor/last_event/attributes", json.dumps(cur, ensure_ascii=False), retain=True)
    except Exception as e:
        log.warning("event media load failed (uuid=%s): %s", ev_uuid, e)


async def _auto_save_dvr_bg(ev_uuid, code, detail, door, obj_id, dt, cam_id, person, is_known):
    """Фоновая выгрузка 15-сек MP4-клипа из DVR ЛанТы для события домофона."""
    try:
        # ждём, пока облачный DVR запишет сегменты после момента события
        await asyncio.sleep(12)
        base = storage._archive_base()
        ts = int(dt.timestamp())
        door_slug = _door_slug(door, obj_id)
        ev_slug = EVENT_SHORT.get(code, code)
        det_slug = _slugify(person if person else detail)
        short_uuid = re.sub(r"[^0-9a-fA-F]", "", str(ev_uuid))[:8] or "00000000"
        dirpath = os.path.join(base, "videos", f"{dt.year:04d}", f"{dt.month:02d}", f"{dt.day:02d}")
        os.makedirs(dirpath, exist_ok=True)
        filename = f"{dt.strftime('%H-%M-%S')}_{door_slug}_{ev_slug}_{det_slug}_{short_uuid}.mp4"
        video_path = os.path.join(dirpath, filename)
        ok = await media.download_dvr_clip(cam_id, ts - 4, 15, video_path)
        if not ok:
            try:
                os.remove(video_path)
            except Exception:
                pass
            return
        cur = S.door_state.get("last_event")
        if cur and str(cur.get("uuid") or "") == ev_uuid:
            cur["saved_video"] = video_path
            if C.MQTT_HOST:
                flat = S.flat_id_cache
                if flat:
                    root = f"lanta/{flat}"
                    await mqtt_bridge.mqtt_publish(f"{root}/sensor/last_event/attributes", json.dumps(cur, ensure_ascii=False), retain=True)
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
                cur = S.door_state.get("last_event")
                if cur and str(cur.get("uuid") or "") == ev_uuid:
                    cur["cam_id"] = cam_id
                    flat = S.flat_id_cache or await lanta_api.get_flat_id_cached()
                    if C.MQTT_HOST and flat:
                        await mqtt_bridge.mqtt_publish(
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
    if C.ARCHIVE_ENABLED and C.AUTO_SAVE_DVR_CLIP and not is_dup \
            and code in ("1", "3", "4", "5", "6") and cam_id and dt:
        tasks.append(_auto_save_dvr_bg(
            ev_uuid, code, detail, door, obj_id, dt, cam_id, person, is_known,
        ))
    await asyncio.gather(*tasks, return_exceptions=True)


# ---------------------------------------------------------------------------
# Дедупликация и обработка батчей plog
# ---------------------------------------------------------------------------
def _cleanup_last_seen() -> int:
    cutoff = time.time() - max(1, C.DEDUP_WINDOW) * 2
    stale = []
    for key, val in list(S.last_seen.items()):
        ts = val.get("ts", 0) if isinstance(val, dict) else 0
        if ts < cutoff:
            stale.append(key)
    for key in stale:
        S.last_seen.pop(key, None)
    return len(stale)


def _known_nearby(obj_id, ev_ts, batch, all_events, idx=None):
    """Есть ли проход СВОЕГО (is_known=True) на той же двери в окне ±20с."""
    if obj_id in S.last_known_door and abs(ev_ts - S.last_known_door[obj_id]) <= 20:
        return True
    for other in batch:
        if str(other.get("objectId") or "") != obj_id:
            continue
        o_code = str(other.get("event") or "")
        o_dx = _detailx(other)
        o_person = ""
        if o_code == "5":
            o_person = S.people.get("faces", {}).get(str(o_dx.get("faceId") or ""), "")
        elif o_code == "3":
            o_person = S.people.get("keys", {}).get(str(o_dx.get("key") or other.get("detail") or ""), "")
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
            person = S.people.get("faces", {}).get(face_id, "")
            is_known = bool(person)
            if not is_known:
                # сохраняем лицо + кадр в фоне (не блокируем отправку пуша)
                S.spawn_bg_task(_save_unknown_face_bg(ev, face_id))
                person = f"Неизвестный ({face_id})" if face_id else "Неизвестный"
                # защита от попутчиков: свой прошёл на этой двери ±20с -> только в архив
                if _known_nearby(obj_id, ev_ts, new_events, all_events, idx):
                    S.spawn_bg_task(_companion_archive_bg(ev, code, person, face_id, obj_id, ev_dt))
                    continue
        elif code == "3":
            key = str(dx.get("key") or ev.get("detail") or "")
            person = S.people.get("keys", {}).get(key, "")
            is_known = bool(person)
            face_id = best_face_id
        elif code == "4":
            phone = norm_phone(str(dx.get("phone") or ""))
            person = S.people.get("phones", {}).get(phone, "")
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
            S._fast_poll_until = time.time() + 45
        elif code in ("2", "3", "4", "6"):
            S._fast_poll_until = 0.0

        # отметка прохода СВОЕГО (для защиты от попутчиков)
        if is_known and code in ("3", "5", "6"):
            S.last_known_door[obj_id] = ev_ts

        # дедупликация проходов
        is_dup = False
        if code in ("3", "5"):
            if is_known:
                prev = S.last_seen.get(person)
                if prev and (ev_ts - prev.get("ts", 0)) <= C.DEDUP_WINDOW:
                    is_dup = True
                S.last_seen[person] = {"ts": ev_ts, "objectId": obj_id}
            elif code == "5" and not is_known:
                # 1) один незнакомец через двор->лестницу->лифт (по face_id)
                fkey = f"face:{face_id}" if face_id else None
                if fkey:
                    prev = S.last_seen.get(fkey)
                    if prev and (ev_ts - prev.get("ts", 0)) <= C.DEDUP_WINDOW:
                        is_dup = True
                    S.last_seen[fkey] = {"ts": ev_ts, "objectId": obj_id}
                # 2) два разных faceId подряд на одной двери (по last_unknown_door, 15 с)
                if obj_id in S.last_unknown_door and abs(ev_ts - S.last_unknown_door[obj_id]) <= 15:
                    is_dup = True
                else:
                    S.last_unknown_door[obj_id] = ev_ts

        preview_url = ev.get("preview") or ""
        if not preview_url:
            preview_url = stitched_preview

        await finalize_event(ev, code, person, is_known, is_dup, face_id, key, phone, preview_url, dx)


async def poll_plog():
    flat = await lanta_api.get_flat_id_cached()
    if not flat:
        log.warning("poll_plog: flatId не определён, опрос пропущен")
        return
    now = datetime.now(C.MSK)
    day = now.strftime("%Y-%m-%d")
    events = await lanta_api.fetch_plog(flat, day)

    # Первый запуск без сохранённого watermark: фиксируем самый свежий event,
    # не рассылая старые события.
    if not S._plog_initialized:
        if events:
            storage._set_plog_watermark(events[0], day)
        else:
            yday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
            yev = await lanta_api.fetch_plog(flat, yday)
            if yev:
                storage._set_plog_watermark(yev[0], yday)
                events = yev
        S._plog_initialized = True
        log.info("plog initialized: day=%s last_uuid=%s events=%d recent_events=%d",
                 day, S.door_state.get("last_uuid"), len(events), len(S.recent_events))
        # инициализация истории из plog, если архивный лог не дал данных
        if not S.recent_events and events:
            for entry in _collect_recent_from_events(events):
                S.recent_events.append(entry)
            if S.recent_events:
                log.info("recent_events инициализированы из plog: %d событий", len(S.recent_events))
                await mqtt_bridge.publish_sensor_state()
        return

    if not events:
        return

    last_uuid = S.door_state.get("last_uuid") or S.plog_watermark.get("last_uuid") or ""
    try:
        last_ts = int(S.plog_watermark.get("last_ts") or 0)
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
        merged = list(S.door_state.get("events", [])) + [dict(e) for e in new_events]
    else:
        merged = list(S.door_state.get("events", []))
    if merged:
        merged.sort(key=_event_sort_key, reverse=True)
        S.door_state["events"] = merged[:300]
    if new_events:
        newest_event = new_events[0]
        new_events.reverse()  # обрабатываем от старых к новым
        await process_events(events, new_events)
        storage._set_plog_watermark(newest_event, day)


async def plog_loop():
    next_at = time.monotonic()
    while True:
        started = time.monotonic()
        try:
            await poll_plog()
        except Exception:
            log.exception("plog loop error")
        if time.time() - S._last_seen_cleanup_at >= 60:
            S._last_seen_cleanup_at = time.time()
            removed = _cleanup_last_seen()
            if removed:
                log.info("last_seen cleanup: удалено %d устаревших записей", removed)
        interval = 2.5 if (S._fast_poll_until and time.time() < S._fast_poll_until) else C.PLOG_POLL_INTERVAL
        # дедлайн от старта итерации, а не от её окончания: при таймауте
        # сетевого запроса интервал не удваивается
        next_at = max(next_at + interval, started + 1.0)
        await asyncio.sleep(max(0.0, next_at - time.monotonic()))
