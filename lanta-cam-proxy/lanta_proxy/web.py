"""HTTP-маршруты, HTML-страницы, авторизация и CSRF-защита aiohttp."""

import asyncio
import os
import re
import shutil
import time
import uuid
from datetime import datetime, timedelta

import aiohttp
from aiohttp import web

from . import VERSION
from . import config as C
from . import events as events_mod
from . import lanta_api
from . import media as media_mod
from . import mqtt_bridge
from . import state as S
from . import storage
from .config import log


# Мутирующие ручки, исторически доступные по GET.
MUTATING_GET_PATHS = frozenset((
    "/open_door",
    "/people/hide_face",
    "/people/remove_face",
    "/dvr_clip",
))
_legacy_get_warned_routes = set()

ARCHIVE_EVENT_TYPES = (
    ("1", "Пропущенный звонок в домофон"),
    ("2", "Звонок в домофон"),
    ("3", "Открывание ключом"),
    ("4", "Открытие из приложения"),
    ("5", "Открывание по лицу"),
    ("6", "Открывание по коду"),
    ("7", "Открытие ворот звонком"),
)
_ARCHIVE_EVENT_CODES = frozenset(code for code, _ in ARCHIVE_EVENT_TYPES)
_ARCHIVE_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _valid_archive_day(value) -> bool:
    if not isinstance(value, str) or not _ARCHIVE_DAY_RE.fullmatch(value):
        return False
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        return False
    return True


# ---------------------------------------------------------------------------
# Middleware: авторизация API и защита cookie-сессий от CSRF
# ---------------------------------------------------------------------------
@web.middleware
async def security_middleware(request, handler):
    if C.API_TOKEN and not C.ALLOW_UNAUTHENTICATED:
        if request.method == "GET":
            query_tokens = (request.query.get("token"), request.query.get("api_token"))
            if any(C._api_token_matches(tok) for tok in query_tokens if tok):
                resp = web.Response(
                    status=302,
                    headers={"Location": C._url_without_token(request), "Cache-Control": "no-store"},
                )
                resp.set_cookie(
                    C.API_COOKIE_NAME,
                    C._make_api_session_cookie(),
                    httponly=True,
                    samesite="Strict",
                    path="/",
                    max_age=C.API_SESSION_TTL,
                )
                return C._add_security_headers(resp)
        if C._is_protected_path(request.path):
            header_token = C._header_api_token(request)
            used_cookie = False
            if header_token:
                authorized = C._api_token_matches(header_token)
            else:
                authorized = C._verify_api_session_cookie(C._cookie_api_token(request))
                used_cookie = authorized
            if not authorized:
                return C._add_security_headers(
                    web.json_response(
                        {"ok": False, "error": "unauthorized"},
                        status=401,
                        headers={"WWW-Authenticate": "Bearer"},
                    )
                )
            if used_cookie and request.method in ("POST", "PUT", "PATCH", "DELETE"):
                if not C._origin_referer_matches_host(request):
                    return C._add_security_headers(
                        web.json_response(
                            {"ok": False, "error": "invalid origin"},
                            status=403,
                        )
                    )
    legacy_mutating_get = (
        request.method == "GET" and request.path in MUTATING_GET_PATHS
    )
    if legacy_mutating_get and not C.ALLOW_LEGACY_MUTATING_GET:
        return C._add_security_headers(
            web.Response(
                status=405,
                text="Method Not Allowed",
                headers={"Allow": "POST"},
            )
        )
    if legacy_mutating_get and request.path not in _legacy_get_warned_routes:
        _legacy_get_warned_routes.add(request.path)
        log.warning(
            "Deprecated mutating GET %s; use POST instead (allow_legacy_mutating_get=true)",
            request.path,
        )
    try:
        resp = await handler(request)
    except web.HTTPException as ex:
        if legacy_mutating_get:
            ex.headers["Deprecation"] = "true"
        raise C._add_security_headers(ex)
    if legacy_mutating_get:
        resp.headers["Deprecation"] = "true"
    return C._add_security_headers(resp)


# ---------------------------------------------------------------------------
# Авторизация /auth
# ---------------------------------------------------------------------------
async def auth_ui(request):
    tok_ok = "ДА" if S.auth.get("token") else "НЕТ"
    ph = C.esc(S.auth.get("phone", ""))
    msg = C.esc(request.query.get("msg", ""))
    lines = [
        '<!doctype html><meta charset="utf-8"><title>LanTa Auth</title>',
        '<body style="font-family:sans-serif;max-width:520px;margin:30px auto">',
        f"<h3>LanTa Proxy | Токен: {tok_ok} | Камер: {len(S.cameras)}</h3>",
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


def _param_str(value) -> str:
    if isinstance(value, (list, tuple)):
        value = value[0] if value else ""
    return "" if value is None else str(value).strip()


async def _read_request_params(request) -> dict:
    """Параметры GET/POST: query + form/JSON body (body имеет приоритет)."""
    if request.method == "GET":
        return {k: _param_str(v) for k, v in request.query.items()}
    data = {}
    if request.can_read_body:
        if "json" in (request.content_type or ""):
            body = await _read_input(request)
        else:
            try:
                body = await request.post()
            except Exception:
                raise web.HTTPBadRequest(text="invalid form data")
        for k, v in body.items():
            data[k] = _param_str(v)
    for k, v in request.query.items():
        data.setdefault(k, _param_str(v))
    return data


async def auth_req(request):
    b = await _read_input(request)
    S.auth["phone"] = C.norm_phone(b.get("phone", ""))
    storage.save_state(S.auth)
    st, d = await lanta_api.api_post("/api/user/requestCode", {"userPhone": S.auth["phone"]})
    raise web.HTTPFound(f"/auth?msg=Код_ответа_{st}_Звоните_на_88002220668")


async def auth_chk(request):
    b = await _read_input(request)
    ph = C.norm_phone(b.get("phone") or S.auth.get("phone", ""))
    payload = {"userPhone": ph, "deviceToken": S.auth.get("device_token"), "code": ""}
    st, d = await lanta_api.api_post("/api/user/checkPhone", payload)
    inner = d.get("data") if isinstance(d, dict) else None
    tok = ""
    if isinstance(inner, dict):
        tok = inner.get("accessToken") or inner.get("token") or ""
    elif isinstance(inner, str):
        tok = inner
    if not tok and isinstance(d, dict):
        tok = d.get("accessToken") or ""
    if tok:
        S.auth["token"], S.auth["phone"] = tok, ph
        storage.save_state(S.auth)
        S.set_token_status(True, "")
        await lanta_api.refresh_cameras()
        raise web.HTTPFound(f"/auth?msg=Токен_сохранен_Камер_{len(S.cameras)}")
    raise web.HTTPFound(f"/auth?msg=Ошибка_{st}_Проверьте_звонок")


async def auth_tok(request):
    b = await _read_input(request)
    tok = (b.get("token") or "").replace("Bearer ", "").strip()
    if tok:
        S.auth["token"] = tok
        storage.save_state(S.auth)
        S.set_token_status(True, "")
        await lanta_api.refresh_cameras()
        raise web.HTTPFound(f"/auth?msg=Токен_сохранен_Камер_{len(S.cameras)}")
    raise web.HTTPFound("/auth?msg=Пустой_токен")


async def debug_api(request):
    res = {}
    st1, d1 = await lanta_api.api_post("/api/address/getSettingsList", None)
    res["getSettingsList"] = {"status": st1, "data": d1}
    st2, d2 = await lanta_api.api_post("/api/address/getAddressList", None)
    res["getAddressList"] = {"status": st2, "data": d2}
    return web.json_response(res)


def _request_base_url(request) -> str:
    """public_base_url (если валиден) или строго провалидированный Host."""
    pub = (C.PUBLIC_BASE_URL or "").strip() if isinstance(C.PUBLIC_BASE_URL, str) else ""
    if pub and C._valid_public_base_url(pub):
        return pub.rstrip("/")
    host = request.headers.get("Host", "")
    if not C._valid_host_header(host):
        raise web.HTTPBadRequest(text="invalid Host header")
    return f"http://{host}"


async def list_cams(request):
    h = _request_base_url(request)
    res = []
    for k, v in S.cameras.items():
        res.append({
            "id": k,
            "title": v["title"],
            "stream": f"{h}/stream/{k}/index.m3u8",
            "ts": f"{h}/ts/{k}",
            "preview": f"{h}/preview/{k}",
        })
    return web.json_response({
        "cameras": res,
        "last_refresh": S.last_refresh,
        "auth_url": f"{h}/auth",
    })


async def go2rtc_cfg(request):
    h = _request_base_url(request)
    lines = ["streams:"]
    for k, v in S.cameras.items():
        # MPEG-TS с выровненными таймстампами: стабильная запись роликов уведомлений
        # и плавный WebRTC/MSE в Home Assistant.
        title = re.sub(r"[\r\n]+", " ", str(v.get("title") or ""))
        lines.append(f"  cam_{k}: {h}/ts/{k} # {title}")
    return web.Response(text="\n".join(lines) + "\n", content_type="text/yaml")


async def force_ref(request):
    await lanta_api.refresh_cameras()
    return web.json_response({"ok": True, "cameras": len(S.cameras)})


# ---------------------------------------------------------------------------
# Гостевой доступ (HTTP-обёртка)
# ---------------------------------------------------------------------------
async def guest_access(request):
    flat_id = request.query.get("flatId") or await lanta_api.get_flat_id_cached()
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
        hours = C._parse_int(hours_raw, "hours", default=1)
        if hours not in (1, 3):
            return web.json_response(
                {"is_active": False, "error": "hours must be 1 or 3"},
                status=400,
            )
        verified, actual_auto, st = await lanta_api.set_guest_access(hours, bool(enable))
        data = S.door_state.get("settings") or {}
        auto_str = str(data.get("autoOpen") or actual_auto or "")
        return web.json_response({
            "is_active": lanta_api._guest_active(data) if data else bool(verified),
            "autoOpen": auto_str,
            "flatId": str(flat_id),
            "status": st,
            "verified": bool(verified),
            "hours": hours,
        })

    st, d = await lanta_api.api_post("/api/address/intercom", {"flatId": str(flat_id)})
    data = d.get("data", {}) if isinstance(d, dict) else {}
    auto_str = data.get("autoOpen", "") if isinstance(data, dict) else ""
    is_active = False
    if auto_str:
        try:
            exp = datetime.strptime(auto_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=C.MSK)
            is_active = exp > datetime.now(C.MSK)
        except Exception:
            pass

    return web.json_response({
        "is_active": is_active,
        "autoOpen": auto_str,
        "flatId": str(flat_id),
        "status": st,
    })


# ---------------------------------------------------------------------------
# /people — имена людей (лица / ключи / телефоны)
# ---------------------------------------------------------------------------
async def people_page(request):
    faces = await events_mod.load_faces()
    keys = await events_mod.collect_keys()
    phones = await events_mod.collect_phones()
    msg = request.query.get("msg", "")
    parts = [
        '<!doctype html><meta charset="utf-8"><title>LanTa Люди</title>',
        '<body style="font-family:sans-serif;max-width:720px;margin:30px auto">',
        '<h3>LanTa Proxy | Имена людей</h3>',
        '<p><a href="/auth">/auth</a> | <a href="/cameras">/cameras</a> | <a href="/archive">/archive</a> | <a href="/door_events">/door_events</a></p>',
        f'<p style="background:#eef;padding:8px">{C.esc(msg)}</p>' if msg else "",
    ]
    # Блок неопознанных лиц
    parts.append('<h4>Новые / неопознанные лица</h4>')
    if S.unknown_faces:
        for fid, uf in sorted(S.unknown_faces.items(), key=lambda x: x[1].get("date", ""), reverse=True):
            uf_date = uf.get("date", "")
            uf_door = C._door_slug(uf.get("door", ""), "")
            uf_uuid = uf.get("uuid", "")
            parts.append('<div style="border:1px solid #ccc;border-radius:6px;padding:10px;margin:8px 0">')
            parts.append(f'<img src="/unknown_img/{C.esc(fid)}" width="72" height="72" style="object-fit:cover;vertical-align:middle">')
            parts.append('<div style="display:inline-block;vertical-align:middle;margin-left:10px">')
            parts.append(f'<b>faceId {C.esc(fid)}</b><br><small>{C.esc(uf_date)} · {C.esc(uf_door)}</small>')
            parts.append('</div>')
            parts.append('<form method="post" action="/people/add_face" style="margin-top:8px">')
            parts.append(f'<input type="hidden" name="face_id" value="{C.esc(fid)}">')
            parts.append(f'<input type="hidden" name="uuid" value="{C.esc(uf_uuid)}">')
            parts.append('<input name="name" placeholder="Имя человека"> ')
            parts.append('<button type="submit">Добавить</button> ')
            parts.append('<button type="submit" formaction="/people/hide_face" formmethod="post" style="background:none;border:0;padding:0;color:#888;cursor:pointer;text-decoration:underline">Скрыть</button>')
            parts.append('</form>')
            parts.append('</div>')
    else:
        parts.append('<p><i>Неопознанных лиц нет.</i></p>')
    parts.append('<form method="post" action="/people/save">')
    parts.append('<h4>Лица (распознавание)</h4>')
    if faces:
        parts.append('<table cellpadding="4">')
        for fid, img in sorted(faces.items()):
            name = S.people.get("faces", {}).get(fid, "")
            lp = storage.local_face_path(fid)
            has_local = os.path.exists(lp) and os.path.getsize(lp) > 0
            has_img = has_local or bool(img)
            parts.append('<tr>')
            if has_img:
                parts.append(f'<td><img src="/face_img/{C.esc(fid)}" width="72" height="72" style="object-fit:cover"></td>')
            else:
                parts.append('<td><span style="display:inline-block;width:72px;height:72px;background:#eee;text-align:center;line-height:72px;color:#888">Нет фото</span></td>')
            parts.append(f'<td>faceId<br><small>{C.esc(fid)}</small></td>')
            parts.append(f'<td><input name="face_{C.esc(fid)}" value="{C.esc(name)}" placeholder="Имя"></td>')
            parts.append(f'<td><button type="submit" formaction="/people/remove_face" formmethod="post" name="face_id" value="{C.esc(fid)}" style="background:none;border:0;padding:0;color:#c00;cursor:pointer;text-decoration:underline">Удалить</button></td>')
            parts.append('</tr>')
        parts.append('</table>')
    else:
        parts.append('<p><i>Список лиц пуст (нет ответа /api/frs/listFaces или нет зарегистрированных лиц).</i></p>')
    parts.append('<h4>Ключи / брелоки (RFID)</h4>')
    if keys:
        for k in keys:
            name = S.people.get("keys", {}).get(k, "")
            parts.append(f'<div>Ключ <b>{C.esc(k)}</b>: <input name="key_{C.esc(k)}" value="{C.esc(name)}" placeholder="Имя"></div>')
    else:
        parts.append('<p><i>Ключи не найдены в журнале (события "Открытие ключом").</i></p>')
    parts.append('<h4>Телефоны (открытие из приложения)</h4>')
    if phones:
        for p in phones:
            name = S.people.get("phones", {}).get(p, "")
            parts.append(f'<div>Телефон <b>{C.esc(p)}</b>: <input name="phone_{C.esc(p)}" value="{C.esc(name)}" placeholder="Имя"></div>')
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
        return "" if v is None else str(v).strip()

    # ручное добавление ключа / телефона
    ak_id = _val("addkey_id")
    ak_name = _val("addkey_name")
    if ak_id and ak_name:
        S.people.setdefault("keys", {})[ak_id] = ak_name
    ap_id = C.norm_phone(_val("addphone_id"))
    ap_name = _val("addphone_name")
    if ap_id and ap_name:
        S.people.setdefault("phones", {})[ap_id] = ap_name

    for k, v in data.items():
        if isinstance(v, (list, tuple)):
            v = v[0] if v else ""
        v = str(v).strip()
        if k.startswith("face_"):
            fid = k[len("face_"):]
            if v:
                S.people.setdefault("faces", {})[fid] = v
            else:
                S.people.setdefault("faces", {}).pop(fid, None)
        elif k.startswith("key_"):
            kid = k[len("key_"):]
            if v:
                S.people.setdefault("keys", {})[kid] = v
            else:
                S.people.setdefault("keys", {}).pop(kid, None)
        elif k.startswith("phone_"):
            pid = k[len("phone_"):]
            if v:
                S.people.setdefault("phones", {})[pid] = v
            else:
                S.people.setdefault("phones", {}).pop(pid, None)
    await asyncio.to_thread(storage.save_people)
    raise web.HTTPFound("/people?msg=Сохранено")


async def face_img(request):
    fid = request.match_info["face_id"]
    if not C._valid_face_id(fid):
        return web.Response(status=400, text="bad face id")
    path = storage.local_face_path(fid)
    if not path:
        return web.Response(status=400, text="bad face id")
    if os.path.exists(path) and os.path.getsize(path) > 0:
        try:
            data = await asyncio.to_thread(storage._read_file, path)
            return web.Response(body=data, content_type="image/jpeg")
        except Exception as e:
            log.warning("face_img local read %s error: %s", fid, e)
    img = S.faces_cache.get(fid)
    if not img:
        await events_mod.load_faces()
        img = S.faces_cache.get(fid)
    if not img:
        return web.Response(status=404, text="not found")
    url = img if img.startswith("http") else f"{C.API_BASE}{img}"
    try:
        s = await lanta_api.http_sess()
        async with s.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status != 200:
                return web.Response(status=r.status)
            data = await r.read()
            try:
                await asyncio.to_thread(storage._write_file, path, data)
            except Exception:
                pass
            return web.Response(body=data, content_type=r.headers.get("Content-Type", "image/jpeg"))
    except Exception as e:
        log.warning("face_img %s error: %s", fid, e)
        return web.Response(status=502, text="fetch error")


async def unknown_img(request):
    fid = request.match_info["face_id"]
    if not C._valid_face_id(fid):
        return web.Response(status=400, text="bad face id")
    path = storage._unknown_img_path(fid)
    if not path:
        return web.Response(status=400, text="bad face id")
    if os.path.exists(path) and os.path.getsize(path) > 0:
        try:
            data = await asyncio.to_thread(storage._read_file, path)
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
        return "" if v is None else str(v).strip()

    face_id = _val("face_id")
    uuid_val = _val("uuid")
    name = _val("name")
    if not name:
        raise web.HTTPFound("/people?msg=Укажите_имя")
    if not face_id:
        raise web.HTTPFound("/people?msg=Нет_faceId")
    if not C._valid_face_id(face_id):
        return web.Response(status=400, text="bad face id")

    # 1) привязка события в облачном FRS — забираем присвоенный сервером faceId
    new_face_id = face_id
    if uuid_val:
        try:
            st, d = await asyncio.wait_for(
                lanta_api.api_post("/api/frs/like", {"event": uuid_val, "comment": name}),
                timeout=12,
            )
            if st == 200 and isinstance(d, dict) and isinstance(d.get("data"), dict):
                fid = d["data"].get("faceId")
                if fid is not None and C._valid_face_id(str(fid)):
                    new_face_id = str(fid)
                    log.info("frs/like: %s -> faceId=%s (uuid=%s)", name, new_face_id, uuid_val)
                elif fid is not None:
                    log.warning("frs/like returned invalid faceId: %r", fid)
            else:
                log.warning("frs/like вернул статус %s для uuid=%s", st, uuid_val)
        except Exception as e:
            log.warning("frs/like ошибка для uuid=%s: %s", uuid_val, e)

    # 2) сохраняем в базу имён под присвоенным faceId
    S.people.setdefault("faces", {})[new_face_id] = name
    await asyncio.to_thread(storage.save_people)

    # 2б) мгновенно переименовываем карточку в HA (без нового uuid, чтобы не было повторного пуша)
    old_labels = {f"Неизвестный ({face_id})", f"Неизвестный ({new_face_id})"}
    for entry in S.recent_events:
        if entry.get("who") in old_labels:
            entry["who"] = name
    last_ev = S.door_state.get("last_event")
    if last_ev and last_ev.get("face_id") in (face_id, new_face_id):
        last_ev["person"] = name
        last_ev["is_known"] = True
        last_ev["face_id"] = new_face_id
        last_ev["recent_events"] = list(S.recent_events)
    await mqtt_bridge.publish_sensor_state()

    # 3) переносим кадр из unknown_img в faces_img
    src = storage._unknown_img_path(face_id)
    dst = storage.local_face_path(new_face_id)
    if src and dst and os.path.exists(src) and os.path.getsize(src) > 0:
        try:
            await asyncio.to_thread(shutil.copyfile, src, dst)
        except Exception as e:
            log.warning("face image copy failed: %s", e)

    # 4) удаляем обработанную запись из очереди неопознанных
    S.unknown_faces.pop(face_id, None)
    if face_id != new_face_id:
        S.unknown_faces.pop(new_face_id, None)
    if src:
        try:
            os.remove(src)
        except Exception:
            pass
    await asyncio.to_thread(storage.save_unknown_faces)

    raise web.HTTPFound(f"/people?msg=Добавлен_{name}_faceId_{new_face_id}")


async def people_hide_face(request):
    params = await _read_request_params(request)
    fid = params.get("face_id", "")
    if fid and not C._valid_face_id(fid):
        return web.Response(status=400, text="bad face id")
    if fid:
        S.unknown_faces.pop(fid, None)
        path = storage._unknown_img_path(fid)
        if path:
            try:
                os.remove(path)
            except Exception:
                pass
        await asyncio.to_thread(storage.save_unknown_faces)
    raise web.HTTPFound("/people?msg=Скрыто")


async def people_remove_face(request):
    """Удаляет ошибочно привязанное имя лица из people['faces'] и локальный файл."""
    params = await _read_request_params(request)
    fid = params.get("face_id", "")
    if fid and not C._valid_face_id(fid):
        return web.Response(status=400, text="bad face id")
    if fid:
        S.people.get("faces", {}).pop(fid, None)
        path = storage.local_face_path(fid)
        if path:
            try:
                os.remove(path)
            except Exception:
                pass
        await asyncio.to_thread(storage.save_people)
    raise web.HTTPFound("/people?msg=Лицо_удалено")


# ---------------------------------------------------------------------------
# Архив: фото, страница, скачивание/сохранение DVR-клипов
# ---------------------------------------------------------------------------
async def archive_photo(request):
    """Отдача фото из локального архива с защитой от path traversal."""
    p = request.query.get("path", "")
    if not p:
        return web.Response(status=404)
    photos = os.path.realpath(os.path.join(storage._archive_base(), "photos"))
    rp = os.path.realpath(p)
    if not rp.startswith(photos + os.sep):
        return web.Response(status=403, text="forbidden")
    if not rp.lower().endswith((".jpg", ".jpeg")):
        return web.Response(status=403, text="forbidden")
    if not os.path.isfile(rp):
        return web.Response(status=404)
    try:
        data = await asyncio.to_thread(storage._read_file, rp)
    except Exception as e:
        log.warning("archive_photo read failed: %s", e)
        return web.Response(status=404)
    return web.Response(body=data, content_type="image/jpeg")


async def archive_page(request):
    cam_options = []
    for cid in sorted(S.cameras.keys()):
        cam = S.cameras[cid]
        cam_options.append(f'<option value="{cid}">{C.esc(cid)} — {C.esc(cam.get("title", ""))}</option>')
    default_start = (datetime.now(C.MSK) - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M")
    msg = request.query.get("msg", "")
    parts = [
        '<!doctype html><meta charset="utf-8"><title>LanTa Архив</title>',
        '<body style="font-family:sans-serif;max-width:720px;margin:30px auto">',
        '<h3>LanTa Proxy | DVR-архив</h3>',
        '<p><a href="/auth">/auth</a> | <a href="/people">/people</a> | <a href="/cameras">/cameras</a></p>',
        f'<p style="background:#eef;padding:8px">{C.esc(msg)}</p>' if msg else "",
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

    # Необязательный блок: дни с событиями LanTa и фильтр типа события.
    selected_day = _param_str(request.query.get("day", ""))
    if not _valid_archive_day(selected_day):
        selected_day = ""
    selected_events = _param_str(request.query.get("events", ""))
    if selected_events not in _ARCHIVE_EVENT_CODES:
        selected_events = ""

    days = []
    try:
        flat_id = await lanta_api.get_flat_id_cached()
        if flat_id:
            fetched_days = await lanta_api.fetch_plog_days(flat_id, events=selected_events or None)
            if isinstance(fetched_days, list):
                seen_days = set()
                for item in fetched_days:
                    if not isinstance(item, dict):
                        continue
                    day = item.get("day")
                    if not _valid_archive_day(day) or day in seen_days:
                        continue
                    seen_days.add(day)
                    days.append(day)
                days.sort(reverse=True)
    except Exception as e:
        log.debug("archive plogDays unavailable: %s", type(e).__name__)
        days = []

    if days:
        day_options = ['<option value="">Все дни</option>']
        for day in days:
            sel = " selected" if day == selected_day else ""
            day_options.append(f'<option value="{C.esc(day)}"{sel}>{C.esc(day)}</option>')
        event_options = ['<option value="">Все типы</option>']
        for code, label in ARCHIVE_EVENT_TYPES:
            sel = " selected" if code == selected_events else ""
            event_options.append(f'<option value="{code}"{sel}>{C.esc(label)}</option>')
        parts.extend([
            '<h4>События домофона по дням</h4>',
            '<form method="get" action="/archive" style="margin-bottom:16px">',
            'День: <select name="day">' + "".join(day_options) + '</select> ',
            'Тип события: <select name="events">' + "".join(event_options) + '</select> ',
            '<button type="submit">Показать</button>',
            '</form>',
        ])

    # Лента последних событий локального архива
    parts.append('<h4>Последние события из локального архива</h4>')
    recent = await asyncio.to_thread(storage._load_archive_recent_sync, 40)
    if recent:
        for rec in recent:
            ts_str = str(rec.get("timestamp") or "")
            ts = storage._ts_from_log(ts_str)
            door = C._door_slug(str(rec.get("door") or ""), str(rec.get("objectId") or ""))
            ev_name = str(rec.get("event_name") or rec.get("event_code") or "")
            who = str(rec.get("person") or rec.get("detail") or "")
            photo = str(rec.get("saved_photo_path") or "")
            cam_id = rec.get("cam_id")
            parts.append('<div style="border:1px solid #ccc;border-radius:6px;padding:8px;margin:8px 0;display:flex;align-items:center;gap:12px">')
            if photo and os.path.isfile(photo):
                parts.append(f'<img src="/archive/photo?path={C.esc(photo)}" width="64" height="64" style="object-fit:cover">')
            else:
                parts.append('<span style="display:inline-block;width:64px;height:64px;background:#eee"></span>')
            parts.append('<div style="flex:1">')
            parts.append(f'<b>{C.esc(ev_name)}</b> · {C.esc(ts_str[:16].replace("T", " "))}<br>')
            parts.append(f'<small>{C.esc(door)} · {C.esc(who)}</small>')
            parts.append('</div>')
            if cam_id is not None and ts is not None:
                parts.append(
                    '<form method="post" action="/dvr_clip" style="display:inline">'
                    f'<input type="hidden" name="cam" value="{int(cam_id)}">'
                    f'<input type="hidden" name="start" value="{ts - 4}">'
                    '<input type="hidden" name="duration" value="15">'
                    '<input type="hidden" name="save_archive" value="1">'
                    '<button type="submit" style="background:none;border:0;padding:0;color:#06c;cursor:pointer;text-decoration:underline;white-space:nowrap">Клип 15с</button>'
                    '</form>'
                )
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
        return "" if v is None else str(v).strip()

    cam_id = C._parse_int(_v("cam") or 0, "cam", default=0)
    duration = C._parse_int(_v("duration") or 30, "duration", default=30)
    duration = max(5, min(300, duration))
    start_ts = C._parse_local_start(_v("start"))
    return cam_id, start_ts, duration


async def archive_download(request):
    cam_id, start_ts, duration = await _archive_form_params(request)
    if cam_id <= 0 or start_ts is None:
        raise web.HTTPFound("/archive?msg=Ошибка_параметров")
    out_path = f"/tmp/lanta_dvr_{cam_id}_{int(time.time())}_{uuid.uuid4().hex}.mp4"
    try:
        ok = await media_mod.download_dvr_clip(cam_id, start_ts, duration, out_path)
        if not ok:
            raise web.HTTPFound("/archive?msg=Не_удалось_собрать_клип")
        filename = f"lanta_cam{cam_id}_{datetime.fromtimestamp(start_ts, C.MSK).strftime('%Y-%m-%d_%H-%M-%S')}.mp4"
        return media_mod._TempFileResponse(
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
    base = storage._archive_base()
    dt = datetime.fromtimestamp(start_ts, C.MSK)
    dirpath = os.path.join(base, "videos", f"{dt.year:04d}", f"{dt.month:02d}", f"{dt.day:02d}")
    os.makedirs(dirpath, exist_ok=True)
    out_path = os.path.join(dirpath, f"{dt.strftime('%H-%M-%S')}_cam_{cam_id}_dvr.mp4")
    ok = await media_mod.download_dvr_clip(cam_id, start_ts, duration, out_path)
    if not ok:
        try:
            os.remove(out_path)
        except Exception:
            pass
        raise web.HTTPFound("/archive?msg=Не_удалось_собрать_клип")
    raise web.HTTPFound(f"/archive?msg=Сохранено_{out_path}")


async def dvr_clip(request):
    params = await _read_request_params(request)
    cam_id = C._parse_int(params.get("cam", "0") or 0, "cam", default=0)
    start = C._parse_int(params.get("start", "0") or 0, "start", default=0)
    duration = C._parse_int(params.get("duration", "15") or 15, "duration", default=15)
    save_archive = str(params.get("save_archive", "0")) == "1"
    duration = max(1, min(600, duration))
    if cam_id <= 0 or start <= 0:
        return web.Response(status=400, text="bad params")
    out_path = f"/tmp/lanta_dvr_{cam_id}_{int(time.time())}_{uuid.uuid4().hex}.mp4"
    try:
        ok = await media_mod.download_dvr_clip(cam_id, start, duration, out_path)
        if not ok:
            try:
                os.remove(out_path)
            except OSError:
                pass
            return web.Response(status=404, text="clip failed")
        if save_archive:
            try:
                base = storage._archive_base()
                dt = datetime.fromtimestamp(start, C.MSK)
                dirpath = os.path.join(base, "videos", f"{dt.year:04d}", f"{dt.month:02d}", f"{dt.day:02d}")
                os.makedirs(dirpath, exist_ok=True)
                ap = os.path.join(dirpath, f"{dt.strftime('%H-%M-%S')}_cam_{cam_id}_dvr.mp4")
                await asyncio.to_thread(shutil.copyfile, out_path, ap)
            except Exception as e:
                log.warning("dvr clip archive save failed: %s", e)
        return media_mod._TempFileResponse(out_path)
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
        return "" if v is None else str(v).strip()

    dom = _g("domophoneId")
    alias = _g("door").lower()
    door_id = C._parse_int(_g("doorId") or 0, "doorId", default=0)
    if not dom and alias in C.DOOR_ALIAS:
        dom = C.DOOR_ALIAS[alias]
    if not dom:
        if is_form:
            raise web.HTTPFound("/archive?msg=Нужен_domophoneId_или_door")
        return web.json_response({"ok": False, "error": "domophoneId or door alias required"}, status=400)
    ok, msg = await lanta_api.open_door(dom, door_id)
    if is_form:
        raise web.HTTPFound(f"/archive?msg={'Дверь_открыта' if ok else 'Ошибка_' + msg}")
    return web.json_response({"ok": ok, "message": msg, "domophoneId": dom, "doorId": door_id})


# ---------------------------------------------------------------------------
# Отладочные HTTP-эндпоинты
# ---------------------------------------------------------------------------
async def health(request):
    return web.json_response({"ok": True, "version": VERSION, "cameras": len(S.cameras)})


async def door_events(request):
    return web.json_response({
        "flat_id": S.flat_id_cache,
        "settings": S.door_state.get("settings"),
        "last_event": S.door_state.get("last_event"),
        "events": S.door_state.get("events", []),
        "people": S.people,
        "token_ok": bool(S.auth.get("token")),
        "token_status": S.token_status,
    })


async def event_preview(request):
    if S.door_state.get("last_preview_bytes"):
        return web.Response(body=S.door_state["last_preview_bytes"], content_type="image/jpeg")
    url = S.door_state.get("last_preview_url")
    if url:
        try:
            s = await lanta_api.http_sess()
            async with s.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status != 200:
                    return web.Response(status=404)
                return web.Response(body=await r.read(), content_type=r.headers.get("Content-Type", "image/jpeg"))
        except Exception as e:
            log.warning("event_preview error: %s", e)
    return web.Response(status=404)


# ---------------------------------------------------------------------------
# Регистрация маршрутов (оркестратор proxy.py вызывает build_routes)
# ---------------------------------------------------------------------------
def build_routes():
    return [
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
        web.get("/preview/{cam_id}", media_mod.proxy_preview),
        web.get("/ts/{cam_id}", media_mod.proxy_ts),
        web.get("/stream/{cam_id}/{path:.+}", media_mod.proxy_stream),
        web.get("/people", people_page),
        web.post("/people/save", people_save),
        web.get("/face_img/{face_id}", face_img),
        web.get("/unknown_img/{face_id}", unknown_img),
        web.post("/people/add_face", people_add_face),
        web.get("/people/hide_face", people_hide_face),
        web.post("/people/hide_face", people_hide_face),
        web.get("/people/remove_face", people_remove_face),
        web.post("/people/remove_face", people_remove_face),
        web.get("/archive", archive_page),
        web.get("/archive/photo", archive_photo),
        web.post("/archive/download", archive_download),
        web.post("/archive/save", archive_save),
        web.get("/dvr_clip", dvr_clip),
        web.post("/dvr_clip", dvr_clip),
        web.get("/open_door", open_door_http),
        web.post("/open_door", open_door_http),
        web.get("/door_events", door_events),
        web.get("/event_preview", event_preview),
    ]
