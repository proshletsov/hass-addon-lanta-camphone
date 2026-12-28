import asyncio
import logging
import types

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

import proxy
from lanta_proxy import config as C
from lanta_proxy import media, state as S, storage
from lanta_proxy import web as web_mod

MUTATING_PATHS = (
    "/open_door",
    "/people/hide_face",
    "/people/remove_face",
    "/dvr_clip",
)


def _app():
    app = web.Application(middlewares=[proxy.security_middleware])
    app.add_routes(proxy.build_routes())
    return app


# ---------------------------------------------------------------------------
# 1. Инвентаризация и POST/legacy GET
# ---------------------------------------------------------------------------
def test_mutating_routes_have_post_and_builtin_ui_uses_post(monkeypatch):
    routes = {(r.method, r.path) for r in proxy.build_routes()}
    for path in MUTATING_PATHS:
        assert ("POST", path) in routes, path
        assert ("GET", path) in routes, path

    async def fake_load_faces():
        return {"F1": ""}

    async def fake_collect_keys():
        return set()

    async def fake_collect_phones():
        return set()

    monkeypatch.setattr(web_mod.events_mod, "load_faces", fake_load_faces)
    monkeypatch.setattr(web_mod.events_mod, "collect_keys", fake_collect_keys)
    monkeypatch.setattr(web_mod.events_mod, "collect_phones", fake_collect_phones)
    monkeypatch.setattr(S, "unknown_faces", {
        "123": {"face_id": "123", "date": "2026-12-29 10:00:00", "door": "двор", "uuid": "u1"},
    })
    monkeypatch.setattr(S, "people", {"faces": {"F1": "Alice"}, "keys": {}, "phones": {}})

    people_resp = asyncio.run(web_mod.people_page(types.SimpleNamespace(query={})))
    people_html = people_resp.text
    assert 'formaction="/people/hide_face" formmethod="post"' in people_html
    assert 'formaction="/people/remove_face" formmethod="post"' in people_html
    assert 'href="/people/hide_face?' not in people_html
    assert 'href="/people/remove_face?' not in people_html

    monkeypatch.setattr(storage, "_load_archive_recent_sync", lambda limit=40: [{
        "timestamp": "2026-12-29T10:00:00+03:00",
        "event_name": "Тестовое событие",
        "person": "Alice",
        "door": "двор",
        "cam_id": 3986,
        "saved_photo_path": "",
    }])
    archive_resp = asyncio.run(web_mod.archive_page(types.SimpleNamespace(query={})))
    archive_html = archive_resp.text
    assert '<form method="post" action="/dvr_clip"' in archive_html
    assert 'href="/dvr_clip?' not in archive_html


def test_post_mutating_routes_work_with_auth(monkeypatch, tmp_path):
    monkeypatch.setattr(C, "API_TOKEN", "test-secret")
    monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", False)
    monkeypatch.setattr(C, "ALLOW_LEGACY_MUTATING_GET", True)
    monkeypatch.setattr(web_mod, "_legacy_get_warned_routes", set())
    monkeypatch.setattr(S, "people", {"faces": {"123": "Old"}, "keys": {}, "phones": {}})
    monkeypatch.setattr(S, "unknown_faces", {"123": {"face_id": "123"}})
    monkeypatch.setattr(storage, "save_unknown_faces", lambda: None)
    monkeypatch.setattr(storage, "save_people", lambda: None)
    opened = []

    async def fake_open_door(domophone_id, door_id=0):
        opened.append((domophone_id, door_id))
        return True, "ok"

    async def fake_download(cam_id, start_ts, duration_sec, out_path):
        with open(out_path, "wb") as f:
            f.write(b"MP4DATA")
        return True

    monkeypatch.setattr(proxy, "open_door", fake_open_door)
    monkeypatch.setattr(media, "download_dvr_clip", fake_download)
    auth = {"Authorization": "Bearer test-secret"}

    async def scenario():
        app = _app()
        server = TestServer(app)
        await server.start_server()
        try:
            base = str(server.make_url("/")).rstrip("/")
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    base + "/open_door", headers=auth, data={"door": "dvor"},
                    allow_redirects=False,
                ) as r:
                    assert r.status == 302
                    assert r.headers["Location"].startswith("/archive?msg=")
                async with session.post(
                    base + "/people/hide_face", headers=auth, data={"face_id": "123"},
                    allow_redirects=False,
                ) as r:
                    assert r.status == 302
                    assert r.headers["Location"].startswith("/people?msg=")
                async with session.post(
                    base + "/people/remove_face", headers=auth, data={"face_id": "123"},
                    allow_redirects=False,
                ) as r:
                    assert r.status == 302
                    assert r.headers["Location"].startswith("/people?msg=")
                async with session.post(
                    base + "/dvr_clip", headers=auth,
                    data={"cam": "1", "start": "1000", "duration": "1"},
                ) as r:
                    assert r.status == 200
                    assert await r.read() == b"MP4DATA"

                # POST с cookie требует совпадения Origin/Referer с Host.
                cookie_val = C._make_api_session_cookie()
                cookie = {"Cookie": f"{C.API_COOKIE_NAME}={cookie_val}"}
                origin = f"http://{base.split('://', 1)[1]}"
                async with session.post(
                    base + "/people/hide_face", headers={**cookie, "Origin": "http://evil.local"},
                    data={"face_id": "123"},
                ) as r:
                    assert r.status == 403
                async with session.post(
                    base + "/people/hide_face", headers={**cookie, "Origin": origin},
                    data={"face_id": "123"}, allow_redirects=False,
                ) as r:
                    assert r.status == 302
        finally:
            await server.close()

    asyncio.run(scenario())
    assert ("1063", 0) in opened


def test_legacy_get_allowed_deprecation_and_single_warning(monkeypatch, caplog):
    monkeypatch.setattr(C, "API_TOKEN", "test-secret")
    monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", False)
    monkeypatch.setattr(C, "ALLOW_LEGACY_MUTATING_GET", True)
    monkeypatch.setattr(web_mod, "_legacy_get_warned_routes", set())
    monkeypatch.setattr(S, "people", {"faces": {"123": "Old"}, "keys": {}, "phones": {}})
    monkeypatch.setattr(S, "unknown_faces", {"123": {"face_id": "123"}})
    monkeypatch.setattr(storage, "save_unknown_faces", lambda: None)
    monkeypatch.setattr(storage, "save_people", lambda: None)

    async def fake_open_door(domophone_id, door_id=0):
        return True, "ok"

    async def fake_download(cam_id, start_ts, duration_sec, out_path):
        with open(out_path, "wb") as f:
            f.write(b"MP4DATA")
        return True

    monkeypatch.setattr(proxy, "open_door", fake_open_door)
    monkeypatch.setattr(media, "download_dvr_clip", fake_download)
    auth = {"Authorization": "Bearer test-secret"}

    async def scenario():
        app = _app()
        server = TestServer(app)
        await server.start_server()
        try:
            base = str(server.make_url("/")).rstrip("/")
            async with aiohttp.ClientSession() as session:
                # Без токена мутирующий GET по-прежнему 401.
                async with session.get(base + "/people/hide_face?face_id=123") as r:
                    assert r.status == 401
                async with session.get(base + "/open_door?door=dvor") as r:
                    assert r.status == 401

                with caplog.at_level(logging.WARNING, logger="lanta-proxy"):
                    async with session.get(
                        base + "/people/hide_face?face_id=123", headers=auth,
                        allow_redirects=False,
                    ) as r:
                        assert r.status == 302
                        assert r.headers.get("Deprecation") == "true"
                    async with session.get(
                        base + "/people/hide_face?face_id=123", headers=auth,
                        allow_redirects=False,
                    ) as r:
                        assert r.status == 302
                        assert r.headers.get("Deprecation") == "true"
                    async with session.get(base + "/open_door?door=dvor", headers=auth) as r:
                        assert r.status == 200
                        assert r.headers.get("Deprecation") == "true"
                    async with session.get(
                        base + "/people/remove_face?face_id=123", headers=auth,
                        allow_redirects=False,
                    ) as r:
                        assert r.status == 302
                        assert r.headers.get("Deprecation") == "true"
                    async with session.get(
                        base + "/dvr_clip?cam=1&start=1000&duration=1", headers=auth,
                    ) as r:
                        assert r.status == 200
                        assert r.headers.get("Deprecation") == "true"
                        assert await r.read() == b"MP4DATA"
        finally:
            await server.close()

    asyncio.run(scenario())
    records = [r for r in caplog.records if "Deprecated mutating GET" in r.getMessage()]
    assert len(records) == len(MUTATING_PATHS)
    messages = [r.getMessage() for r in records]
    assert all("?" not in m and "test-secret" not in m and "face_id" not in m for m in messages)
    hide_warnings = [m for m in messages if "/people/hide_face" in m]
    assert len(hide_warnings) == 1


def test_legacy_get_disabled_returns_405_allow_post(monkeypatch):
    monkeypatch.setattr(C, "API_TOKEN", "test-secret")
    monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", False)
    monkeypatch.setattr(C, "ALLOW_LEGACY_MUTATING_GET", False)
    monkeypatch.setattr(web_mod, "_legacy_get_warned_routes", set())
    auth = {"Authorization": "Bearer test-secret"}

    async def scenario():
        app = _app()
        server = TestServer(app)
        await server.start_server()
        try:
            base = str(server.make_url("/")).rstrip("/")
            async with aiohttp.ClientSession() as session:
                for path in (
                    "/open_door?door=dvor",
                    "/people/hide_face?face_id=123",
                    "/people/remove_face?face_id=123",
                    "/dvr_clip?cam=1&start=1000&duration=1",
                ):
                    async with session.get(base + path, headers=auth) as r:
                        assert r.status == 405, path
                        assert r.headers.get("Allow") == "POST", path
                # Без токена авторизация имеет приоритет над 405.
                async with session.get(base + "/people/hide_face?face_id=123") as r:
                    assert r.status == 401
        finally:
            await server.close()

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 2. Fallback storage: WARNING только при переходе
# ---------------------------------------------------------------------------
def test_fallback_storage_does_not_spam_warning(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(C, "STORAGE_MODE", "external")
    missing = tmp_path / "external_archive"
    monkeypatch.setattr(C, "EXTERNAL_STORAGE_PATH", str(missing))
    monkeypatch.setattr(storage, "_archive_fallback_active", None)

    with caplog.at_level(logging.DEBUG, logger="lanta-proxy"):
        for _ in range(4):
            assert storage._archive_base() == "/media/lanta"
    warnings = [
        r for r in caplog.records
        if r.levelno == logging.WARNING and "external storage" in r.getMessage()
    ]
    debugs = [
        r for r in caplog.records
        if r.levelno == logging.DEBUG and "external storage" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert len(debugs) >= 3

    caplog.clear()
    missing.mkdir(parents=True)
    with caplog.at_level(logging.INFO, logger="lanta-proxy"):
        assert storage._archive_base() == str(missing)
        assert storage._archive_base() == str(missing)
    infos = [
        r for r in caplog.records
        if r.levelno == logging.INFO and "external storage" in r.getMessage()
    ]
    assert len(infos) == 1
