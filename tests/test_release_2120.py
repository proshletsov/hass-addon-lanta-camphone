import asyncio
import logging
import re
from pathlib import Path

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer

import proxy
from lanta_proxy import config as C
from lanta_proxy import media, state as S, storage
from lanta_proxy import web as web_mod

ROOT = Path(__file__).resolve().parents[1]
ADDON = ROOT / "lanta-cam-proxy"
MUTATING_GET_PATHS = (
    "/open_door?door=dvor",
    "/people/hide_face?face_id=123",
    "/people/remove_face?face_id=123",
    "/dvr_clip?cam=1&start=1000&duration=1",
)


def _app():
    app = web.Application(middlewares=[proxy.security_middleware])
    app.add_routes(proxy.build_routes())
    return app


def test_default_allow_legacy_mutating_get_is_false():
    cfg = (ADDON / "config.yaml").read_text(encoding="utf-8")
    options_block = cfg.split("options:", 1)[1].split("schema:", 1)[0]
    schema_block = cfg.split("schema:", 1)[1].split("panel_icon:", 1)[0]
    assert re.search(r"^\s*allow_legacy_mutating_get:\s*false\s*$", options_block, re.M)
    assert re.search(r"^\s*allow_legacy_mutating_get:\s*bool\s*$", schema_block, re.M)
    key_re = re.compile(r"^  [a-zA-Z_][a-zA-Z0-9_]*:", re.M)
    assert len(key_re.findall(options_block)) == 21
    assert len(key_re.findall(schema_block)) == 21

    cfg_py = (ADDON / "lanta_proxy" / "config.py").read_text(encoding="utf-8")
    assert '_options.get("allow_legacy_mutating_get", False), False' in cfg_py
    assert C.ALLOW_LEGACY_MUTATING_GET is False


def test_default_get_returns_405_with_token_and_401_without(monkeypatch):
    monkeypatch.setattr(C, "API_TOKEN", "test-secret")
    monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", False)
    monkeypatch.setattr(web_mod, "_legacy_get_warned_routes", set())
    assert C.ALLOW_LEGACY_MUTATING_GET is False
    auth = {"Authorization": "Bearer test-secret"}

    async def scenario():
        app = _app()
        server = TestServer(app)
        await server.start_server()
        try:
            base = str(server.make_url("/")).rstrip("/")
            async with aiohttp.ClientSession() as session:
                for path in MUTATING_GET_PATHS:
                    async with session.get(base + path) as r:
                        assert r.status == 401, path
                    async with session.get(base + path, headers=auth) as r:
                        assert r.status == 405, path
                        assert r.headers.get("Allow") == "POST", path
        finally:
            await server.close()

    asyncio.run(scenario())


def test_post_mutating_routes_work_with_auth(monkeypatch):
    monkeypatch.setattr(C, "API_TOKEN", "test-secret")
    monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", False)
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
        finally:
            await server.close()

    asyncio.run(scenario())
    assert ("1063", 0) in opened


def test_explicit_legacy_true_keeps_deprecation(monkeypatch, caplog):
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
                with caplog.at_level(logging.WARNING, logger="lanta-proxy"):
                    async with session.get(
                        base + "/people/hide_face?face_id=123", headers=auth,
                        allow_redirects=False,
                    ) as r:
                        assert r.status == 302
                        assert r.headers.get("Deprecation") == "true"
                    async with session.get(
                        base + "/people/remove_face?face_id=123", headers=auth,
                        allow_redirects=False,
                    ) as r:
                        assert r.status == 302
                        assert r.headers.get("Deprecation") == "true"
                    async with session.get(base + "/open_door?door=dvor", headers=auth) as r:
                        assert r.status == 200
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
    assert len(records) == 4
    messages = [r.getMessage() for r in records]
    assert all("?" not in m and "test-secret" not in m for m in messages)
