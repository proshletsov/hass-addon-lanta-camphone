import asyncio
import time
import urllib.parse

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer

import proxy


def _run(coro):
    return asyncio.run(coro)


async def _with_app(fn, monkeypatch, api_token="test-secret"):
    async def ok_get(request):
        return web.json_response({"ok": True})

    async def ok_post(request):
        return web.json_response({"ok": True})

    app = web.Application(middlewares=[proxy.security_middleware])
    app.add_routes([
        web.get("/people", ok_get),
        web.post("/people/save", ok_post),
        web.get("/dvr_clip", ok_get),
        web.get("/health", ok_get),
        web.get("/go2rtc.yaml", ok_get),
        web.get("/ts/1", ok_get),
        web.get("/stream/1/index.m3u8", ok_get),
        web.get("/preview/1", ok_get),
    ])
    monkeypatch.setattr(proxy, "API_TOKEN", api_token)
    server = TestServer(app)
    await server.start_server()
    try:
        base = str(server.make_url("/")).rstrip("/")
        async with aiohttp.ClientSession() as session:
            await fn(session, base)
    finally:
        await server.close()


def test_dvr_clip_is_protected_and_public_endpoints_open(monkeypatch):
    assert "/dvr_clip" in proxy.PROTECTED_PATH_PREFIXES
    assert proxy._is_protected_path("/dvr_clip")

    async def scenario(session, base):
        for path in ("/health", "/go2rtc.yaml", "/ts/1", "/stream/1/index.m3u8", "/preview/1"):
            async with session.get(base + path) as r:
                assert r.status == 200, path
        async with session.get(base + "/dvr_clip?cam=1&start=1") as r:
            assert r.status == 401
        async with session.get(base + "/dvr_clip?cam=1&start=1", headers={"Authorization": "Bearer test-secret"}) as r:
            assert r.status == 200
        async with session.get(base + "/dvr_clip?cam=1&start=1", headers={"X-API-Key": "test-secret"}) as r:
            assert r.status == 200
        async with session.get(base + "/dvr_clip?cam=1&start=1", headers={"Authorization": "Bearer wrong"}) as r:
            assert r.status == 401

    _run(_with_app(scenario, monkeypatch))


def test_signed_cookie_login_and_origin_checks(monkeypatch):
    async def scenario(session, base):
        host = urllib.parse.urlsplit(base).netloc
        origin = f"http://{host}"

        async with session.get(base + "/people?token=test-secret&msg=Hi", allow_redirects=False) as r:
            assert r.status == 302
            assert r.headers["Location"] == "/people?msg=Hi"
            set_cookie = r.headers["Set-Cookie"]
            assert "lanta_api_session=" in set_cookie
            assert "HttpOnly" in set_cookie
            assert "SameSite=Strict" in set_cookie
            cookie_value = set_cookie.split("lanta_api_session=", 1)[1].split(";", 1)[0]

        assert cookie_value != "test-secret"
        assert "." in cookie_value
        exp_ts = int(cookie_value.split(".", 1)[0])
        assert abs(exp_ts - (int(time.time()) + proxy.API_SESSION_TTL)) < 10
        assert proxy._verify_api_session_cookie(cookie_value)

        cookie = {"Cookie": f"{proxy.API_COOKIE_NAME}={cookie_value}"}
        async with session.get(base + "/people", headers=cookie) as r:
            assert r.status == 200
        async with session.get(base + "/dvr_clip?cam=1&start=1", headers=cookie) as r:
            assert r.status == 200

        # POST с cookie: Origin/Referer обязательны и должны совпадать с Host.
        async with session.post(base + "/people/save", headers={**cookie, "Origin": origin}, data={}) as r:
            assert r.status == 200
        async with session.post(base + "/people/save", headers={**cookie, "Referer": origin + "/people"}, data={}) as r:
            assert r.status == 200
        async with session.post(base + "/people/save", headers={**cookie, "Origin": "http://evil.example"}, data={}) as r:
            assert r.status == 403
        async with session.post(base + "/people/save", headers={**cookie, "Referer": "http://evil.example/people"}, data={}) as r:
            assert r.status == 403
        async with session.post(base + "/people/save", headers=cookie, data={}) as r:
            assert r.status == 403

        # Header-авторизация не требует Origin.
        async with session.post(base + "/people/save", headers={"Authorization": "Bearer test-secret"}, data={}) as r:
            assert r.status == 200

        # Подмена/просрочка/сырой токен в cookie отклоняются.
        async with session.get(base + "/people", headers={"Cookie": f"{proxy.API_COOKIE_NAME}={cookie_value}tampered"}) as r:
            assert r.status == 401
        expired = int(time.time()) - 10
        expired_cookie = f"{expired}.{proxy._session_signature(expired)}"
        async with session.get(base + "/people", headers={"Cookie": f"{proxy.API_COOKIE_NAME}={expired_cookie}"}) as r:
            assert r.status == 401
        async with session.get(base + "/people", headers={"Cookie": f"{proxy.API_COOKIE_NAME}=test-secret"}) as r:
            assert r.status == 401

        # api_token=... также поддерживается для входа.
        async with session.get(base + "/people?api_token=test-secret", allow_redirects=False) as r:
            assert r.status == 302
            assert r.headers["Location"] == "/people"
            assert "lanta_api_session=" in r.headers["Set-Cookie"]

    _run(_with_app(scenario, monkeypatch))
