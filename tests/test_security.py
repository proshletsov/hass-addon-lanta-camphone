import asyncio
import json
import logging
import os
import time
import urllib.parse

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

import lanta_proxy
import proxy
from lanta_proxy import media, mqtt_bridge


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


async def _with_routes(routes, fn, monkeypatch, api_token=""):
    app = web.Application(middlewares=[proxy.security_middleware])
    app.add_routes(routes)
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
    monkeypatch.setattr(proxy, "ALLOW_LEGACY_MUTATING_GET", True)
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
    monkeypatch.setattr(proxy, "ALLOW_LEGACY_MUTATING_GET", True)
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


# ---------------------------------------------------------------------------
# 1. Path traversal
# ---------------------------------------------------------------------------
def test_path_traversal_face_people_and_archive_photo(tmp_path, monkeypatch):
    monkeypatch.setattr(proxy, "ALLOW_LEGACY_MUTATING_GET", True)
    archive = tmp_path / "archive"
    photos = archive / "photos" / "2026" / "12" / "25"
    photos.mkdir(parents=True)
    good_jpg = photos / "ok.jpg"
    good_jpg.write_bytes(b"\xff\xd8\xff\xd9")
    bad_jsonl = photos / "leak.jsonl"
    bad_jsonl.write_text('{"secret": true}\n', encoding="utf-8")
    bad_mp4 = photos / "clip.mp4"
    bad_mp4.write_bytes(b"mp4")
    logs_dir = archive / "logs"
    logs_dir.mkdir(parents=True)
    log_file = logs_dir / "2026-12.jsonl"
    log_file.write_text("line\n", encoding="utf-8")
    outside_jpg = tmp_path / "secret.jpg"
    outside_jpg.write_bytes(b"\xff\xd8\xff\xd9")
    monkeypatch.setattr(proxy, "_archive_base", lambda: str(archive))

    routes = [
        web.get("/face_img/{face_id}", proxy.face_img),
        web.get("/unknown_img/{face_id}", proxy.unknown_img),
        web.get("/people/hide_face", proxy.people_hide_face),
        web.get("/people/remove_face", proxy.people_remove_face),
        web.get("/archive/photo", proxy.archive_photo),
    ]

    async def scenario(session, base):
        bad_urls = [
            "/face_img/..%2Fsecret",
            "/face_img/%2e%2e%2fsecret",
            "/face_img/a%2Fb",
            "/face_img/%2e%2e%5csecret",
            "/unknown_img/..%2Fsecret",
            "/unknown_img/%2e%2e%2fsecret",
            "/unknown_img/a%2Fb",
            "/unknown_img/%2e%2e%5csecret",
        ]
        for url in bad_urls:
            async with session.get(base + url) as r:
                assert r.status in (400, 403), (url, r.status)

        for endpoint in ("/people/hide_face", "/people/remove_face"):
            for fid in ("../secret", "..\\secret", "%2e%2e%2fsecret", "a/b"):
                async with session.get(base + endpoint, params={"face_id": fid}) as r:
                    assert r.status in (400, 403), (endpoint, fid, r.status)

        for path in (bad_jsonl, bad_mp4, log_file, outside_jpg):
            async with session.get(base + "/archive/photo", params={"path": str(path)}) as r:
                assert r.status in (403, 404), (path, r.status)

        # Разрешённое фото .jpg внутри photos/ по-прежнему отдаётся.
        async with session.get(base + "/archive/photo", params={"path": str(good_jpg)}) as r:
            assert r.status == 200
            assert await r.read() == b"\xff\xd8\xff\xd9"

    _run(_with_routes(routes, scenario, monkeypatch, api_token=""))


# ---------------------------------------------------------------------------
# 2. Подписанные cookie и сессии
# ---------------------------------------------------------------------------
def test_cookie_rejects_raw_tampered_and_expired_and_login_redirect(monkeypatch):
    async def scenario(session, base):
        future = int(time.time()) + 3600
        broken_hmac = f"{future}.{'0' * 64}"
        expired = int(time.time()) - 120
        expired_cookie = f"{expired}.{proxy._session_signature(expired)}"
        malformed = "not-a-signed-cookie"

        for bad_value in ("test-secret", broken_hmac, expired_cookie, malformed, f"{future}."):
            async with session.get(
                base + "/people",
                headers={"Cookie": f"{proxy.API_COOKIE_NAME}={bad_value}"},
            ) as r:
                assert r.status == 401, bad_value

        async with session.get(
            base + "/people?token=test-secret&foo=bar",
            allow_redirects=False,
        ) as r:
            assert r.status == 302
            assert r.headers["Location"] == "/people?foo=bar"
            assert "token=" not in r.headers["Location"]
            set_cookie = r.headers["Set-Cookie"]
            assert "lanta_api_session=" in set_cookie
            cookie_value = set_cookie.split("lanta_api_session=", 1)[1].split(";", 1)[0]
            assert cookie_value != "test-secret"
            assert proxy._verify_api_session_cookie(cookie_value)

        async with session.get(
            base + "/people",
            headers={"Cookie": f"{proxy.API_COOKIE_NAME}={cookie_value}"},
        ) as r:
            assert r.status == 200

    _run(_with_app(scenario, monkeypatch))


# ---------------------------------------------------------------------------
# 3. CSRF (Origin/Referer)
# ---------------------------------------------------------------------------
def test_csrf_cookie_post_requires_same_origin_and_api_key_does_not(monkeypatch):
    opened = []

    async def fake_open_door(domophone_id, door_id=0):
        opened.append((domophone_id, door_id))
        return True, "ok"

    monkeypatch.setattr(proxy, "open_door", fake_open_door)
    routes = [
        web.post("/open_door", proxy.open_door_http),
        web.get("/open_door", proxy.open_door_http),
        web.post("/guest_access", proxy.guest_access),
        web.get("/guest_access", proxy.guest_access),
    ]

    async def scenario(session, base):
        async with session.get(base + "/open_door?token=test-secret", allow_redirects=False) as r:
            assert r.status == 302
            set_cookie = r.headers["Set-Cookie"]
            cookie_value = set_cookie.split("lanta_api_session=", 1)[1].split(";", 1)[0]
        cookie = {"Cookie": f"{proxy.API_COOKIE_NAME}={cookie_value}"}

        async with session.post(
            base + "/open_door",
            headers={**cookie, "Origin": "http://evil.local"},
            data={"door": "dvor"},
        ) as r:
            assert r.status == 403
        assert opened == []

        async with session.post(
            base + "/guest_access",
            headers={**cookie, "Origin": "http://evil.local"},
            data={"enable": "true"},
        ) as r:
            assert r.status == 403

        # X-API-Key без Origin проходит middleware и доходит до хендлера.
        async with session.post(
            base + "/open_door",
            headers={"X-API-Key": "test-secret"},
            data={"door": "dvor"},
            allow_redirects=False,
        ) as r:
            assert r.status == 302
            assert r.headers["Location"].startswith("/archive?msg=")
        assert opened == [("1063", 0)]

    _run(_with_routes(routes, scenario, monkeypatch, api_token="test-secret"))


# ---------------------------------------------------------------------------
# 4. Инъекции в proxy_stream и go2rtc.yaml
# ---------------------------------------------------------------------------
def test_proxy_stream_traversal_and_go2rtc_title_injection(monkeypatch):
    monkeypatch.setattr(proxy, "cameras", {
        1: {
            "title": "Вход\r\n  evil_cam: http://evil.local/stream\n#",
            "link_video": "http://127.0.0.1:1/index.m3u8?token=x",
        },
    })
    routes = [
        web.get("/stream/{cam_id}/{path:.+}", proxy.proxy_stream),
        web.get("/go2rtc.yaml", proxy.go2rtc_cfg),
    ]

    async def scenario(session, base):
        bad_stream_paths = [
            "/stream/1/..%2Fsecret.m3u8",
            "/stream/1/%2e%2e%2fsecret.m3u8",
            "/stream/1/sub%2F..%2Fsecret",
            "/stream/1/%2e%2e%2f%2e%2e%2fetc%2fpasswd",
            "/stream/1/%2fetc%2fpasswd",
            "/stream/1/..%5Csecret",
            "/stream/1/index.m3u8%00",
        ]
        for url in bad_stream_paths:
            async with session.get(base + url) as r:
                assert r.status in (400, 403), (url, r.status)

        async with session.get(base + "/go2rtc.yaml") as r:
            assert r.status == 200
            text = await r.text()
        lines = text.splitlines()
        assert len(lines) == 2
        assert lines[0] == "streams:"
        assert lines[1].startswith("  cam_1: http://")
        before_comment = lines[1].split("#", 1)[0]
        assert "evil" not in before_comment.lower()
        assert all(not ln.strip().startswith("evil_cam:") for ln in lines)

    _run(_with_routes(routes, scenario, monkeypatch, api_token=""))


# ---------------------------------------------------------------------------
# 5. MQTT ACL / фильтрация топиков
# ---------------------------------------------------------------------------
def test_mqtt_command_foreign_flat_is_ignored(monkeypatch):
    opened = []

    async def fake_open_door(domophone_id, door_id=0):
        opened.append((domophone_id, door_id))
        return True, "ok"

    monkeypatch.setattr(proxy, "flat_id_cache", "12345")
    monkeypatch.setattr(proxy, "open_door", fake_open_door)

    _run(mqtt_bridge.handle_command("lanta/99999/button/open_door/set", b"PRESS"))
    _run(mqtt_bridge.handle_command("lanta/99999/button/open_dvor/set", b"PRESS"))
    _run(mqtt_bridge.handle_command("lanta/99999/switch/guest_access/set", b"ON"))
    assert opened == []

    _run(mqtt_bridge.handle_command("lanta/12345/button/open_lift/set", b"PRESS"))
    assert opened == [("1061", 0)]


# ---------------------------------------------------------------------------
# 6. Отсутствие утечек секретов в логах и env
# ---------------------------------------------------------------------------
def test_ffmpeg_timeout_logs_do_not_leak_cam_token(monkeypatch, caplog):
    monkeypatch.setattr(proxy, "cameras", {
        1: {
            "title": "Cam",
            "cam_token": "SECRET_CAM_TOKEN",
            "cam_url": "https://cam.example/stream",
            "link_video": "https://cam.example/live/index.m3u8?token=SECRET_CAM_TOKEN",
            "preview_url": "",
        },
    })

    class FakeProc:
        returncode = 0
        pid = 0

        async def communicate(self):
            return b"", b""

    async def fake_exec(*cmd, **kwargs):
        return FakeProc()

    async def timeout_wait_for(awaitable, timeout):
        if hasattr(awaitable, "close"):
            awaitable.close()
        raise asyncio.TimeoutError

    monkeypatch.setattr(media.asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setattr(media.asyncio, "wait_for", timeout_wait_for)

    with caplog.at_level(logging.WARNING):
        ok = _run(media.download_dvr_clip(1, 1000, 15, "/tmp/should-not-exist.mp4"))
        assert ok is False
        data = _run(media.grab_cam_jpeg(proxy.cameras[1]))
        assert data == b""

    assert "SECRET_CAM_TOKEN" not in caplog.text
    assert "[REDACTED]" in caplog.text


def test_ffmpeg_subprocess_env_excludes_secrets(monkeypatch):
    monkeypatch.setenv("LANTA_TOKEN", "secret-lanta")
    monkeypatch.setenv("MQTT_PASS", "secret-mqtt")
    monkeypatch.setenv("API_TOKEN", "secret-api")
    captured = {}

    class FakeProc:
        returncode = 0
        pid = 0

        async def communicate(self):
            return b"\xff\xd8" + b"0" * 2000, b""

    async def fake_exec(*cmd, **kwargs):
        captured["cmd"] = cmd
        captured["env"] = kwargs.get("env")
        return FakeProc()

    monkeypatch.setattr(media.asyncio, "create_subprocess_exec", fake_exec)
    data = _run(media.grab_cam_jpeg({
        "preview_url": "",
        "link_video": "https://cam.example/live/index.m3u8?token=SECRET_CAM_TOKEN",
    }))
    assert data.startswith(b"\xff\xd8")
    env = captured["env"]
    assert env is not None
    assert set(env) == {"PATH"}
    for secret_key in ("LANTA_TOKEN", "MQTT_PASS", "API_TOKEN"):
        assert secret_key not in env


# ---------------------------------------------------------------------------
# 7. Устойчивость к невалидному вводу (нет 500)
# ---------------------------------------------------------------------------
def test_invalid_input_returns_400_not_500(monkeypatch):
    monkeypatch.setattr(proxy, "ALLOW_LEGACY_MUTATING_GET", True)
    monkeypatch.setattr(proxy, "flat_id_cache", "flat-1")
    routes = [
        web.post("/open_door", proxy.open_door_http),
        web.get("/open_door", proxy.open_door_http),
        web.get("/guest_access", proxy.guest_access),
        web.post("/guest_access", proxy.guest_access),
        web.get("/dvr_clip", proxy.dvr_clip),
    ]

    async def scenario(session, base):
        bad_json = [
            (b"{bad", "application/json"),
            (b"[]", "application/json"),
        ]
        for endpoint in ("/open_door", "/guest_access"):
            for body, ctype in bad_json:
                async with session.post(
                    base + endpoint,
                    data=body,
                    headers={"Content-Type": ctype},
                ) as r:
                    assert r.status == 400, (endpoint, body, r.status)

        for query in (
            "cam=abc&start=1",
            "cam=1&start=1&duration=xyz",
            "cam=abc&start=abc&duration=abc",
        ):
            async with session.get(base + "/dvr_clip?" + query) as r:
                assert r.status == 400, (query, r.status)

    _run(_with_routes(routes, scenario, monkeypatch, api_token=""))


# ---------------------------------------------------------------------------
# 8. Очередь MQTT и очистка /tmp
# ---------------------------------------------------------------------------
def test_mqtt_queue_overflow_does_not_block(monkeypatch):
    queue = asyncio.Queue(maxsize=200)
    monkeypatch.setattr(proxy, "MQTT_HOST", "127.0.0.1")
    monkeypatch.setattr(proxy, "mqtt_out", queue)

    async def scenario():
        for i in range(205):
            ok = await asyncio.wait_for(
                mqtt_bridge.mqtt_publish(f"lanta/test/topic/{i}", i),
                timeout=0.5,
            )
            assert ok is True
        assert queue.qsize() == 200
        first_topic, _, _ = queue.get_nowait()
        assert first_topic == "lanta/test/topic/5"
        while not queue.empty():
            queue.get_nowait()

    _run(scenario())


@pytest.mark.parametrize("exc_type", [RuntimeError, asyncio.CancelledError])
def test_temp_file_response_removes_file_on_prepare_error(tmp_path, monkeypatch, exc_type):
    path = tmp_path / "clip.mp4"
    path.write_bytes(b"video-data")

    async def failing_prepare(self, request):
        raise exc_type("prepare failed")

    monkeypatch.setattr(web.FileResponse, "prepare", failing_prepare)
    response = proxy._TempFileResponse(str(path))

    async def scenario():
        raised = False
        try:
            await response.prepare(object())
        except exc_type:
            raised = True
        assert raised

    _run(scenario())
    assert not path.exists()
