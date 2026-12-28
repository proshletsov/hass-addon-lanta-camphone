import asyncio
import json
import logging
import os
import re
import ssl
import stat
import types
import urllib.parse
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

import proxy
from lanta_proxy import config as C
from lanta_proxy import lanta_api, media

ROOT = Path(__file__).resolve().parents[1]
ADDON = ROOT / "lanta-cam-proxy"


# ---------------------------------------------------------------------------
# 1. Автогенерация API-токена и allow_unauthenticated
# ---------------------------------------------------------------------------
def test_ensure_api_token_generates_0600_and_reloads(tmp_path, monkeypatch, caplog):
    token_file = tmp_path / "api_token"
    monkeypatch.setattr(C, "API_TOKEN_FILE", str(token_file))
    monkeypatch.setattr(C, "API_TOKEN", "")
    monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", False)

    with caplog.at_level(logging.INFO):
        tok = C.ensure_api_token()
    assert isinstance(tok, str) and len(tok) >= 32
    assert token_file.read_text(encoding="utf-8") == tok
    assert stat.S_IMODE(os.stat(token_file).st_mode) == 0o600
    assert tok not in caplog.text
    assert str(token_file) in caplog.text

    monkeypatch.setattr(C, "API_TOKEN", "")
    caplog.clear()
    with caplog.at_level(logging.INFO):
        tok2 = C.ensure_api_token()
    assert tok2 == tok
    assert tok not in caplog.text
    assert str(token_file) in caplog.text


def test_allow_unauthenticated_skips_token_and_warns_once(tmp_path, monkeypatch, caplog):
    token_file = tmp_path / "api_token"
    monkeypatch.setattr(C, "API_TOKEN_FILE", str(token_file))
    monkeypatch.setattr(C, "API_TOKEN", "")
    monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", True)
    monkeypatch.setattr(C, "_unauth_warning_logged", False)

    with caplog.at_level(logging.WARNING):
        assert C.ensure_api_token() == ""
        assert C.ensure_api_token() == ""
    assert not token_file.exists()
    warnings = [r for r in caplog.records if "allow_unauthenticated" in r.getMessage()]
    assert len(warnings) == 1


def test_allow_unauthenticated_bypasses_middleware(monkeypatch):
    async def scenario():
        async def ok_get(request):
            return web.json_response({"ok": True})

        app = web.Application(middlewares=[proxy.security_middleware])
        app.router.add_get("/people", ok_get)
        server = TestServer(app)
        await server.start_server()
        try:
            base = str(server.make_url("/")).rstrip("/")
            async with aiohttp.ClientSession() as session:
                monkeypatch.setattr(C, "API_TOKEN", "secret-token")
                monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", False)
                async with session.get(base + "/people") as r:
                    assert r.status == 401
                monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", True)
                async with session.get(base + "/people") as r:
                    assert r.status == 200
        finally:
            await server.close()

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 2. Раздельные TLS-сессии
# ---------------------------------------------------------------------------
def test_tls_sessions_split_and_close(monkeypatch):
    verified = C._make_media_ssl(False)
    insecure = C._make_media_ssl(True)
    assert verified.verify_mode == ssl.CERT_REQUIRED
    assert verified.check_hostname is True
    assert insecure.verify_mode == ssl.CERT_NONE
    assert insecure.check_hostname is False

    async def scenario():
        monkeypatch.setattr(lanta_api, "_api_session", None)
        monkeypatch.setattr(lanta_api, "_stream_session", None)
        monkeypatch.setattr(lanta_api, "_media_session", None)
        monkeypatch.setattr(C, "api_ssl", verified)
        monkeypatch.setattr(C, "stream_ssl", insecure)
        a = await lanta_api.api_sess()
        h = await lanta_api.http_sess()
        m = await lanta_api.media_sess()
        assert len({id(a), id(h), id(m)}) == 3
        assert a.connector._ssl is verified
        assert h.connector._ssl is verified
        assert m.connector._ssl is insecure
        await lanta_api.close_sessions()
        assert a.closed and h.closed and m.closed

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 3. cam_token не попадает в argv ffmpeg
# ---------------------------------------------------------------------------
class _FakeProc:
    def __init__(self, out=b""):
        self.returncode = 0
        self.pid = 0
        self._out = out
        self.stdout = types.SimpleNamespace(read=self._read)

    async def _read(self, n):
        if self._out:
            data, self._out = self._out, b""
            return data
        return b""

    async def communicate(self):
        return self._out, b""


def test_ffmpeg_argv_has_no_cam_token(monkeypatch, tmp_path):
    secret = "SECRET_CAM_TOKEN_291"
    cam = {
        "title": "Cam",
        "cam_token": "a-b-1-9999999999",
        "cam_url": "https://cam.example/stream",
        "link_video": f"https://cam.example/live/index.m3u8?token={secret}",
        "preview_url": "",
    }
    monkeypatch.setattr(proxy, "cameras", {1: cam})
    captured = []
    jpeg = b"\xff\xd8" + b"0" * 2000

    async def fake_exec(*cmd, **kwargs):
        captured.append(cmd)
        return _FakeProc(jpeg)

    class _FakeStreamResponse:
        def __init__(self, status=200, headers=None):
            self.status = status
            self.headers = headers

        async def prepare(self, request):
            return None

        async def write(self, chunk):
            return None

    monkeypatch.setattr(media.asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setattr(media.web, "StreamResponse", _FakeStreamResponse)

    async def scenario():
        await media.download_dvr_clip(
            1, 1000, 15, str(tmp_path / "clip.mp4"),
        )
        await media.grab_cam_jpeg(cam)
        await media.grab_dvr_jpeg(1, cam, 1000)
        await media.proxy_ts(types.SimpleNamespace(match_info={"cam_id": "1"}))

    asyncio.run(scenario())
    assert len(captured) == 4
    for cmd in captured:
        joined = " ".join(str(x) for x in cmd)
        assert secret not in joined
        assert "http://127.0.0.1:" in joined
    # upstream URL с токеном не теряется внутри прокси
    assert secret in cam["link_video"]


def test_loopback_proxy_rewrites_playlists_without_cam_token(monkeypatch):
    seen = []
    secret = "SECRET_FLOW_TOKEN"

    async def upstream_handler(request):
        seen.append((request.path, request.query_string))
        path = request.path
        upstream_host = f"http://{request.host}"
        if path == "/live/master.m3u8":
            body = (
                "#EXTM3U\n"
                f'#EXT-X-KEY:METHOD=AES-128,URI="key.bin?token={secret}"\n'
                f'#EXT-X-MAP:URI="{upstream_host}/live/init.mp4?token={secret}"\n'
                "#EXT-X-STREAM-INF:BANDWIDTH=1000\n"
                f"hi/index.m3u8?token={secret}\n"
                f"{upstream_host}/live/seg.ts?token={secret}\n"
            )
            return web.Response(
                body=body.encode(), content_type="application/vnd.apple.mpegurl"
            )
        if path == "/live/hi/index.m3u8":
            return web.Response(
                body=b"#EXTM3U\nseg2.ts\n",
                content_type="application/vnd.apple.mpegurl",
            )
        if path == "/live/key.bin":
            return web.Response(body=b"KEY")
        if path == "/live/init.mp4":
            return web.Response(body=b"INIT")
        if path.endswith(".ts"):
            return web.Response(body=b"TSDATA", content_type="video/mp2t")
        return web.Response(status=404)

    async def scenario():
        monkeypatch.setattr(lanta_api, "_media_session", None)
        upstream = web.Application()
        upstream.router.add_get("/live/{tail:.*}", upstream_handler)
        server = TestServer(upstream)
        await server.start_server()
        try:
            port = server.port
            upstream_url = f"http://127.0.0.1:{port}/live/master.m3u8?token={secret}"
            async with media._loopback_media_proxy(upstream_url) as local_url:
                assert secret not in local_url
                assert local_url.startswith("http://127.0.0.1:")
                async with aiohttp.ClientSession() as session:
                    async with session.get(local_url) as r:
                        assert r.status == 200
                        master = await r.text()
                    assert "#EXTM3U" in master
                    assert secret not in master
                    assert f":{port}" not in master
                    urls = re.findall(r'http://127\.0\.0\.1:\d+/[^"\'\s]+', master)
                    assert len(urls) == 4
                    fetched = {}
                    for url in urls:
                        async with session.get(url) as r:
                            assert r.status == 200, url
                            fetched[url] = (r.headers.get("Content-Type", ""), await r.read())
                    nested_url = None
                    for _, (ct, data) in fetched.items():
                        if b"#EXTM3U" in data:
                            text = data.decode("utf-8")
                            assert secret not in text
                            m = re.search(r'http://127\.0\.0\.1:\d+/[^"\'\s]+', text)
                            assert m
                            nested_url = m.group(0)
                    assert nested_url is not None
                    async with session.get(nested_url) as r:
                        assert r.status == 200
                        assert await r.read() == b"TSDATA"
            seen_set = set(seen)
            for path in (
                "/live/key.bin", "/live/init.mp4", "/live/hi/index.m3u8",
                "/live/seg.ts", "/live/hi/seg2.ts",
            ):
                assert (path, f"token={secret}") in seen_set, path
        finally:
            await server.close()
            await lanta_api.close_sessions()

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 4. /stream: whitelist расширений, таймауты, лимит размера
# ---------------------------------------------------------------------------
def test_stream_path_whitelist():
    for ok_path in (
        "index.m3u8", "seg.ts", "chunk.m4s", "clip.mp4",
        "frame.jpg", "frame.jpeg", "frame.png", "sub/index.m3u8",
    ):
        assert media._valid_stream_path(ok_path), ok_path
    for bad_path in (
        "", "evil.exe", "file.txt", "noext", "../x.m3u8", "a/b%2e%2e.m3u8",
        "a.m3u8?x=1", "a.m3u8#x", "a\\b.m3u8", "/abs.m3u8", "frame.svg",
    ):
        assert not media._valid_stream_path(bad_path), bad_path

    assert media.STREAM_TIMEOUT.total is None
    assert media.STREAM_TIMEOUT.connect == 10
    assert media.STREAM_TIMEOUT.sock_read == 30


def test_stream_body_limit_and_bad_extension(monkeypatch):
    class _Content:
        def __init__(self, chunks):
            self.chunks = chunks

        async def iter_chunked(self, n):
            for chunk in self.chunks:
                yield chunk

    class _Resp:
        def __init__(self, chunks):
            self.status = 200
            self.headers = {
                "Content-Type": "application/vnd.apple.mpegurl",
                "Content-Length": "999",
            }
            self.content = _Content(chunks)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    async def scenario():
        async def bad_ext():
            req = types.SimpleNamespace(match_info={"cam_id": "1", "path": "evil.exe"})
            resp = await media.proxy_stream(req)
            assert resp.status == 400

        await bad_ext()
        with pytest.raises(media._BodyTooLarge):
            await media._read_limited(_Resp([b"a" * 60, b"b" * 60]), 100)

        monkeypatch.setattr(proxy, "cameras", {
            1: {"link_video": "https://cam.example/live/index.m3u8?token=SECRET"},
        })
        monkeypatch.setattr(media, "STREAM_MAX_BYTES", 100)
        seen_timeout = {}

        class _Session:
            def get(self, url, timeout=None):
                seen_timeout["timeout"] = timeout
                return _Resp([b"x" * 200])

        async def fake_media_sess():
            return _Session()

        monkeypatch.setattr(lanta_api, "media_sess", fake_media_sess)
        req = types.SimpleNamespace(match_info={"cam_id": "1", "path": "index.m3u8"})
        resp = await media.proxy_stream(req)
        assert resp.status == 413
        assert seen_timeout["timeout"] is media.STREAM_TIMEOUT

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 5. Host / public_base_url и переводы
# ---------------------------------------------------------------------------
def test_host_header_validation_units():
    for good in (
        "example.com", "example.com:8199", "192.168.1.106:8199",
        "localhost", "localhost:18199", "[::1]:8199", "[2001:db8::1]",
    ):
        assert C._valid_host_header(good), good
    for bad in (
        "", "evil.example/path", "user@host", "host\r\nX:1", "host?x",
        "host#x", '"host"', "host\\x", "host name", "a..b", "-bad.com",
        "bad-.com", "host:0", "host:99999", "host:abc", "[::1", "[zz::1]",
        "host\t", "host:",
    ):
        assert not C._valid_host_header(bad), bad


def test_go2rtc_and_cameras_host_validation_and_public_base_url(monkeypatch):
    monkeypatch.setattr(proxy, "cameras", {1: {"title": "Cam"}})
    monkeypatch.setattr(C, "PUBLIC_BASE_URL", "")

    good_req = types.SimpleNamespace(headers={"Host": "192.168.1.106:8199"})
    resp = asyncio.run(proxy.go2rtc_cfg(good_req))
    assert resp.status == 200
    assert "http://192.168.1.106:8199/ts/1" in resp.text

    resp = asyncio.run(proxy.list_cams(good_req))
    data = json.loads(resp.text)
    assert data["cameras"][0]["stream"] == "http://192.168.1.106:8199/stream/1/index.m3u8"

    bad_req = types.SimpleNamespace(headers={"Host": "evil.example/path"})
    for handler in (proxy.go2rtc_cfg, proxy.list_cams):
        with pytest.raises(web.HTTPBadRequest) as ex:
            asyncio.run(handler(bad_req))
        assert ex.value.status == 400

    monkeypatch.setattr(C, "PUBLIC_BASE_URL", "https://proxy.example:8443/")
    resp = asyncio.run(proxy.go2rtc_cfg(types.SimpleNamespace(headers={"Host": "bad host"})))
    assert "https://proxy.example:8443/ts/1" in resp.text
    resp = asyncio.run(proxy.list_cams(types.SimpleNamespace(headers={})))
    data = json.loads(resp.text)
    assert data["cameras"][0]["ts"] == "https://proxy.example:8443/ts/1"

    assert C._valid_public_base_url("https://proxy.example:8443")
    assert C._valid_public_base_url("http://192.168.1.106:8199/base")
    for bad in ("ftp://host", "host:8199", "https://user@host", "https://host/?x=1", "https://host/#x", ""):
        assert not C._valid_public_base_url(bad), bad


def test_go2rtc_and_cameras_generated_urls_are_public_without_token(monkeypatch):
    monkeypatch.setattr(C, "PUBLIC_BASE_URL", "")
    monkeypatch.setattr(C, "API_TOKEN", "secret-token-291")
    monkeypatch.setattr(C, "ALLOW_UNAUTHENTICATED", False)
    monkeypatch.setattr(proxy, "cameras", {1: {"title": "Cam"}})

    async def public_handler(request):
        return web.Response(text="ok")

    async def scenario():
        app = web.Application(middlewares=[proxy.security_middleware])
        app.router.add_get("/go2rtc.yaml", proxy.go2rtc_cfg)
        app.router.add_get("/cameras", proxy.list_cams)
        app.router.add_get("/ts/{cam_id}", public_handler)
        app.router.add_get("/stream/{cam_id}/{path:.+}", public_handler)
        app.router.add_get("/preview/{cam_id}", public_handler)
        server = TestServer(app)
        await server.start_server()
        try:
            base = str(server.make_url("/")).rstrip("/")
            async with aiohttp.ClientSession() as session:
                async with session.get(base + "/go2rtc.yaml") as r:
                    assert r.status == 200
                    text = await r.text()
                line = next(
                    ln for ln in text.splitlines() if ln.strip().startswith("cam_1:")
                )
                url = line.split("cam_1:", 1)[1].split("#", 1)[0].strip()
                assert url.startswith(base + "/ts/1")
                async with session.get(url) as r:
                    assert r.status == 200
                async with session.get(base + "/cameras") as r:
                    assert r.status == 200
                    data = await r.json()
                cam = data["cameras"][0]
                for key in ("stream", "ts", "preview"):
                    assert cam[key].startswith(base)
                    async with session.get(cam[key]) as r:
                        assert r.status == 200, (key, r.status)
                async with session.get(base + "/people") as r:
                    assert r.status == 401
        finally:
            await server.close()

    asyncio.run(scenario())


def test_tls_error_hint_logged_without_secrets(monkeypatch, caplog):
    class ClientConnectorCertificateError(Exception):
        pass

    assert "insecure_media_tls" in C.tls_error_hint(ssl.SSLError("cert"))
    assert "insecure_media_tls" in C.tls_error_hint(ClientConnectorCertificateError("cert"))
    assert C.tls_error_hint(ValueError("other")) == ""

    class BadApiSession:
        def post(self, *args, **kwargs):
            raise ssl.SSLError("certificate verify failed")

    async def fake_api_sess():
        return BadApiSession()

    monkeypatch.setattr(lanta_api, "api_sess", fake_api_sess)
    monkeypatch.setattr(lanta_api, "_api_resolver", None)
    with caplog.at_level(logging.ERROR):
        st, data = asyncio.run(lanta_api.api_post("/api/address/plog"))
    assert st == -1 and data == {}
    assert "insecure_media_tls" in caplog.text

    caplog.clear()
    monkeypatch.setattr(proxy, "cameras", {
        1: {"link_video": "https://cam.example/live/index.m3u8?token=SECRET_TOKEN_291"},
    })

    class BadMediaSession:
        def get(self, *args, **kwargs):
            raise ssl.SSLError(
                "certificate verify failed https://cam.example/x?token=SECRET_TOKEN_291"
            )

    async def fake_media_sess():
        return BadMediaSession()

    monkeypatch.setattr(lanta_api, "media_sess", fake_media_sess)
    req = types.SimpleNamespace(match_info={"cam_id": "1", "path": "index.m3u8"})
    with caplog.at_level(logging.WARNING):
        resp = asyncio.run(media.proxy_stream(req))
    assert resp.status == 502
    assert "insecure_media_tls" in caplog.text
    assert "SECRET_TOKEN_291" not in caplog.text


def test_options_schema_and_translations_match():
    cfg = (ADDON / "config.yaml").read_text(encoding="utf-8")
    options_block = cfg.split("options:", 1)[1].split("schema:", 1)[0]
    schema_block = cfg.split("schema:", 1)[1].split("panel_icon:", 1)[0]
    key_re = re.compile(r"^  ([a-z0-9_]+):", re.M)
    opts = set(key_re.findall(options_block))
    schema = set(key_re.findall(schema_block))
    assert opts == schema
    for new_opt in ("allow_unauthenticated", "insecure_media_tls", "public_base_url"):
        assert new_opt in opts
    for lang in ("ru", "en"):
        text = (ADDON / "translations" / f"{lang}.yaml").read_text(encoding="utf-8")
        trans_block = text.split("configuration:", 1)[1]
        trans = set(key_re.findall(trans_block))
        assert trans == opts, lang


def test_run_sh_passes_supervisor_token_via_stdin_and_escapes():
    run_text = (ADDON / "rootfs/etc/services.d/lanta-cam-proxy/run").read_text(encoding="utf-8")
    assert "-K -" in run_text
    assert '-H "Authorization: Bearer $SUPERVISOR_TOKEN"' not in run_text
    assert r"""tr -d '\r\n'""" in run_text
    assert r"""sed 's/\\/\\\\/g; s/"/\\"/g'""" in run_text
