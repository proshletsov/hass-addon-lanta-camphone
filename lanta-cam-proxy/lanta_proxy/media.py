"""Медиа: ffmpeg-процессы, DVR-клипы, MJPEG-кадры, проксирование потоков."""

import asyncio
import glob
import os
import re
import secrets
import signal
import time
import urllib.parse
from contextlib import asynccontextmanager

import aiohttp
from aiohttp import web

from . import config as C
from . import lanta_api
from . import state as S
from .config import log

FFMPEG = os.environ.get("FFMPEG_PATH", "ffmpeg")
FFMPEG_BG_SEM = asyncio.Semaphore(3)

STREAM_ALLOWED_EXTENSIONS = (
    ".m3u8", ".ts", ".m4s", ".mp4", ".jpg", ".jpeg", ".png",
)
STREAM_MAX_BYTES = int(os.environ.get("STREAM_MAX_BYTES", str(16 * 1024 * 1024)))
STREAM_TIMEOUT = aiohttp.ClientTimeout(total=None, connect=10, sock_read=30)


class _BodyTooLarge(Exception):
    pass


async def _read_limited(response, limit: int) -> bytes:
    cl = (response.headers.get("Content-Length") or "").strip()
    if cl.isdigit() and int(cl) > limit:
        raise _BodyTooLarge()
    chunks = []
    total = 0
    async for chunk in response.content.iter_chunked(65536):
        if not chunk:
            continue
        total += len(chunk)
        if total > limit:
            raise _BodyTooLarge()
        chunks.append(chunk)
    return b"".join(chunks)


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


# ---------------------------------------------------------------------------
# Одноразовый loopback-прокси для входа ffmpeg без cam_token в argv
# ---------------------------------------------------------------------------
@asynccontextmanager
async def _loopback_media_proxy(upstream_url: str):
    parts = urllib.parse.urlsplit(upstream_url)
    if parts.scheme not in ("http", "https") or not parts.netloc or not parts.path:
        raise ValueError("invalid upstream media URL")
    initial_query = parts.query
    secret = secrets.token_urlsafe(24)
    routes = {}

    def _add_route(remote_url: str) -> str:
        rid = secrets.token_urlsafe(12)
        routes[rid] = remote_url
        return rid

    def _inject_initial_query(url: str) -> str:
        if not initial_query:
            return url
        p = urllib.parse.urlsplit(url)
        existing = {
            k.lower()
            for k, _ in urllib.parse.parse_qsl(p.query, keep_blank_values=True)
        }
        extra = [
            (k, v)
            for k, v in urllib.parse.parse_qsl(initial_query, keep_blank_values=True)
            if k.lower() not in existing
        ]
        if not extra:
            return url
        q = urllib.parse.urlencode(
            urllib.parse.parse_qsl(p.query, keep_blank_values=True) + extra
        )
        return urllib.parse.urlunsplit((p.scheme, p.netloc, p.path, q, p.fragment))

    initial_rid = _add_route(upstream_url)
    uri_double_re = re.compile(r'URI="([^"]*)"')
    uri_single_re = re.compile(r"URI='([^']*)'")
    uri_bare_re = re.compile(r"URI=([^,\s\"']+)")

    async def _proxy(request):
        rid = request.match_info.get("rid", "")
        target = routes.get(rid)
        if not target:
            return web.Response(status=404)
        local_root = f"http://{request.host}/{secret}/r/"

        def _local_for(remote_url: str) -> str:
            return local_root + _add_route(remote_url)

        def _rewrite_uri(uri: str) -> str:
            raw = uri.strip()
            if not raw:
                return uri
            if raw.startswith("data:") or raw.startswith("skd:"):
                return uri
            resolved = urllib.parse.urljoin(target, raw)
            p = urllib.parse.urlsplit(resolved)
            if p.scheme not in ("http", "https") or not p.netloc:
                return uri
            resolved = _inject_initial_query(resolved)
            return _local_for(resolved)

        def _rewrite_playlist(text: str) -> str:
            out = []
            for line in text.splitlines():
                stripped = line.strip()
                if not stripped:
                    out.append(line)
                    continue
                if stripped.startswith("#"):
                    new_line = uri_double_re.sub(
                        lambda m: f'URI="{_rewrite_uri(m.group(1))}"', line
                    )
                    new_line = uri_single_re.sub(
                        lambda m: f"URI='{_rewrite_uri(m.group(1))}'", new_line
                    )
                    new_line = uri_bare_re.sub(
                        lambda m: f"URI={_rewrite_uri(m.group(1))}", new_line
                    )
                    out.append(new_line)
                else:
                    out.append(_rewrite_uri(stripped))
            trailing = "\n" if text.endswith("\n") else ""
            return "\n".join(out) + trailing

        hdrs = {}
        rng = request.headers.get("Range")
        if rng:
            hdrs["Range"] = rng
        try:
            s = await lanta_api.media_sess()
            async with s.get(target, headers=hdrs, timeout=STREAM_TIMEOUT) as r:
                ct = (r.headers.get("Content-Type") or "").lower()
                target_path = urllib.parse.urlsplit(target).path.lower()
                if "mpegurl" in ct or target_path.endswith(".m3u8"):
                    body = await _read_limited(r, STREAM_MAX_BYTES)
                    txt = _rewrite_playlist(body.decode("utf-8", "replace"))
                    return web.Response(
                        body=txt.encode("utf-8"),
                        status=r.status,
                        headers={
                            "Content-Type": r.headers.get(
                                "Content-Type", "application/vnd.apple.mpegurl"
                            )
                        },
                    )
                resp_hdrs = {}
                for h in ("Content-Type", "Content-Length", "Content-Range", "Accept-Ranges"):
                    if h in r.headers:
                        resp_hdrs[h] = r.headers[h]
                resp = web.StreamResponse(status=r.status, headers=resp_hdrs)
                await resp.prepare(request)
                async for chunk in r.content.iter_chunked(65536):
                    await resp.write(chunk)
                await resp.write_eof()
                return resp
        except _BodyTooLarge:
            return web.Response(status=413, text="upstream playlist too large")
        except Exception as e:
            log.warning(
                "loopback media proxy upstream error: %s%s",
                type(e).__name__,
                C.tls_error_hint(e),
            )
            return web.Response(status=502, text="upstream error")

    app = web.Application()
    app.router.add_get(f"/{secret}/r/{{rid}}", _proxy)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = None
    try:
        server = getattr(site, "_server", None)
        sockets = getattr(server, "sockets", None) or []
        if sockets:
            port = sockets[0].getsockname()[1]
    finally:
        if not port:
            await runner.cleanup()
            raise RuntimeError("loopback media proxy failed to start")
    local_url = f"http://127.0.0.1:{port}/{secret}/r/{initial_rid}"
    try:
        yield local_url
    finally:
        try:
            await runner.cleanup()
        except Exception:
            pass


@asynccontextmanager
async def _spawn_ffmpeg(upstream_url: str, cmd_builder, **popen_kwargs):
    """Единый запуск ffmpeg: URL с токеном остаётся только внутри прокси."""
    async with _loopback_media_proxy(upstream_url) as local_url:
        cmd = cmd_builder(local_url)
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            env=_ffmpeg_env(),
            start_new_session=True,
            **popen_kwargs,
        )
        try:
            yield proc, cmd
        finally:
            if proc is not None and proc.returncode is None:
                await _terminate_ffmpeg(proc)


# ---------------------------------------------------------------------------
# Проксирование потоков камер
# ---------------------------------------------------------------------------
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
    if not low.endswith(STREAM_ALLOWED_EXTENSIONS):
        return False
    return True


async def _fetch_stream_body(session, url: str):
    """Вернуть (status, content_type, body) с таймаутами и лимитом размера."""
    async with session.get(url, timeout=STREAM_TIMEOUT) as r:
        status = r.status
        ct = r.headers.get("Content-Type", "application/vnd.apple.mpegurl")
        if status == 403:
            return status, ct, b""
        body = await _read_limited(r, STREAM_MAX_BYTES)
        return status, ct, body


async def proxy_stream(request):
    try:
        cid = int(request.match_info["cam_id"])
    except (TypeError, ValueError):
        return web.Response(status=400, text="bad cam id")
    path = request.match_info.get("path", "index.m3u8")
    if not _valid_stream_path(path):
        return web.Response(status=400, text="bad path")
    if cid not in S.cameras:
        return web.Response(status=404, text="Not found")

    def _build_url():
        u_path, _, qs = S.cameras[cid]["link_video"].partition("?")
        base = os.path.dirname(u_path)
        return (f"{base}/{path}?{qs}" if qs else f"{base}/{path}"), base

    try:
        s = await lanta_api.media_sess()
        url, base = _build_url()
        status, ct, body = await _fetch_stream_body(s, url)
        if status == 403:
            await lanta_api.refresh_cameras()
            if cid not in S.cameras:
                return web.Response(status=404, text="Lost after refresh")
            url, base = _build_url()
            status, ct, body = await _fetch_stream_body(s, url)
    except _BodyTooLarge:
        return web.Response(status=413, text="stream body too large")
    except Exception as e:
        log.warning(
            "proxy_stream upstream error: %s: %s%s",
            type(e).__name__,
            C.redact_url(str(e)),
            C.tls_error_hint(e),
        )
        return web.Response(status=502, text="upstream error")
    if "mpegurl" in ct or path.endswith(".m3u8"):
        decoded = body.decode("utf-8", "replace").replace(base, f"/stream/{cid}")
        txt = C.re.sub(r'\?token=[^\s"]+', "", decoded)
        body = txt.encode("utf-8")
    hdrs = {"Content-Type": ct, "Access-Control-Allow-Origin": "*", "Cache-Control": "no-cache"}
    return web.Response(body=body, status=status, headers=hdrs)


async def proxy_preview(request):
    try:
        cid = int(request.match_info["cam_id"])
    except (TypeError, ValueError):
        return web.Response(status=400, text="bad cam id")
    cam = S.cameras.get(cid)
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
    if cid not in S.cameras:
        return web.Response(status=404)
    hdrs = {
        "Content-Type": "video/mp2t",
        "Cache-Control": "no-cache",
        "Access-Control-Allow-Origin": "*",
    }
    resp = web.StreamResponse(status=200, headers=hdrs)
    await resp.prepare(request)
    link = S.cameras[cid]["link_video"]

    def _build_cmd(local_url):
        return [
            FFMPEG, "-hide_banner", "-loglevel", "error",
            "-re", "-fflags", "nobuffer+genpts", "-flags", "low_delay",
            "-i", local_url,
            "-c:v", "copy", "-c:a", "aac",
            "-f", "mpegts", "-flush_packets", "1", "-",
        ]

    try:
        async with _spawn_ffmpeg(
            link, _build_cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        ) as (proc, _cmd):
            try:
                while chunk := await proc.stdout.read(32768):
                    await resp.write(chunk)
            except Exception:
                pass
            finally:
                await _terminate_ffmpeg(proc)
    except Exception as e:
        log.warning("proxy_ts ffmpeg error: %s", C.redact_url(f"{type(e).__name__}: {e}"))
    return resp


# ---------------------------------------------------------------------------
# DVR-архив (Flussonic) — выгрузка MP4-отрезков
# ---------------------------------------------------------------------------
async def download_dvr_clip(cam_id, start_ts: int, duration_sec: int, out_path: str) -> bool:
    """Собирает MP4-клип из облачного DVR. Возвращает True при успехе."""
    cid = int(cam_id)
    cam = S.cameras.get(cid)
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
                    await lanta_api.refresh_cameras()
                    cam = S.cameras.get(cid)
                    if not cam:
                        return False
                    token = cam.get("cam_token") or ""
            except (ValueError, IndexError):
                pass
    base_url = cam.get("cam_url") or ""
    if not base_url or not token:
        return False
    m3u8_url = f"{base_url}/archive-{int(start_ts)}-{int(duration_sec)}.m3u8?token={token}"

    def _build_cmd(local_url):
        return [FFMPEG, "-y", "-hide_banner", "-loglevel", "error",
                "-i", local_url, "-c", "copy", "-movflags", "+faststart", out_path]

    proc = None
    async with FFMPEG_BG_SEM:
        try:
            async with _spawn_ffmpeg(
                m3u8_url, _build_cmd,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            ) as (proc, _cmd):
                await asyncio.wait_for(proc.communicate(), timeout=40)
        except asyncio.TimeoutError:
            log.warning("dvr clip ffmpeg timeout: %s", C.redact_url(m3u8_url))
            return False
        except Exception as e:
            log.warning(
                "dvr clip ffmpeg error: %s",
                C.redact_url(f"{type(e).__name__}: {e}"),
            )
            return False
    if proc is not None and proc.returncode != 0:
        log.warning("dvr clip ffmpeg exit code %s: %s", proc.returncode, C.redact_url(m3u8_url))
        return False
    return os.path.exists(out_path) and os.path.getsize(out_path) > 0


async def grab_cam_jpeg(cam: dict) -> bytes:
    """Живой JPEG-кадр камеры: сначала preview_url, затем кадр из HLS через ffmpeg."""
    prev = cam.get("preview_url") or ""
    if prev:
        try:
            s = await lanta_api.http_sess()
            async with s.get(prev, timeout=aiohttp.ClientTimeout(total=4)) as r:
                if r.status == 200:
                    ct = (r.headers.get("Content-Type") or "").lower()
                    if "image" in ct:
                        data = await _read_limited(r, STREAM_MAX_BYTES)
                        if len(data) > 1000:
                            return data
        except Exception as e:
            log.warning(
                "grab_cam_jpeg preview failed (%s): %s: %s%s",
                C.redact_url(prev),
                type(e).__name__,
                C.redact_url(str(e)),
                C.tls_error_hint(e),
            )

    link = cam.get("link_video") or ""
    if not link:
        return b""

    def _build_cmd(local_url):
        return [FFMPEG, "-hide_banner", "-loglevel", "error", "-y",
                "-analyzeduration", "500000", "-probesize", "500000",
                "-i", local_url, "-frames:v", "1", "-q:v", "3",
                "-f", "image2pipe", "-vcodec", "mjpeg", "-"]

    out = b""
    async with FFMPEG_BG_SEM:
        try:
            async with _spawn_ffmpeg(
                link, _build_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            ) as (proc, _cmd):
                out, _ = await asyncio.wait_for(proc.communicate(), timeout=8)
        except asyncio.TimeoutError:
            log.warning("grab_cam_jpeg ffmpeg timeout: %s", C.redact_url(link))
            return b""
        except Exception as e:
            log.warning(
                "grab_cam_jpeg ffmpeg error: %s",
                C.redact_url(f"{type(e).__name__}: {e}"),
            )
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
                    await lanta_api.refresh_cameras()
                    if cid is not None and cid in S.cameras:
                        cam = S.cameras[cid]
                    token = cam.get("cam_token") or ""
            except (ValueError, IndexError):
                pass
    base_url = cam.get("cam_url") or ""
    if not base_url or not token:
        return b""
    m3u8_url = f"{base_url}/archive-{int(event_ts)}-2.m3u8?token={token}"

    def _build_cmd(local_url):
        return [FFMPEG, "-hide_banner", "-loglevel", "error", "-y",
                "-analyzeduration", "500000", "-probesize", "500000",
                "-i", local_url, "-frames:v", "1", "-q:v", "3",
                "-f", "image2pipe", "-vcodec", "mjpeg", "-"]

    out = b""
    async with FFMPEG_BG_SEM:
        try:
            async with _spawn_ffmpeg(
                m3u8_url, _build_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            ) as (proc, _cmd):
                out, _ = await asyncio.wait_for(proc.communicate(), timeout=8)
        except asyncio.TimeoutError:
            log.warning("grab_dvr_jpeg ffmpeg timeout: %s", C.redact_url(m3u8_url))
            return b""
        except Exception as e:
            log.warning(
                "grab_dvr_jpeg ffmpeg error: %s",
                C.redact_url(f"{type(e).__name__}: {e}"),
            )
            return b""
    if out and len(out) > 1000 and out[:2] == b"\xff\xd8":
        return out
    return b""


# ---------------------------------------------------------------------------
# Временные DVR-файлы и отдача через FileResponse
# ---------------------------------------------------------------------------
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
