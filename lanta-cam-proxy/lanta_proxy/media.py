"""Медиа: ffmpeg-процессы, DVR-клипы, MJPEG-кадры, проксирование потоков."""

import asyncio
import glob
import os
import signal
import time

import aiohttp
from aiohttp import web

from . import config as C
from . import lanta_api
from . import state as S
from .config import log

FFMPEG = os.environ.get("FFMPEG_PATH", "ffmpeg")
FFMPEG_BG_SEM = asyncio.Semaphore(3)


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
    return True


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

    s = await lanta_api.http_sess()
    url, base = _build_url()
    status = 200
    ct = "application/vnd.apple.mpegurl"
    body = b""
    async with s.get(url) as r:
        status = r.status
        ct = r.headers.get("Content-Type", "application/vnd.apple.mpegurl")
        if status == 403:
            pass
        else:
            body = await r.read()
    if status == 403:
        await lanta_api.refresh_cameras()
        if cid not in S.cameras:
            return web.Response(status=404, text="Lost after refresh")
        url, base = _build_url()
        async with s.get(url) as r:
            status = r.status
            ct = r.headers.get("Content-Type", "application/vnd.apple.mpegurl")
            body = await r.read()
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
    cmd = [
        FFMPEG, "-hide_banner", "-loglevel", "error",
        "-re", "-fflags", "nobuffer+genpts", "-flags", "low_delay",
        "-i", S.cameras[cid]["link_video"],
        "-c:v", "copy", "-c:a", "aac",
        "-f", "mpegts", "-flush_packets", "1", "-",
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env=_ffmpeg_env(),
        start_new_session=True,
    )
    try:
        while chunk := await proc.stdout.read(32768):
            await resp.write(chunk)
    except Exception:
        pass
    finally:
        await _terminate_ffmpeg(proc)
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
    cmd = [FFMPEG, "-y", "-hide_banner", "-loglevel", "error",
           "-i", m3u8_url, "-c", "copy", "-movflags", "+faststart", out_path]
    proc = None
    async with FFMPEG_BG_SEM:
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
                env=_ffmpeg_env(),
                start_new_session=True,
            )
            await asyncio.wait_for(proc.communicate(), timeout=40)
        except asyncio.TimeoutError:
            log.warning("dvr clip ffmpeg timeout: %s", C.redact_url(m3u8_url))
            await _terminate_ffmpeg(proc)
            return False
        except Exception as e:
            log.warning("dvr clip ffmpeg error: %s", e)
            await _terminate_ffmpeg(proc)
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
                        data = await r.read()
                        if len(data) > 1000:
                            return data
        except Exception as e:
            log.warning("grab_cam_jpeg preview failed (%s): %s", C.redact_url(prev), e)

    link = cam.get("link_video") or ""
    if not link:
        return b""
    cmd = [FFMPEG, "-hide_banner", "-loglevel", "error", "-y",
           "-analyzeduration", "500000", "-probesize", "500000",
           "-i", link, "-frames:v", "1", "-q:v", "3",
           "-f", "image2pipe", "-vcodec", "mjpeg", "-"]
    proc = None
    async with FFMPEG_BG_SEM:
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env=_ffmpeg_env(),
                start_new_session=True,
            )
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=8)
        except asyncio.TimeoutError:
            log.warning("grab_cam_jpeg ffmpeg timeout: %s", C.redact_url(link))
            await _terminate_ffmpeg(proc)
            return b""
        except Exception as e:
            log.warning("grab_cam_jpeg ffmpeg error: %s", e)
            await _terminate_ffmpeg(proc)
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
    cmd = [FFMPEG, "-hide_banner", "-loglevel", "error", "-y",
           "-analyzeduration", "500000", "-probesize", "500000",
           "-i", m3u8_url, "-frames:v", "1", "-q:v", "3",
           "-f", "image2pipe", "-vcodec", "mjpeg", "-"]
    proc = None
    async with FFMPEG_BG_SEM:
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env=_ffmpeg_env(),
                start_new_session=True,
            )
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=8)
        except asyncio.TimeoutError:
            log.warning("grab_dvr_jpeg ffmpeg timeout: %s", C.redact_url(m3u8_url))
            await _terminate_ffmpeg(proc)
            return b""
        except Exception as e:
            log.warning("grab_dvr_jpeg ffmpeg error: %s", e)
            await _terminate_ffmpeg(proc)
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
