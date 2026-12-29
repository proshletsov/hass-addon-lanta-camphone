"""Lanta Camera Proxy — тонкий оркестратор aiohttp-приложения.

Вся логика разнесена по пакету ``lanta_proxy``:
config, state, storage, lanta_api, media, events, mqtt_bridge, web.
Этот файл сохраняет совместимый реэкспорт используемых тестами/внешними
импортами символов и прежнюю точку входа ``python3 /proxy.py``.
"""

import asyncio
import sys
import types

from aiohttp import web

from lanta_proxy import VERSION
from lanta_proxy import config as _config
from lanta_proxy import events as _events
from lanta_proxy import lanta_api as _lanta_api
from lanta_proxy import media as _media
from lanta_proxy import mqtt_bridge as _mqtt_bridge
from lanta_proxy import state as _state
from lanta_proxy import storage as _storage
from lanta_proxy import web as _web

# ---------------------------------------------------------------------------
# Реэкспорт только реально используемых символов (проверено поиском по репо)
# ---------------------------------------------------------------------------
from lanta_proxy.config import (  # noqa: E402,F401
    ALLOW_LEGACY_MUTATING_GET,
    API_COOKIE_NAME,
    API_SESSION_TTL,
    API_TOKEN,
    ARCHIVE_ENABLED,
    FACES_IMG_DIR,
    MQTT_HOST,
    PROTECTED_PATH_PREFIXES,
    UNKNOWN_IMG_DIR,
    WATERMARK_FILE,
    _event_epoch,
    _is_protected_path,
    _safe_face_path,
    _session_signature,
    _verify_api_session_cookie,
    log,
    redact_url,
)
from lanta_proxy.state import (  # noqa: E402,F401
    _plog_initialized,
    cameras,
    door_state,
    flat_id_cache,
    mqtt_out,
    people,
    plog_watermark,
    recent_events,
)
from lanta_proxy.storage import (  # noqa: E402,F401
    _archive_base,
    _unknown_img_path,
    load_plog_watermark,
    local_face_path,
    save_plog_watermark,
)
from lanta_proxy.lanta_api import (  # noqa: E402,F401
    api_post,
    fetch_plog,
    fetch_plog_days,
    get_flat_id_cached,
    open_door,
)
from lanta_proxy.media import (  # noqa: E402,F401
    FFMPEG_BG_SEM,
    _TempFileResponse,
    _ffmpeg_env,
    proxy_stream,
)
from lanta_proxy.events import (  # noqa: E402,F401
    _collect_recent_from_events,
    poll_plog,
    process_events,
)
from lanta_proxy.mqtt_bridge import (  # noqa: E402,F401
    publish_sensor_state,
)
from lanta_proxy.web import (  # noqa: E402,F401
    archive_photo,
    build_routes,
    dvr_clip,
    face_img,
    go2rtc_cfg,
    guest_access,
    list_cams,
    open_door_http,
    people_hide_face,
    people_remove_face,
    security_middleware,
    unknown_img,
)

# ---------------------------------------------------------------------------
# Совместимость: изменения атрибутов proxy.* должны попадать в модули пакета
# (старые тесты и внешние импорты используют monkeypatch.setattr(proxy, ...))
# ---------------------------------------------------------------------------
_DYNAMIC_TARGETS = {}
for _name in (
    "ALLOW_LEGACY_MUTATING_GET", "API_COOKIE_NAME", "API_SESSION_TTL",
    "API_TOKEN", "ARCHIVE_ENABLED", "FACES_IMG_DIR", "MQTT_HOST",
    "PROTECTED_PATH_PREFIXES", "UNKNOWN_IMG_DIR", "WATERMARK_FILE",
):
    _DYNAMIC_TARGETS[_name] = (_config, _name)

for _name in (
    "_plog_initialized", "cameras", "door_state", "flat_id_cache",
    "mqtt_out", "people", "plog_watermark", "recent_events",
):
    _DYNAMIC_TARGETS[_name] = (_state, _name)

_SYNC_TARGETS = {}
for _mod, _names in (
    (_config, (
        "redact_url", "_event_epoch", "_safe_face_path", "_is_protected_path",
        "_session_signature", "_verify_api_session_cookie",
    )),
    (_storage, (
        "_archive_base", "_unknown_img_path", "load_plog_watermark",
        "local_face_path", "save_plog_watermark",
    )),
    (_lanta_api, (
        "api_post", "fetch_plog", "fetch_plog_days", "get_flat_id_cached", "open_door",
    )),
    (_media, (
        "FFMPEG_BG_SEM", "_TempFileResponse", "_ffmpeg_env", "proxy_stream",
    )),
    (_events, (
        "_collect_recent_from_events", "poll_plog", "process_events",
    )),
    (_mqtt_bridge, ("publish_sensor_state",)),
    (_web, (
        "archive_photo", "build_routes", "dvr_clip", "face_img",
        "go2rtc_cfg", "guest_access", "list_cams", "open_door_http",
        "people_hide_face", "people_remove_face", "security_middleware",
        "unknown_img",
    )),
):
    for _fn_name in _names:
        _SYNC_TARGETS[_fn_name] = _mod


# Ключи должны присутствовать в __dict__ proxy, чтобы monkeypatch корректно
# запоминал/восстанавливал исходные значения (см. pytest monkeypatch.setattr).
for _dyn_name, (_dyn_mod, _dyn_attr) in _DYNAMIC_TARGETS.items():
    globals()[_dyn_name] = getattr(_dyn_mod, _dyn_attr)


class _ProxyCompatModule(types.ModuleType):
    def __getattribute__(self, name):
        target = _DYNAMIC_TARGETS.get(name)
        if target is not None:
            mod, attr = target
            return getattr(mod, attr)
        return super().__getattribute__(name)

    def __getattr__(self, name):
        target = _DYNAMIC_TARGETS.get(name)
        if target is not None:
            mod, attr = target
            return getattr(mod, attr)
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    def __setattr__(self, name, value):
        target = _DYNAMIC_TARGETS.get(name)
        if target is not None:
            # Состояние/настройки читаются пакетом напрямую из своих модулей.
            mod, attr = target
            setattr(mod, attr, value)
            return
        owner = _SYNC_TARGETS.get(name)
        if owner is not None:
            setattr(owner, name, value)
        super().__setattr__(name, value)

    def __dir__(self):
        return sorted(set(super().__dir__()) | set(_DYNAMIC_TARGETS))


# Инициализация состояния (люди, неизвестные лица, гостевой режим, watermark,
# токен авторизации) — идемпотентна, повторно вызывается в on_start.
_state.init_state()
sys.modules[__name__].__class__ = _ProxyCompatModule


# ---------------------------------------------------------------------------
# Жизненный цикл приложения и сборка aiohttp.Application
# ---------------------------------------------------------------------------
async def on_start(app):
    _state.init_state()
    _config.ensure_api_token()
    _config.log_security_warnings()
    try:
        await asyncio.to_thread(_media._cleanup_stale_dvr_temps)
    except Exception as e:
        log.warning("stale DVR temp cleanup failed: %s", e)
    app["bg"] = _state.spawn_bg_task(_lanta_api.bg_loop())
    app["plog"] = _state.spawn_bg_task(_events.plog_loop())
    app["intercom"] = _state.spawn_bg_task(_lanta_api.intercom_loop())
    app["mqtt"] = _state.spawn_bg_task(_mqtt_bridge.mqtt_loop())
    app["cleanup"] = _state.spawn_bg_task(_storage.cleanup_loop())
    _state.spawn_bg_task(_lanta_api.get_flat_id_cached())
    _state.spawn_bg_task(_events.init_recent_events())


async def on_stop(app):
    tasks = []
    for name in ("bg", "plog", "intercom", "mqtt", "cleanup"):
        t = app.get(name)
        if t:
            tasks.append(t)
    await _state.cleanup_state(tasks)
    await _lanta_api.close_sessions()


app = web.Application(middlewares=[_web.security_middleware])
app.add_routes(_web.build_routes())
app.on_startup.append(on_start)
app.on_cleanup.append(on_stop)


if __name__ == "__main__":
    _config.log.info("Starting Lanta Camera Proxy v%s on port %d", VERSION, _config.PORT)
    web.run_app(app, host="0.0.0.0", port=_config.PORT)
