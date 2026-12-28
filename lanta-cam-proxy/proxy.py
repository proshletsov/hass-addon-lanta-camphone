"""Lanta Camera Proxy — тонкий оркестратор aiohttp-приложения.

Вся логика разнесена по пакету ``lanta_proxy``:
config, state, storage, lanta_api, media, events, mqtt_bridge, web.
Этот файл сохраняет совместимый реэкспорт ключевых функций/переменных
и прежнюю точку входа ``python3 /proxy.py`` (см. rootfs/.../run).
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
# Реэкспорт функций и констант для тестов и внешних импортов
# ---------------------------------------------------------------------------
from lanta_proxy.config import (  # noqa: E402,F401
    DOOR_ALIAS,
    DOOR_CAM_MAP,
    DOOR_KEYWORDS,
    DOOR_OBJECT_SLUG,
    EVENT_SHORT,
    EVENT_TYPES,
    FACE_ID_RE,
    MSK,
    PHONE_KEYS,
    _add_security_headers,
    _api_token_matches,
    _cookie_api_token,
    _detailx,
    _door_slug,
    _event_epoch,
    _event_sort_key,
    _fmt_dt,
    _header_api_token,
    _is_protected_path,
    _make_api_session_cookie,
    _make_recent_entry,
    _origin_referer_matches_host,
    _parse_int,
    _parse_local_start,
    _request_api_token,
    _safe_face_path,
    _session_signature,
    _slugify,
    _url_without_token,
    _valid_face_id,
    _valid_face_id as valid_face_id,
    _verify_api_session_cookie,
    _who_label,
    esc,
    find_phones,
    log,
    norm_phone,
    parse_dt,
    redact_url,
)
from lanta_proxy.state import (  # noqa: E402,F401
    _on_bg_task_done,
    _spawn_bg_task,
    cleanup_state,
    init_state,
    set_token_status,
    spawn_bg_task,
)
from lanta_proxy.storage import (  # noqa: E402,F401
    _append_jsonl,
    _archive_base,
    _atomic_write_json,
    _cleanup_archive_sync,
    _load_archive_recent_sync,
    _read_file,
    _set_plog_watermark,
    _ts_from_log,
    _unknown_img_path,
    _write_file,
    cleanup_loop,
    load_guest_mode,
    load_people,
    load_plog_watermark,
    load_state,
    load_unknown_faces,
    local_face_path,
    save_event_archive,
    save_guest_mode,
    save_people,
    save_plog_watermark,
    save_state,
    save_unknown_faces,
)
from lanta_proxy.lanta_api import (  # noqa: E402,F401
    LantaResolver,
    _get_flat_id,
    _guest_active,
    _guest_mode,
    _guest_target_matches,
    _verify_guest_access,
    api_post,
    api_sess,
    bg_loop,
    close_sessions,
    extract_cams,
    fetch_plog,
    get_flat_id_cached,
    http_sess,
    intercom_loop,
    open_door,
    poll_intercom,
    refresh_cameras,
    set_guest_access,
    set_intercom,
)
from lanta_proxy.media import (  # noqa: E402,F401
    FFMPEG,
    FFMPEG_BG_SEM,
    _TempFileResponse,
    _cleanup_stale_dvr_temps,
    _ffmpeg_env,
    _kill_process_group,
    _remove_temp_file,
    _terminate_ffmpeg,
    _valid_stream_path,
    download_dvr_clip,
    grab_cam_jpeg,
    grab_dvr_jpeg,
    proxy_preview,
    proxy_stream,
    proxy_ts,
)
from lanta_proxy.events import (  # noqa: E402,F401
    _auto_save_dvr_bg,
    _build_face_index,
    _cleanup_last_seen,
    _collect_keys_from,
    _collect_recent_from_events,
    _companion_archive_bg,
    _event_media_pipeline,
    _face_result_from,
    _face_tier,
    _find_face_candidates,
    _find_face_preview_in_events,
    _indexed_face_candidates,
    _known_nearby,
    _load_event_media,
    _load_recent_from_log_sync,
    _lookup_door_camera,
    _match_door_camera,
    _save_unknown_face_bg,
    collect_keys,
    collect_phones,
    ensure_local_face,
    finalize_event,
    init_recent_events,
    load_faces,
    match_known_face,
    plog_loop,
    poll_plog,
    process_events,
)
from lanta_proxy.mqtt_bridge import (  # noqa: E402,F401
    _flash_off,
    _mqtt_enqueue,
    _mqtt_initial_setup,
    _publish_switch_topic,
    discovery_repeater,
    flash_binary,
    handle_command,
    mqtt_loop,
    mqtt_publish,
    mqtt_publisher,
    mqtt_receiver,
    publish_discovery,
    publish_sensor_state,
    publish_switches,
)
from lanta_proxy.web import (  # noqa: E402,F401
    _archive_form_params,
    _read_input,
    archive_download,
    archive_page,
    archive_photo,
    archive_save,
    auth_chk,
    auth_req,
    auth_tok,
    auth_ui,
    build_routes,
    debug_api,
    door_events,
    dvr_clip,
    event_preview,
    face_img,
    force_ref,
    go2rtc_cfg,
    guest_access,
    health,
    list_cams,
    open_door_http,
    people_add_face,
    people_hide_face,
    people_page,
    people_remove_face,
    people_save,
    security_middleware,
    unknown_img,
)

# ---------------------------------------------------------------------------
# Совместимость: изменения атрибутов proxy.* должны попадать в модули пакета
# (старые тесты и внешние импорты используют monkeypatch.setattr(proxy, ...))
# ---------------------------------------------------------------------------
_DYNAMIC_TARGETS = {}
for _name in (
    "api_ssl", "stream_ssl", "API_HOST", "API_IP", "API_BASE",
    "PHONE_CFG", "TOKEN_CFG", "HOUSE_CFG", "FLAT_CFG", "API_TOKEN",
    "API_COOKIE_NAME", "API_SESSION_TTL", "REFRESH_INT", "PORT", "DATA_DIR",
    "STATE_FILE", "GUEST_MODE_FILE", "WATERMARK_FILE", "MQTT_HOST",
    "MQTT_PORT", "MQTT_USER", "MQTT_PASS", "PLOG_POLL_INTERVAL",
    "DEDUP_WINDOW", "INTERCOM_POLL_INTERVAL", "_options", "ARCHIVE_ENABLED",
    "AUTO_SAVE_DVR_CLIP", "STORAGE_MODE", "EXTERNAL_STORAGE_PATH",
    "ARCHIVE_RETENTION_DAYS", "PEOPLE_FILE", "FACES_IMG_DIR",
    "UNKNOWN_FACES_FILE", "UNKNOWN_IMG_DIR", "PROTECTED_PATH_PREFIXES",
):
    _DYNAMIC_TARGETS[_name] = (_config, _name)

for _name in (
    "cameras", "last_refresh", "door_state", "faces_cache", "flat_id_cache",
    "mqtt_client", "mqtt_out", "last_seen", "last_known_door",
    "last_unknown_door", "token_status", "_plog_initialized", "plog_watermark",
    "_mqtt_subscribed_flat", "_mqtt_switch_cache", "_fast_poll_until",
    "recent_events", "_seen_uuids", "_last_seen_cleanup_at", "people",
    "unknown_faces", "guest_mode", "guest_req_seq", "guest_lock",
    "_bg_tasks", "_flash_tasks",
):
    _DYNAMIC_TARGETS[_name] = (_state, _name)
_DYNAMIC_TARGETS["state"] = (_state, "auth")          # историческое имя state
_DYNAMIC_TARGETS["_guest_lock"] = (_state, "guest_lock")
_DYNAMIC_TARGETS["_api_session"] = (_lanta_api, "_api_session")
_DYNAMIC_TARGETS["_stream_session"] = (_lanta_api, "_stream_session")
_DYNAMIC_TARGETS["_api_resolver"] = (_lanta_api, "_api_resolver")

_SYNC_TARGETS = {}
for _mod, _names in (
    (_config, (
        "redact_url", "_event_epoch", "_event_sort_key", "_safe_face_path",
        "_valid_face_id", "_is_protected_path", "_api_token_matches",
        "_session_signature", "_make_api_session_cookie",
        "_verify_api_session_cookie", "_origin_referer_matches_host",
        "_url_without_token", "_add_security_headers", "_parse_int",
        "_parse_local_start", "norm_phone", "parse_dt", "_detailx", "esc",
        "_slugify", "_door_slug", "_who_label", "_make_recent_entry",
        "_fmt_dt", "find_phones",
    )),
    (_state, (
        "set_token_status", "spawn_bg_task", "_spawn_bg_task",
        "_on_bg_task_done", "init_state", "cleanup_state",
    )),
    (_storage, (
        "_atomic_write_json", "local_face_path", "_unknown_img_path",
        "load_people", "save_people", "load_unknown_faces",
        "save_unknown_faces", "load_plog_watermark", "save_plog_watermark",
        "_set_plog_watermark", "load_guest_mode", "save_guest_mode",
        "save_state", "load_state", "_write_file", "_read_file",
        "_append_jsonl", "_archive_base", "save_event_archive",
        "_load_archive_recent_sync", "_ts_from_log", "_cleanup_archive_sync",
        "cleanup_loop",
    )),
    (_lanta_api, (
        "LantaResolver", "api_sess", "http_sess", "api_post", "_get_flat_id",
        "get_flat_id_cached", "extract_cams", "refresh_cameras", "bg_loop",
        "fetch_plog", "_guest_active", "_guest_mode", "set_intercom",
        "_guest_target_matches", "_verify_guest_access", "set_guest_access",
        "open_door", "poll_intercom", "intercom_loop", "close_sessions",
    )),
    (_media, (
        "_ffmpeg_env", "_kill_process_group", "_terminate_ffmpeg",
        "_valid_stream_path", "proxy_stream", "proxy_preview", "proxy_ts",
        "download_dvr_clip", "grab_cam_jpeg", "grab_dvr_jpeg",
        "_remove_temp_file", "_cleanup_stale_dvr_temps", "_TempFileResponse",
    )),
    (_events, (
        "_find_face_candidates", "_face_tier", "match_known_face",
        "_build_face_index", "_indexed_face_candidates", "_face_result_from",
        "_lookup_door_camera", "_match_door_camera", "ensure_local_face",
        "_find_face_preview_in_events", "load_faces", "_save_unknown_face_bg",
        "_companion_archive_bg", "_collect_keys_from", "collect_keys",
        "collect_phones", "_load_recent_from_log_sync",
        "_collect_recent_from_events", "init_recent_events", "finalize_event",
        "_load_event_media", "_auto_save_dvr_bg", "_event_media_pipeline",
        "_cleanup_last_seen", "_known_nearby", "process_events", "poll_plog",
        "plog_loop",
    )),
    (_mqtt_bridge, (
        "_mqtt_enqueue", "mqtt_publish", "_publish_switch_topic",
        "publish_switches", "publish_sensor_state", "flash_binary",
        "_flash_off", "publish_discovery", "handle_command",
        "mqtt_publisher", "mqtt_receiver", "_mqtt_initial_setup",
        "discovery_repeater", "mqtt_loop",
    )),
    (_web, (
        "security_middleware", "auth_ui", "_read_input", "auth_req",
        "auth_chk", "auth_tok", "debug_api", "list_cams", "go2rtc_cfg",
        "force_ref", "guest_access", "people_page", "people_save",
        "face_img", "unknown_img", "people_add_face", "people_hide_face",
        "people_remove_face", "archive_photo", "archive_page",
        "_archive_form_params", "archive_download", "archive_save",
        "dvr_clip", "open_door_http", "health", "door_events",
        "event_preview", "build_routes",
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
