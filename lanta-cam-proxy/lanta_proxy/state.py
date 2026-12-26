"""Единое состояние приложения, фоновые задачи и блокировки."""

import asyncio
import os
from collections import deque

from . import config as C
from .config import log


# ---------------------------------------------------------------------------
# Состояние домофона / камер / MQTT
# ---------------------------------------------------------------------------
cameras = {}
last_refresh = 0

door_state = {
    "settings": {},
    "last_event": None,
    "events": [],
    "last_uuid": "",
    "last_preview_bytes": b"",
    "last_preview_url": "",
}
faces_cache = {}          # faceId -> image url
flat_id_cache = ""
mqtt_client = None
mqtt_out = asyncio.Queue(maxsize=200)
last_seen = {}            # person -> {"ts": epoch, "objectId": str}
last_known_door = {}      # objectId -> timestamp последнего прохода СВОЕГО (is_known=True)
last_unknown_door = {}    # objectId -> timestamp последнего НЕИЗВЕСТНОГО лица на этой двери
token_status = {"valid": None, "reason": ""}
_plog_initialized = False
plog_watermark = {"last_uuid": "", "last_ts": 0, "day": ""}
_mqtt_subscribed_flat = ""
_mqtt_switch_cache = {}
_fast_poll_until = 0.0          # до этого момента plog опрашивается в быстром режиме (звонок)
recent_events = deque(maxlen=20)   # компактная история: [{dt, ev, code, who, door}]
_seen_uuids = deque(maxlen=100)    # защита от повторного добавления одного uuid
_last_seen_cleanup_at = 0.0

# Люди / неизвестные лица
people = {"faces": {}, "keys": {}, "phones": {}}
unknown_faces = {}   # faceId -> {face_id, uuid, date, door, img}

# Гостевой доступ
guest_mode = {"mode": None, "until": ""}
guest_req_seq = 0
guest_lock = asyncio.Lock()

# Токен авторизации LanTa (историческое имя переменной proxy.state)
auth = {"token": "", "device_token": "", "phone": ""}

# Фоновые задачи (догрузка медиа и т.п.) — держим ссылки, чтобы избежать GC
_bg_tasks: set = set()
_flash_tasks = {}

_initialized = False


def set_token_status(valid: bool, reason: str = ""):
    if token_status.get("valid") != valid or token_status.get("reason") != reason:
        token_status["valid"] = valid
        token_status["reason"] = reason


def _on_bg_task_done(task):
    _bg_tasks.discard(task)
    if task.cancelled():
        return
    try:
        exc = task.exception()
    except asyncio.CancelledError:
        return
    if exc is not None:
        log.error(
            "background task %s failed: %s",
            task.get_name(),
            exc,
            exc_info=(type(exc), exc, exc.__traceback__),
        )


def spawn_bg_task(coro) -> asyncio.Task:
    t = asyncio.create_task(coro)
    _bg_tasks.add(t)
    t.add_done_callback(_on_bg_task_done)
    return t


# Историческое имя для обратной совместимости
_spawn_bg_task = spawn_bg_task


def init_state():
    """Идемпотентная инициализация состояния при старте/импорте."""
    global _initialized, _plog_initialized
    if _initialized:
        return
    os.makedirs(C.FACES_IMG_DIR, exist_ok=True)
    os.makedirs(C.UNKNOWN_IMG_DIR, exist_ok=True)
    # Локальный импорт, чтобы не было цикла state <-> storage
    from . import storage
    storage.load_people()
    storage.load_unknown_faces()
    storage.load_guest_mode()
    auth_loaded = storage.load_state()
    if isinstance(auth_loaded, dict):
        # сохраняем identity словаря, чтобы внешние ссылки на state.auth оставались валидными
        auth.clear()
        auth.update(auth_loaded)
    _plog_initialized = storage.load_plog_watermark()
    _initialized = True


async def cleanup_state(extra_tasks=()):
    """Отменяет фоновые задачи и очищает трекеры при остановке."""
    tasks = []
    seen = set()
    for t in list(extra_tasks) + list(_bg_tasks) + list(_flash_tasks.values()):
        if t and id(t) not in seen:
            seen.add(id(t))
            tasks.append(t)
    for t in tasks:
        if not t.done():
            t.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    _bg_tasks.clear()
    _flash_tasks.clear()
