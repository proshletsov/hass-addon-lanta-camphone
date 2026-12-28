import asyncio
import importlib
import json
import os
import stat
from datetime import datetime, timedelta, timezone

import pytest

import lanta_proxy
import proxy


MSK = timezone(timedelta(hours=3))


def test_package_version_and_all_modules_import():
    assert lanta_proxy.VERSION == "2.10.0"
    assert proxy.VERSION == lanta_proxy.VERSION
    modules = [
        "config", "state", "storage", "lanta_api", "media",
        "events", "mqtt_bridge", "web",
    ]
    for name in modules:
        mod = importlib.import_module(f"lanta_proxy.{name}")
        assert mod is not None


def test_proxy_reexports_key_symbols_and_components():
    from lanta_proxy import config as C
    from lanta_proxy import events, lanta_api, media, mqtt_bridge, state, storage, web

    assert proxy.FFMPEG_BG_SEM is media.FFMPEG_BG_SEM
    assert proxy.redact_url is C.redact_url
    assert proxy.archive_photo is web.archive_photo
    assert proxy.security_middleware is web.security_middleware
    assert proxy.get_flat_id_cached is lanta_api.get_flat_id_cached
    assert proxy.process_events is events.process_events
    assert proxy.publish_sensor_state is mqtt_bridge.publish_sensor_state
    assert proxy._archive_base is storage._archive_base
    assert proxy.door_state is state.door_state
    assert proxy.cameras is state.cameras or proxy.cameras == state.cameras
    assert proxy.people is state.people
    assert proxy.API_TOKEN == C.API_TOKEN
    assert proxy.WATERMARK_FILE == C.WATERMARK_FILE
    assert isinstance(state._bg_tasks, set)
    assert isinstance(state._flash_tasks, dict)
    assert hasattr(state, "guest_lock")

    # Ключевые компоненты на своих местах
    assert hasattr(C, "_make_api_session_cookie")
    assert hasattr(C, "_verify_api_session_cookie")
    assert hasattr(storage, "_atomic_write_json")
    assert hasattr(storage, "save_event_archive")
    assert hasattr(lanta_api, "LantaResolver")
    assert hasattr(lanta_api, "fetch_plog")
    assert hasattr(lanta_api, "set_guest_access")
    assert hasattr(media, "_kill_process_group")
    assert hasattr(media, "_TempFileResponse")
    assert hasattr(media, "proxy_stream")
    assert hasattr(events, "_build_face_index")
    assert hasattr(events, "poll_plog")
    assert hasattr(events, "finalize_event")
    assert hasattr(mqtt_bridge, "publish_discovery")
    assert hasattr(mqtt_bridge, "flash_binary")
    assert hasattr(mqtt_bridge, "handle_command")
    assert hasattr(web, "build_routes")
    assert hasattr(web, "people_add_face")


def test_proxy_app_has_all_routes():
    routes = {(r.method, r.path) for r in proxy.build_routes()}
    expected = {
        ("GET", "/"),
        ("GET", "/health"),
        ("GET", "/cameras"),
        ("GET", "/go2rtc.yaml"),
        ("GET", "/auth"),
        ("POST", "/auth/req"),
        ("POST", "/auth/chk"),
        ("POST", "/auth/tok"),
        ("GET", "/debug_api"),
        ("POST", "/refresh"),
        ("GET", "/guest_access"),
        ("POST", "/guest_access"),
        ("GET", "/preview/{cam_id}"),
        ("GET", "/ts/{cam_id}"),
        ("GET", "/stream/{cam_id}/{path:.+}"),
        ("GET", "/people"),
        ("POST", "/people/save"),
        ("GET", "/face_img/{face_id}"),
        ("GET", "/unknown_img/{face_id}"),
        ("POST", "/people/add_face"),
        ("GET", "/people/hide_face"),
        ("GET", "/people/remove_face"),
        ("GET", "/archive"),
        ("GET", "/archive/photo"),
        ("POST", "/archive/download"),
        ("POST", "/archive/save"),
        ("GET", "/dvr_clip"),
        ("GET", "/open_door"),
        ("POST", "/open_door"),
        ("GET", "/door_events"),
        ("GET", "/event_preview"),
    }
    assert expected <= routes
    app_paths = {r.resource.canonical for r in proxy.app.router.routes()}
    assert "/health" in app_paths and "/dvr_clip" in app_paths


def test_storage_atomic_write_json_0600(tmp_path):
    from lanta_proxy import storage

    path = tmp_path / "sub" / "state.json"
    storage._atomic_write_json(str(path), {"ok": True, "ru": "тест"})
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    assert json.loads(path.read_text(encoding="utf-8")) == {"ok": True, "ru": "тест"}
    assert not list(path.parent.glob("*.tmp"))


def test_storage_save_event_archive(tmp_path, monkeypatch):
    from lanta_proxy import storage

    base = tmp_path / "archive"
    monkeypatch.setattr(proxy, "ARCHIVE_ENABLED", True)
    monkeypatch.setattr(proxy, "_archive_base", lambda: str(base))
    dt = datetime(2026, 12, 25, 12, 30, 0, tzinfo=MSK)
    saved = asyncio.run(storage.save_event_archive(
        dt, "abcdef123456", "3", "Открытие ключом", "Подъезд [двор]", "1063",
        3986, "Alice", True, "KEY1", b"\xff\xd8\xff\xd9",
    ))
    assert saved and os.path.isfile(saved)
    assert "photos/2026/12/25" in saved
    log_file = base / "logs" / "2026-12.jsonl"
    assert log_file.is_file()
    rec = json.loads(log_file.read_text(encoding="utf-8").strip().splitlines()[0])
    assert rec["uuid"] == "abcdef123456"
    assert rec["person"] == "Alice"
    assert rec["saved_photo_path"] == saved


def test_state_spawn_and_cleanup_tasks():
    from lanta_proxy import state

    async def scenario():
        started = asyncio.Event()

        async def sleeper():
            started.set()
            await asyncio.sleep(60)

        t = state.spawn_bg_task(sleeper())
        await started.wait()
        assert t in state._bg_tasks
        await state.cleanup_state()
        assert t.done()
        assert not state._bg_tasks
        assert not state._flash_tasks

    asyncio.run(scenario())


def test_mqtt_discovery_payloads(monkeypatch):
    from lanta_proxy import mqtt_bridge

    class FakeClient:
        def __init__(self):
            self.messages = []

        async def publish(self, topic, payload, qos=0, retain=False):
            self.messages.append((topic, payload, qos, retain))

    client = FakeClient()
    asyncio.run(mqtt_bridge.publish_discovery(client, "flat-42"))
    assert len(client.messages) == 15
    by_topic = {t: json.loads(p) for t, p, qos, retain in client.messages}
    assert all(qos == 1 and retain for _, _, qos, retain in client.messages)
    base = "homeassistant/sensor/lanta_intercom_flat-42/last_event/config"
    assert by_topic[base]["unique_id"] == "lanta_intercom_flat-42_last_event"
    assert by_topic[base]["state_topic"] == "lanta/flat-42/sensor/last_event/state"
    assert by_topic[base]["device"]["model"] == "Domophone Proxy v2.10.0"
    sw3 = by_topic["homeassistant/switch/lanta_intercom_flat-42/guest_access_3h/config"]
    assert sw3["object_id"] == "domofon_lanta_gostevoi_dostup_3_chasa"
    assert sw3["command_topic"] == "lanta/flat-42/switch/guest_access_3h/set"


def test_events_face_index_and_result(monkeypatch):
    from lanta_proxy import events

    monkeypatch.setattr(proxy, "people", {"faces": {"F1": "Alice"}, "keys": {}, "phones": {}})
    face_ev = {
        "uuid": "f1", "date": "2026-12-25 10:00:00", "event": "5",
        "objectId": "1063", "preview": "/preview/f1.jpg",
        "detailX": {"faceId": "F1", "flags": ["liked"]},
    }
    code_ev = {
        "uuid": "c1", "date": "2026-12-25 10:00:20", "event": "6",
        "objectId": "1063", "detailX": {"code": "1234"},
    }
    idx = events._build_face_index([face_ev, code_ev])
    ts = datetime.strptime(code_ev["date"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=MSK).timestamp()
    best, fid, name, preview = events._face_result_from(idx, code_ev, ts)
    assert best is face_ev
    assert fid == "F1"
    assert name == "Alice"
    assert preview == "/preview/f1.jpg"


def test_lanta_api_open_door_uses_api_post(monkeypatch):
    from lanta_proxy import lanta_api

    calls = []

    async def fake_api_post(path, payload=None):
        calls.append((path, payload))
        return 200, {}

    monkeypatch.setattr(proxy, "api_post", fake_api_post)
    ok, msg = asyncio.run(lanta_api.open_door("1063", 0))
    assert (ok, msg) == (True, "ok")
    assert calls == [("/api/address/openDoor", {"domophoneId": "1063", "doorId": 0})]
