import asyncio
import os
import stat
from datetime import datetime, timedelta, timezone
from collections import deque
import types

import pytest

import proxy


MSK = timezone(timedelta(hours=3))


def _ev(uuid_val, date_str, event="3", key="K1", obj="1063"):
    ev = {
        "uuid": uuid_val,
        "date": date_str,
        "event": event,
        "objectId": obj,
        "mechanizmaDescription": "подъезд",
        "detailX": {},
    }
    if event == "3":
        ev["detailX"]["key"] = key
    return ev


def test_redact_url_masks_secrets():
    url = "https://host/archive.m3u8?token=SECRET123&x=1"
    assert proxy.redact_url(url) == "https://host/archive.m3u8?token=[REDACTED]&x=1"
    assert "access_token=[REDACTED]" in proxy.redact_url("https://h/?access_token=abc")
    assert "key=[REDACTED]" in proxy.redact_url("https://h/?key=abc&token=x")
    assert proxy.redact_url("https://h/stream") == "https://h/stream"
    assert proxy.redact_url("") == ""


def test_ffmpeg_env_is_minimal(monkeypatch):
    monkeypatch.setenv("LANTA_TOKEN", "secret-lanta")
    monkeypatch.setenv("MQTT_PASS", "secret-mqtt")
    env = proxy._ffmpeg_env()
    assert set(env.keys()) == {"PATH"}
    assert "LANTA_TOKEN" not in env
    assert "MQTT_PASS" not in env


def test_face_path_traversal_rejected(tmp_path, monkeypatch):
    monkeypatch.setattr(proxy, "FACES_IMG_DIR", str(tmp_path / "faces"))
    monkeypatch.setattr(proxy, "UNKNOWN_IMG_DIR", str(tmp_path / "unknown"))
    for bad in ("../secret", "..", "a/b", "a\\b", "", "x" * 65):
        assert proxy._safe_face_path(str(tmp_path / "faces"), bad) == ""
        assert proxy.local_face_path(bad) == ""
        assert proxy._unknown_img_path(bad) == ""
    good = proxy.local_face_path("320080")
    assert good == os.path.realpath(str(tmp_path / "faces" / "320080.jpg"))


def test_archive_photo_traversal_protection(tmp_path, monkeypatch):
    base = tmp_path / "archive"
    photos = base / "photos" / "2026" / "12" / "25"
    photos.mkdir(parents=True)
    good = photos / "ok.jpg"
    good.write_bytes(b"\xff\xd8\xff\xd9")
    txt = photos / "note.txt"
    txt.write_text("not image")
    outside = base / "secret.jpg"
    outside.write_bytes(b"secret")
    monkeypatch.setattr(proxy, "_archive_base", lambda: str(base))

    def call(path):
        req = types.SimpleNamespace(query={"path": str(path)})
        return asyncio.run(proxy.archive_photo(req))

    assert call(good).status == 200
    assert call(outside).status == 403
    assert call(txt).status == 403
    assert call("/etc/passwd").status == 403


def test_collect_recent_dedup_keeps_old_passages(monkeypatch):
    monkeypatch.setattr(
        proxy, "people",
        {"faces": {}, "keys": {"K1": "Alice"}, "phones": {}},
    )
    # События от новых к старым, интервал 10 минут -> оба прохода должны остаться.
    events = [
        _ev("u2", "2026-12-25 10:10:00"),
        _ev("u1", "2026-12-25 10:00:00"),
    ]
    entries = proxy._collect_recent_from_events(events)
    assert [e["who"] for e in entries] == ["Alice", "Alice"]
    assert len(entries) == 2

    # Интервал 30 секунд -> дубль прохода подавляется.
    events_dup = [
        _ev("u4", "2026-12-25 10:00:30"),
        _ev("u3", "2026-12-25 10:00:00"),
    ]
    entries_dup = proxy._collect_recent_from_events(events_dup)
    assert len(entries_dup) == 1
    assert entries_dup[0]["dt"] == "2026-12-25 10:00:30"


def test_plog_watermark_atomic_0600_and_load(tmp_path, monkeypatch):
    wm_file = tmp_path / "plog_watermark.json"
    monkeypatch.setattr(proxy, "WATERMARK_FILE", str(wm_file))
    monkeypatch.setattr(proxy, "plog_watermark", {"last_uuid": "u2", "last_ts": 1790000000, "day": "2026-12-25"})
    assert proxy.save_plog_watermark() is True
    assert stat.S_IMODE(os.stat(wm_file).st_mode) == 0o600
    data = proxy.load_plog_watermark()
    assert data is True
    assert proxy.plog_watermark == {
        "last_uuid": "u2",
        "last_ts": 1790000000,
        "day": "2026-12-25",
    }
    assert proxy.door_state["last_uuid"] == "u2"


def _install_poll_mocks(monkeypatch, events, watermark=None, initialized=True):
    processed = []

    async def fake_flat():
        return "flat-1"

    async def fake_fetch(flat, day):
        return events

    async def fake_process(all_events, new_events):
        processed.extend(new_events)

    async def fake_publish():
        return None

    monkeypatch.setattr(proxy, "get_flat_id_cached", fake_flat)
    monkeypatch.setattr(proxy, "fetch_plog", fake_fetch)
    monkeypatch.setattr(proxy, "process_events", fake_process)
    monkeypatch.setattr(proxy, "publish_sensor_state", fake_publish)
    monkeypatch.setattr(proxy, "door_state", {"settings": {}, "last_event": None, "events": [], "last_uuid": "", "last_preview_bytes": b"", "last_preview_url": ""})
    monkeypatch.setattr(proxy, "plog_watermark", watermark or {"last_uuid": "", "last_ts": 0, "day": ""})
    monkeypatch.setattr(proxy, "_plog_initialized", initialized)
    monkeypatch.setattr(proxy, "recent_events", deque(maxlen=20))
    if watermark and watermark.get("last_uuid"):
        proxy.door_state["last_uuid"] = watermark["last_uuid"]
    return processed


def test_poll_plog_restart_uses_saved_watermark(tmp_path, monkeypatch):
    wm_file = tmp_path / "plog_watermark.json"
    monkeypatch.setattr(proxy, "WATERMARK_FILE", str(wm_file))
    e1 = _ev("u1", "2026-12-25 10:01:00")
    e2 = _ev("u2", "2026-12-25 10:02:00")
    e3 = _ev("u3", "2026-12-25 10:03:00")
    events = [e3, e2, e1]
    ts2 = proxy._event_epoch(e2)
    processed = _install_poll_mocks(
        monkeypatch,
        events,
        watermark={"last_uuid": "u2", "last_ts": ts2, "day": "2026-12-25"},
    )
    asyncio.run(proxy.poll_plog())
    assert [e["uuid"] for e in processed] == ["u3"]
    assert proxy.plog_watermark["last_uuid"] == "u3"
    assert proxy.plog_watermark["last_ts"] == proxy._event_epoch(e3)
    assert wm_file.exists()


def test_poll_plog_truncated_journal_not_replayed(tmp_path, monkeypatch):
    wm_file = tmp_path / "plog_watermark.json"
    monkeypatch.setattr(proxy, "WATERMARK_FILE", str(wm_file))
    e1 = _ev("u1", "2026-12-25 10:01:00")
    e2 = _ev("u2", "2026-12-25 10:02:00")
    e3 = _ev("u3", "2026-12-25 10:03:00")
    events = [e3, e2, e1]
    ts2 = proxy._event_epoch(e2)
    # last_uuid уже отсутствует в усечённом журнале; берём только новее last_ts.
    processed = _install_poll_mocks(
        monkeypatch,
        events,
        watermark={"last_uuid": "u_removed", "last_ts": ts2, "day": "2026-12-25"},
    )
    asyncio.run(proxy.poll_plog())
    assert [e["uuid"] for e in processed] == ["u3"]
    assert proxy.plog_watermark["last_uuid"] == "u3"


def test_poll_plog_fresh_start_sets_baseline_without_notifications(tmp_path, monkeypatch):
    wm_file = tmp_path / "plog_watermark.json"
    monkeypatch.setattr(proxy, "WATERMARK_FILE", str(wm_file))
    e1 = _ev("u1", "2026-12-25 10:01:00")
    e2 = _ev("u2", "2026-12-25 10:02:00")
    events = [e2, e1]
    processed = _install_poll_mocks(monkeypatch, events, watermark={}, initialized=False)
    monkeypatch.setattr(proxy, "_collect_recent_from_events", lambda evs: [])
    asyncio.run(proxy.poll_plog())
    assert processed == []
    assert proxy.plog_watermark["last_uuid"] == "u2"
    assert proxy.plog_watermark["last_ts"] == proxy._event_epoch(e2)
    assert wm_file.exists()
