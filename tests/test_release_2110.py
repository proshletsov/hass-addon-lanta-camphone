import asyncio
import types

import pytest

import proxy
from lanta_proxy import lanta_api, storage
from lanta_proxy import web as web_mod


# ---------------------------------------------------------------------------
# 1. fetch_plog_days: тело запроса и обработка ответа
# ---------------------------------------------------------------------------
def test_fetch_plog_days_request_body_and_event_filter(monkeypatch):
    calls = []

    async def fake_api_post(path, payload=None):
        calls.append((path, payload))
        return 200, {"data": [{"day": "2026-12-29", "events": "3"}]}

    monkeypatch.setattr(lanta_api, "api_post", fake_api_post)

    res1 = asyncio.run(lanta_api.fetch_plog_days("27863"))
    res2 = asyncio.run(lanta_api.fetch_plog_days(27863, events="3"))
    res3 = asyncio.run(lanta_api.fetch_plog_days("27863", events=3))
    assert res1 == [{"day": "2026-12-29", "events": "3"}]
    assert res2 == res1 and res3 == res1
    assert calls[0] == ("/api/address/plogDays", {"flatId": "27863"})
    assert "events" not in calls[0][1]
    assert calls[1] == ("/api/address/plogDays", {"flatId": "27863", "events": "3"})
    assert calls[2] == ("/api/address/plogDays", {"flatId": "27863", "events": "3"})

    for invalid in ("0", "8", "3,4", "", None):
        res = asyncio.run(lanta_api.fetch_plog_days("27863", events=invalid))
        assert res == res1
        assert calls[-1] == ("/api/address/plogDays", {"flatId": "27863"})
        assert "events" not in calls[-1][1]


def test_fetch_plog_days_empty_flat_id_skips_http(monkeypatch):
    calls = []

    async def fake_api_post(path, payload=None):
        calls.append((path, payload))
        return 200, {"data": [{"day": "2026-12-29"}]}

    monkeypatch.setattr(lanta_api, "api_post", fake_api_post)
    for flat in (None, "", "   "):
        assert asyncio.run(lanta_api.fetch_plog_days(flat)) == []
    assert calls == []


def test_fetch_plog_days_filters_dedups_and_sorts(monkeypatch):
    async def fake_api_post(path, payload=None):
        return 200, {"data": [
            {"day": "2026-12-27", "events": "1"},
            {"day": "2026-12-29", "events": "3", "extra": "keep"},
            {"day": "2026-12-29", "events": "4"},
            {"day": "2026-12-28", "events": "2"},
            {"day": "2026-13-01", "events": "3"},
            {"day": "2026-13-45", "events": "3"},
            {"day": "2026-02-30", "events": "3"},
            {"day": "28-12-2026", "events": "3"},
            {"day": "2026-12-28T10:00:00", "events": "3"},
            {"day": "29.12.2026", "events": "3"},
            {"day": 20261229, "events": "3"},
            {"day": "2026-12-26"},
            "not-a-dict",
            {"events": "3"},
        ]}

    monkeypatch.setattr(lanta_api, "api_post", fake_api_post)
    out = asyncio.run(lanta_api.fetch_plog_days("27863"))
    assert [x["day"] for x in out] == ["2026-12-29", "2026-12-28", "2026-12-27", "2026-12-26"]
    assert out[0] == {"day": "2026-12-29", "events": "3", "extra": "keep"}
    assert len(out) == 4


def test_fetch_plog_days_empty_204_invalid_and_error_return_empty(monkeypatch, caplog):
    responses = [
        (204, {}),
        (204, None),
        (200, None),
        (200, {}),
        (200, "not-json"),
        (200, {"data": None}),
        (200, {"data": []}),
        (200, {"data": {"day": "2026-12-29"}}),
        (200, {"data": "bad"}),
        (200, {"raw": "oops"}),
        (200, {"data": [{"day": "bad"}, {}, {"day": 20261229}, {"events": "3"}, "x", None]}),
        (-1, {}),
        (500, {"data": [{"day": "2026-12-29"}]}),
    ]
    it = iter(responses)

    async def fake_api_post(path, payload=None):
        return next(it)

    monkeypatch.setattr(lanta_api, "api_post", fake_api_post)
    with caplog.at_level("WARNING"):
        for _ in responses:
            assert asyncio.run(lanta_api.fetch_plog_days("27863")) == []
    assert "27863" not in caplog.text

    async def failing_api_post(path, payload=None):
        raise RuntimeError("boom")

    monkeypatch.setattr(lanta_api, "api_post", failing_api_post)
    assert asyncio.run(lanta_api.fetch_plog_days("27863")) == []


# ---------------------------------------------------------------------------
# 2. /archive: необязательный блок дней и фильтра типа события
# ---------------------------------------------------------------------------
def _archive_html(query, monkeypatch, days=None, fail=False):
    calls = []

    async def fake_flat():
        return "27863"

    async def fake_days(flat_id, events=None):
        calls.append((flat_id, events))
        if fail:
            raise RuntimeError("api down")
        return [{"day": d} for d in (days if days is not None else ["2026-12-29", "2026-12-28"])]

    monkeypatch.setattr(lanta_api, "get_flat_id_cached", fake_flat)
    monkeypatch.setattr(lanta_api, "fetch_plog_days", fake_days)
    monkeypatch.setattr(storage, "_load_archive_recent_sync", lambda limit=40: [])
    resp = asyncio.run(web_mod.archive_page(types.SimpleNamespace(query=query)))
    return resp, calls


def test_archive_page_renders_days_and_event_filter(monkeypatch):
    resp, calls = _archive_html({}, monkeypatch)
    assert resp.status == 200
    html = resp.text
    assert calls == [("27863", None)]
    assert "События домофона по дням" in html
    assert '<form method="get" action="/archive"' in html
    assert '<select name="day">' in html
    assert '<option value="2026-12-29">2026-12-29</option>' in html
    assert '<option value="2026-12-28">2026-12-28</option>' in html
    assert '<select name="events">' in html
    for code, label in (
        ("1", "Пропущенный звонок в домофон"),
        ("2", "Звонок в домофон"),
        ("3", "Открывание ключом"),
        ("4", "Открытие из приложения"),
        ("5", "Открывание по лицу"),
        ("6", "Открывание по коду"),
        ("7", "Открытие ворот звонком"),
    ):
        assert f'<option value="{code}">{label}</option>' in html


def test_archive_page_passes_valid_events_and_ignores_invalid_query(monkeypatch):
    resp, calls = _archive_html(
        {"day": "2026-12-29", "events": "3"}, monkeypatch, days=["2026-12-29"]
    )
    html = resp.text
    assert calls == [("27863", "3")]
    assert '<option value="2026-12-29" selected>2026-12-29</option>' in html
    assert '<option value="3" selected>Открывание ключом</option>' in html

    resp2, calls2 = _archive_html(
        {"day": "2026-02-30", "events": "9"}, monkeypatch, days=["2026-12-29"]
    )
    html2 = resp2.text
    assert calls2 == [("27863", None)]
    assert "2026-02-30" not in html2
    assert '<option value="9"' not in html2
    assert '<option value="3" selected>' not in html2


def test_archive_page_ignores_xss_in_query(monkeypatch):
    resp, calls = _archive_html(
        {
            "day": '2026-12-28"><script>alert(1)</script>',
            "events": '3"><img src=x>',
        },
        monkeypatch,
        days=["2026-12-28"],
    )
    html = resp.text
    assert resp.status == 200
    assert calls == [("27863", None)]
    assert "<script>alert(1)</script>" not in html
    assert '<img src=x>' not in html
    assert '"><script>' not in html
    assert 'value="3" selected' not in html
    assert '<option value="2026-12-28">2026-12-28</option>' in html


@pytest.mark.parametrize("bad_day", [
    "2026-13-45",
    "28-12-2026",
    "2026-12-28T10:00:00",
])
def test_archive_page_ignores_invalid_day_query(monkeypatch, bad_day):
    resp, calls = _archive_html(
        {"day": bad_day, "events": "3"}, monkeypatch, days=["2026-12-28"]
    )
    html = resp.text
    assert resp.status == 200
    assert calls == [("27863", "3")]
    assert bad_day not in html
    assert '<option value="2026-12-28" selected>' not in html


def test_archive_page_works_when_days_fail_or_empty(monkeypatch):
    resp_fail, calls_fail = _archive_html({}, monkeypatch, fail=True)
    html_fail = resp_fail.text
    assert calls_fail == [("27863", None)]
    assert resp_fail.status == 200
    assert "LanTa Proxy | DVR-архив" in html_fail
    assert "Последние события из локального архива" in html_fail
    assert "События домофона по дням" not in html_fail

    resp_empty, _ = _archive_html({}, monkeypatch, days=[])
    assert resp_empty.text == html_fail


def test_archive_page_handles_fetch_timeout_and_keeps_feed(monkeypatch):
    async def fake_flat():
        return "27863"

    async def fake_days(flat_id, events=None):
        raise TimeoutError("timeout")

    monkeypatch.setattr(lanta_api, "get_flat_id_cached", fake_flat)
    monkeypatch.setattr(lanta_api, "fetch_plog_days", fake_days)
    monkeypatch.setattr(storage, "_load_archive_recent_sync", lambda limit=40: [{
        "timestamp": "2026-12-29T10:00:00+03:00",
        "event_name": "Тестовое событие",
        "person": "Тест",
        "door": "двор",
        "objectId": "1063",
        "saved_photo_path": "",
    }])
    resp = asyncio.run(web_mod.archive_page(types.SimpleNamespace(query={})))
    html = resp.text
    assert resp.status == 200
    assert "Последние события из локального архива" in html
    assert "Тестовое событие" in html
    assert "События домофона по дням" not in html


def test_proxy_reexports_fetch_plog_days(monkeypatch):
    assert proxy.fetch_plog_days is lanta_api.fetch_plog_days
    seen = {}

    async def fake(flat_id, events=None):
        seen["args"] = (flat_id, events)
        return []

    monkeypatch.setattr(proxy, "fetch_plog_days", fake)
    assert asyncio.run(lanta_api.fetch_plog_days("1")) == []
    assert seen["args"] == ("1", None)
