"""MQTT-мост: очередь публикаций, Home Assistant Auto-Discovery, команды."""

import asyncio
import json
import time

import aiomqtt

from . import VERSION
from . import config as C
from . import lanta_api
from . import state as S
from .config import log


def _mqtt_enqueue(item) -> bool:
    q = S.mqtt_out
    if q.full():
        dropped = None
        try:
            dropped = q.get_nowait()
        except asyncio.QueueEmpty:
            pass
        if dropped is not None:
            log.warning(
                "mqtt_out queue full (maxsize=%s), dropping oldest message for %s",
                q.maxsize,
                dropped[0],
            )
    try:
        q.put_nowait(item)
        return True
    except asyncio.QueueFull:
        log.warning("mqtt_out queue full, dropping message for %s", item[0])
        return False


async def mqtt_publish(topic: str, payload, retain=False) -> bool:
    if not C.MQTT_HOST:
        return False
    return _mqtt_enqueue((topic, payload, retain))


async def _publish_switch_topic(topic: str, payload: str):
    if S._mqtt_switch_cache.get(topic) == payload:
        return
    queued = await mqtt_publish(topic, payload, retain=True)
    if queued:
        S._mqtt_switch_cache[topic] = payload


async def publish_switches():
    if not C.MQTT_HOST:
        return
    flat = S.flat_id_cache
    if not flat:
        return
    root = f"lanta/{flat}"
    s = S.door_state.get("settings") or {}
    mode = lanta_api._guest_mode(s)
    auto = str(s.get("autoOpen") or "")
    dt = C.parse_dt(auto)
    attrs = json.dumps({"auto_open": auto, "auto_open_until": dt.isoformat() if dt else ""}, ensure_ascii=False)
    tok_ok = S.token_status.get("valid") is not False and bool(S.auth.get("token"))
    values = (
        (f"{root}/switch/guest_access/state", "ON" if mode == "1h" else "OFF"),
        (f"{root}/switch/guest_access/attributes", attrs),
        (f"{root}/switch/guest_access_3h/state", "ON" if mode == "3h" else "OFF"),
        (f"{root}/switch/guest_access_3h/attributes", attrs),
        (f"{root}/switch/cms/state", "ON" if s.get("CMS") == "t" else "OFF"),
        (f"{root}/switch/voip/state", "ON" if s.get("VoIP") == "t" else "OFF"),
        (f"{root}/switch/allow_door_code/state", "ON" if s.get("allowDoorCode") == "t" else "OFF"),
        (f"{root}/switch/white_rabbit/state", "OFF" if str(s.get("whiteRabbit") or "0") == "0" else "ON"),
        (f"{root}/binary_sensor/token/state", "OFF" if tok_ok else "ON"),
    )
    for topic, payload in values:
        await _publish_switch_topic(topic, payload)


async def publish_sensor_state():
    """Публикует состояние и атрибуты сенсора последнего события (включая recent_events)."""
    if not C.MQTT_HOST:
        return
    flat = S.flat_id_cache or await lanta_api.get_flat_id_cached()
    if not flat:
        return
    root = f"lanta/{flat}"
    ev = S.door_state.get("last_event")
    attrs = dict(ev) if ev else {}
    attrs["recent_events"] = list(S.recent_events)
    state_val = ev.get("event_type") if ev else (S.recent_events[0]["ev"] if S.recent_events else "")
    await mqtt_publish(f"{root}/sensor/last_event/state", state_val, retain=True)
    await mqtt_publish(f"{root}/sensor/last_event/attributes", json.dumps(attrs, ensure_ascii=False), retain=True)


async def flash_binary(topic: str, seconds=15):
    old = S._flash_tasks.get(topic)
    if old and not old.done():
        old.cancel()
    await mqtt_publish(topic, "ON", retain=True)
    t = asyncio.create_task(_flash_off(topic, seconds))
    S._flash_tasks[topic] = t

    def _cleanup_flash(done_task, top=topic):
        if S._flash_tasks.get(top) is done_task:
            S._flash_tasks.pop(top, None)

    t.add_done_callback(_cleanup_flash)


async def _flash_off(topic: str, seconds: int):
    await asyncio.sleep(seconds)
    await mqtt_publish(topic, "OFF", retain=True)


# ---------------------------------------------------------------------------
# MQTT Auto-Discovery
# ---------------------------------------------------------------------------
async def publish_discovery(client, flat: str):
    root = f"lanta/{flat}"
    uid = f"lanta_intercom_{flat}"
    dev = {
        "identifiers": [uid],
        "name": "Домофон LanTa",
        "manufacturer": "LanTa (SmartYard)",
        "model": f"Domophone Proxy v{VERSION}",
    }

    def sw(name, entity, icon):
        return {
            "name": name,
            "unique_id": f"{uid}_{entity}",
            "device": dev,
            "command_topic": f"{root}/switch/{entity}/set",
            "state_topic": f"{root}/switch/{entity}/state",
            "payload_on": "ON", "payload_off": "OFF",
            "state_on": "ON", "state_off": "OFF",
            "icon": icon,
        }

    def bin_(name, entity, devclass, icon=None):
        c = {
            "name": name,
            "unique_id": f"{uid}_{entity}",
            "device": dev,
            "state_topic": f"{root}/binary_sensor/{entity}/state",
            "payload_on": "ON", "payload_off": "OFF",
            "device_class": devclass,
        }
        if icon:
            c["icon"] = icon
        return c

    def btn(name, object_id, entity, icon):
        return {
            "name": name,
            "object_id": object_id,
            "unique_id": f"{uid}_{entity}",
            "device": dev,
            "command_topic": f"{root}/button/{entity}/set",
            "payload_press": "PRESS",
            "icon": icon,
        }

    configs = {
        f"homeassistant/switch/{uid}/guest_access/config": sw("Гостевой доступ (1 час)", "guest_access", "mdi:account-clock-outline"),
        f"homeassistant/switch/{uid}/guest_access_3h/config": sw("Гостевой доступ (3 часа)", "guest_access_3h", "mdi:account-clock-outline"),
        f"homeassistant/switch/{uid}/cms/config": sw("Трубка в квартире (КМС)", "cms", "mdi:phone-classic"),
        f"homeassistant/switch/{uid}/voip/config": sw("Видеозвонки в приложение", "voip", "mdi:video"),
        f"homeassistant/switch/{uid}/allow_door_code/config": sw("Вход по коду", "allow_door_code", "mdi:numeric"),
        f"homeassistant/switch/{uid}/white_rabbit/config": sw("Белый кролик — автооткрытие калитки", "white_rabbit", "mdi:rabbit"),
        f"homeassistant/button/{uid}/open_dvor/config": btn("Открыть: Двор", "domofon_lanta_otkryt_dvor", "open_dvor", "mdi:gate-open"),
        f"homeassistant/button/{uid}/open_lestnitsa/config": btn("Открыть: Лестница", "domofon_lanta_otkryt_lestnitsa", "open_lestnitsa", "mdi:door-open"),
        f"homeassistant/button/{uid}/open_lift/config": btn("Открыть: Лифт", "domofon_lanta_otkryt_lift", "open_lift", "mdi:elevator-passenger-outline"),
        f"homeassistant/button/{uid}/open_last/config": btn("Открыть последнюю дверь", "domofon_lanta_otkryt_aktivnuyu_dver", "open_last", "mdi:door"),
        f"homeassistant/sensor/{uid}/last_event/config": {
            "name": "Последнее событие домофона",
            "unique_id": f"{uid}_last_event",
            "device": dev,
            "state_topic": f"{root}/sensor/last_event/state",
            "json_attributes_topic": f"{root}/sensor/last_event/attributes",
            "icon": "mdi:doorbell",
            "force_update": True,
        },
        f"homeassistant/binary_sensor/{uid}/door_code/config": bin_("Открытие по коду", "door_code", "opening", "mdi:door-open"),
        f"homeassistant/binary_sensor/{uid}/call/config": bin_("Звонок в домофон", "call", "sound", "mdi:phone-ring"),
        f"homeassistant/binary_sensor/{uid}/token/config": bin_("Статус токена LanTa", "token", "problem"),
        f"homeassistant/camera/{uid}/last_frame/config": {
            "name": "Последний кадр домофона",
            "unique_id": f"{uid}_last_frame",
            "device": dev,
            "topic": f"{root}/camera/last_frame",
        },
    }
    configs[f"homeassistant/switch/{uid}/guest_access/config"]["json_attributes_topic"] = f"{root}/switch/guest_access/attributes"
    cfg_3h = configs[f"homeassistant/switch/{uid}/guest_access_3h/config"]
    cfg_3h["object_id"] = "domofon_lanta_gostevoi_dostup_3_chasa"
    cfg_3h["json_attributes_topic"] = f"{root}/switch/guest_access_3h/attributes"
    for topic, cfg in configs.items():
        await client.publish(topic, json.dumps(cfg, ensure_ascii=False), qos=1, retain=True)
    log.info("MQTT discovery published (%s entities) for flat %s", len(configs), flat)


async def handle_command(topic: str, payload):
    flat = S.flat_id_cache or await lanta_api.get_flat_id_cached()
    if not flat:
        return
    topic = str(topic)
    if not topic.startswith(f"lanta/{flat}/"):
        log.warning("MQTT command ignored for foreign topic: %s", topic)
        return
    p = ""
    if isinstance(payload, (bytes, bytearray)):
        p = payload.decode("utf-8", "replace").strip().upper()
    else:
        p = str(payload).strip().upper()
    on = p in ("ON", "1", "TRUE", "OPEN")

    if topic.endswith("/switch/guest_access/set"):
        await lanta_api.set_guest_access(1, on)
    elif topic.endswith("/switch/guest_access_3h/set"):
        await lanta_api.set_guest_access(3, on)
    elif topic.endswith("/switch/cms/set"):
        await lanta_api.set_intercom("CMS", "t" if on else "f")
        await lanta_api.poll_intercom()
    elif topic.endswith("/switch/voip/set"):
        await lanta_api.set_intercom("VoIP", "t" if on else "f")
        await lanta_api.poll_intercom()
    elif topic.endswith("/switch/allow_door_code/set"):
        await lanta_api.set_intercom("allowDoorCode", "t" if on else "f")
        await lanta_api.poll_intercom()
    elif topic.endswith("/switch/white_rabbit/set"):
        await lanta_api.set_intercom("whiteRabbit", "3" if on else "0")
        await lanta_api.poll_intercom()
    elif topic.endswith("/button/open_dvor/set"):
        await lanta_api.open_door("1063", 0)
    elif topic.endswith("/button/open_lestnitsa/set"):
        await lanta_api.open_door("1059", 0)
    elif topic.endswith("/button/open_lift/set"):
        await lanta_api.open_door("1061", 0)
    elif topic.endswith("/button/open_last/set"):
        last_obj = (S.door_state.get("last_event") or {}).get("objectId") or "1063"
        await lanta_api.open_door(last_obj, 0)


async def mqtt_publisher(client):
    while True:
        topic, payload, retain = await S.mqtt_out.get()
        try:
            await client.publish(topic, payload, qos=1, retain=retain)
        except aiomqtt.MqttError:
            # вернуть сообщение в очередь и переподключиться
            _mqtt_enqueue((topic, payload, retain))
            raise


async def mqtt_receiver(client):
    async for message in client.messages:
        try:
            topic = getattr(message.topic, "value", message.topic)
            await handle_command(str(topic), message.payload)
        except Exception as e:
            log.warning("MQTT command error: %s", e)


async def _mqtt_initial_setup(client) -> bool:
    flat = await lanta_api.get_flat_id_cached()
    if not flat:
        log.warning("flat_id unknown; MQTT discovery/subscription postponed")
        return False
    root = f"lanta/{flat}"
    await publish_discovery(client, flat)
    await client.publish(f"{root}/binary_sensor/door_code/state", "OFF", qos=1, retain=True)
    await client.publish(f"{root}/binary_sensor/call/state", "OFF", qos=1, retain=True)
    await client.subscribe(f"lanta/{flat}/+/+/set")
    await lanta_api.poll_intercom()
    await publish_switches()
    await publish_sensor_state()
    last_frame = S.door_state.get("last_preview_bytes")
    if last_frame:
        await mqtt_publish(f"{root}/camera/last_frame", last_frame, retain=True)
    S._mqtt_subscribed_flat = flat
    log.info("MQTT subscribed to lanta/%s/+/+/set", flat)
    return True


async def discovery_repeater(client):
    next_discovery = time.monotonic() + 600
    while True:
        if not S._mqtt_subscribed_flat:
            try:
                await _mqtt_initial_setup(client)
            except Exception as e:
                log.warning("MQTT late setup error: %s", e)
            await asyncio.sleep(10)
            continue
        sleep_for = next_discovery - time.monotonic()
        await asyncio.sleep(sleep_for if sleep_for > 0 else 600)
        flat = await lanta_api.get_flat_id_cached()
        if flat and S._mqtt_subscribed_flat == flat:
            try:
                S._mqtt_switch_cache.clear()
                await publish_discovery(client, flat)
                await publish_switches()
            except Exception as e:
                log.warning("discovery republish error: %s", e)
        next_discovery = time.monotonic() + 600


async def mqtt_loop():
    if not C.MQTT_HOST:
        log.info("MQTT not configured; Auto-Discovery disabled")
        return
    while True:
        try:
            client = aiomqtt.Client(
                hostname=C.MQTT_HOST,
                port=C.MQTT_PORT,
                username=C.MQTT_USER or None,
                password=C.MQTT_PASS or None,
            )
            async with client:
                S.mqtt_client = client
                S._mqtt_subscribed_flat = ""
                S._mqtt_switch_cache.clear()
                log.info("MQTT connected to %s:%s", C.MQTT_HOST, C.MQTT_PORT)
                try:
                    await _mqtt_initial_setup(client)
                except Exception as e:
                    log.error("MQTT initial setup error: %s", e)
                pub = asyncio.create_task(mqtt_publisher(client))
                recv = asyncio.create_task(mqtt_receiver(client))
                rep = asyncio.create_task(discovery_repeater(client))
                try:
                    await asyncio.gather(pub, recv, rep)
                finally:
                    for t in (pub, recv, rep):
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(pub, recv, rep, return_exceptions=True)
        except aiomqtt.MqttError as e:
            log.error("MQTT connection error: %s", e)
        except Exception as e:
            log.error("MQTT loop error: %s", e)
        S.mqtt_client = None
        S._mqtt_subscribed_flat = ""
        await asyncio.sleep(5)
