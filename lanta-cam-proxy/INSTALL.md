# Lanta Camera Proxy v2.12.0 — Установка и настройка

Надстройка Home Assistant для камер и домофонов провайдера **ЛанТа** (`mobile.lanta-net.ru`).
Версия **2.12.0** — значение по умолчанию `allow_legacy_mutating_get` изменено на `false`: старые `GET` на мутирующие ручки возвращают `405` с `Allow: POST` (без токена — `401`); явное `true` временно включает legacy `GET` с `Deprecation: true`. Версия **2.11.0** — компактный релиз: `fetch_plog_days` (`POST /api/address/plogDays`) и необязательный блок выбора дня/типа события на `/archive`; неподтверждённые эндпоинты не добавлялись. Версия **2.10.0** — low-priority аудит-релиз: мутирующие GET переведены на POST (`allow_legacy_mutating_get`), убран шум WARNING fallback-хранилища, почищен `proxy.py`, добавлен пример MQTT ACL для Mosquitto. Версия **2.9.1** — security-релиз по аудиту: авторизация HTTP по умолчанию (автогенерация
`/data/api_token` с правами `0600` или `allow_unauthenticated`), раздельные TLS-сессии
(`insecure_media_tls`), `cam_token` убран из argv `ffmpeg`, таймауты/лимит/whitelist `/stream`,
строгая валидация `Host` и `public_base_url`, `SUPERVISOR_TOKEN` через stdin, полные переводы.
Версия **2.9.0** — архитектурный рефакторинг: монолит `proxy.py` разбит на модульный пакет
`lanta_proxy/` (`config`, `state`, `storage`, `lanta_api`, `media`, `events`, `mqtt_bridge`, `web`)
с тонким оркестратором `proxy.py` и полной обратной совместимостью. Версия **2.8.0** — стабильность событий и эксплуатации: persistent watermark `plog`, контроль
ресурсов `ffmpeg`, подписанные сессионные cookie, `build.yaml` и pytest-тесты. Версия **2.7.7** — патч безопасности: `/dvr_clip` защищён (как и
остальные привилегированные эндпоинты). Версия **2.7.6** — багфикс-релиз: устойчивые MQTT-реконнекты, валидация и защита веб-эндпоинтов,
опциональный `api_token`, атомарные записи состояния. Интеграция домофона через **MQTT Auto-Discovery**
(устройство «Домофон LanTa» появляется в Home Assistant автоматически, без правки
`configuration.yaml`), MPEG-TS `/ts/{id}` для go2rtc и прямой HLS-прокси `/stream/...`,
архив фото/логов, авто-сохранение 15-сек DVR-клипов и страница `/archive`.

> Этот файл — краткое руководство по установке. Полное описание (все опции, эндпоинты,
> архив, диагностика, история изменений 2.5.1 → 2.12.0) — в [DOCS.md](DOCS.md).

---

## 1. Установка

1. Скопируйте папку `lanta-cam-proxy` в каталог надстроек Home Assistant
   (обычно `/addons/lanta-cam-proxy`).
2. В Home Assistant: **Настройки → Дополнения → Магазин дополнений → ⋮ → Локальные дополнения**.
3. Обновите список и установите **Lanta Camera Proxy**.
4. Во вкладке **Конфигурация** настройте параметры (см. ниже) и запустите.

---

## 2. Параметры конфигурации

| Параметр | Тип | По умолч. | Описание |
|----------|-----|-----------|----------|
| `phone` | str? | `""` | Номер договора ЛанТа (`79001234567`). Можно ввести позже на `/auth`. |
| `bearer_token` | str? | `""` | Готовый токен (UUID без `Bearer`), если не хотите вход по звонку. |
| `api_token` | password? | `""` | Если задан — защищает привилегированные HTTP-эндпоинты (`Authorization: Bearer <token>` / `X-API-Key: <token>` / cookie после `?token=<API_TOKEN>`). Если пусто и `allow_unauthenticated` выключен, токен автоматически создаётся в `/data/api_token` (`0600`). |
| `allow_unauthenticated` | bool | `false` | `true` — отключить проверку API-токена (небезопасно, только доверенная LAN). |
| `allow_legacy_mutating_get` | bool | `false` | `false` (по умолчанию) — старые GET к мутирующим ручкам возвращают `405` с `Allow: POST`; `true` — временно включить для старых клиентов: работают с `Deprecation: true` и предупреждением. |
| `house_id` | str? | `""` | ID дома (несколько через запятую). Оставьте пустым для автоопределения. |
| `flat_id` | str? | `""` | ID квартиры. Оставьте пустым для автоопределения. |
| `refresh_interval` | int | `5400` | Интервал обновления ссылок камер (сек). |
| `plog_poll_interval` | int | `5` | Интервал опроса журнала событий домофона (сек). |
| `dedup_window` | int | `180` | Окно группировки одного прохода (двор→подъезд→лифт), сек. |
| `mqtt_host` | str? | `""` | Адрес MQTT-брокера. Пусто = взять автоматически у Supervisor. |
| `mqtt_port` | int? | `1883` | Порт MQTT. |
| `mqtt_user` | str? | `""` | Логин MQTT. |
| `mqtt_pass` | password? | `""` | Пароль MQTT. |
| `archive_enabled` | bool | `true` | Сохранять фото и логи событий домофона. |
| `auto_save_dvr_clip` | bool | `true` | Автоматически сохранять 15-сек MP4-клип из DVR по событиям домофона. |
| `storage_mode` | list | `external` | `local` — архив в `/media/lanta`; `external` — в `external_storage_path`. |
| `external_storage_path` | str | `/media/Lanta_Archive` | Путь к примонтированной SMB-шаре для архива. |
| `archive_retention_days` | int(0–3650) | `90` | Срок хранения фото и видео в днях; `0` — не удалять старые. |
| `insecure_media_tls` | bool | `false` | `true` — отключить проверку TLS для потоков камер (`CERT_NONE`). По умолчанию TLS проверяется. |
| `public_base_url` | str? | `""` | Внешний URL `http(s)://host[:port]` для `/go2rtc.yaml` и `/cameras`; при пустом/невалидном используется проверенный `Host`. |

> Параметры MQTT (`mqtt_host`, `mqtt_port`, `mqtt_user`, `mqtt_pass`) можно не заполнять —
> надстройка забирает настройки брокера у Supervisor автоматически
> (должна быть включена интеграция/дополнение **MQTT**).

---

## 3. Авторизация

1. Откройте веб-интерфейс:
   ```
   http://<IP_ВАШЕГО_HA>:8199/auth
   ```
2. **Вход по звонку:**
   - Введите номер телефона и нажмите **«1. Запросить звонок»**.
   - Позвоните с этого номера на **`8 800 222-06-68`** и дождитесь автосброса.
   - Нажмите **«2. Я позвонил — получить токен»**.
3. Либо вставьте готовый токен в поле «Способ 2» и нажмите **Сохранить**.

Статус «Токен: ДА» и число камер вверху страницы подтверждают успех. Токен хранится
в `/data/lanta_auth.json` и переживает перезапуск.

Защита веб-эндпоинтов включена по умолчанию: если `api_token` пуст и `allow_unauthenticated`
выключен, при первом старте создаётся `/data/api_token` (права `0600`). Для входа из браузера
откройте страницу с `?token=<API_TOKEN>` (установится подписанная cookie); для скриптов
используйте `Authorization: Bearer <token>` или `X-API-Key: <token>`.

---

## 4. Настройка имён людей (страница `/people`)

Чтобы домофон показывал, **кто именно пришёл**, задайте имена:

1. Откройте:
   ```
   http://<IP_ВАШЕГО_HA>:8199/people
   ```
2. Страница автоматически подтягивает:
   - **Лица** — эталонные фото из `/api/frs/listFaces` (картинки проксируются через `/face_img/...`, без проблем CORS/SSL);
   - **Ключи/брелоки** — RFID-ключи, найденные в журнале (`event == "3"`);
   - **Телефоны** — номера из `getSettingsList` (`roommates`).
3. Впишите имена напротив нужных `faceId`, ключей и телефонов и нажмите **Сохранить имена**.

Имена сохраняются в `/data/lanta_people.json` в формате:
```json
{
  "faces": {"320080": "Иван"},
  "keys": {"0000006E12CD98": "Иван"},
  "phones": {"79001234567": "Иван"}
}
```
Один человек может иметь несколько `faceId` (разные ракурсы) — присвойте всем одно имя.

---

## 5. Интеграция MQTT (автоматически)

После запуска надстройка публикует конфиги MQTT Auto-Discovery (с префиксом `homeassistant/`,
`retain=True`). В Home Assistant появится устройство **«Домофон LanTa»** со следующими сущностями:

| Тип | Сущность | Назначение |
|-----|----------|-----------|
| `switch` | Гостевой доступ (1 час) | Включить/выключить автооткрытие двери на 1 час. |
| `switch` | Гостевой доступ (3 часа) | Включить/выключить автооткрытие двери на 3 часа. |
| `switch` | Трубка в квартире (КМС) | Включить/выключить аналоговую трубку (ночной режим). |
| `switch` | Видеозвонки в приложение | Включить/выключить видеозвонки в приложение. |
| `switch` | Вход по коду | Разрешить/запретить открытие по коду. |
| `switch` | Белый кролик — автооткрытие калитки | Включить/выключить автооткрытие калитки (`whiteRabbit`). |
| `button` | Открыть: Двор / Лестница / Лифт / Последняя дверь | Открыть соответствующую дверь домофона. |
| `sensor` | Последнее событие домофона | Текст последнего события + атрибуты (uuid, person, is_known, door, saved_photo, saved_video и т.д.). |
| `binary_sensor` | Открытие по коду | `ON` на 15 сек при открытии по коду. |
| `binary_sensor` | Звонок в домофон | `ON` на 15 сек при звонке. |
| `binary_sensor` | Статус токена LanTa | `OFF` — токен валиден, `ON` — ошибка `401`/нет токена. |
| `camera` | Домофон LanTa Последний кадр домофона | JPEG последнего кадра события (для карточки и пуш-уведомлений). |

Правка `configuration.yaml` **не требуется**. Если брокер перезапустится, надстройка
автоматически переподключится и заново опубликует Discovery-конфиги.

### 5.1 Пример ACL для Mosquitto

Создайте отдельного пользователя для аддона (например `domophone`) и выдайте ему минимальные
права только на топики своей квартиры и discovery-топики этого устройства (`<flat>` замените
на фактический `flat_id`, например `27863`):

```text
# /etc/mosquitto/aclfile
user domophone
topic readwrite lanta/27863/#
topic write homeassistant/lanta_intercom_27863/#
```

В конфигурации Mosquitto включите `allow_anonymous false`, задайте `password_file` и
`acl_file /etc/mosquitto/aclfile`; в настройках аддона укажите `mqtt_user: domophone` и
`mqtt_pass` для этого пользователя. Пользователю Home Assistant нужны права на чтение
`homeassistant/#` и `lanta/27863/#` (и запись в `lanta/27863/.../set` для управления).

---

## 6. Пример: пуш-уведомление на iPhone с фото

Автоматизация в Home Assistant (UI → **Автоматизации → Создать** или через YAML):

```yaml
alias: "Кто пришёл — уведомление с фото"
description: "Пуш на iPhone при событии домофона"
mode: single
triggers:
  - trigger: state
    entity_id: sensor.poslednee_sobytie_domofona
    not_to:
      - unknown
      - unavailable
conditions:
  - condition: template
    value_template: >
      {{ not state_attr('sensor.poslednee_sobytie_domofona', 'is_duplicate_pass')
         and state_attr('sensor.poslednee_sobytie_domofona', 'is_known') }}
actions:
  - action: notify.mobile_app_iphone
    data:
      title: "Домофон LanTa"
      message: >
        {{ state_attr('sensor.poslednee_sobytie_domofona', 'person') }}
        — {{ state('sensor.poslednee_sobytie_domofona') }}
        ({{ state_attr('sensor.poslednee_sobytie_domofona', 'door') }})
      data:
        image: /api/camera_proxy/camera.domofon_lanta_poslednii_kadr_domofona
        entity_id: camera.domofon_lanta_poslednii_kadr_domofona
```

> `camera.domofon_lanta_poslednii_kadr_domofona` — сущность камеры «Домофон LanTa Последний
> кадр домофона». Если имя сущности у вас отличается, укажите фактический `entity_id` камеры.
> Условие отсекает серию дублей одного прохода (`is_duplicate_pass`) и неизвестных
> (`is_known = false`), чтобы не слать спам от соседей и курьеров.

---

## 7. Подключение камер к go2rtc

1. Откройте готовый список потоков:
   ```
   http://<IP_ВАШЕГО_HA>:8199/go2rtc.yaml
   ```
2. Скопируйте блок `streams:` в конфигурацию надстройки **go2rtc** и перезапустите её.
3. Добавьте камеры через WebRTC Camera (`url: cam_<id>`) или Generic Camera (`rtsp://<IP>:8554/cam_<id>`).

---

## 8. HTTP-эндпоинты (порт `8199`)

| Путь | Метод | Описание |
|------|-------|----------|
| `/` | GET | Веб-интерфейс: список камер и ссылки на потоки. |
| `/auth` | GET | Авторизация по звонку или токену. |
| `/auth/req`, `/auth/chk`, `/auth/tok` | POST | Шаги авторизации по звонку. |
| `/people` | GET | Настройка имён (неопознанные лица / лица / ключи / телефоны). |
| `/people/save` | POST | Сохранение имён, ручное добавление ключа/телефона. |
| `/people/add_face` | POST | Добавление неопознанного лица в облачный FRS и привязка имени. |
| `/people/hide_face` | POST (GET — legacy) | Скрыть неопознанное лицо (удалить из очереди). |
| `/people/remove_face` | POST (GET — legacy) | Удалить ошибочно привязанное лицо из `people["faces"]` и локальный файл. |
| `/face_img/{face_id}` | GET | Прокси/локальное фото лица из `/api/frs/listFaces`. |
| `/unknown_img/{face_id}` | GET | Кадр неопознанного лица из очереди. |
| `/cameras` | GET | JSON-список камер и ссылок на потоки. |
| `/go2rtc.yaml` | GET | Конфиг потоков для go2rtc (MPEG-TS `/ts/{id}`). |
| `/health` | GET | Проверка доступности прокси (публичный). |
| `/ts/{cam_id}` | GET | MPEG-TS через ffmpeg (совместимость и go2rtc). |
| `/stream/{cam_id}/index.m3u8` | GET | Прямой прокси оригинального HLS (плейлист). |
| `/stream/{cam_id}/{path}` | GET | Прокси сегментов HLS (`.ts`, вложенные плейлисты). |
| `/preview/{cam_id}` | GET | JPEG-скриншот камеры. |
| `/door_events` | GET | Текущее состояние событий и настроек домофона. |
| `/event_preview` | GET | JPEG последнего кадра события. |
| `/open_door` | POST (GET — legacy) | Открыть дверь (`dvor` / `lestnica` / `lift` / последняя). |
| `/guest_access` | GET/POST | Статус/переключение автооткрытия: по умолчанию 1 час, `hours=3` — на 3 часа (POST проверяет фактический ответ сервера). |
| `/archive` | GET | DVR-архив: ручная выгрузка + лента последних событий локального архива; необязательный выбор дня и типа события (`1`–`7`) по `/api/address/plogDays`. |
| `/archive/photo` | GET | Миниатюра из локального архива (защита от path traversal). |
| `/archive/download` | POST | Скачать MP4-отрезок из DVR. |
| `/archive/save` | POST | Сохранить MP4-отрезок в архив HA. |
| `/dvr_clip` | POST (GET — legacy) | Прямая выгрузка клипа: `cam`, `start`, `duration`, `save_archive`. |
| `/refresh` | POST | Принудительное обновление камер. |
| `/debug_api` | GET | Диагностика API (`houseId`, `flatId`). |

> Защита включена по умолчанию (токен из `/data/api_token`, если `api_token` пуст и
> `allow_unauthenticated` выключен): привилегированные эндпоинты (`/open_door`, `/guest_access`,
> `/auth/tok`, `/auth/req`, `/auth/chk`, `/dvr_clip`, `/refresh`, `/debug_api`, `/door_events`, `/people*`,
> `/archive*`, `/face_img/*`, `/unknown_img/*`, `/event_preview`) требуют
> `Authorization: Bearer <token>`, `X-API-Key: <token>` или валидную cookie `lanta_api_session`.
> Для входа из браузера откройте страницу (`/people`, `/archive`, `/auth`, `/door_events`) с
> `?token=<API_TOKEN>` (или `?api_token=<API_TOKEN>`) — установится подписанная HttpOnly SameSite=Strict
> cookie (30 дней) с редиректом без токена в URL. Для мутирующих POST с cookie проверяется
> совпадение `Origin`/`Referer` с `Host`. `/ts/*`, `/stream/*`, `/preview/*`,
> `/go2rtc.yaml` и `/health` остаются публичными для go2rtc; невалидный `Host` для `/go2rtc.yaml`
> и `/cameras` отклоняется с HTTP 400 (или задайте `public_base_url`). Мутирующие ручки
> `/open_door`, `/people/hide_face`, `/people/remove_face`, `/dvr_clip` принимают `POST`;
> legacy `GET` по умолчанию отключены (`allow_legacy_mutating_get: false`); явное `true` временно включает их для старых клиентов.

---

## 9. Диагностика

- **Камер 0** — проверьте `house_id` через `http://<IP>:8199/debug_api` (поле `houseId`).
- **Устройство не появилось** — убедитесь, что в HA включена интеграция **MQTT** и брокер запущен;
  проверьте лог надстройки на строку `MQTT connected to ...`.
- **Статус токена LanTa = ON** — обновите токен на `http://<IP>:8199/auth`.
- **Пуш приходит с задержкой** — событие публикуется до загрузки фото; если задержка остаётся,
  проверьте `plog_poll_interval` (по умолчанию 5 с) и доступность API ЛанТы.
  В атрибутах события есть `received_at` (время получения) и `lag_seconds` (задержка).
- **Клип не сохраняется** — убедитесь, что включены `archive_enabled` и `auto_save_dvr_clip`,
  а в логе нет ошибок `dvr clip ffmpeg`.

---

## 10. Архив фото, видео и логов событий

При `archive_enabled: true` надстройка сохраняет фото событий, 15-сек клипы и лог:

- `storage_mode: local` — базовый путь `/media/lanta`;
- `storage_mode: external` — базовый путь из `external_storage_path` (SMB-шара);
  если шара недоступна, архив мягко пишется в `/media/lanta`.

```text
<base>/photos/YYYY/MM/DD/HH-MM-SS_<дверь>_<событие>_<кто>_<uuid8>.jpg
<base>/videos/YYYY/MM/DD/HH-MM-SS_<дверь>_<событие>_<кто>_<uuid8>.mp4
<base>/logs/YYYY-MM.jsonl
```

- **`/archive`** — лента последних 40 событий: миниатюра, время, дверь, тип, имя,
  кнопка «Клип 15с» (выгружает клип из облачного DVR и сохраняет в архив).
- **Дни событий LanTa** — на `/archive` необязательный блок выбора дня (`YYYY-MM-DD`) и
  типа события (`1`–`7`) по `POST /api/address/plogDays`; при ошибке API/пустом списке
  блок скрыт, страница работает как в 2.10.0.
- **Клипы** — для ключевых событий (звонок, ключ, приложение, лицо, код) клип сохраняется
  автоматически через ~12 с после события, фоном, не задерживая MQTT-пуш.
- **Ротация** — раз в сутки удаляются фото и видео старше `archive_retention_days` дней.
- База лиц и токен остаются в `/data` и в архив не попадают.

Подробности структуры и всех опций — в [DOCS.md](DOCS.md).
