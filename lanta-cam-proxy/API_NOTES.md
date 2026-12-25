# API_NOTES.md — справочник по API ЛанТы (SmartYard)

> Результаты безопасной разведки API (только чтение). Без токенов, паролей и персональных данных.
> Дата исследования: 2026-11-30.

## 1. Базовая информация

| Параметр | Значение |
|----------|----------|
| Базовый URL | `https://mobile.lanta-net.ru` (резолв `37.128.241.40`, SNI `mobile.lanta-net.ru`, заголовок `Host: mobile.lanta-net.ru`) |
| Авторизация | `Authorization: Bearer <token>` |
| Токен берётся из | `LANTA_TOKEN` / `/data/lanta_auth.json` |
| Пустое тело | эндпоинты чтения требуют `POST` со строго пустым телом (`data=b""`, без `Content-Type`) |
| JSON-тело | `Content-Type: application/json` |
| Часовой пояс | MSK = UTC+3 |

Особенность ответов: ошибки возвращаются с HTTP-статусом **405** и JSON-телом
`{"code":405,"name":"Method Not Allowed","message":"Метод не поддерживается"}` —
это значит «эндпоинт на сервере отсутствует» (в отличие от `405 "Событие не указано"`,
которое означает «не хватает обязательного параметра»).

---

## 2. Подтверждённые рабочие эндпоинты

### `POST /api/address/getSettingsList` (пустое тело)
Список квартир/домов с настройками. Ответ (поля):
```
data: [{
  hasPlog: "t"|"f",
  services: ["cctv","domophone"],
  houseId: "7629",
  flatId: "27863",
  flatNumber: "89",
  flatOwner: "t"|"f",
  address: "<адрес квартиры>",
  hasGates: "t"|"f",
  roommates: [ { phone: "<телефон>", expire: "3001-01-01 00:00:00", type: "owner"|"inner" }, ... ]
}]
```
Полезно: `roommates[].type` показывает, кто «владелец» (`owner`), кто «внутренний» (`inner`).

### `POST /api/address/getAddressList` (пустое тело)
Список домов и **дверей** (домофонов). Ответ:
```
data: [{
  houseId: "7629",
  address: "<адрес дома>",
  hasPlog: "t",
  doors: [
    { domophoneId: "1063", doorId: 0, entrance: "2", icon: "entrance", name: "Подъезд / двор" },
    { domophoneId: "1059", doorId: 0, entrance: "2", icon: "entrance", name: "Подъезд / лестница" },
    { domophoneId: "1061", doorId: 0, entrance: "2", icon: "entrance", name: "лифт" }
  ],
  cctv: 15
}]
```
Полезно: точный список дверей (по `domophoneId`) и число камер (`cctv`).

### `POST /api/address/intercom`
Чтение/запись настроек домофона.
- Чтение: `{"flatId": "<id>"}` → `data` с полями:
  `allowDoorCode` (`"t"`/`"f"`), `doorCode` (код квартиры), `CMS` (`"t"`/`"f"`),
  `VoIP` (`"t"`/`"f"`), `autoOpen` (`"YYYY-MM-DD HH:MM:SS"`), **`whiteRabbit`** (`"0"`).
- Запись: `{"flatId": "<id>", "settings": {"<KEY>": "<VALUE>"}}`.
- `whiteRabbit` — поле в ответе/настройках домофона, в аддоне выведено как MQTT-переключатель `white_rabbit` (`proxy.py`, `publish_discovery`/`handle_command`).

### `POST /api/address/plog`
Журнал событий: `{"flatId": "<id>", "day": "YYYY-MM-DD"}` (по МСК).
Важно про типы: `previewType` — **целое число** (`0` без фото, `2` с фото), а не строка.

Событие лица (`event: "5"`):
```
{
  date: "2026-11-29 19:48:29",
  uuid: "<uuid события>",
  image: "<id кадра>",               // отдельный id, НЕ равен uuid
  objectId: "1061",
  mechanizmaDescription: "<... [лифт]>",
  event: "5",
  preview: "https://static.dm.lanta-io.ru/2026-11-29/f/1/4/5/<image>.jpg",
  previewType: 2,
  detailX: {
    faceId: "<faceId>",
    face: { left, top, width, height },
    flags: ["canLike"]              // "canLike" = неизвестное лицо, можно подтвердить
  }
}
```
Другие события: `"6"` (код, `detailX.code`), `"4"` (приложение, `detailX.phone`),
`"3"` (ключ/брелок, `detailX.key`), `"1"/"2"` (звонок).

### `POST /api/frs/listFaces`
`{"flatId": "<id>"}` → `200` со списком `[{faceId, image}]`, либо **`204`** (пусто).
С пустым телом → `404`.

### `POST /api/frs/like`
Подтверждение неизвестного лица. Запрос: `{"event": "<uuid события>", "comment": "<имя>"}`
(принимается и `"name"`). Ответ: `{"code":200, "data": {"faceId": <новый целочисленный id>}}`.
Параметр — именно `uuid` события (не `image`).

### `POST /api/cctv/all`
Список камер: `{"houseId": "<id>"}` → `data: [{id, name, url, token, lat, lon}, ...]`.
- `id` — числовой id камеры.
- `url` — `https://fl4.lanta-io.ru:8443/<stream_id>` (или `fl7...`).
- `token` — потоковый токен, структура `<h1>-<h2>-<ts_valid_from>-<ts_valid_to>`.
  Два последних числа — Unix-таймстампы. Срок жизни ≈ **3 часа** (нужен периодический refresh).
- `lat`/`lon` — координаты.

---

## 3. Камеры и DVR-архив (важная находка)

Потоковый сервер — **«Streamer 25.09»** (Flussonic-совместимый), живёт на
`fl4/fl7.lanta-io.ru:8443`.

Живой HLS:
```
https://fl4.lanta-io.ru:8443/<stream_id>/index.m3u8?token=<token>
```
`index.m3u8` — master-плейлист (1280x720, ~15 fps), указывает на `tracks-v1/mono.ts.m3u8`.

**DVR-архив по времени РАБОТАЕТ** (Flussonic-формат):
```
https://fl4.lanta-io.ru:8443/<stream_id>/archive-<unix_start>-<duration_seconds>.m3u8?token=<token>
https://fl4.lanta-io.ru:8443/<stream_id>/index-<unix_start>-<unix_end>.m3u8?token=<token>
```
`archive-<start>-<duration>` возвращает master-плейлист, указывающий на
`tracks-v1/index-<start>-<duration>.ts.m3u8`.

→ Можно реализовать «клип события» (видео к push-уведомлению): берём `cam_id` из события,
`url`+`token` из `/api/cctv/all`, время события → строим `archive-<ts>-<30>.m3u8`.

---

## 4. Маппинг дверей и камер

Двери (`getAddressList`) и камеры (`/api/cctv/all`) сопоставляются так:

| domophoneId | Дверь (name) | Камера (id) | Имя камеры |
|-------------|--------------|-------------|------------|
| 1063 | Подъезд / двор | 3986 | Домофон … п 2 С |
| 1059 | Подъезд / лестница | 3987 | Домофон … п 2 В |
| 1061 | лифт | 3988 | Домофон … п 2 А |

Камеры 3986/3987/3988 — три ракурса домофона подъезда 2 (А/В/С). Остальные камеры
(3990…4007) — другие подъезды, внешние, лифты. Сопоставление `дверь → камера` по имени
можно автоматизировать (например «лифт» → камера с «лифт» в имени).

---

## 5. FRS (распознавание лиц)

Доступны **только** два метода:
- `POST /api/frs/listFaces` — список эталонных лиц (`204` если пусто).
- `POST /api/frs/like` — подтверждение лица (возвращает новый `faceId`).

Не существуют (проверено, все → «Method Not Allowed» или `404`):
`/api/frs/dislike`, `/api/frs/disLike`, `/api/frs/removeFace`, `/api/frs/deleteFace`,
`/api/frs/list`, `/api/frs/getFaces`, `/api/frs/unlike`.

Следствие: удалить/скрыть лицо на сервере через API нельзя — «Скрыть» в `/people`
работает только локально (очередь неопознанных), что уже реализовано.

---

## 6. RFID-ключи и гостевые коды — НЕ найдены

Проверены и отсутствуют (все → «Method Not Allowed»/`404`):
`/api/address/getKeys`, `/api/address/keys`, `/api/address/getKeysList`,
`/api/address/keyList`, `/api/domophone/getKeys`, `/api/address/keyring`,
`/api/address/getCodes`, `/api/address/codes`, `/api/address/getGuestCodes`,
`/api/address/getQrCode`, `/api/address/qr`, `/api/address/getGuestCode`.

Управление RFID-ключами и гостевыми кодами в доступном API отсутствует (вероятно,
доступно только из мобильного приложения/личного кабинета). RFID-ключи появляются
только в `plog` (событие `"3"`, `detailX.key`) — их можно лишь «узнавать» и привязывать
к имени локально, что уже реализовано.

---

## 7. Сводка полезных находок для будущих версий

1. **DVR-клип события** — главный кандидат: `archive-<ts>-<duration>.m3u8` + `token`
   из `/api/cctv/all`. Позволит прикреплять к push-уведомлению короткое видео, а не фото.
2. **Точный маппинг дверь→камера** из `getAddressList.doors` (domophoneId + name) и
   `cctv/all` (id + name) — можно строить автоматически, а не хардкодом `DOOR_CAM_MAP`.
3. **Срок жизни токена камеры ≈ 3 часа** — подтверждает необходимость периодического
   `refresh_cameras` (сейчас `refresh_interval`, по умолчанию 5400 с = 1.5 ч — ок, но
   можно подстраховаться перезапросом при `403`).
4. **`whiteRabbit`** — реализован как MQTT-переключатель `white_rabbit` (`switch/white_rabbit/state`/`set`, запись `whiteRabbit` в `/api/address/intercom`).
5. **`roommates[].type`** — можно помечать «владельца» в базе телефонов.
6. **`previewType` целочисленный** (`0`/`2`) — учитывать при парсинге (не сравнивать со
   строкой `"0"`).

---

## 8. Входящие звонки (WebApp / FCM) и открытие двери

> Исследовано по исходникам PWA `mobile.lanta-net.ru` (бандл `/assets/index-*.js`).
> Результаты без токенов и персональных данных.

### 8.1. Где находится веб-приложение

- Главная страница `lanta-net.ru` содержит блок **WebApp** с QR-кодом `qr_pwa.png`,
  кнопка ведёт на **`https://mobile.lanta-net.ru`** — это и есть PWA «Умный домофон».
- Также есть нативные приложения: Apple AppStore (`lnt`, id 6759717181).
- Технология: Vue SPA, сборка Vite; JS-бандл `assets/index-*.js`, манифест
  `manifest.webmanifest`, иконки `icons/pwa-192x192.png` и т.п.

### 8.2. API-клиент веб-приложения

- axios-инстанс с `baseURL = "/api"` (тот же хост `mobile.lanta-net.ru`).
- Все вызовы — `POST` с JSON-телом (или пустым телом), заголовок `Authorization: Bearer <token>`.

Эндпоинты, вызываемые веб-приложением:

| Эндпоинт | Тело | Назначение |
|----------|------|------------|
| `address/getAddressList` | пустое | список домов и дверей |
| `address/getSettingsList` | пустое | настройки квартиры |
| **`address/openDoor`** | `{"domophoneId": "<id>", "doorId": <n>}` | **открыть дверь** |
| `user/registerPushToken` | `{"pushToken": "<fcm_token>", "platform": "web"}` | регистрация FCM-токена для push |
| `user/sendName` | `{"name": "<имя>"}` (объект имени) | отправить имя пользователя |
| `user/notification` | пустое | настройки уведомлений (ответ: `{"data":{"money":"t","enable":"t"}}`) |
| `user/ping` | пустое | keepalive (ответ `204`) |

### 8.3. Как приходят входящие звонки (главный вывод)

**В веб-приложении НЕТ SIP / WebRTC / JsSIP / Janus / WebSocket.** Двусторонний
видеозвонок как в нативном приложении в PWA не реализован.

Механизм такой:
1. Приложение регистрирует push-токен через `POST /api/user/registerPushToken`
   (платформа `"web"`; у нативного — `"android"` + `bundle`).
2. Сервер шлёт **Firebase Cloud Messaging (FCM)** push при входящем звонке/событии.
3. Service Worker `firebase-messaging-sw.js` ловит сообщение; в `data` приходят поля
   `action` (показ уведомления) и `server` (обновление состояния).
4. В UI показываются кнопки: **«Ответить»**, **«Игнорировать»**, **«Открыть»**.
5. «Ответить» — просто открывает живой видеопоток камеры домофона (HLS из `/api/cctv/all`),
   «Игнорировать» — закрывает уведомление.

FCM-проект (публичные идентификаторы, не секреты): project `lanta-22e63`,
sender `958956900245`, service worker `firebase-messaging-sw.js`.

### 8.4. Открытие двери

Открытие двери — это **обычный REST-запрос** (не DTMF-тон в звонке):
```
POST /api/address/openDoor
Body: {"domophoneId": "<domophoneId>", "doorId": <doorId>}
```
- `domophoneId` — из `getAddressList.doors[].domophoneId` (например `1063`, `1059`, `1061`);
- `doorId` — из `getAddressList.doors[].doorId` (в нашей квартире `0`).

`domophoneId` в `getAddressList` совпадает с `objectId` в событиях `plog`.

### 8.5. Выводы для интеграции в аддон

- Мгновенный звонок = FCM push. Для Python-аддона это тяжёлая интеграция (FCM-клиент +
  service worker), проще оставить опрос `plog` (события `"1"`/`"2"`) с коротким интервалом.
- Открытие двери реализуемо: POST `address/openDoor` с `domophoneId`/`doorId`
  (см. план v2.5.0 ниже).
