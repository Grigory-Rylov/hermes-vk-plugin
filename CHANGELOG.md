<!-- fullWidth: false tocVisible: false tableWrap: true -->
# CHANGELOG

## v1.7.4 (2026-12-20)

### Удалено

- **Закрепление сообщений-задач** (`messages.pin`/`messages.unpin`,
  `extra.pinTaskMessage`) — фича v1.7.3 убрана: закрепление каждого
  сообщения пользователя вызывало служебные уведомления VK и мешало в чате.

## v1.7.3 (2026-12-20)

### Добавлено

- **Закрепление последней задачи**: обычное (не команда) сообщение
  пользователя закрепляется в чате через `messages.pin`
  (`peer_id` + `conversation_message_id`), чтобы текущая задача всегда была
  в шапке чата. Следующее сообщение заменяет закрепление (VK держит одно
  закреплённое сообщение на чат). `/new`, `/reset`, `/resume` и выбор сессии
  кнопкой `/sessions` снимают закрепление (`messages.unpin`). Отключается
  `extra.pinTaskMessage: false`. Ошибки VK (например, 925 — бот не админ
  беседы) пишутся warning'ом и не ломают обработку сообщения.

## v1.6.8 (2026-11-21)

### Исправлено

- **LP server с ведущим слэшем**: VK отдаёт `server` вида
  `/api.vk.com/gimNNN` (не только без `https://`, но и с ведущим `/`) —
  конкатенация давала `https:///api.vk.com/…`. Нормализация срезает ведущие
  слэши: `https://` + `server.lstrip("/")`.

## v1.6.7 (2026-11-21)

### Исправлено

- **Long-recovery больше не греет штраф VK**: ровный шаг 300 с в режиме
  long-recovery сбрасывал анти-абуз пениэлти `getLongPollServer` на каждом
  цикле — токен оставался протроттленным часами. Задержка long-recovery
  теперь удваивается за каждый неудачный цикл: 300 → 600 → 1200 → 2400 →
  3600 с (cap), сброс на 300 после успешного подключения.

## v1.6.6 (2026-11-21)

### Исправлено

- **Long Poll URL без схемы → петля реинициализации и rate limit (29)**:
  VK начал отдавать `server` без схемы (`api.vk.com/gim…`), urllib падал с
  `unknown url type`, каждый сбой поллинга дёргал `groups.getLongPollServer`
  каждые ~3 с, VK протроттлил токен (error 29) — шлюз не мог подключиться
  часами. Теперь `server` нормализуется до полного `https://` URL.
- **Error 29 больше не фатальная ошибка авторизации**: `29 (Too many
  requests)` — транзиентный троттлинг, а не сломанный токен; он убран из
  `AUTH_FATAL_ERROR_CODES` (шлюз больше не выходит с `exit 78/CONFIG` после
  всплеска), обработка — один повтор на вызове + backoff 80–120 с на уровне
  init-цикла. Фатальными остались 5/27/28 (`retryable=False`).
- **Спам `messages.setActivity` error 10**: community-токен стабильно
  получает error 10 на typing; после первого отказа typing отключается для
  чата на 15 минут вместо бесконечных повторов.

## v1.6.5 (2026-10-31)

### Добавлено

- **Нативная cron-доставка `deliver: vk`**: `register_platform()` теперь
  объявляет `cron_deliver_env_var="VK_HOME_CHANNEL"`. Без этого флага
  preflight планировщика (`_is_known_delivery_platform`) считал VK неизвестной
  платформой и блокировал каждую задачу с `deliver: vk:...`
  (`blocked_config: delivery platform 'vk' is not a known cron delivery
  target`). Домашний канал берётся из `VK_HOME_CHANNEL` / `home_channel`
  в конфиге шлюза.

## v1.6.4 (2026-10-30)

### Исправлено

- **Мусор `](](](](...` в конце сообщений**: парсер markdown открывал рамку
  `url_text` на каждой `[` и, не дождавшись `](`, в `_apply_fallback` дописывал
  `](` — текст с квадратными скобками без ссылок (справки `/help`, `[model]`,
  `[--flag]`) заканчивался простынёй `](](](](`. Теперь одиночная `]` закрывает
  незакрытую рамку `url_text` как литеральные `[...]`, а fallback для
  совсем незакрытой `[` печатает `]` вместо `](`.

## v1.6.3 (2026-10-12)

### Исправлено

- **Смертельный `auth_failed` при сетевых сбоях**: `_init_longpoll` помечал платформу
  fatal при любой неудаче `groups.getById` — включая транспортные ошибки (DNS, таймаут,
  обрыв соединения), когда `_vk_api_call_with_token` возвращает `None` без объекта ошибки.
  Кратковременный сбой DNS останавливал poll loop и watchdog (`_running = False`) и
  платформа замирала в `fatal` навсегда — требовался ручной рестарт гейтвея. Теперь fatal
  ставится только при настоящем отказе авторизации от API (коды 5, 15, 17, 19, 27, 28, 29);
  сетевые сбои переживаются штатной лестницей ретраев poll loop.

## v1.6.2 (2026-10-08)

### Исправлено

- **Кнопки подтверждения команд не резолвились**: VK доставляет `message_event`
  (нажатие callback-кнопки) только если событие включено в long-poll настройках
  сообщества. Плагин их не включал — нажатие «Разрешить» терялось, агент ждал
  300 с и падал в BLOCKED. `_init_longpoll` теперь при каждом старте выставляет
  `message_event=1` через `groups.setLongPollSettings`.

## v1.6.0 (2026-10-07)

### Добавлено

- **Кнопочное подтверждение команд**: запрос «⚠️ Hermes wants to run a command» теперь
  приходит в основной чат с inline-клавиатурой — «Разрешить один раз» / «На сессию» /
  «Всегда» / «Запрет» (набор кнопок определяет гейтвей). Нажатие резолвит ожидание
  напрямую (`resolve_gateway_approval`), карточка гасится, ответ — тостом в VK.
  Посторонний в групповом чате нажать не может: клик сверяется с владельцем сессии.
  Ввод `/approve` и `/deny` с клавиатуры работает по-прежнему.

## v1.5.1 (2026-10-07)

### Исправлено

- **Запросы на подтверждение команды** («⚠️ Hermes wants to run a command that needs your OK»
  и уведомление о таймауте) больше не уходят в reasoning-чат: они требуют ответа `/approve`
  и доставляются в основной чат.

## v1.5.0 (2026-10-07)

### Добавлено

- **`progressChatId`** — сообщения прогресса (буллы инструментов, heartbeat «⏳ Working»,
  уведомления о фоновых процессах: запуск/завершение/ошибка) маршрутизируются в отдельный
  reasoning-чат; финальные ответы остаются в основном.
- **`vk_send_file`** — тул отправки локального файла в чат: аудио приходит играемым голосовым
  сообщением, остальное — документом.
- **Голосовые сообщения** — транскрипция входящих голосовых через `VK_STT_URL` (Whisper-совместимый API).

## v1.4.3 (2026-07-03)

### Исправлено

- **`send_typing()`** — исправлена отправка индикатора "печатает" для сообществ:
  - `chat_id` приводится к целочисленному `peer_id`
  - добавлено персональное дросселирование вызовов, чтобы избежать флуд-контроля ВК (ошибка 9)
  - `group_id` передаётся только в личных диалогах (ВК требует для сообществ)
  - групповые чаты пропускаются: ВК либо не отображает индикатор, либо возвращает ошибку 10 при передаче `group_id`

## v1.4.2 (2026-07-02)

### Исправлено

- **Сигнатура `connect()`** — добавлен параметр `*, is_reconnect: bool = False` для соответствия контракту Gateway при реконнекте. Исправляет падение с `unexpected keyword argument` при переподключении.

## v1.4.1 (2026-06-25)

### Docs

- **`.env.example` актуализирован** под v1.4.0:
  - Добавлены секции: Single-account, Multi-account, Доступ, Уведомления
  - Multi-account: паттерн `VK_GROUP_TOKEN_{ID}` с примерами (`_DEFAULT`, `_SUPPORT`, `_SALES`)

## v1.4.0 (2026-06-25)

### Security

- **Токены только в .env** — удалена возможность хранения `token` в конфиге (`extra`):
  - Single-account: `os.getenv("VK_GROUP_TOKEN")` — fallback на `extra.token` убран
  - Multi-account: `os.getenv("VK_GROUP_TOKEN_{ID}")` — fallback на `accounts.*.token` убран
  - `validate_config()`: проверяет только `VK_GROUP_TOKEN` из окружения
- **Документация** — все примеры с `token:` в конфиге заменены на env-синтаксис
- **config_schema** — удалены поля `token` из plugin.yaml
- **Удалён плагин-дубль** `user-vk/vk` — урезанная копия оригинального плагина

## v1.3.0 (2026-06-10)

### Added

- **`send_carousel()`** — новый метод для отправки каруселей через `messages.send` с `template`
  - Поддерживает `format_data`, `keyboard`, `reply_to`
  - Карусель: горизонтально скроллируемые элементы (до 10) с заголовком, описанием, фото, кнопками
- **`platform_hint`** — теперь описывает:
  - `[[keyboard:...]]` синтаксис для встраивания клавиатур в `send_message`
  - Все типы кнопок (text, callback, open_link, location, vkpay, open_app) и цвета
  - Callback-маршрутизацию (`/vk_` / `/vk_callback:`)
  - Карусели через `send_carousel()`

## v1.2.0 (2026-06-03)

### Changed

- **Native Markdown formatting via `format_data`** — no more Unicode hacks!
  - `**bold**`, `*italic*`, `<u>underline</u>`, `[text](url)`, `***nested***`
  - `_format_content_raw()` returns `(plain_text, format_data_json)`
  - `format_data` JSON passed directly to `messages.send`, `messages.edit`
  - `send_keyboard()` and `_send_file_attachment()` captions also support format_data
  - `_apply_unicode_styling()` and Unicode maps marked as DEPRECATED (kept for compat)
  - `format_message()` now strips Markdown markers only — no character substitution
- Updated `platform_hint` to describe native formatting

### Added

- `_format_content_raw()` method returning `(plain_text, format_data)` tuple

## v1.1.0 (2026-06-03)

### Added

- **Markdown → VK formatting** (`format.py`): bold, italic, code, links, headers, lists, blockquotes, fenced code blocks, HTML sanitization
- **Inline Keyboard** (`keyboard.py`): VKKeyboard builder (10×4 buttons), `send_keyboard()`, `remove_keyboard()`, callback payload parsing
- **Access policies** (`policy.py`):
  - `dmPolicy`: open, allowlist, pairing (challenge code), disabled
  - `groupPolicy`: open, allowlist, disabled
  - `requireMention`: @mention requirement in group chats
- **Multi-account**: support for multiple community tokens with independent Long Poll loops
- **Media download** (`media.py`): inbound attachment download (photo, doc, audio, video, sticker, graffiti) to local cache
- **Image URL → attachment**: `send_image()` now downloads URLs and uploads as VK photos
- **Message editing/deletion**: `edit_message()`, `delete_message()` via VK API
- **Health probe**: `probe()` method returning `{ok, group_id, ts, ...}`
- **Rate limiter** (`ratelimit.py`): token-bucket throttling for send (5rps/20burst), api (3/5), upload (1/2), download (5/10)
- **tokenFile**: reading token from file (Docker secrets support)
- **Config schema**: `plugin.yaml` now documents all configuration parameters

### Changed

- `send()` now applies `format_vk_message()` automatically
- `VK_ALLOWED_USERS` / `VK_ALLOW_ALL_USERS` legacy env vars still supported
- `platform_hint` updated: messages support basic formatting
- Improved error resilience: fallback chains for image upload, scope-denied recovery

### Fixed

- `chat_type` duplicate determination in `_process_update` (was causing KeyError)
- `_send_semaphore` replaced with proper token-bucket rate limiter

## v1.0.0 (Initial)

- Basic VK Long Poll connection with watchdog
- Text sending/receiving
- Image file upload via `photos.getMessagesUploadServer`
- Document upload via `docs.getMessagesUploadServer`
- Forwarded message formatting
- Long Poll failure recovery (exponential backoff + long-recovery mode)
- Telegram + VK notifications for errors/recovery