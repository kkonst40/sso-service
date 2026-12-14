# svc-sso

Сервис учётных записей и аутентификации приложения [iChat](https://github.com/kkonst40/iChat).
`svc-sso` — единственный источник истины для логина, пароля и сессий
пользователя. Публичные данные профиля (никнейм, аватар, био, дата рождения)
принадлежат `svc-profile` и здесь не хранятся.

## Что делает сервис

- регистрирует пользователей и проверяет уникальность логина;
- аутентифицирует по логину и паролю;
- выпускает короткоживущий access-JWT и долгоживущий refresh-токен;
- хранит сессии в Redis, ротирует refresh-токены и обнаруживает их повторное
  использование;
- выполняет выход из текущего устройства или из всех устройств;
- меняет логин и пароль с подтверждением текущего пароля;
- публикует изменение логина в Kafka-топик `user-events` через outbox;
- предоставляет gRPC-API для получения логинов и проверки существования
  пользователей.

## Стек

- Go 1.27;
- PostgreSQL 17 (`sso-db`) — пользователи и outbox;
- Redis 8 (`sso-redis`) — refresh-сессии и индексы устройств;
- Kafka — producer топика `user-events` через outbox-relay;
- gRPC-сервер `UserService` для внутренних сервисов;
- JWT HS256 с общими `JWT_SECRET`, `JWT_ISSUER` и `JWT_AUDIENCE`;
- bcrypt для паролей.

## Хранение данных

### PostgreSQL

```text
users
  id             UUID PRIMARY KEY
  login          VARCHAR(20) UNIQUE
  password_hash  TEXT (bcrypt)
  login_version  BIGINT, растёт при каждой смене логина

outbox
  id, event_type, schema_version, message_key, payload,
  occurred_at, created_at, published_at, attempts,
  next_attempt_at, last_error
```

`login_version` нужен потребителям `user-events`, чтобы не применять
устаревшее событие смены логина.

### Redis

Сессии живут только в Redis. Ключи:

```text
session:<sid>            user_id, device_id, refresh_hash; TTL сессии
refresh:<hash>           sid текущего refresh-токена
rotated:<hash>           sid уже ротированного токена (tombstone)
grace:<hash>             новый токен на время multi-tab гонки
user_sessions:<uid>      набор sid пользователя
user_device:<uid>:<dev>  sid текущей сессии устройства
```

Хранится только SHA-256 хеш refresh-токена. Ротация выполняется атомарным
Lua-скриптом. Если старый refresh-токен предъявлен:

- внутри grace-окна — возвращается тот же новый токен, чтобы параллельные
  вкладки не разлогинивались;
- после grace-окна — это считается кражей: отзываются все сессии
  пользователя.

## HTTP API

Все эндпоинты публикуются через nginx по префиксу `/api/sso/`.
Защищённые ручки требуют `Authorization: Bearer <access-token>`.

```text
POST   /register
POST   /login
POST   /refresh
GET    /me
POST   /logout
PUT    /updatelogin
PUT    /updatepassword
DELETE /{id}
```

- `POST /register` — JSON `{ "login": "...", "password": "..." }`,
  успешный ответ `204 No Content`.
- `POST /login` — JSON `{ "login": "...", "password": "..." }` и
  обязательный заголовок `X-Device-Id` (UUID). Возвращает
  `{ "accessToken": "...", "expiresIn": 900 }`, refresh-токен кладётся в
  HttpOnly cookie `sso_refresh` с путём `/api/sso/`.
- `POST /refresh` — читает refresh-токен из cookie, ротирует его и
  возвращает новый access-токен с новой cookie.
- `GET /me` — проверка access-токена, отвечает `200 OK`.
- `POST /logout` — удаляет сессию устройства из `X-Device-Id`; если
  заголовка нет — удаляет все сессии пользователя. Cookie очищается.
- `PUT /updatelogin` — JSON `{ "login": "new_login", "password": "current" }`.
  Текущий пароль обязателен. Логин меняется вместе с `login_version` и
  записью `LOGIN_UPDATE` в outbox в одной транзакции.
- `PUT /updatepassword` — JSON
  `{ "current_password": "...", "new_password": "..." }`.
- `DELETE /{id}` — удалить можно только самого себя; сессии пользователя
  отзываются.

### Access-JWT

```json
{
  "id": "<user-id>",
  "userName": "<login>",
  "sid": "<session-id>",
  "iss": "issoapi",
  "aud": ["iclient"],
  "exp": 1760000000
}
```

Подпись HS256. По умолчанию access-токен живёт 15 минут, refresh-сессия —
30 дней, grace-окно ротации — 30 секунд. Значения задаются в корневом `.env`
через `JWT_ACCESS_TTL_MINUTES`, `REFRESH_TTL_DAYS`,
`REFRESH_GRACE_SECONDS`, `REFRESH_COOKIE`, `COOKIE_PATH`.

## gRPC API

Контракт — `proto/user.proto`, порт `GRPC_PORT` (по умолчанию `50051`).

```proto
service UserService {
  rpc Exist (ExistRequest) returns (ExistResponse);
  rpc GetUsersLogins (GetUsersLoginsRequest) returns (GetUsersLoginsResponse);
  rpc GetUsersIDs (GetUsersIDsRequest) returns (GetUsersIDsResponse);
}

message UserInfo {
  string id = 1;
  string login = 2;
  int64 login_version = 3;
}
```

- `Exist` — батч-проверка существования UUID;
- `GetUsersLogins` — логины по UUID;
- `GetUsersIDs` — UUID по логинам;
- неизвестные пользователи отсутствуют в ответе.

`svc-profile` использует этот API для ленивого создания профилей и
разрешения логинов. `svc-chat` и `svc-feed` ходят в `svc-profile`, а не в
`svc-sso` напрямую.

## События `user-events`

Топик описан в `docs/user-events.md`. Сейчас публикуется только
`LOGIN_UPDATE`, событий создания и удаления пользователя пока нет.

```json
{
  "id": "<event-id>",
  "type": "LOGIN_UPDATE",
  "schema_version": 1,
  "occurred_at": "2026-12-13T12:00:00Z",
  "payload": {
    "user_id": "<user-id>",
    "login": "new_login",
    "login_version": 42
  }
}
```

Kafka-key — `user_<user_id>`, поэтому события одного пользователя попадают в
одну партицию и сохраняют порядок. Запись в outbox и изменение пользователя
выполняются в одной транзакции. Outbox-relay опрашивает таблицу раз в
`OUTBOX_POLL_INTERVAL_MS` (по умолчанию 200 мс) батчами по
`OUTBOX_BATCH_SIZE` (по умолчанию 100). Доставка at-least-once, поэтому
потребители должны быть идемпотентны.

## Валидация учётных данных

- логин: 5–20 символов, только `A-Z`, `a-z`, `0-9`, `_`;
- пароль: 8–32 символа, буквы, цифры и `_!@#$%^&*()`;
- занятый логин возвращает `409 Conflict`;
- неверная пара логин/пароль — `401 Unauthorized`;
- неверный текущий пароль — `403 Forbidden`.

## Конфигурация

Переменные окружения лежат в `svc-sso/.env` и корневом `.env`:

| Переменная | Назначение |
| --- | --- |
| `REST_PORT` | HTTP-порт (`8081`) |
| `GRPC_PORT` | gRPC-порт (`50051`) |
| `DB_*`, `POSTGRES_*` | PostgreSQL |
| `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD`, `REDIS_DB` | Redis сессий |
| `KAFKA_HOST`, `KAFKA_PORT` | Kafka |
| `JWT_SECRET`, `JWT_ISSUER`, `JWT_AUDIENCE` | общий контракт JWT |
| `JWT_ACCESS_TTL_MINUTES` | время жизни access-токена |
| `REFRESH_TTL_DAYS` | время жизни refresh-сессии |
| `REFRESH_GRACE_SECONDS` | окно ротации для параллельных вкладок |
| `REFRESH_COOKIE`, `COOKIE_PATH` | имя и путь refresh-cookie |
| `OUTBOX_POLL_INTERVAL_MS`, `OUTBOX_BATCH_SIZE` | параметры outbox-relay |
| `CRED_*` | допустимые символы и длины логина/пароля |
| `ENV`, `LOG_LEVEL` | окружение и логирование |

## Миграции

```bash
make migrate-sso
```

или

```bash
go run ./cmd/migrate
```

Миграции встроены в бинарник через `migrations/embed.go`.

## Запуск в составе iChat

Сервис описан в корневом `docker-compose.yaml`:

- `sso-app` — HTTP `8081`, gRPC `50051`;
- `sso-db` — PostgreSQL, порт `5433`;
- `sso-redis` — Redis, порт `6380`;
- `sso-db-migrate` — одноразовые миграции.

nginx проксирует `/api/sso/` в `sso-app:8081`. Внутренние сервисы обращаются
к gRPC по адресу `sso-app:50051`.

## Границы ответственности

- `svc-sso` хранит логин, хеш пароля, `login_version` и сессии;
- никнейм, аватар, био и дата рождения хранятся в `svc-profile`;
- после смены логина `svc-sso` публикует `LOGIN_UPDATE`, а `svc-profile`
  обновляет денормализованную копию и выпускает `PROFILE_UPDATED` для
  `svc-chat` и `svc-feed`;
- удаление пользователя не публикует событие, поэтому связанные данные в
  других сервисах автоматически не удаляются.
