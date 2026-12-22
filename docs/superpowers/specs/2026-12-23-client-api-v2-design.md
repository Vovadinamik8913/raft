# Дизайн Part 4 v2: контракт «Распределённое KV-хранилище — клиентский API»

Дата: 2026-12-23. Ветка: `feat/4`. Заменяет спеку `2026-12-22-cas-lock-design.md`
(v1 реализована, но контракт REST-слоя изменился).

## Цель и источник истины

Привести клиентский REST API к фиксированному контракту — OpenAPI 3.1
«Распределённое KV-хранилище — клиентский API», предоставленному владельцем
проекта. Контракт встраивается в бинарь дословно
(`internal/server/openapi.json`) и является нормой для путей, тел, кодов
ошибок и формулировок. Фоновая теория — глава 9 книги Бёрнса (аренда,
версионная защита), механика Raft — v1 спека и существующий код.

Наследуется из v1: команда в логе с меткой `evaluated_at` (детерминизм TTL
на репликах), waiter-механика результатов по уникальному ID команды после
commit, ожидание commit в `AddEntries`, валидационный стиль 422.

## Утверждённые решения

1. **307 Location**: новый флаг `--advertise` (по умолчанию
   `http://localhost:<port>`); лидер вшивает свой URL полем `leader_url` в
   каждый AppendEntries; фолловер запоминает его в `State.LeaderURL` и
   отвечает `307` с `Location: <leaderURL><path>?<query>` на POST-запросы,
   когда он не лидер.
2. **`leader_not_ready`** (только `/lock`, `/release`): узел — лидер, чей
   стартовый NoOp текущего term ещё не закоммичен. KV-записи не гейтятся.
3. **GET `/query`**: локальное чтение при непустом логе; свежий узел с
   пустым логом — 307 к лидеру (если известен) или 503 `leader_unknown`.
4. **Надгробия аренд**: истечение и освобождение оставляют запись
   `{owner_id, retired}` — повторное использование освобождённого/истёкшего
   токена и повторный `/release` дают 412 `owner_retired` до следующего
   захвата другим токеном.

## REST-контракт (сводка; норма — OpenAPI)

| Метод | Путь | Тело | 200 | Ошибки |
|-------|------|------|-----|--------|
| POST | `/query` | `{key, value}` | `{"leader_log_index": N}` | 307, 409 `entry_lost`, 503 `leader_unknown`/`apply_timeout`, 422 |
| GET | `/query?key=` | — | `{key, value}` (value может быть null) | 307, 404 `not_found`, 503 `leader_unknown`, 422 |
| POST | `/cas` | `{key, expected, new}` | `{"leader_log_index": N}` | 307, 404 `not_found`, 409, 412 `mismatch`, 503, 422 |
| POST | `/lock` | `{key, owner_id, ttl}` | `{"leader_log_index": N}` | 307, 409, 412 `lease_held`/`owner_retired`, 503 (+`leader_not_ready`), 422 |
| POST | `/release` | `{key, owner_id}` | `{"leader_log_index": N}` | 307, 409, 412 `owner_retired`/`lease_changed`, 503 (+`leader_not_ready`), 422 |

- Тела ошибок: `{"error": "<код>"}` — машинные коды. 422 — прежний
  `HTTPValidationError`. 307 — заголовок `Location`, тела нет.
- Все POST подтверждаются после commit (`leader_log_index` — индекс
  применённой записи). Таймаут/5xx не означают отмену; клиент не повторяет
  POST автоматически.
- `GET /lock` отсутствует; `DELETE /lock` и `/lock/renew` заменены
  объединённым `/lock` (захват или продление) и `/release`.
- Валидация: ключ KV может быть пустым (как в Part 3); `key`/`owner_id`
  аренды непустые; `ttl` — число секунд, `0 < ttl ≤ 86400`; `expected`/`new`
  — любые JSON, обязательны.

## CAS v2

`{key, expected, new}`: отсутствующий (в том числе никогда не писанный) ключ
не создаётся — 404 `not_found`. `expected = null` совпадает только с
сохранённым JSON `null`. Несовпадение — 412 `mismatch`, значение не
меняется. Совпадение — атомарная запись `new` (любой JSON, включая `null`).
Удаления и TTL через `/cas` нет; TTL в `/query` нет.

**Семантическое равенство JSON**: `null`/`bool`/`string` — точное;
числа — по числовому значению (`42 == 42.0`, точный `big.Rat`); массивы —
по упорядоченному равенству элементов; объекты — по множеству ключей и
равенству значений (порядок ключей не важен); `true ≠ 1` (типы различаются).

## Аренда (lease)

Отдельное от KV пространство имён в машине состояний: `store.leases`, без
префиксов и пересечений с `store.values`. Запись аренды —
`{owner_id, expires_at}` или надгробие `{owner_id, retired}`. `expires_at`
вычисляется из `evaluated_at + ttl_ms` в команде (детерминизм, наследие v1).

- **acquire** (`/lock`): активна своя аренда → продление (новый TTL от
  `evaluated_at`); активна чужая → 412 `lease_held`; надгробие или истёкшая
  запись с этим же токеном → 412 `owner_retired` (токен отработан); иначе —
  захват, надгробие перезаписывается. Действующая аренда переживает смену
  лидера (TTL детерминирован по логу).
- **release** (`/release`): активна своя → освобождение, пишется надгробие
  (повторный release — `owner_retired`, не идемпотентен по статусу);
  активна чужая → 412 `lease_changed` (версия изменилась); надгробие,
  истёкшая или отсутствующая запись → 412 `owner_retired`.
- `owner_id` — одноразовый токен одного захвата; после освобождения,
  истечения или неопределённого ответа клиент обязан генерировать новый.
  Сервер обнаруживает повторное использование best-effort — пока хранится
  надгробие/истёкшая запись.
- Клиентские правила дедлайнов (монотонные часы, работа только после 200,
  прекращение до `отправка + ttl`, продление до прежнего дедлайна) —
  документируются в README; сервером не проверяются.

## Узел

- `NewRaftNode(id, peers, advertiseURL)`; `config` валидирует `--advertise`
  как `http(s)://host:port`, по умолчанию `http://localhost:<port>`.
- `dto.AppendEntriesRequest` получает поле `leader_url`; лидер заполняет его
  своим `advertise`, фолловер при принятии лидера сохраняет в
  `State.LeaderURL` (сбрасывается при повышении term, остановке, смене
  лидера).
- Ошибки узла → коды REST: `ErrNotLeader` → 307 (лидер известен) или 503
  `leader_unknown`; `ErrLeadershipLost` → 409 `entry_lost`;
  `ErrNotReady` (NoOp не закоммичен) → 503 `leader_not_ready` — только для
  аренды; `context.DeadlineExceeded` → 503 `apply_timeout`; остановка узла →
  503 `leader_unknown`.
- `node.CAS(ctx, key, expected, new)` → результат (исход) + `leader_log_index`;
  `node.LeaseAcquire/LeaseRelease(ctx, key, ownerID[, ttlMS])` → исход +
  индекс; `node.Put` возвращает индекс. Если фиксация успела к моменту
  ошибки — возвращается фактический исход (наследие v1).

## Машина состояний (`internal/kv`)

- KV-значения: без TTL (формат Part 3), `values map[string]json.RawMessage`.
- Команда `cas`: `{type, id, key, expected, new, evaluated_at}` → исходы
  `swapped | mismatch | not_found` (детерминированы при применении).
- Команда `lease`: `{type, op: acquire|release, id, key, owner_id,
  ttl_ms, evaluated_at}` → исходы `ok | lease_held | owner_retired |
  lease_changed`.
- `Apply` возвращает `{ID, Outcome}`; узел записывает результат только при
  живом ждущем (механика v1). `kv.EqualJSON` — семантическое равенство.
- Результаты операций по-прежнему удаляются ждущим на всех путях выхода.

## Пакеты

- `internal/kv` — v2: `EqualJSON`, CAS v2, команды аренды, надгробия.
- `internal/lease` (новый, вместо `internal/lock`) — кодирование команд
  аренды, константы исходов.
- `internal/dto` — `CASInput{key, expected, new}`, `LeaseInput{key,
  owner_id, ttl}`, `ReleaseInput{key, owner_id}`, `WriteOutput{
  leader_log_index}`, `leader_url` в AppendEntries.
- `internal/core` — `node.CAS/LeaseAcquire/LeaseRelease/Put` с индексом,
  `ErrNotReady`, `LeaderURL()`, `HasLog()`, advertise.
- `internal/controller` — обработчики контракта: 307, машинные коды,
  `{leader_log_index}`.
- `internal/config` — `--advertise`.
- `internal/server` — маршруты `/cas`, `/lock`, `/release`; OpenAPI —
  контракт владельца дословно (4 пути).
- `README.md` (контракт, правила дедлайнов, примеры `curl -L`, флаг),
  `AGENTS.md` (новый флаг).

## Судьба v1

История коммитов сохраняется; v2 — коммитами поверх. Удаляются: v1-эндпоинты
`/cas` (старая семантика), `/lock`, `/lock/renew`, `DELETE /lock`, `GET
/lock`, `internal/lock`, ttl в `POST /query`, echo-ответ `POST /query` (→
`{leader_log_index}`). Переписываются тесты v1 этих поверхностей. Части 1–3
не затрагиваются, кроме документированного изменения ответа `POST /query`.

## Тесты

- `internal/kv`: `EqualJSON` (все типы, `42`/`42.0`, `true`≠`1`, порядок
  ключей и массивов); исходы CAS (404-семантика, `expected=null` ↔
  сохранённый null, mismatch без изменения); все переходы аренды с
  надгробиями (продление, `lease_held`, повторное использование токена,
  повторный release, `lease_changed`), граница истечения по `evaluated_at`.
- `internal/core`: исходы после commit; конкурентный захват — один
  победитель; `leader_not_ready` до commit NoOp; потеря лидерства и
  таймаут без применения; waiter-механика без утечек.
- `internal/server`: все коды и тела ошибок; `Location` при 307 (включая
  GET от свежего узла); фолловер; валидация; OpenAPI = 4 пути и схемы
  контракта.
- Финал: `go vet ./...`, `go test ./...`, `go test -race ./...`,
  `go build ./...`, `make lint`; ручная проверка кластера: запись через
  фолловер `curl -L` (307), CAS/аренда, истечение TTL, смена лидера.

## Ограничения и не-цели

- Чтения не линеаризуемы; GET от свежего узла перенаправляется, от
  отстающего — локальные (могут быть устаревшими).
- Аренда не fencing-токен для внешних систем (по контракту).
- Обнаружение повторного использования токена — best-effort (пока хранится
  надгробие); правила дедлайнов — на клиенте.
- Состояние в памяти; `/add_entries`, `/show_log`, `/log`, `/status`
  остаются служебными без изменений.
