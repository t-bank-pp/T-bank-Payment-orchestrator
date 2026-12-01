# T-bank Payment orchestrator

Учебный оркестратор синтетических платежей: Payment выбирает канал и управляет
маршрутом, Executor вызывает A/B/C и уточняет неизвестный исход. У сервисов
отдельные PostgreSQL; команды и результаты передаются через Kafka. Реальных
банковских интеграций и денежных списаний нет.

- [Запуск полного стенда](#запуск-полного-стенда)
- [Swagger и чтение платежа](#api-и-история-попыток)
- [Правила маршрутизации и настройки](docs/ROUTING.md)
- [Сравнение cheapest/weighted, seed 20261201](docs/routing-comparison.md) · [данные и снимки решений](docs/routing-comparison.json)
- [Проверки, группы и отчёты CI](TESTING.md)
- [Executor: исполнение и lease](services/executor/EXECUTION.md) · [сверка и callbacks](services/executor/RESULTS.md) · [каналы A/B/C](services/executor/CHANNELS.md)
- [Панель платежей на локальном стенде](http://127.0.0.1:8000/panel/payments) — фильтр по статусу, попытки и причины выбора маршрута.

## Схема системы

```mermaid
flowchart LR
    Client[Клиент] --> API[Payment API]
    API --> PDB[(payment_db: платежи, попытки, решения, inbox/outbox, здоровье каналов)]
    PDB --> PW[Payment worker: публикация и восстановление]
    PW --> KC[Kafka: attempt.commands]
    KC --> EC[Executor consumer]
    EC --> EDB[(executor_db: попытки, lease, inbox/outbox)]
    EDB --> EW[Executor workers]
    EW --> Channels[Имитаторы A / B / C]
    Channels --> Ledgers[(Отдельные журналы операций)]
    Channels --> CB[Подписанные callbacks]
    CB --> EDB
    ER[Executor reconciliation] -->|GET исходного канала| Channels
    ER --> EDB
    EDB --> EP[Executor publisher]
    EP --> KE[Kafka: attempt.events]
    KE --> PC[Payment consumer]
    PC --> PDB
```

1. `POST /payments` проверяет данные и `Idempotency-Key`. В общей транзакции
   создаются платёж, решение, попытка и команда outbox. При временном отсутствии
   маршрута сохраняется `routing`, без попытки и команды.
2. Payment worker публикует сохранённую команду. Ключ партиции — `payment_id`.
   Executor фиксирует команду в inbox и создаёт `queued` до подтверждения offset.
3. Executor берёт попытку с lease, вызывает адаптер исходного канала вне транзакции
   БД и сохраняет исход вместе с событием outbox. Имитатор использует `attempt_id`
   как ключ операции и хранит результат на диске.
4. Payment consumer проверяет корреляцию, записывает inbox, результат и статистику.
   Успех завершает платёж. Отказ плательщика завершает его без нового канала.
   Только подтверждённый технический отказ с явным разрешением Executor создаёт
   следующую попытку и команду атомарно, исключая уже испробованные каналы.
5. При `unknown` платёж получает `needs_review`. Executor выполняет GET на том же
   канале или принимает подписанный callback. Уточнение публикуется версией 2,
   затем обновляет ту же попытку в Payment. Новый канал при неизвестном исходе не вызывается.

Изменение Payment с попыткой и outbox, а также применение результата с inbox и
запасным маршрутом выполняются в одной транзакции. Publisher ждёт ACK Kafka перед
отметкой `published_at`; сбой между ACK и commit допускает дубль. Inbox и
идемпотентность каналов обеспечивают обработку повторов. Это доставка **at-least-once**,
без общей транзакции Kafka/PostgreSQL. Исходные команды остаются в outbox для
проверки корреляции и восстановления.

## Демо одной командой

Из корня репозитория с Python 3.9+ и Docker Compose 2.24.4+ выполните:

```sh
python scripts/showcase.py
```

Команда собирает образы, создаёт отдельный стенд с чистыми БД, журналами и Kafka,
применяет миграции и проверяет два платежа через HTTP. Первый показывает повтор
POST с тем же ключом. Для второго имитатор A перестаёт принимать новые операции:
Payment переключается на B. В консоли появятся ID обоих платежей и ссылка на
карточку с объяснением перехода. Порт панели выбирается автоматически.

Затем запускается сравнение cheapest/weighted на одинаковых 80 синтетических платежах
с seed 20261201 и отдельной БД для каждой стратегии. В выводе указаны комиссии,
доля успехов, среднее число попыток и номер одного платежа с разными решениями.
После показа панель остаётся доступной. Для удаления только этого стенда выполните
команду `down -v`, напечатанную в начале прогона. Каждый новый запуск изолирован
от предыдущих.

## Запуск полного стенда

Нужен Docker Compose v2. Команды выполняются из корня репозитория.

```sh
export COMPOSE_PROFILES=demo,channels,reconciliation
# Пустое значение включает динамический выбор вместо старого фиксированного канала.
export PAYMENT_FIXED_CHANNEL_ID=
export PAYMENT_ROUTING_STRATEGY=cheapest

docker compose build
docker compose up -d --wait postgres executor-postgres kafka
docker compose run --rm payment alembic upgrade head
docker compose run --rm executor alembic -c executor-alembic.ini upgrade head
docker compose up -d --wait
```

Swagger Payment: <http://127.0.0.1:8000/docs>, Executor: <http://127.0.0.1:8001/docs>.
Каналы A/B/C: порты 18080/18081/18082, у каждого есть `/docs`.
Профиль `reconciliation` запускает сверку для неизвестных исходов, включая C.
Для отдельного показа callbacks C используется [инструкция каналов](services/executor/CHANNELS.md).

Kafka с хоста — `127.0.0.1:19092`, из контейнеров — `kafka:9092`.
`kafka-init` создаёт `attempt.commands` и `attempt.events`: по три партиции и одной
реплике. Это локальный одинарный брокер с PLAINTEXT, опубликованный только на loopback.
PostgreSQL Payment/Executor с хоста — 55432/55433; внутри — `postgres:5432` и
`executor-postgres:5432`. Настройки всех процессов Payment задаются одинаково
через `PAYMENT_CHANNELS` и `PAYMENT_ROUTING_STRATEGY` в Compose.

Миграции выполняются явно до запуска приложений. `/health/live` проверяет процесс,
`/health/ready` — соединение с БД; проверка readiness не заменяет миграции.
Остановить стенд с сохранением данных: `docker compose stop`.

## API и история попыток

```sh
curl -i http://127.0.0.1:8000/payments \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-payment-001' \
  -d '{"amount_minor":125000,"currency":"RUB","recipient":"demo-success"}'

# Подставить payment_id из ответа POST.
curl http://127.0.0.1:8000/payments/PAYMENT_ID
```

POST возвращает `202` и `{"payment_id":"UUID"}` после commit БД; ответ не ждёт Kafka
или списания. Сумма — строго целое JSON-число от 1 до 9223372036854775807 копеек,
валюта — `RUB`, получатель — 1–255 символов после `strip()`. Ключ обязателен,
длина 1–100 после `strip()`. Лишние поля, float, boolean, строки вместо суммы и
пустые значения дают `422`.

Повтор того же нормализованного ключа и тела возвращает прежний ID, попытки и
снимок решения, даже после изменения настроек. Другое валидное тело с тем же
ключом даёт `409 IDEMPOTENCY_CONFLICT`; некорректное тело проверяется раньше и даёт
`422`. Несуществующий UUID в GET — `404 PAYMENT_NOT_FOUND`, некорректный UUID —
`422`, внутренний сбой — `500 INTERNAL_ERROR` без подробностей БД.

GET возвращает сумму, получателя, статус, последний `routing_decision` и попытки
по возрастанию `number`. У попытки видны `channel_id`, `outcome`, `reason_code`,
`decision`, `duration_ms`, `fallback_allowed`, `recovery_count`. В `decision`
сохранены выбранный канал, ограничения альтернатив, цена, показатели, стратегия
и причина перехода. У старых записей без распознаваемого снимка `decision=null`.
Ключ идемпотентности и хеш запроса в GET не выдаются.

## Выбор и восстановление

По умолчанию выбирается самый дешёвый доступный канал, при равенстве — A, B, C
в порядке имени. Правила [cheapest/weighted](docs/ROUTING.md) учитывают сумму,
настройку доступности, предыдущие попытки и защиту от сбоев. Демо-цены и лимиты
настраиваются; они не являются тарифами банка.

После пяти последовательных подтверждённых технических отказов или более 50%
таких отказов в последних 20 результатах канал исключается на 30 секунд. Затем
допускается одна пробная попытка на все экземпляры Payment. Дубли событий не
увеличивают статистику; уточнение заменяет вклад прежнего результата.

Payment worker также проверяет потерянные результаты. После ожидания 30 секунд
с момента публикации он повторяет исходную команду с прежними `event_id` и
`attempt_id`. Executor повторно публикует последний сохранённый результат,
не выполняя новый POST каналу. После трёх повторов и дополнительного ожидания
Payment ставит `needs_review`, сохраняя возможность принять поздний результат.
Неподтверждённая публикация во время недоступности Kafka не расходует этот лимит.
Уже известный `unknown` остаётся на сверке Executor, без повторного исполнения.

Результаты v1 и уточнения v2 декодируются общим пакетом `libs/contracts`.
Некорректные сообщения и конфликты сохраняются в локальные журналы отклонений;
offset подтверждается после commit состояния или отклонения. Ошибка БД/commit
offset приводит к повтору. Метаданные допустимости переключения и длительности
принимаются из [совместимых Kafka headers TBPO-36](docs/ROUTING.md#контракт-результатов-executor).
Старое событие без заголовков никогда не разрешает запасной маршрут.

## Сравнение стратегий

После установки Python-зависимостей и запуска PostgreSQL одна команда создаёт
две временные базы, применяет миграции, воспроизводит один поток и удаляет базы.
Нужно право `CREATE DATABASE`; обычные данные стенда не изменяются.

```sh
TEST_DATABASE_URL=postgresql+asyncpg://payment:payment@127.0.0.1:55432/postgres \
  python -m payment.compare_routes --seed 20261201 --payments 500 \
  --output docs/routing-comparison.json
```

[Результат](docs/routing-comparison.md) содержит долю успехов, среднее число
попыток, комиссию и конкретное различающееся решение. JSON хранит SHA-256 входного
потока, параметры каналов и снимки решений. Прогон использует реальные сценарии
Payment/PostgreSQL и синтетические ответы каналов, с виртуальным временем.
Фактические RPS и p95 HTTP измеряются отдельно в задаче QA TBPO-47.

## Разработка и проверки

Python 3.12, установка из корня:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.lock
python -m pip install --no-deps -e . -e libs/contracts -e services/executor
cp .env.example .env
```

```sh
ruff check .
ruff format --check .
mypy
mypy --config-file libs/contracts/pyproject.toml libs/contracts/contracts

TEST_DATABASE_URL=postgresql+asyncpg://payment:payment@127.0.0.1:55432/postgres \
TEST_EXECUTOR_DATABASE_URL=postgresql+asyncpg://executor:executor@127.0.0.1:55433/postgres \
TEST_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092 pytest -q
```

[TESTING.md](TESTING.md) описывает подготовку топиков, группы, JUnit и сводку CI.
Без тестовых переменных соответствующие интеграционные проверки пропускаются;
полный прогон и CI должны пройти без пропусков. Тесты создают отдельные базы,
обычные worker на время прогона остановлены.

`services/payment/src/payment` содержит API, маршрутизацию, применение результатов,
восстановление и publisher/consumer. `services/executor` — исполнение, адаптеры,
сверку и callbacks; `libs/contracts` — версии сообщений. `outbox`/`inbox` принадлежат
каждому сервису отдельно, внешних ключей между БД сервисов нет.

Зависимости закреплены в `requirements.lock` и `requirements-dev.lock`.
При изменении схемы проверяются миграции и `alembic check` обоих сервисов.
