# Исполнение через тестовый канал A (TBPO-17)

`python -m executor.execution` — отдельный worker для queued из executor_db.
Kafka читает executor-consumer. Поддерживается синхронный демонстрационный
канал A. Это собственный тестовый HTTP-контракт, а не контракт Т-Банка или
готового внешнего провайдера.

## Полное демо

Из корня репозитория:

```sh
docker compose up -d --wait postgres executor-postgres kafka
docker compose build payment payment-worker payment-consumer executor executor-consumer executor-worker executor-publisher demo-channel
docker compose run --rm payment alembic upgrade head
docker compose run --rm executor alembic -c executor-alembic.ini upgrade head
docker compose --profile demo up -d --wait payment executor payment-worker payment-consumer executor-consumer demo-channel executor-worker executor-publisher
```

Профиль demo явно включает worker исполнения и имитатор. Без него обычный запуск
проекта сохраняет команды в queued. Payment: 127.0.0.1:8000; имитатор: 127.0.0.1:18080,
Swagger `/docs`. Имитатор не подключается к банкам.

Отправить POST /payments из корневого README, меняя только recipient:

| recipient | Результат executor | Виртуальное списание |
|---|---|---|
| demo-success или обычный получатель | succeeded | Сумма одной операции |
| demo-decline | failed, DEMO_DECLINED | 0 |
| demo-timeout | unknown, CHANNEL_TIMEOUT | Сумма записана, ответ задержан |

Имитатор хранит SQLite в постоянном томе demo_channel, файл /state/channel.sqlite3.
Запись результата и виртуального списания атомарна. Повтор attempt_id с тем же
нормализованным запросом возвращает прежний результат; другое тело даёт 409.
Перезапуск контейнера сохраняет журнал. Тесты используют отдельные SQLite-файлы.
Это локальный имитатор, а не платёжная инфраструктура.

TBPO-21 сохраняет исход и событие AttemptResult в executor outbox одной транзакцией.
TBPO-22 публикует результат в attempt.events отдельным процессом. Consumer Payment
из TBPO-23 применяет первый результат: succeeded, failed или needs_review для unknown.
GET /payments/{id} отражает новый статус и outcome попытки.
Сверка и подписанные callbacks описаны в [RESULTS.md](RESULTS.md). Они создают
уточнения v2 и включаются после обновления Payment по TBPO-32.

Миграция outbox дозаполняет события для существующих завершённых попыток,
используя исходные идентификаторы, время результата и причину. После остановки
старых worker при обновлении выполните `python -m executor.backfill`: команда
подбирает результаты, записанные старой версией после миграции. Она безопасна при
повторе и параллельном запуске, не вызывает канал. На попытку сохраняется один
результат этого этапа. Downgrade отказывается удалять outbox с событиями.

## Публикация результата (TBPO-22)

Локально запускайте `python -m executor.publisher`, в Compose -
`docker compose up -d executor-publisher` после обновления схемы executor.
Один проход блокирует одну строку outbox через FOR UPDATE SKIP LOCKED. Publisher
передаёт сохранённые payload и ключ payment_id, ждёт подтверждения Kafka и только
затем фиксирует published_at. Повторы сохраняют event_id, время и исход.

Доставка at-least-once. Если Kafka приняла событие, а commit БД не состоялся,
оно будет отправлено повторно. Consumer Payment дедуплицирует его по event_id.
Producer использует acks=all и enable_idempotence=True. После ошибки процесс
закрывает producer и переподключается. Зависшее закрытие завершает процесс,
Compose перезапускает его. SIGINT/SIGTERM прерывает ожидание очереди.

Настройки EXECUTOR_PUBLISHER_SEND_TIMEOUT (5 секунд на проход, включая БД),
EXECUTOR_PUBLISHER_POLL_INTERVAL (0.5), EXECUTOR_PUBLISHER_RETRY_INTERVAL (1),
EXECUTOR_PUBLISHER_SHUTDOWN_TIMEOUT (5) читаются из окружения. При увеличении
таймаутов увеличьте stop_grace_period. Масштабирование -
`docker compose up -d --scale executor-publisher=2 executor-publisher`.

## Захват и сохранение

1. Просроченные in_progress переводятся в unknown/EXECUTION_LEASE_EXPIRED.
2. Одна queued блокируется FOR UPDATE SKIP LOCKED. Состояние in_progress,
   случайный lease_token и lease_expires_at фиксируются до HTTP-вызова.
3. HTTP выполняется вне транзакции с общим дедлайном и таймаутами клиента.
4. Результат сохраняется только для того же token, in_progress и действующего
   lease. Терминальный или просроченный результат поздний ответ не перезапишет.

Часы lease берутся из PostgreSQL. Другие worker не выбирают in_progress.
Масштабирование: `docker compose --profile demo up -d --scale executor-worker=2 executor-worker`.
Токен защищает запись результата; провайдер также обязан поддерживать
идемпотентность внешнего вызова по attempt_id.

Подтверждённый ответ с совпадающим attempt_id завершает попытку succeeded/failed.
Таймаут, ошибка связи, HTTP не 200, неверный ответ или другой ID дают unknown.
pending/unknown из корректного ответа также дают unknown. Другие каналы не
вызываются: unknown/UNSUPPORTED_CHANNEL. В логах worker только ID и тип ошибки.

При падении после захвата неизвестно, успел ли уйти запрос. При падении после
списания, но до commit результата, исход также неизвестен. По истечении lease
такие попытки становятся unknown при следующем проходе worker. Они не возвращаются
в queued, не вызываются повторно и не переключаются на другой канал автоматически.
После timeout имитатор может показывать succeeded через GET — это ожидаемый повод
для будущей сверки, а не доказательство отказа.

Повтор Kafka-команды не сбрасывает state. SIGINT/SIGTERM прекращает новые захваты;
текущий вызов и операции БД ограничены таймаутами. Если все worker остановлены,
обработка истёкших lease возобновится при запуске. Миграция вниз отказывается
удалять новую схему при наличии не-queued попыток, сохраняя результаты.

## HTTP-контракт имитатора

POST /attempts, обязательный `Idempotency-Key: <attempt_id>`. Тело:

```json
{"attempt_id":"UUID","payment_id":"UUID","channel_id":"A","amount_minor":125000,"currency":"RUB","recipient":"demo-success"}
```

Сумма — строго integer 1..9223372036854775807. Новый запрос и идентичный повтор:
200 с одним и тем же ответом:

```json
{"attempt_id":"UUID","outcome":"succeeded","reason_code":"DEMO_APPROVED","provider_operation_id":"UUID"}
```

Другое тело прежнего attempt_id: 409; отсутствующий/неверный ключ и невалидные
данные: 422. Ошибки используют стандартный detail FastAPI.
GET /attempts/{attempt_id}: сохранённый ответ или 404, без списания.
Адаптер принимает outcome succeeded/failed/pending/unknown, обязательные reason_code
(1–100 символов) и provider_operation_id (1–255); лишние поля отклоняются.

## Настройки

| Переменная | По умолчанию |
|---|---|
| EXECUTOR_CHANNEL_A_BASE_URL | http://127.0.0.1:18080 |
| EXECUTOR_EXECUTION_REQUEST_TIMEOUT | 5 секунд |
| EXECUTOR_EXECUTION_DATABASE_TIMEOUT | 5 секунд |
| EXECUTOR_EXECUTION_LEASE_SECONDS | 60 секунд |
| EXECUTOR_EXECUTION_POLL_INTERVAL | 0.5 секунды |
| DEMO_CHANNEL_DATABASE | /tmp/tbank-channel-a.sqlite3 (Docker: /state/channel.sqlite3) |
| DEMO_CHANNEL_DELAY_SECONDS | 8 секунд для demo-timeout |

Lease должен превышать request timeout + два DB timeout; настройки проверяются
при старте. При увеличении таймаутов увеличьте stop_grace_period. HTTP redirects
и неявные прокси окружения отключены у CLI worker. Другому провайдеру нужен
адаптер к его согласованному контракту, одной замены URL недостаточно.

## Восстановление после остановки процесса (TBPO-40)

После запуска полного демо из раздела выше поднимите два исполнителя с общей
БД Executor и отдельный процесс сверки. Команда `ps` покажет обе реплики.

```sh
docker compose --profile demo --profile reconciliation up -d --scale executor-worker=2 executor-worker executor-reconciliation
docker compose --profile demo ps executor-worker
```

Для воспроизводимого теста достаточно PostgreSQL Executor и Kafka. Из корня
репозитория, в окружении с установленными зависимостями проекта, выполните:

```sh
docker compose up -d --wait executor-postgres kafka
docker compose run --rm kafka-init
TEST_EXECUTOR_DATABASE_URL=postgresql+asyncpg://executor:executor@127.0.0.1:55433/postgres \
TEST_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092 \
python -m pytest -q services/executor/tests/test_process_recovery.py
```

Тест создаёт временную БД и SQLite-журнал имитатора A. Он сам запускает два
процесса Executor и останавливает первый после фиксации списания, пока попытка
ещё в `in_progress`. Второй дожидается истечения десятисекундной аренды и
сверяет статус с тем же журналом. Ожидается один POST, одно списание и два
события для одного `attempt_id`: `unknown / EXECUTION_LEASE_EXPIRED`, затем
`succeeded` с версией состояния 2. Тест также имитирует потерю подтверждения
Kafka для второго события и проверяет повторную доставку с исходным `event_id`.
