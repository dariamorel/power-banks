# Аренда пауэрбанков — команда 8

Реализация по `ADR.md` и исходной заготовке
[smatskevich/hse-sd-hw1-var2](https://github.com/smatskevich/hse-sd-hw1-var2).

## Запуск

Нужны Docker с Compose и Python 3.12+ с uv для тестов/эмулятора.

```sh
cp .env.example .env
uv sync --frozen --python 3.12
docker compose up --build -d
curl http://localhost:8000/health
```

Swagger: http://localhost:8000/docs, метрики: http://localhost:8000/metrics.
RabbitMQ Management: http://localhost:15672 (локальные rental/rental).

Основной backend, payments, stations, tariffs, users и config работают отдельными
процессами. PostgreSQL доступен только backend. Payments — учебная заглушка без
доступа к PostgreSQL, с собственным файловым журналом для восстановления результатов.
В Compose используются постоянные volumes. Остановка без удаления данных:
`docker compose down`. Команда `docker compose down -v` удаляет учебные данные.

## Пример аренды

Деньги — целые копейки, время — UTC. Для локальной демонстрации применяется
подписанный токен пользователя, полноценная регистрация не входит в заготовку.

```sh
TOKEN=$(uv run python scripts/issue_token.py alice)
curl -X POST http://localhost:8000/v1/offers \
  -H "Authorization: Bearer $TOKEN" -H 'Idempotency-Key: first-offer' \
  -H 'Content-Type: application/json' -d '{"station_id":"station-1"}'
```

Скопировать `id` оффера в `OFFER_ID`:

```sh
curl -X POST "http://localhost:8000/v1/offers/$OFFER_ID/orders" \
  -H "Authorization: Bearer $TOKEN"
curl http://localhost:8000/v1/orders/current -H "Authorization: Bearer $TOKEN"
```

Начало возвращает созданный заказ в `starting`. Выдача и платежи асинхронны.
Узнать `powerbank_id` можно после перехода заказа в `active`.
Имитация физического возврата (подставить `POWERBANK_ID`):

```sh
curl -X POST http://localhost:8101/internal/return-powerbank \
  -H 'X-Service-Token: local-development-only' -H 'Content-Type: application/json' \
  -d "{\"station_id\":\"station-1\",\"powerbank_id\":\"$POWERBANK_ID\"}"
```

Stations отправит backend время физического возврата. Заказ закроется немедленно,
финальный платёж и освобождение залога выполнятся отдельно.
Итог: `GET /v1/orders/{orderId}`; `payment_status=settled` означает завершённые расчёты.
Чужие офферы и заказы недоступны по токену другого пользователя.

## Правила команды 8

- Оффер действует 300 секунд (`offer_ttl`), срок проверяется при старте в транзакции.
- Текущая аренда содержит тариф, время начала, накопленную стоимость, оплаты, долг,
  время следующего списания.
- Списания идут каждые `billing_period` секунд, по умолчанию 1800.
- Неоплаченная стоимость становится долгом. Резерв залога сам по себе долг не создаёт.
- После подтверждённого отказа новая попытка назначается через `retry_interval`.
  Повтор доставки использует прежний ID попытки. Неизвестный результат проверяется
  через GET, пока он не выяснен, новая попытка не начинается.
- Стоимость считается пропорционально времени **после** бесплатного периода,
  округляется до копейки. Это выбранное допущение из-за ошибки расчёта в заготовке.
- Порог `max_debt_R` означает **оплачено + долг конкретной аренды**. При достижении
  порога аренда становится `bought_out`, дальнейшие начисления прекращаются,
  непогашенная сумма продолжает взыскиваться. Значение задаётся в копейках.
- `users` недоступен: без подписки и доверенного статуса. Stations критичен.
- Config обновляется раз в минуту, при отказе используются последние значения.
  Tariffs — ограниченный LRU, просроченный тариф не используется.

## Тесты и нагрузка

```sh
uv run pytest -q
uv run ruff check src tests scripts
uv run python scripts/emulate.py --rps 10 --seconds 30 --views 10
```

Эмулятор отправляет новые аренды с постоянной частотой, а не ждёт завершения
предыдущей. Отчёты: `reports/load.json`, `reports/load.html` (график p95).
Для ускоренного теста регулярных списаний на **отдельном чистом тестовом стенде**:

```sh
uv run python scripts/emulate.py --rps 10 --seconds 10 --views 10 \
  --accelerated --rental-seconds 3
```

Флаг меняет тариф заглушки: бесплатный период 0, цена 3600 ₽/ч,
период списаний .5 секунды. Ждёт минутного обновления config перед нагрузкой.
Эти изменения предназначены только для тестового стенда, сохраняются в volumes.
Вернуть обычные значения можно через `/internal/configs` и `/internal/tariffs/{id}`.

CI запускает unit/integration-тесты на PostgreSQL, затем полный Compose-стенд
с RabbitMQ и эмулятор. Его отчёты сохраняются как artifacts.
Фактическое состояние локальной проверки — в [docs/TESTING.md](docs/TESTING.md).

## Проверка отказов

Все тестовые административные ручки защищены `X-Service-Token` из `.env`.

```sh
# Имитировать отказ платежей, затем восстановление:
curl -X PUT http://localhost:8105/internal/faults \
  -H 'X-Service-Token: local-development-only' -H 'Content-Type: application/json' \
  -d '{"offline":true,"delay_ms":0}'
# Для восстановления отправить offline=false.
# Для users/config/tariffs/stations заменить порт на 8103/8104/8102/8101.
```

Баланс учебного пользователя: `PUT http://localhost:8105/internal/balances/alice`,
тело `{"amount":0}` (копейки). После появления долга задать положительный баланс
и дождаться повторного списания. В журнале backend видны отложенные операции,
в `/metrics` — HTTP-задержки и статусы ответов.

## Ограничения

Это учебный стенд, payments не подключён к реальному банку. Заглушка хранит
файловый журнал под блокировкой, её нельзя масштабировать на независимые копии
с разными журналами. Основной backend допускает несколько экземпляров с одной БД.
Ограничение одновременно обслуживаемых HTTP-запросов задаёт `MAX_CONCURRENT_REQUESTS`.
В Compose один PostgreSQL: автоматическое переключение на реплику из ADR пока
не реализовано. Численные SLO latency не выдаются за подтверждённые без замеров.
