# Требование → тест → команда запуска

Каждый FR и NFR из RFC вынесен отдельно. Далее отдельно разобраны все подпункты
расширения команды 8 и правила работы источников из ДЗ. Один тест может проверять
несколько требований, поэтому его команда в таблицах повторяется.

## Подготовка

Команды выполняются из корня репозитория, где лежит `pyproject.toml`. Нужен uv,
для полного стенда — работающий Docker с Compose. Зависимости устанавливает uv.

```sh
uv sync --frozen --python 3.12
```

**Команды `uv run pytest ...` не требуют Docker.** Тесты с фикстурой `system`
поднимают настоящий временный PostgreSQL; HTTP источников и доставка RabbitMQ
управляются тестом. В проверках времени часы сдвигаются без ожидания 10 минут.

**Для `verify_stack.py` и `emulate.py` нужен полный стенд:**

```sh
uv run --no-dev python scripts/stack.py up
uv run --no-dev python scripts/stack.py ps
```

Запуск стенда создаёт `.env` из примера, сохраняя существующий файл. Флаг
`--env-file .env` передаёт настройки скриптам. `verify_stack.py` временно меняет
конфиг заглушек и может останавливать сервисы **своего тестового проекта**.
В конце он восстанавливает конфиг и запускает остановленные сервисы.

`--case` запускает только указанную проверку; флаг можно повторять. Без `--case`
запускаются все 16 проверок. Отчёт скрипта — `reports/acceptance.json`.

## Функциональные требования: FR-01…FR-13

| Требование | Что проверяется | Тест и команда запуска |
| --- | --- | --- |
| FR-01 — создание оффера | Оффер содержит выбранную станцию, пользователя и тариф; цена сохраняется при изменении условий. | `uv run pytest tests/test_requirements.py::test_offer_contains_station_tariff_user_and_frozen_price -q` |
| FR-02 — расчёт условий | На одной проверке: коэффициент дефицита 1,5, бесплатный период подписки 30 мин, отсутствие залога у trusted. | `uv run pytest tests/test_domain_payments.py::test_subscription_bug_in_starter_is_fixed tests/test_domain_payments.py::test_free_period_and_fractional_kopecks -q` |
| FR-03 — свежесть оффера | Истёкший оффер отклоняется при старте. | `uv run pytest tests/test_rental.py::test_expired_offer_rejected_atomically -q` |
| FR-04 — начало аренды | Потребление оффера создаёт один заказ и одну выдачу даже при 10 одновременных подтверждениях. | `uv run pytest tests/test_rental.py::test_ten_concurrent_acceptances_create_one_order -q` |
| FR-05 — информация об аренде | Оба GET возвращают тариф, время выдачи, длительность, растущую стоимость, оплачено и долг. | `uv run pytest tests/test_requirements.py::test_rental_info_http_contains_tariff_time_accrued_cost_and_debt -q` |
| FR-06 — возврат | Возврат закрывает аренду, финальный платёж равен стоимости; повтор возврата/callback не меняет результат. | `uv run pytest tests/test_rental.py::test_return_final_settlement_and_duplicate_callbacks -q` |
| FR-07 — регулярные списания | До возврата проходят два отдельных списания; второе покрывает только новый прирост стоимости. | `uv run pytest tests/test_requirements.py::test_two_periodic_payments_charge_only_new_accrual_before_return -q` |
| FR-08 — долг | Недостаток денег создаёт долг; отдельно проверяется долг при отказе payments. | `uv run pytest tests/test_rental.py::test_failed_charge_debt_then_new_attempt_after_top_up -q`<br>`uv run --no-dev --env-file .env python scripts/verify_stack.py --case payments_outage` |
| FR-09 — повторы долга | После подтверждённого отказа и пополнения проходит новая попытка того же платежа. | `uv run pytest tests/test_rental.py::test_failed_charge_debt_then_new_attempt_after_top_up -q` |
| FR-10 — выкуп при R | До первого расчётного срока выкупа нет. После ответа Payments или таймаута при долге этой аренды ≥ R фиксируем выкуп и сохраняем долг к оплате. | `uv run pytest tests/test_rental.py::test_buyout_uses_unpaid_debt_and_stops_accrual tests/test_buyout_debt_threshold.py -q` |
| FR-11 — фолбэк users | Без users нет подписки/статуса trusted: обычный залог, базовый бесплатный период и повышенная цена при дефиците. | `uv run pytest tests/test_sources.py::test_users_failure_uses_regular_deposit_and_no_subscription -q` |
| FR-12 — недоступность payments | При отключённом payments ПБ выдаётся, появляется долг; после включения списания завершаются. | `uv run --no-dev --env-file .env python scripts/verify_stack.py --case payments_outage` |
| FR-13 — один ПБ в одной аренде | При одновременных запросах двух пользователей единственный ПБ выдаётся только одному. | `uv run pytest tests/test_rental.py::test_one_bank_cannot_be_issued_to_two_users -q` |

## Нефункциональные требования: NFR-01…NFR-11

| Требование | Что проверяется | Тест и команда запуска |
| --- | --- | --- |
| NFR-01 — 10 новых заказов/с | За 30 с завершены 300 аренд, фактическая подача ≈10/с, errors и rental_failures пусты, SLO соблюдены. | `uv run --no-dev --env-file .env python scripts/emulate.py --rps 10 --seconds 30 --views 10 --output reports/nfr-load.json` |
| NFR-02 — 10 просмотров/заказ | В том же прогоне: completed_rentals=300, latency_ms.view.count=3000; служебные опросы считаются отдельно. | `uv run --no-dev --env-file .env python scripts/emulate.py --rps 10 --seconds 30 --views 10 --output reports/nfr-load.json` |
| NFR-03 — 1 КБ и бессрочное хранение ⚠ | **Частично:** заказ размером ≥1024 байт сохраняется после возврата и открытия нового пула БД. Бессрочное масштабирование этим не доказано. | `uv run pytest tests/test_requirements.py::test_order_over_1kb_is_retained_after_return_and_pool_reconnect -q` |
| NFR-04 — идемпотентность | Повтор старта, повтор платёжной команды/callback и повтор выдачи после рестарта не создают дубликаты. | `uv run pytest tests/test_rental.py::test_ten_concurrent_acceptances_create_one_order tests/test_rental.py::test_broker_redelivery_after_lost_publication_ack_cannot_charge_twice tests/test_stations.py::test_repeated_ejection_survives_application_restart -q` |
| NFR-05 — согласованность | Неизвестный платёж сверяется по прежнему ID; запоздалый возврат компенсирует переплату, повтор не возвращает деньги дважды. | `uv run pytest tests/test_rental.py::test_missing_callback_is_reconciled_via_get_with_same_attempt tests/test_review_regressions.py::test_late_return_refunds_actual_overpayment_idempotently -q` |
| NFR-06 — критичность stations | Отказ stations запрещает и новый оффер, и старт заранее созданного оффера; заказ не создаётся. | `uv run pytest tests/test_rental.py::test_stations_outage_prevents_new_offer tests/test_requirements.py::test_stations_outage_blocks_start_of_existing_offer -q` |
| NFR-07 — минутный кэш config | Запрос к config выполняется на 0, 60, 120 секунде, не раньше; при отказе остаётся последнее значение, в том числе после рестарта. | `uv run pytest tests/test_requirements.py::test_config_refreshes_at_60_seconds_and_not_earlier -q`<br>`uv run pytest tests/test_sources.py::test_config_retains_last_valid_value_after_outage tests/test_rental.py::test_config_survives_backend_restart_during_source_outage -q` |
| NFR-08 — LRU и TTL tariffs | Вытесняется давно не использованный ключ; default TTL=600 с, на границе просрочка даёт ошибку; смена TTL через config меняет границу. | `uv run pytest tests/test_sources.py::test_lru_evicts_least_recent_key -q`<br>`uv run pytest tests/test_requirements.py::test_tariff_expires_at_600_seconds_and_ttl_changes_through_config -q` |
| NFR-09 — эмулятор X/Y | Реальные HTTP-запросы при X=10, Y=10; при ошибке или нарушении p95 эмулятор завершается с ненулевым кодом. | `uv run --no-dev --env-file .env python scripts/emulate.py --rps 10 --seconds 30 --views 10 --output reports/nfr-load.json`<br>`uv run pytest tests/test_emulator.py::test_emulator_exit_code_enforces_latency_targets -q` |
| NFR-10 — тестирование надёжности | Бизнес-тесты и 16 сценариев полного стенда, включая переключение PostgreSQL и повторы. | `uv run pytest -q`<br>`uv run --no-dev --env-file .env python scripts/verify_stack.py` |
| NFR-11 — логи и метрики | HTTP-счётчики растут для 200/401, записывается latency; лог результата платежа содержит ID и статус. Отдельно проверяется учёт 429. | `uv run pytest tests/test_requirements.py::test_monitoring_counts_requests_errors_latency_and_logs_payment_results -q`<br>`uv run --no-dev --env-file .env python scripts/verify_stack.py --case overload` |

## Расширение команды 8: каждый пункт ДЗ

| Требование | Что проверяется | Тест и команда запуска |
| --- | --- | --- |
| ДЗ-8.1 — «Контролировать свежесть оффера» | Истёкшее предложение нельзя превратить в аренду. | `uv run pytest tests/test_rental.py::test_expired_offer_rejected_atomically -q` |
| ДЗ-8.2 — «Ручка с информацией об аренде и текущей накопленной стоимостью» | GET current и GET по ID возвращают актуальную стоимость и остальные сведения. | `uv run pytest tests/test_requirements.py::test_rental_info_http_contains_tariff_time_accrued_cost_and_debt -q` |
| ДЗ-8.3 — «Снимать платежи регулярно в течение аренды» | Два последовательных списания до возврата, без повторного взыскания уже оплаченной суммы. | `uv run pytest tests/test_requirements.py::test_two_periodic_payments_charge_only_new_accrual_before_return -q` |
| ДЗ-8.4 — «Если закончились средства — навесить долг» | После отказа INSUFFICIENT_FUNDS стоимость остаётся долгом. | `uv run pytest tests/test_rental.py::test_failed_charge_debt_then_new_attempt_after_top_up -q` |
| ДЗ-8.5 — «Периодические попытки списания долга» | После пополнения новая попытка проходит успешно; ID платежа прежний, номер попытки новый. | `uv run pytest tests/test_rental.py::test_failed_charge_debt_then_new_attempt_after_top_up -q` |
| ДЗ-8.6 — «Сумма выплат (долга) достигла R — завершить аренду, считать ПБ выкупленным» | R трактуется как неоплаченный долг этой аренды. При выкупе прекращаем начисления. Долг можно погасить после выкупа. | `uv run pytest tests/test_rental.py::test_buyout_uses_unpaid_debt_and_stops_accrual tests/test_buyout_debt_threshold.py -q` |
| ДЗ-8.7 — расширение целиком под нагрузкой | 100 аренд + одна проверка недостатка средств/пополнения; каждая аренда оплачивается до возврата, затем закрывается. | `uv run --no-dev --env-file .env python scripts/emulate.py --rps 10 --seconds 10 --views 10 --accelerated --rental-seconds 3 --debt-scenario --output reports/team8-load.json` |

## Источники: каждый пункт ДЗ

| Требование | Что проверяется | Тест и команда запуска |
| --- | --- | --- |
| stations — критичный источник | При недоступности запрещены оффер и старт. | `uv run pytest tests/test_rental.py::test_stations_outage_prevents_new_offer tests/test_requirements.py::test_stations_outage_blocks_start_of_existing_offer -q` |
| config — обновление каждую минуту | Обновляется точно через 60 с, а не на каждом запросе или раньше срока. | `uv run pytest tests/test_requirements.py::test_config_refreshes_at_60_seconds_and_not_earlier -q` |
| config — сохранение последней версии при отказе | Не теряет значение при ошибке источника и восстановлении backend. | `uv run pytest tests/test_sources.py::test_config_retains_last_valid_value_after_outage tests/test_rental.py::test_config_survives_backend_restart_during_source_outage -q` |
| tariffs — LRU | После a,b,a,c в кэше ёмкостью 2 остаются a,c. | `uv run pytest tests/test_sources.py::test_lru_evicts_least_recent_key -q` |
| tariffs — не использовать старше 10 минут | До 600 с старый тариф разрешён, на 600 с при отказе источника возникает ошибка. | `uv run pytest tests/test_requirements.py::test_tariff_expires_at_600_seconds_and_ttl_changes_through_config -q` |
| tariffs — TTL задаётся config | Изменение config на 60 с меняет срок актуальности, жёсткой константы 600 с нет. | `uv run pytest tests/test_requirements.py::test_tariff_expires_at_600_seconds_and_ttl_changes_through_config -q` |
| users — жадный прайсинг при отказе | Нет льгот подписки и trusted, сохраняются обычный залог и коэффициент дефицита. | `uv run pytest tests/test_sources.py::test_users_failure_uses_regular_deposit_and_no_subscription -q` |
| payments — долг и разрешение аренды при отказе | Аренда начинается при выключенном payments, возникает долг, после включения он оплачивается. | `uv run --no-dev --env-file .env python scripts/verify_stack.py --case payments_outage` |

## Что считать успешным запуском

Проверка этой матрицы: **56 тестов passed**, шесть выбранных сценариев ДЗ — PASS
([результат](test-results/2026-11-21/requirements-stack.json)).

- `pytest`: выбранные тесты — `passed`, код завершения 0.
- `verify_stack.py`: выбранный сценарий — `PASS`, в JSON `all_passed: true`.
- `emulate.py`: код завершения 0, `errors: {}`, `rental_failures: []`,
  `slo_violations: {}`. Для обычного прогона — 300 завершённых аренд и 3000 просмотров.
- Для расширенного прогона: `periodic_payment_verified: 101`,
  `debt_retry_verified: 1`, `completed_rentals: 101` — включая отдельную проверку долга.

Ускоренный эмулятор использует цену без бесплатного периода, списание каждые 0,5 с
и повтор долга через 1 с; сначала ждёт минутное обновление config. Это ускорение
тестового времени, а не обычные настройки сервиса. После него вернуть конфиг:

```sh
uv run --no-dev --env-file .env python -c 'import os, httpx; from rental.sources import DEFAULT_CONFIG; r = httpx.put("http://localhost:8104/internal/configs", headers={"X-Service-Token": os.getenv("SERVICE_TOKEN", "local-development-only")}, json=DEFAULT_CONFIG); r.raise_for_status()'
```

Команда берёт `SERVICE_TOKEN` из окружения. Backend подхватит
обычный конфиг при следующем минутном обновлении; для немедленного применения:

```sh
uv run --no-dev python scripts/stack.py restart backend
```

## Оговорки по покрытию

- **NFR-03 покрыт частично**: тест доказывает поддержку строки ≥1 КБ и сохранность
  завершённой аренды после переподключения к БД. Не доказывает бессрочный рост,
  ёмкость за несколько лет и автоматическое масштабирование.
- **Уточнение FR-10**: R — неоплаченный долг текущей аренды. В RFC написано
  «задолженность пользователя»; агрегирование только по текущей аренде уточнено
  отдельно. Уже оплаченные суммы не учитываются в пороге выкупа.
- `--case db_failover` проверяет синхронную репликацию и останавливает основную БД во время аренды. Очередное списание и возврат проходят на втором узле. `--case db_outage` проверяет ответ 503 при остановке обоих узлов.
- Старые нагрузочные результаты не перезапускались ради этой таблицы:
  они приведены в [отчёте о тестировании](TESTING.md).

Полный запуск быстрых тестов:

```sh
uv run pytest -q
```


### Восстановление платежей и ограничение повторов

`uv run pytest tests/test_payment_recovery.py -q` проверяет 15 сценариев (с параметризацией):
общая пауза по доле технических ошибок, одна пробная проверка для нескольких backend,
сохранение паузы после пересоздания контроллера, общий лимит запросов и медленное
возобновление. Проверяется, что опубликованная команда не повторяется до GET, 404
разрешает прежний ID, успешный GET не вызывает новое списание. Семь вариантов причин
отказа проверяют повторяемость, сохранение долга и ручной разбор постоянных ошибок.
Отдельные проверки подтверждают обновление той же строки charges при успехе,
идемпотентность callback, отсутствие горячего возврата команды в очередь и общую
паузу доставки callback при недоступности backend.

Проверка с реальной очередью:
`uv run --no-dev --env-file .env python scripts/verify_stack.py --case payments_outage --case delayed_callback --case broker_outage --case buyout`.
В этом скрипте интервал восстановления ускоряется до 1 с, штатное значение — 60 с.


### Несколько заказов одного пользователя после отказа Payments

`uv run pytest tests/test_debt_recovery_many_orders.py -q` — два сценария по шесть
пользователей и три завершённые аренды на каждого. До отказа у каждого есть подтверждённое
неуспешное списание на 13 ₽. Во время отказа возникают ещё две аренды с неоплаченной
стоимостью 26 ₽ и 39 ₽. Проверяется рост начислений, сохранение ожидающих операций,
общая пауза и автоматическое погашение всех 18 заказов после восстановления.
Во втором сценарии один пользователь остаётся без средств: остальные 15 заказов
завершают расчёты, затем после пополнения и ручного запуска оплаты погашаются оставшиеся три.
Проверяется точная сумма списаний (78 ₽ на пользователя), нулевой остаточный долг,
отсутствие повторных списаний при дублях команд/callback и восстановление потерянного
callback через GET. Планировщик работает через настоящий `Jobs.run`, PostgreSQL и
платёжный исполнитель реальные, HTTP и очередь заменены транспортами в памяти.
Интервалы восстановления и повторов завершённой аренды ускорены до 0,1 с. Docker не используется.


### Очерёдность списаний активной аренды

`uv run pytest tests/test_billing_debt_order.py -q` — четыре проверки: `billing_period`
1800 и 90 секунд берётся из config; даже старый ранний `next_retry_at` не вызывает
минутный повтор при нехватке денег; новое начисление отправляется после успешной оплаты
старого. Повторный отказ откладывает дальнейшее взыскание этой аренды до следующего
расчётного срока. Если есть несколько старых долгов, следующий не обходит предыдущий,
отклонённый из-за отсутствия средств. Платёжный ID сохраняется до известного результата.
Все проверки запускаются в Python с временным PostgreSQL, без Docker.


### Кнопка «Оплатить долг» и лимит допуска к новой аренде

`uv run pytest tests/test_manual_debt_payment.py tests/test_new_order_debt_limit.py -q`
проверяет погашение долгов по нескольким заказам пользователя, авторизацию,
повторы и одновременные запросы с Idempotency-Key, отсутствие двойного списания при
потере callback, сохранение заданий во время общей паузы, отсутствие досрочного начисления при ручной оплате,
постоянные ошибки без повторов. Для лимита проверяются долг ниже/равно/выше порога,
независимость от R, изменение лимита после оффера и перед выдачей, восстановление
доступа после оплаты. Уже выполненная станцией выдача с потерянным ответом
восстанавливается при изменении лимита или позднем отказе в залоге. После обновления БД для ещё не выданного ПБ сохраняется срок ожидания залога. Python и временный
PostgreSQL, без Docker; HTTP и очередь управляются тестом.


### Выкуп по неоплаченному долгу текущей аренды

`uv run pytest tests/test_buyout_debt_threshold.py -q`
Пример 3000 ₽ начислено, 2500 ₽ оплачено, 500 ₽ долга не завершает аренду при R=3000 ₽.
Проверяем выкуп после отказа и при полном отключении Payments, успешную оплату на пороге R,
возврат ПБ до истечения таймаута и однократный зачёт запоздалого платежа. Долги других аренд сохраняются.


### Три повтора после завершения и окно ошибок Payments

```sh
uv run pytest tests/test_closed_debt_retries.py tests/test_payment_error_ratio.py -q
```

13 проверок: три дополнительных повтора с интервалом час отдельно по каждой аренде,
сохранение счётчика после перезапуска, отсутствие ранних повторов, ручная оплата после
исчерпания лимита. Финальное списание, ручная оплата и техническая недоступность
не расходуют эти три попытки. Проверяется сохранение залога до погашения долга.

Для общей паузы проверяются окно 30 минут, минимум 10 завершённых обращений, строгий
порог >20%, исключение старых ошибок, настройка окна через Config и единая проверка
восстановления между backend. Нехватка денег не считается технической ошибкой;
поздний дубликат уведомления не добавляет повторный результат в статистику.


### Станции, репликация очереди и архив WAL

На запущенном тестовом стенде:

```sh
uv run --no-dev --env-file .env python scripts/verify_stack.py --case stations_critical --case api_broker_failover --case wal_archive
```

Проверяем счётчик доступных ПБ и ответ 404 для неизвестной станции, оплату и возврат при одновременном отключении одного backend и лидера очереди, а также запись полного сегмента WAL. Границу хранения и защиту сегмента от перезаписи проверяет `uv run pytest tests/test_wal_archive.py`. Внешний ключ тарифа и переход со старой схемы проверяет `uv run pytest tests/test_upgrade.py`.
