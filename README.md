# PayFlow

Асинхронный сервис платежей на Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2, asyncpg, PostgreSQL, Alembic и FastStream с RabbitMQ.

## Запуск

Нужны Docker с BuildKit и Docker Compose v2. Порты 8000, 5432 и 5672 должны быть свободны на localhost. В новом клоне создайте файл настроек.

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps -a
```

Контейнер `migrate` выполняет `alembic upgrade head` и завершается с кодом 0. API зависит от миграции, consumer дополнительно ждёт RabbitMQ. Базы и очереди сохраняются в именованных томах. Ключ и пароли в примерах подходят только для локальной разработки. Замените `API_KEY` перед открытием доступа к сервису.

### Демо без внешнего webhook

Для примеров ниже запустите вариант с локальным получателем. Его можно запустить сразу вместо обычного варианта. Дополнительный файл разрешает consumer обращаться к хосту `receiver` внутри сети Compose.

```bash
docker compose -f compose.yaml -f compose.demo.yaml up -d --build
```

Создание платежа с примером ключа из `.env.example`.

```bash
curl -i http://localhost:8000/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: local-dev-key' \
  -H 'Idempotency-Key: order-42' \
  -d '{
    "amount": "1250.50",
    "currency": "RUB",
    "description": "Заказ 42",
    "metadata": {"order": 42},
    "webhook_url": "http://receiver:8080/hook"
  }'
```

Пример ответа HTTP 202.

```json
{"payment_id":"1e115ba8-3883-406f-ac70-cd021dea7df0","status":"pending","created_at":"2026-12-13T10:00:00Z"}
```

Подставьте фактический UUID и запросите состояние через несколько секунд.

```bash
curl -i -H 'X-API-Key: local-dev-key' http://localhost:8000/api/v1/payments/1e115ba8-3883-406f-ac70-cd021dea7df0
docker compose -f compose.yaml -f compose.demo.yaml logs receiver consumer
```

GET возвращает также сумму, валюту, описание, metadata, webhook_url, processed_at и notified_at. Время в UTC. Сумма положительна, до двух знаков после точки, валюты RUB/USD/EUR. Неверный API-ключ даёт 401, неизвестный UUID — 404, ошибка валидации или отсутствие Idempotency-Key — 422.

Повторите POST с тем же ключом и данными. Вы получите тот же ID, время создания и текущий статус. Измените сумму с тем же ключом для проверки 409. Для проверки DLQ укажите новый ключ и путь `/fail` вместо `/hook`. Получатель трижды ответит 503. Платёж сохранит результат шлюза, а notified_at останется null.

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages
docker compose exec postgres psql -U payflow -c 'SELECT payment_id, stage, attempt, available_at, published_at, handled_at, error FROM outbox ORDER BY available_at'
docker compose -f compose.yaml -f compose.demo.yaml down
```

## Гарантии и границы транзакций

1. **Приём.** В одной транзакции API вставляет платёж со статусом pending и запись outbox для шлюза. Уникальный индекс и INSERT ON CONFLICT защищают и от конкурентных POST. При конфликте сравнивается SHA-256 нормализованного тела с сортировкой ключей JSON и суммой в формате 0.00. Ключ глобальный для единственного клиента. API может принимать платежи при недоступном брокере.
2. **Публикация.** В процессе consumer работает цикл публикации. Он выбирает одну готовую строку через FOR UPDATE SKIP LOCKED и отправляет постоянное сообщение через стандартный прямой обменник RabbitMQ в durable-очередь payments.new. В message_id передаётся UUID строки outbox. Включены mandatory, исключение при возврате сообщения и publisher confirms. Только Basic.Ack позволяет заполнить published_at. При недоступности брокера повторяем без ограничения с паузой 1, 2, 4, …, 64 с. Частичный индекс охватывает неопубликованные записи.
3. **Повторная доставка.** Сбой после публикации до COMMIT допускает повторную отправку с тем же UUID. Один обработчик FastStream читает состояние этапа из PostgreSQL и блокирует строку события и платёж через FOR UPDATE. Строка outbox одновременно служит журналом дедупликации. При заполненном handled_at повтор завершится без внешних вызовов. Уникальность (payment_id, stage, attempt) дополнительно защищает от дублирования этапа. ACK следует за COMMIT. При ошибке БД обработчик откатывает транзакцию, выдерживает паузу и делает NACK с возвратом в очередь.
4. **Шлюз.** Задержка 2–5 с, примерно 90% succeeded и 10% failed. Решение вычисляется по хешу UUID, поэтому для того же платежа оно стабильно при повторном вызове. Отказ в оплате считается окончательным бизнес-результатом. Итог, processed_at, handled_at и задание webhook фиксируются атомарно.
5. **Webhook.** Тот же consumer выполняет HTTP POST с payment_id, status, amount, currency, processed_at и заголовком Idempotency-Key, равным payment_id. Таймаут 5 с, успех при 2xx. При успехе сохраняется notified_at. Редиректы отключены, при соединении проверяется публичность IP. LOCAL_WEBHOOK_HOST разрешает отдельный доверенный хост для разработки.
6. **Ошибки.** На каждый этап отводятся три попытки всего. При технической ошибке завершение текущего события и новая запись outbox с задержкой 1 с, затем 2 с фиксируются вместе. После третьего сбоя через тот же механизм подтверждённой публикации отправляется диагностическое событие в payments.dlq. При исчерпании попыток шлюза платёж становится failed и планируется уведомление. Ошибка webhook не запускает шлюз заново. Для некорректного формата события настроена маршрутизация через dead-letter exchange.

Гарантия доставки — **at least once**. Между успешным внешним вызовом и COMMIT возможен сбой. Реальный шлюз должен поддерживать идемпотентность по payment_id, а получатель webhook должен сохранять ключ и результат обработки атомарно. Для простоты транзакция удерживает блокировки во время ограниченных по времени внешних вызовов. Это ограничивает пропускную способность. История outbox сохраняется, в промышленной версии потребуется политика хранения с учётом срока возможной повторной доставки.

## Разработка и тесты

В корне проекта с созданным .env, Python 3.12 и запущенным Docker выполните:

```bash
docker compose up -d --wait postgres rabbitmq
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
alembic upgrade head
alembic check
python -m pytest -q
ruff check payflow migrations tests
```

Тесты создают отдельные временные схемы PostgreSQL и эксклюзивные очереди RabbitMQ. Они проверяют конкурентные POST, откат при ошибке outbox, конфликт ключей, конкуренцию издателей, отсутствие подтверждения, ошибку маршрутизации, повтор после COMMIT до ACK, потерю подтверждения публикации, HTTP retry и фактическую доставку в DLQ. Для запуска приложения без контейнеров API и consumer используйте в двух терминалах `uvicorn payflow.api:app --reload` и `python -m payflow.worker`. Предварительно остановите одноимённые сервисы Compose.

Если сборка выполняется за TLS-прокси с доверенным системным CA, можно передать его только на время установки зависимостей.

```bash
docker build --secret id=ca,src=/etc/ssl/certs/ca-certificates.crt -t payflow:dev .
docker compose -f compose.yaml -f compose.demo.yaml up -d --no-build
```
