# Два варианта FnApp и тесты производительности

Репозиторий содержит **два варианта** реализации упорядоченной обработки (по OrderNum в рамках SequenceKey) и **общий проект тестов** для сравнения производительности на 10 000 сообщениях.

## Вариант 1: Сессии Service Bus (SessionId = SequenceKey)

**Проект:** `GlobalOrdering.Sessions`

- Подписка на топике должна быть с **Requires Session = true**.
- Отправители задают **SessionId = SequenceKey** (и свойство OrderNum).
- Процессор вызывает `AcceptNextSessionAsync`, получает сообщения одной сессии, сортирует по OrderNum в памяти, пересылает в выходной топик.
- Масштабирование: несколько инстансов FnApp обрабатывают разные сессии параллельно; порядок сохраняется внутри каждой сессии.

**Запуск:**

```bash
cd GlobalOrdering.Sessions
func start
```

**Настройки (local.settings.json):** ServiceBusConnection, TopicName, SubscriptionName, OutputTopicName, OrderPropertyName, MaxBatchSize.

---

## Вариант 2: Внешний упорядоченный буфер (Azure Table Storage)

**Проект:** `GlobalOrdering.ExternalBuffer`

- Обычная подписка (без сессий).
- **Фаза Ingest:** приём сообщений из подписки → запись в таблицу (PartitionKey = SequenceKey, RowKey = OrderNum с паддингом).
- **Фаза Drain:** чтение из таблицы по партициям по порядку RowKey → отправка в выходной топик → удаление строки.
- Масштабирование: несколько инстансов могут писать в таблицу; для строгого порядка по SequenceKey нужна одна логика чтения (один инстанс или блокировка по партиции).

**Запуск:**

```bash
cd GlobalOrdering.ExternalBuffer
func start
```

**Настройки:** ServiceBusConnection, TableStorageConnectionString (или AzureWebJobsStorage), TopicName, SubscriptionName, OutputTopicName, TableName, SequenceKeyPropertyName, OrderPropertyName, MaxBatchSize.

---

## Тесты производительности (10 000 сообщений)

**Проект:** `GlobalOrdering.PerformanceTests`

- Один тест: отправка 10 000 сообщений во входной топик (с SessionId = SequenceKey и OrderNum), затем приём из выходной подписки до 10 000 сообщений или таймаут.
- Замеряются: время отправки (msg/s), время приёма из выхода (msg/s), общее время end-to-end.
- Конфигурация через переменные окружения (или user secrets): `ServiceBusConnection`, `TopicName`, `OutputTopicName`, `OutputSubscriptionName`, при необходимости `OrderPropertyName`, `SequenceKeyPropertyName`, `BenchmarkMessageCount` (по умолчанию 10 000), `BenchmarkSequenceCount` (по умолчанию 10).

**Запуск теста:**

```bash
cd GlobalOrdering.PerformanceTests
dotnet test --logger "console;verbosity=detailed"
```

Перед запуском:

1. Создайте топики и подписки в Service Bus:
   - Вход: топик `TopicName`, подписка (для **Sessions** — с Requires Session = true).
   - Выход: топик `OutputTopicName`, подписка `OutputSubscriptionName` (для приёма тестом).
2. Запустите **один** из вариантов FnApp (Sessions или ExternalBuffer) с теми же TopicName, SubscriptionName, OutputTopicName.
3. Задайте те же значения в переменных окружения для теста (или в local.settings.json при запуске через `func`/тест).

**Сравнение:**

- Запустите FnApp **Sessions** → выполните тест → зафиксируйте время и msg/s.
- Остановите, очистите входную подписку (или используйте новый топик/подписку).
- Запустите FnApp **ExternalBuffer** → выполните тест → зафиксируйте время и msg/s.
- Сравните результаты.

---

## Ветки Git (опционально)

Логику можно разделить по веткам:

- **main** — текущий проект GlobalOrdering (in-memory буфер без сессий).
- **feature/sessions** — основная реализация из проекта GlobalOrdering.Sessions (сессии).
- **feature/external-buffer** — основная реализация из проекта GlobalOrdering.ExternalBuffer (таблица).

В текущей структуре оба варианта сосуществуют в одном решении; тесты общие и запускаются при любом выбранном варианте FnApp.
