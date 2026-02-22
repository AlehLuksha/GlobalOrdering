# GlobalOrdering — упорядоченная обработка сообщений Azure Service Bus по OrderNum

Azure Function (.NET 8), которая обрабатывает сообщения из подписки топика **в порядке пользовательского свойства** (по умолчанию `OrderNum`), а не в порядке поступления.

## Концепция

Подробное описание — в [docs/CONCEPT.md](docs/CONCEPT.md).

Кратко:

- Сообщения приходят из топика/подписки в произвольном порядке.
- У каждого сообщения — пользовательское свойство **OrderNum** (long) и ключ последовательности: **SessionId** или свойство (напр. **OrderNumSequenceName**). В рамках одной последовательности OrderNum возрастает (1, 2, 3…).
- Функция группирует сообщения по ключу последовательности, внутри каждой группы сортирует по OrderNum и обрабатывает строго по возрастанию.
- При пропуске номера в последовательности используется таймаут: после истечения ожидание прекращается и обработка продолжается.

## Структура проекта

- **GlobalOrdering** — проект Azure Functions (isolated worker, .NET 8).
- **OrderedProcessorFunction** — timer-triggered функция (по умолчанию раз в минуту).
- **OrderedMessageProcessor** — сервис: приём из Service Bus, буфер, сортировка по OrderNum, обработка по порядку.
- **OrderedProcessorOptions** — настройки (connection, топик, подписка, имя свойства OrderNum, имя свойства ключа последовательности, таймаут, размер батча).

## Настройка

В **local.settings.json** (или в настройках приложения в Azure) задайте:

| Параметр | Описание |
|----------|----------|
| `ServiceBusConnection` | Строка подключения к namespace Service Bus |
| `TopicName` | Имя топика |
| `SubscriptionName` | Имя подписки |
| `OrderPropertyName` | Имя свойства с порядковым номером long (по умолчанию `OrderNum`) |
| `SequenceKeyPropertyName` | Имя свойства с ключом последовательности (напр. `OrderNumSequenceName`). Пусто — используется SessionId |
| `MissingOrderTimeoutSeconds` | Секунды ожидания перед пропуском отсутствующего номера (по умолчанию 60) |
| `MaxBatchSize` | Максимум сообщений за один цикл (по умолчанию 100) |

## Запуск локально

1. Установите [Azure Functions Core Tools](https://learn.microsoft.com/azure/azure-functions/functions-run-local) и .NET 8 SDK.
2. В `local.settings.json` укажите `ServiceBusConnection`, `TopicName`, `SubscriptionName`.
3. Выполните:
   ```bash
   cd GlobalOrdering
   dotnet build
   func start
   ```

## Кастомизация обработки

По умолчанию в `OrderedMessageProcessor` сообщение только логируется. Чтобы подставить свою логику:

- Наследуйте `OrderedMessageProcessor` и переопределите `ProcessMessageAsync`, или
- Замените регистрацию в DI на свой класс/делегат, вызывающий ваш обработчик после сортировки.

## Таймер

Расписание по умолчанию: `0 */1 * * * *` (каждую минуту). В Azure измените атрибут `TimerTrigger` в `OrderedProcessorFunction.cs` на нужный cron (например, каждые 30 секунд: `0,30 * * * * *`).

## Два варианта и тесты производительности

В решении есть два варианта FnApp для сравнения:

- **GlobalOrdering.Sessions** — упорядочивание через сессии Service Bus (SessionId = SequenceKey). Подписка с Requires Session = true.
- **GlobalOrdering.ExternalBuffer** — внешний буфер в Azure Table Storage (PartitionKey = SequenceKey, RowKey = OrderNum).

Тест на **10 000 сообщений:** проект **GlobalOrdering.PerformanceTests**. Отправка во входной топик, приём из выходной подписки, замер времени и msg/s. Подробности — в [docs/BRANCHES.md](docs/BRANCHES.md).

## Лицензия

MIT.
