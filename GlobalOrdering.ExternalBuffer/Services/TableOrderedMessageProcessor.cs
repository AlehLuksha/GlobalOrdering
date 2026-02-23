using System.Collections.Concurrent;
using Azure;
using Azure.Data.Tables;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace GlobalOrdering.ExternalBuffer.Services;

/// <summary>
/// Вариант 2: внешний упорядоченный буфер (Azure Table Storage).
/// Приём: получаем сообщения из подписки, пишем в таблицу (PartitionKey=SequenceKey, RowKey=OrderNum).
/// Выдача: по каждой последовательности читаем из таблицы по порядку RowKey, пересылаем в выходной топик, удаляем строку.
/// </summary>
public class TableOrderedMessageProcessor
{
    private readonly ServiceBusClient _sbClient;
    private readonly OrderedProcessorOptions _options;
    private readonly ILogger<TableOrderedMessageProcessor> _logger;
    private readonly ConcurrentDictionary<string, long> _nextExpectedBySequence = new();

    public TableOrderedMessageProcessor(
        ServiceBusClient sbClient,
        IOptions<OrderedProcessorOptions> options,
        ILogger<TableOrderedMessageProcessor> logger)
    {
        _sbClient = sbClient;
        _options = options.Value;
        _logger = logger;
    }

    private async Task<TableClient> GetTableClientAsync()
    {
        if (string.IsNullOrEmpty(_options.TableStorageConnectionString))
            throw new InvalidOperationException("TableStorageConnectionString is not set.");
        
        // Создать таблицу в случае, если она не существует
        var table = new TableClient(_options.TableStorageConnectionString, _options.TableName);
        await table.CreateIfNotExistsAsync().ConfigureAwait(false);
        return table;
    }

    /// <summary>Фаза 1: принять сообщения из подписки и записать в таблицу.</summary>
    public async Task IngestFromSubscriptionAsync(CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_options.TopicName) || string.IsNullOrEmpty(_options.SubscriptionName))
            return;

        var table = await GetTableClientAsync();
        var receiver = _sbClient.CreateReceiver(_options.TopicName, _options.SubscriptionName, new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.PeekLock });
        var orderProp = _options.OrderPropertyName;
        var seqProp = _options.SequenceKeyPropertyName;

        try
        {
            var batch = await receiver.ReceiveMessagesAsync(_options.MaxBatchSize, TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
            foreach (var msg in batch)
            {
                if (!TryGetOrderNum(msg, orderProp, out var orderNum))
                {
                    await receiver.DeadLetterMessageAsync(msg, "InvalidOrderNum", "Missing or invalid OrderNum.", cancellationToken).ConfigureAwait(false);
                    continue;
                }
                var sequenceKey = GetSequenceKey(msg, seqProp);
                if (string.IsNullOrEmpty(sequenceKey))
                {
                    await receiver.AbandonMessageAsync(msg, null, cancellationToken).ConfigureAwait(false);
                    continue;
                }
                var rowKey = orderNum.ToString("D20");
                var entity = new TableEntity(sequenceKey, rowKey)
                {
                    ["MessageId"] = msg.MessageId,
                    ["Body"] = msg.Body?.ToArray() ?? Array.Empty<byte>(),
                    ["SessionId"] = msg.SessionId ?? "",
                    ["EnqueuedTime"] = msg.EnqueuedTime.UtcDateTime,
                };
                foreach (var p in msg.ApplicationProperties)
                    entity[p.Key] = p.Value;
                try
                {
                    await table.AddEntityAsync(entity, cancellationToken).ConfigureAwait(false);
                    await receiver.CompleteMessageAsync(msg, cancellationToken).ConfigureAwait(false);
                }
                catch (RequestFailedException ex) when (ex.Status == 409)
                {
                    await receiver.CompleteMessageAsync(msg, cancellationToken).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            await receiver.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>Фаза 2: из таблицы прочитать по порядку и отправить в выходной топик.</summary>
    public async Task DrainTableToOutputAsync(CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_options.OutputTopicName))
            return;

        var table = await GetTableClientAsync();
        var sender = _sbClient.CreateSender(_options.OutputTopicName);
        var orderProp = _options.OrderPropertyName;

        try
        {
            var partitionKeys = await GetPartitionKeysAsync(table, cancellationToken).ConfigureAwait(false);
            foreach (var partitionKey in partitionKeys)
            {
                if (!_nextExpectedBySequence.TryGetValue(partitionKey, out var nextExpected))
                {
                    var minInTable = await GetMinOrderNumForPartitionAsync(table, partitionKey, cancellationToken).ConfigureAwait(false);
                    if (minInTable == null)
                        continue;
                    nextExpected = minInTable.Value;
                    _nextExpectedBySequence[partitionKey] = nextExpected;
                }

                var rowKeyMin = nextExpected.ToString("D20");
                var filter = $"PartitionKey eq '{partitionKey}' and RowKey ge '{rowKeyMin}'";
                var batch = new List<TableEntity>();
                var drainBatchSize = _options.MaxBatchSize;
                await foreach (var entity in table.QueryAsync<TableEntity>(filter, drainBatchSize, null, cancellationToken))
                {
                    batch.Add(entity);
                }
                if (batch.Count == 0) continue;

                var ordered = batch.OrderBy(e => e.RowKey).ToList();
                foreach (var entity in ordered)
                {
                    var orderNum = long.Parse(entity.RowKey);
                    if (orderNum > _nextExpectedBySequence[partitionKey])
                        break;
                    var body = (byte[]?)entity["Body"] ?? Array.Empty<byte>();
                    var outMsg = new ServiceBusMessage(BinaryData.FromBytes(body))
                    {
                        MessageId = (string?)entity["MessageId"] ?? Guid.NewGuid().ToString(),
                        SessionId = partitionKey
                    };
                    if (entity.TryGetValue(orderProp, out var op)) outMsg.ApplicationProperties[orderProp] = op;
                    await sender.SendMessageAsync(outMsg, cancellationToken).ConfigureAwait(false);
                    await table.DeleteEntityAsync(entity.PartitionKey, entity.RowKey, entity.ETag, cancellationToken).ConfigureAwait(false);
                    _nextExpectedBySequence[partitionKey] = orderNum + 1;
                }
            }
        }
        finally
        {
            await sender.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>После перезапуска приложения _nextExpectedBySequence пуст; берём минимальный OrderNum по партиции из таблицы. Результаты запроса возвращаются упорядоченными по RowKey, поэтому достаточно первой записи.</summary>
    private static async Task<long?> GetMinOrderNumForPartitionAsync(TableClient table, string partitionKey, CancellationToken ct)
    {
        await foreach (var entity in table.QueryAsync<TableEntity>($"PartitionKey eq '{partitionKey}'", 1, new[] { "RowKey" }, ct))
            return long.TryParse(entity.RowKey, out var orderNum) ? orderNum : null;
        return null;
    }

    private static async Task<List<string>> GetPartitionKeysAsync(TableClient table, CancellationToken ct)
    {
        var keys = new HashSet<string>();
        await foreach (var entity in table.QueryAsync<TableEntity>(cancellationToken: ct))
            keys.Add(entity.PartitionKey);
        return keys.ToList();
    }

    private static bool TryGetOrderNum(ServiceBusReceivedMessage message, string propertyName, out long orderNum)
    {
        orderNum = 0;
        if (!message.ApplicationProperties.TryGetValue(propertyName, out var value) || value == null) return false;
        if (value is long l) { orderNum = l; return true; }
        if (value is int i) { orderNum = i; return true; }
        if (value is string s && long.TryParse(s, out var p)) { orderNum = p; return true; }
        return false;
    }

    private static string GetSequenceKey(ServiceBusReceivedMessage message, string? sequencePropertyName)
    {
        if (!string.IsNullOrEmpty(sequencePropertyName) && message.ApplicationProperties.TryGetValue(sequencePropertyName, out var v) && v != null)
            return v.ToString() ?? "";
        return message.SessionId ?? "";
    }
}
