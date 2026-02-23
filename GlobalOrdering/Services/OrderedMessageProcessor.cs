using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using GlobalOrdering;

namespace GlobalOrdering.Services;

/// <summary>
/// Получает сообщения из подписки топика Service Bus, группирует по ключу последовательности
/// (SessionId или OrderNumSequenceName), сортирует по long OrderNum внутри каждой последовательности
/// и обрабатывает по возрастанию (с учётом таймаута пропусков).
/// </summary>
public class OrderedMessageProcessor
{
    private readonly ServiceBusClient _serviceBusClient;
    private readonly OrderedProcessorOptions _options;
    private readonly ILogger<OrderedMessageProcessor> _logger;
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<long, PendingMessage>> _buffersBySequence = new();
    private readonly ConcurrentDictionary<string, long> _nextExpectedBySequence = new();
    private readonly ConcurrentDictionary<string, bool> _sequenceInitialized = new();

    public OrderedMessageProcessor(
        ServiceBusClient serviceBusClient,
        IOptions<OrderedProcessorOptions> options,
        ILogger<OrderedMessageProcessor> logger)
    {
        _serviceBusClient = serviceBusClient;
        _options = options.Value;
        _logger = logger;
    }

    /// <summary>
    /// Выполняет один цикл: приём батча, группировка по последовательности, сортировка по OrderNum и обработка по возрастанию.
    /// </summary>
    public async Task ProcessNextBatchAsync(CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_options.TopicName) || string.IsNullOrEmpty(_options.SubscriptionName))
        {
            _logger.LogWarning("TopicName or SubscriptionName is not set. Skip processing.");
            return;
        }

        var receiver = _serviceBusClient.CreateReceiver(_options.TopicName, _options.SubscriptionName, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });
        ServiceBusSender? outputSender = null;
        if (!string.IsNullOrEmpty(_options.OutputTopicName))
            outputSender = _serviceBusClient.CreateSender(_options.OutputTopicName);
        try
        {
        var received = new List<ServiceBusReceivedMessage>();
        try
        {
            while (received.Count < _options.MaxBatchSize)
            {
                var batch = await receiver.ReceiveMessagesAsync(_options.MaxBatchSize - received.Count, TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
                foreach (var msg in batch)
                    received.Add(msg);
                if (received.Count == 0 || batch.Count == 0)
                    break;
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error receiving messages from {Topic}/{Subscription}", _options.TopicName, _options.SubscriptionName);
            return;
        }

        if (received.Count == 0)
        {
            _logger.LogDebug("No messages received.");
            return;
        }

        var orderPropName = _options.OrderPropertyName;
        var sequencePropName = _options.SequenceKeyPropertyName;

        foreach (var msg in received)
        {
            if (!TryGetOrderNum(msg, orderPropName, out var orderNum))
            {
                _logger.LogWarning("Message {MessageId} has no or invalid long property {Prop}. Sending to DLQ.", msg.MessageId, orderPropName);
                await DeadLetterAsync(receiver, msg, orderPropName, cancellationToken).ConfigureAwait(false);
                continue;
            }

            var sequenceKey = GetSequenceKey(msg, sequencePropName);
            if (string.IsNullOrEmpty(sequenceKey))
            {
                _logger.LogWarning("Message {MessageId} has no sequence key (SessionId or {Prop}). Completing without order.", msg.MessageId, sequencePropName);
                await ProcessAndCompleteAsync(receiver, outputSender, msg, cancellationToken).ConfigureAwait(false);
                continue;
            }

            var buffer = _buffersBySequence.GetOrAdd(sequenceKey, _ => new ConcurrentDictionary<long, PendingMessage>());
            buffer.TryAdd(orderNum, new PendingMessage(msg, orderNum, DateTime.UtcNow));
        }

        foreach (var (sequenceKey, buffer) in _buffersBySequence.ToList())
        {
            if (buffer.IsEmpty)
                continue;

            if (!_sequenceInitialized.GetOrAdd(sequenceKey, _ => false))
            {
                var minOrder = buffer.Keys.Min();
                _nextExpectedBySequence.TryAdd(sequenceKey, minOrder);
                _sequenceInitialized[sequenceKey] = true;
            }

            if (!_nextExpectedBySequence.TryGetValue(sequenceKey, out var nextExpected))
                continue;

            var sortedOrderNums = buffer.Keys.OrderBy(k => k).ToList();
            foreach (var orderNum in sortedOrderNums)
            {
                if (orderNum > nextExpected)
                    break;

                if (!buffer.TryRemove(orderNum, out var pending))
                    continue;

                var gap = orderNum - nextExpected;
                if (gap > 0 && (DateTime.UtcNow - pending.ReceivedAt).TotalSeconds < _options.MissingOrderTimeoutSeconds)
                {
                    buffer.TryAdd(orderNum, pending);
                    continue;
                }

                await ProcessAndCompleteAsync(receiver, outputSender, pending.Message, cancellationToken).ConfigureAwait(false);
                _nextExpectedBySequence[sequenceKey] = orderNum + 1;
                nextExpected = orderNum + 1;
            }

            if (buffer.IsEmpty)
                _buffersBySequence.TryRemove(sequenceKey, out _);
        }
        }
        finally
        {
            await receiver.DisposeAsync().ConfigureAwait(false);
            if (outputSender != null)
                await outputSender.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static bool TryGetOrderNum(ServiceBusReceivedMessage message, string propertyName, out long orderNum)
    {
        orderNum = 0;
        if (!message.ApplicationProperties.TryGetValue(propertyName, out var value) || value == null)
            return false;
        if (value is long l)
        {
            orderNum = l;
            return true;
        }
        if (value is int i)
        {
            orderNum = i;
            return true;
        }
        if (value is string s && long.TryParse(s, out var parsed))
        {
            orderNum = parsed;
            return true;
        }
        return false;
    }

    private static string GetSequenceKey(ServiceBusReceivedMessage message, string? sequencePropertyName)
    {
        if (!string.IsNullOrEmpty(sequencePropertyName) &&
            message.ApplicationProperties.TryGetValue(sequencePropertyName, out var propVal) &&
            propVal != null)
            return propVal.ToString() ?? "";
        return message.SessionId ?? "";
    }

    private async Task DeadLetterAsync(ServiceBusReceiver receiver, ServiceBusReceivedMessage message, string orderPropertyName, CancellationToken cancellationToken)
    {
        try
        {
            await receiver.DeadLetterMessageAsync(
                message,
                "InvalidOrderNum",
                $"Message has no or invalid long property '{orderPropertyName}'.",
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error sending message {MessageId} to DLQ. Abandoning.", message.MessageId);
            await receiver.AbandonMessageAsync(message, null, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task ProcessAndCompleteAsync(ServiceBusReceiver receiver, ServiceBusSender? outputSender, ServiceBusReceivedMessage message, CancellationToken cancellationToken)
    {
        try
        {
            _logger.LogInformation("Processing message OrderNum={OrderNum}, MessageId={MessageId}, SequenceKey={SequenceKey}",
                message.ApplicationProperties.GetValueOrDefault(_options.OrderPropertyName),
                message.MessageId,
                GetSequenceKey(message, _options.SequenceKeyPropertyName));
            await ProcessMessageAsync(message, outputSender, cancellationToken).ConfigureAwait(false);
            await receiver.CompleteMessageAsync(message, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error processing message {MessageId}. Abandoning.", message.MessageId);
            await receiver.AbandonMessageAsync(message, null, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Обрабатывает сообщение: по умолчанию пересылает его в выходной топик (если задан OutputTopicName).
    /// Переопределите в наследнике для своей логики.
    /// </summary>
    protected virtual async Task ProcessMessageAsync(ServiceBusReceivedMessage message, ServiceBusSender? outputSender, CancellationToken cancellationToken)
    {
        if (outputSender == null)
        {
            _logger.LogDebug("OutputTopicName not set. Message {MessageId} not forwarded.", message.MessageId);
            return;
        }

        var outMsg = new ServiceBusMessage(message);
        outMsg.SessionId = GetSequenceKey(message, _options.SequenceKeyPropertyName);

        await outputSender.SendMessageAsync(outMsg, cancellationToken).ConfigureAwait(false);
        _logger.LogInformation("Message {MessageId} forwarded to topic {Topic}.", message.MessageId, _options.OutputTopicName);
    }

    private record PendingMessage(ServiceBusReceivedMessage Message, long OrderNum, DateTime ReceivedAt);
}
