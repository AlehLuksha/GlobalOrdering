using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace GlobalOrdering.Sessions.Services;

/// <summary>
/// Вариант 1: сессии Service Bus (SessionId = SequenceKey).
/// Принимает следующую доступную сессию, получает сообщения, сортирует по OrderNum, обрабатывает по возрастанию, пересылает в выходной топик.
/// Подписка должна быть с Requires Session = true.
/// </summary>
public class SessionOrderedMessageProcessor
{
    private readonly ServiceBusClient _client;
    private readonly OrderedProcessorOptions _options;
    private readonly ILogger<SessionOrderedMessageProcessor> _logger;

    public SessionOrderedMessageProcessor(
        ServiceBusClient client,
        IOptions<OrderedProcessorOptions> options,
        ILogger<SessionOrderedMessageProcessor> logger)
    {
        _client = client;
        _options = options.Value;
        _logger = logger;
    }

    public async Task ProcessNextSessionAsync(CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_options.TopicName) || string.IsNullOrEmpty(_options.SubscriptionName))
        {
            _logger.LogWarning("TopicName or SubscriptionName is not set.");
            return;
        }

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(_options.SessionAcceptTimeout);
        ServiceBusSessionReceiver? sessionReceiver = null;
        try
        {
            sessionReceiver = await _client.AcceptNextSessionAsync(
                _options.TopicName,
                _options.SubscriptionName,
                new ServiceBusSessionReceiverOptions { ReceiveMode = ServiceBusReceiveMode.PeekLock },
                cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            _logger.LogDebug("No session accepted within {Timeout}.", _options.SessionAcceptTimeout);
            return;
        }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.ServiceTimeout)
        {
            _logger.LogDebug("No session available within timeout.");
            return;
        }

        if (sessionReceiver == null)
            return;

        ServiceBusSender? outputSender = null;
        if (!string.IsNullOrEmpty(_options.OutputTopicName))
            outputSender = _client.CreateSender(_options.OutputTopicName);

        try
        {
            var orderPropName = _options.OrderPropertyName;
            var buffer = new Dictionary<long, (ServiceBusReceivedMessage Message, DateTime ReceivedAt)>();
            long? nextExpected = null;
            var received = 0;

            while (received < _options.MaxBatchSize)
            {
                var batch = await sessionReceiver.ReceiveMessagesAsync(
                    Math.Min(100, _options.MaxBatchSize - received),
                    TimeSpan.FromSeconds(2),
                    cancellationToken).ConfigureAwait(false);
                if (batch.Count == 0)
                    break;

                foreach (var msg in batch)
                {
                    received++;
                    if (!TryGetOrderNum(msg, orderPropName, out var orderNum))
                    {
                        await DeadLetterAsync(sessionReceiver, msg, orderPropName, cancellationToken).ConfigureAwait(false);
                        continue;
                    }
                    buffer[orderNum] = (msg, DateTime.UtcNow);
                }
            }

            if (buffer.Count == 0)
                return;

            if (nextExpected == null)
                nextExpected = buffer.Keys.Min();

            var sorted = buffer.Keys.OrderBy(k => k).ToList();
            foreach (var orderNum in sorted)
            {
                if (orderNum > nextExpected)
                    break;
                if (!buffer.Remove(orderNum, out var pending))
                    continue;
                var gap = orderNum - nextExpected.Value;
                if (gap > 0 && (DateTime.UtcNow - pending.ReceivedAt).TotalSeconds < _options.MissingOrderTimeoutSeconds)
                {
                    buffer[orderNum] = pending;
                    continue;
                }
                await ProcessAndCompleteAsync(sessionReceiver, outputSender, pending.Message, cancellationToken).ConfigureAwait(false);
                nextExpected = orderNum + 1;
            }
        }
        finally
        {
            if (outputSender != null)
                await outputSender.DisposeAsync().ConfigureAwait(false);
            await sessionReceiver.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static bool TryGetOrderNum(ServiceBusReceivedMessage message, string propertyName, out long orderNum)
    {
        orderNum = 0;
        if (!message.ApplicationProperties.TryGetValue(propertyName, out var value) || value == null)
            return false;
        if (value is long l) { orderNum = l; return true; }
        if (value is int i) { orderNum = i; return true; }
        if (value is string s && long.TryParse(s, out var p)) { orderNum = p; return true; }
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

    private async Task DeadLetterAsync(ServiceBusReceiver receiver, ServiceBusReceivedMessage message, string orderPropertyName, CancellationToken ct)
    {
        try
        {
            await receiver.DeadLetterMessageAsync(
                message,
                "InvalidOrderNum",
                $"Missing or invalid '{orderPropertyName}'.",
                ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "DeadLetter failed for {MessageId}. Abandoning.", message.MessageId);
            await receiver.AbandonMessageAsync(message, null, ct).ConfigureAwait(false);
        }
    }

    private async Task ProcessAndCompleteAsync(ServiceBusSessionReceiver receiver, ServiceBusSender? outputSender, ServiceBusReceivedMessage message, CancellationToken ct)
    {
        try
        {
            _logger.LogInformation("Processing message OrderNum={OrderNum}, MessageId={MessageId}, SequenceKey={SequenceKey}",
                message.ApplicationProperties.GetValueOrDefault(_options.OrderPropertyName),
                message.MessageId,
                GetSequenceKey(message, _options.SequenceKeyPropertyName));
            await ProcessMessageAsync(message, outputSender, ct).ConfigureAwait(false);
            await receiver.CompleteMessageAsync(message, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Process failed for {MessageId}. Abandoning.", message.MessageId);
            await receiver.AbandonMessageAsync(message, null, ct).ConfigureAwait(false);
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
}
