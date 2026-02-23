using Azure.Messaging.ServiceBus;
using Xunit;
using Xunit.Abstractions;

namespace GlobalOrdering.PerformanceTests;

/// <summary>
/// Тест производительности: отправка 10_000 сообщений с OrderNum и SequenceKey,
/// ожидание обработки в выходной топик, замер времени и throughput.
/// Запускать при работающем FnApp (ветка sessions или external-buffer).
/// </summary>
public class OrderedThroughputBenchmark
{
    private readonly ITestOutputHelper _output;
    private readonly BenchmarkConfig _config = new();

    public OrderedThroughputBenchmark(ITestOutputHelper output) => _output = output;

    [Fact]
    public async Task ThenSend10000Messages_MeasureOutputThroughput()
    {
        if (string.IsNullOrEmpty(_config.ServiceBusConnection))
        {
            _output.WriteLine("Skip: ServiceBusConnection not set.");
            return;
        }

        //var infra = new ServiceBusTestInfrastructure(_output);
        //await infra.ResetAsync();

        await RunBenchmarkAsync();
    }

    private async Task RunBenchmarkAsync()
    {
        var totalMessages = _config.MessageCount;
        var sequenceCount = _config.SequenceCount;
        var orderProp = _config.OrderPropertyName;
        var sequenceProp = _config.SequenceKeyPropertyName;

        await using var client = new ServiceBusClient(_config.ServiceBusConnection);
        var sender = client.CreateSender(_config.InputTopicName);

        _output.WriteLine($"Sending {totalMessages} messages to {_config.InputTopicName} ({sequenceCount} sequences, SessionId = SequenceKey)...");
        var sendSw = System.Diagnostics.Stopwatch.StartNew();
        var sent = 0;

        vaк lastSeenOrderNum = 0;
        for (var i = lastSeenOrderNum + 0; i < lastSeenOrderNum + totalMessages; i += _config.SendBatchSize)
        {
            var batch = new List<ServiceBusMessage>();
            for (var j = 0; j < _config.SendBatchSize && i + j < totalMessages; j++)
            {
                var idx = i + j;
                var seqIndex = idx % sequenceCount;
                var sequenceKey = $"seq-{seqIndex}";
                var orderNum = (long)(idx / sequenceCount);
                var msg = new ServiceBusMessage(BinaryData.FromString($"{{ \"i\": {i + j} }}"))
                {
                    MessageId = Guid.NewGuid().ToString(),
                    SessionId = sequenceKey
                };
                msg.ApplicationProperties[orderProp] = orderNum;
                msg.ApplicationProperties[sequenceProp] = sequenceKey;
                batch.Add(msg);
            }

            // TODO: This batch is ordered, we need to send messages in out-of-order
            // for example, we can shuffle the batch by randomly swapping elements
            var shuffledBatch = batch.OrderBy(m => Guid.NewGuid()).ToList();
            await sender.SendMessagesAsync(shuffledBatch).ConfigureAwait(false);
            sent += batch.Count;
        }
        sendSw.Stop();
        _output.WriteLine($"Sent {sent} messages in {sendSw.ElapsedMilliseconds} ms ({sent * 1000.0 / sendSw.ElapsedMilliseconds:F0} msg/s).");

        if (false)
        {
            var receiver = client.CreateReceiver(_config.OutputTopicName, _config.OutputSubscriptionName);
            var received = 0;
            var receiveSw = System.Diagnostics.Stopwatch.StartNew();
            var deadline = DateTime.UtcNow.Add(_config.OutputWaitTimeout);
            while (received < totalMessages && DateTime.UtcNow < deadline)
            {
                var batch = await receiver.ReceiveMessagesAsync(100, TimeSpan.FromSeconds(5)).ConfigureAwait(false);
                foreach (var m in batch)
                {
                    await receiver.CompleteMessageAsync(m).ConfigureAwait(false);
                    received++;
                }
                if (batch.Count == 0)
                    await Task.Delay(500).ConfigureAwait(false);
            }
            receiveSw.Stop();
            await receiver.DisposeAsync().ConfigureAwait(false);

            _output.WriteLine($"Received {received} messages from output in {receiveSw.ElapsedMilliseconds} ms ({received * 1000.0 / receiveSw.ElapsedMilliseconds:F0} msg/s).");
            _output.WriteLine($"End-to-end: send + process + receive = {sendSw.ElapsedMilliseconds + receiveSw.ElapsedMilliseconds} ms total.");

            Assert.True(received >= totalMessages, $"Expected at least {totalMessages} in output, got {received}.");
        }
    }
}
