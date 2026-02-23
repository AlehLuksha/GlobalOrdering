using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using GlobalOrdering.ExternalBuffer.Services;

namespace GlobalOrdering.ExternalBuffer.Functions;

public class OrderedProcessorFunction
{
    private readonly TableOrderedMessageProcessor _processor;
    private readonly ILogger<OrderedProcessorFunction> _logger;

    public OrderedProcessorFunction(TableOrderedMessageProcessor processor, ILogger<OrderedProcessorFunction> logger)
    {
        _processor = processor;
        _logger = logger;
    }

    [Function("Ingest")]
    public async Task Ingest([TimerTrigger("*/10 * * * * *")] TimerInfo _, CancellationToken ct)
    {
        _logger.LogInformation("Ingest at {Time}", DateTime.UtcNow);
        await _processor.IngestFromSubscriptionAsync(ct).ConfigureAwait(false);
    }

    [Function("Drain")]
    public async Task Drain([TimerTrigger("*/10 * * * * *")] TimerInfo _, CancellationToken ct)
    {
        _logger.LogInformation("Drain at {Time}", DateTime.UtcNow);
        await _processor.DrainTableToOutputAsync(ct).ConfigureAwait(false);
    }
}
