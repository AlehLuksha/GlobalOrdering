using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using GlobalOrdering.Sessions.Services;

namespace GlobalOrdering.Sessions.Functions;

public class OrderedProcessorFunction
{
    private readonly SessionOrderedMessageProcessor _processor;
    private readonly ILogger<OrderedProcessorFunction> _logger;

    public OrderedProcessorFunction(SessionOrderedMessageProcessor processor, ILogger<OrderedProcessorFunction> logger)
    {
        _processor = processor;
        _logger = logger;
    }

    [Function("OrderedProcessor")]
    public async Task Run([TimerTrigger("*/10 * * * * *")] TimerInfo timerInfo, CancellationToken cancellationToken)
    {
        _logger.LogInformation("OrderedProcessor (Sessions) at {Time}", DateTime.UtcNow);
        if (timerInfo.ScheduleStatus is not null)
            _logger.LogInformation("Next run: {Next}", timerInfo.ScheduleStatus.Next);

        await _processor.ProcessNextSessionAsync(cancellationToken).ConfigureAwait(false);
    }
}
