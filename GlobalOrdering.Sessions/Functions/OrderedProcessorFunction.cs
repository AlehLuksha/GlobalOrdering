using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using GlobalOrdering.Sessions.Services;

namespace GlobalOrdering.Sessions.Functions;

/// <summary>
/// Timer-triggered ???????: ???????????? ????????? ????????? ????????????? ????????? ????????? ?? OrderNum.
/// </summary>
public class OrderedProcessorFunction
{
    private readonly SessionOrderedMessageProcessor _processor;
    private readonly ILogger<OrderedProcessorFunction> _logger;

    public OrderedProcessorFunction(SessionOrderedMessageProcessor processor, ILogger<OrderedProcessorFunction> logger)
    {
        _processor = processor;
        _logger = logger;
    }

    /// <summary>
    /// ?? ????????? — ?????? 30 ??????. ????????? cron ? attribute ??? ??????.
    /// </summary>
    [Function("OrderedProcessor")]
    public async Task Run([TimerTrigger("0 */1 * * * *")] TimerInfo timerInfo, CancellationToken cancellationToken)
    {
        _logger.LogInformation("OrderedProcessor (Sessions) at {Time}", DateTime.UtcNow);
        if (timerInfo.ScheduleStatus is not null)
            _logger.LogInformation("Next run: {Next}", timerInfo.ScheduleStatus.Next);

        await _processor.ProcessNextSessionAsync(cancellationToken).ConfigureAwait(false);
    }
}
