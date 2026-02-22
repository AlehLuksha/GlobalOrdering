using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using GlobalOrdering.Services;

namespace GlobalOrdering.Functions;

/// <summary>
/// Timer-triggered функция: периодически запускает процессор упорядоченной обработки сообщений по OrderNum.
/// </summary>
public class OrderedProcessorFunction
{
    private readonly OrderedMessageProcessor _processor;
    private readonly ILogger<OrderedProcessorFunction> _logger;

    public OrderedProcessorFunction(OrderedMessageProcessor processor, ILogger<OrderedProcessorFunction> logger)
    {
        _processor = processor;
        _logger = logger;
    }

    /// <summary>
    /// По умолчанию — каждые 30 секунд. Настройте cron в attribute при деплое.
    /// </summary>
    [Function("OrderedProcessor")]
    public async Task Run([TimerTrigger("0 */1 * * * *")] TimerInfo timerInfo, CancellationToken cancellationToken)
    {
        _logger.LogInformation("OrderedProcessor triggered at {Time}", DateTime.UtcNow);
        if (timerInfo.ScheduleStatus is not null)
            _logger.LogInformation("Next run: {Next}", timerInfo.ScheduleStatus.Next);

        await _processor.ProcessNextBatchAsync(cancellationToken).ConfigureAwait(false);
    }
}
