using Azure;
using Azure.Messaging.ServiceBus.Administration;
using Xunit.Abstractions;

namespace GlobalOrdering.PerformanceTests;

/// <summary>
/// Подготовка и очистка инфраструктуры Service Bus для тестов:
/// создание/удаление топиков и подписок.
/// </summary>
public class ServiceBusTestInfrastructure
{
    private readonly BenchmarkConfig _config = new();
    private readonly ITestOutputHelper? _output;

    public ServiceBusTestInfrastructure(ITestOutputHelper? output = null) => _output = output;

    private void Log(string message)
    {
        if (_output != null)
            _output.WriteLine(message);
    }

    /// <summary>
    /// Создаёт топики и подписки, если их ещё нет.
    /// Входной топик + подписка (опционально с Requires Session для варианта Sessions).
    /// Выходной топик + подписка для приёма результатов тестом.
    /// </summary>
    public async Task PrepareAsync(CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_config.ServiceBusConnection))
            throw new InvalidOperationException("ServiceBusConnection is not set.");

        var admin = new ServiceBusAdministrationClient(_config.ServiceBusConnection);

        await EnsureTopicAsync(admin, _config.InputTopicName, cancellationToken).ConfigureAwait(false);
        await EnsureSubscriptionAsync(admin, _config.InputTopicName, _config.InputSubscriptionName, _config.InputSubscriptionRequiresSession, cancellationToken).ConfigureAwait(false);

        await EnsureTopicAsync(admin, _config.OutputTopicName, cancellationToken).ConfigureAwait(false);
        await EnsureSubscriptionAsync(admin, _config.OutputTopicName, _config.OutputSubscriptionName, requiresSession: false, cancellationToken).ConfigureAwait(false);

        Log($"Infrastructure ready: topic {_config.InputTopicName}/{_config.InputSubscriptionName}, topic {_config.OutputTopicName}/{_config.OutputSubscriptionName}.");
    }

    /// <summary>
    /// Удаляет топики (и все их подписки). После вызова для повторного теста вызовите PrepareAsync.
    /// </summary>
    public async Task CleanupAsync(CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(_config.ServiceBusConnection))
            return;

        var admin = new ServiceBusAdministrationClient(_config.ServiceBusConnection);

        await DeleteTopicIfExistsAsync(admin, _config.InputTopicName, cancellationToken).ConfigureAwait(false);
        await DeleteTopicIfExistsAsync(admin, _config.OutputTopicName, cancellationToken).ConfigureAwait(false);

        Log($"Cleanup done: removed topics {_config.InputTopicName}, {_config.OutputTopicName}.");
    }

    /// <summary>
    /// Удаляет топики и создаёт их заново (чистое состояние для тестов).
    /// </summary>
    public async Task ResetAsync(CancellationToken cancellationToken = default)
    {
        await CleanupAsync(cancellationToken).ConfigureAwait(false);
        await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken).ConfigureAwait(false);
        await PrepareAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task EnsureTopicAsync(ServiceBusAdministrationClient admin, string topicName, CancellationToken ct)
    {
        if (await admin.TopicExistsAsync(topicName, ct).ConfigureAwait(false))
            return;
        await admin.CreateTopicAsync(topicName, ct).ConfigureAwait(false);
    }

    private static async Task EnsureSubscriptionAsync(
        ServiceBusAdministrationClient admin,
        string topicName,
        string subscriptionName,
        bool requiresSession,
        CancellationToken ct)
    {
        if (await admin.SubscriptionExistsAsync(topicName, subscriptionName, ct).ConfigureAwait(false))
            return;
        var options = new CreateSubscriptionOptions(topicName, subscriptionName)
        {
            RequiresSession = requiresSession
        };
        await admin.CreateSubscriptionAsync(options, ct).ConfigureAwait(false);
    }

    private static async Task DeleteTopicIfExistsAsync(ServiceBusAdministrationClient admin, string topicName, CancellationToken ct)
    {
        try
        {
            if (await admin.TopicExistsAsync(topicName, ct).ConfigureAwait(false))
                await admin.DeleteTopicAsync(topicName, ct).ConfigureAwait(false);
        }
        catch (RequestFailedException)
        {
            // ignore
        }
    }
}
