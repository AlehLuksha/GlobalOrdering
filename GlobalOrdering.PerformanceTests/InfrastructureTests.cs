using Xunit;
using Xunit.Abstractions;

namespace GlobalOrdering.PerformanceTests;

/// <summary>
/// Тесты подготовки и очистки инфраструктуры Service Bus (топики, подписки).
/// </summary>
public class InfrastructureTests
{
    private readonly ITestOutputHelper _output;

    public InfrastructureTests(ITestOutputHelper output) => _output = output;

    [Fact]
    public async Task Prepare_CreatesTopicsAndSubscriptions()
    {
        var infra = new ServiceBusTestInfrastructure(_output);
        var config = new BenchmarkConfig();
        if (string.IsNullOrEmpty(config.ServiceBusConnection))
        {
            _output.WriteLine("Skip: ServiceBusConnection not set.");
            return;
        }

        await infra.PrepareAsync();
        _output.WriteLine("Prepare completed. Check namespace for topics and subscriptions.");
    }

    [Fact]
    public async Task Cleanup_RemovesTopics()
    {
        var infra = new ServiceBusTestInfrastructure(_output);
        var config = new BenchmarkConfig();
        if (string.IsNullOrEmpty(config.ServiceBusConnection))
        {
            _output.WriteLine("Skip: ServiceBusConnection not set.");
            return;
        }

        await infra.CleanupAsync();
        _output.WriteLine("Cleanup completed. Topics (and their subscriptions) removed.");
    }

    [Fact]
    public async Task Reset_RemovesAndRecreates()
    {
        var infra = new ServiceBusTestInfrastructure(_output);
        var config = new BenchmarkConfig();
        if (string.IsNullOrEmpty(config.ServiceBusConnection))
        {
            _output.WriteLine("Skip: ServiceBusConnection not set.");
            return;
        }

        await infra.ResetAsync();
        _output.WriteLine("Reset completed: cleanup + prepare.");
    }
}
