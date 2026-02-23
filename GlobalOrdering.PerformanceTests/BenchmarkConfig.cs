using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Configuration.EnvironmentVariables;

namespace GlobalOrdering.PerformanceTests;

/// <summary>
/// Конфигурация для тестов производительности (appsettings.json, затем переменные окружения).
/// </summary>
public class BenchmarkConfig
{
    private static readonly IConfiguration Root = new ConfigurationBuilder()
        .SetBasePath(AppContext.BaseDirectory)
        .AddJsonFile("appsettings.json", optional: true, reloadOnChange: false)
        .AddEnvironmentVariables()
        .Build();

    private static IConfigurationSection Section => Root.GetSection("Benchmark");

    public string ServiceBusConnection { get; set; } = GetString("ServiceBusConnection", Environment.GetEnvironmentVariable("ServiceBusConnection") ?? "");
    public string InputTopicName { get; set; } = GetString("InputTopicName", "bench-input");
    public string InputSubscriptionName { get; set; } = GetString("InputSubscriptionName", "bench-input-sub");
    public bool InputSubscriptionRequiresSession { get; set; } = GetBool("InputSubscriptionRequiresSession", true);
    public string OutputTopicName { get; set; } = GetString("OutputTopicName", "bench-output");
    public string OutputSubscriptionName { get; set; } = GetString("OutputSubscriptionName", "bench-output-sub");
    public string OrderPropertyName { get; set; } = GetString("OrderPropertyName", "OrderNum");
    public string SequenceKeyPropertyName { get; set; } = GetString("SequenceKeyPropertyName", "SequenceKey");
    public int MessageCount { get; set; } = GetInt("MessageCount", 10_000);
    public int SequenceCount { get; set; } = GetInt("SequenceCount", 10);
    public int SendBatchSize { get; set; } = GetInt("SendBatchSize", 100);
    public TimeSpan OutputWaitTimeout { get; set; } = TimeSpan.FromMinutes(GetInt("OutputWaitTimeoutMinutes", 10));

    private static string GetString(string key, string defaultValue)
    {
        var value = Section[key] ?? Environment.GetEnvironmentVariable(key);
        return string.IsNullOrEmpty(value) ? defaultValue : value;
    }

    private static int GetInt(string key, int defaultValue)
    {
        var value = Section[key] ?? Environment.GetEnvironmentVariable(key);
        return int.TryParse(value, out var n) ? n : defaultValue;
    }

    private static bool GetBool(string key, bool defaultValue)
    {
        var value = Section[key] ?? Environment.GetEnvironmentVariable(key);
        return bool.TryParse(value, out var b) ? b : defaultValue;
    }
}
