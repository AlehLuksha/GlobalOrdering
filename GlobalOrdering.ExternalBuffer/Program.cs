using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using GlobalOrdering.ExternalBuffer;
using GlobalOrdering.ExternalBuffer.Services;

var host = new HostBuilder()
    .ConfigureFunctionsWorkerDefaults()
    .ConfigureServices(services =>
    {
        services.AddSingleton<TableOrderedMessageProcessor>();
        services.Configure<OrderedProcessorOptions>(options =>
        {
            options.ServiceBusConnection = Environment.GetEnvironmentVariable("ServiceBusConnection") ?? "";
            options.TableStorageConnectionString = Environment.GetEnvironmentVariable("TableStorageConnectionString") ?? Environment.GetEnvironmentVariable("AzureWebJobsStorage") ?? "";
            options.OrderPropertyName = Environment.GetEnvironmentVariable("OrderPropertyName") ?? "OrderNum";
            options.SequenceKeyPropertyName = Environment.GetEnvironmentVariable("SequenceKeyPropertyName") ?? "SequenceKey";
            options.TopicName = Environment.GetEnvironmentVariable("TopicName") ?? "";
            options.SubscriptionName = Environment.GetEnvironmentVariable("SubscriptionName") ?? "";
            options.OutputTopicName = Environment.GetEnvironmentVariable("OutputTopicName") ?? "";
            options.TableName = Environment.GetEnvironmentVariable("TableName") ?? "OrderedMessageBuffer";
            options.MissingOrderTimeoutSeconds = int.TryParse(Environment.GetEnvironmentVariable("MissingOrderTimeoutSeconds"), out var to) ? to : 60;
            options.MaxBatchSize = int.TryParse(Environment.GetEnvironmentVariable("MaxBatchSize"), out var b) ? b : 100;
        });
        services.AddSingleton<ServiceBusClient>(sp =>
        {
            var conn = sp.GetRequiredService<IOptions<OrderedProcessorOptions>>().Value.ServiceBusConnection;
            if (string.IsNullOrEmpty(conn)) throw new InvalidOperationException("ServiceBusConnection is not set.");
            return new ServiceBusClient(conn);
        });
    })
    .Build();

host.Run();
