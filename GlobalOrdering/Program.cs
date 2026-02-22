using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using GlobalOrdering;
using GlobalOrdering.Services;

var host = new HostBuilder()
    .ConfigureFunctionsWorkerDefaults()
    .ConfigureServices(services =>
    {
        services.AddSingleton<OrderedMessageProcessor>();
        services.Configure<OrderedProcessorOptions>(options =>
        {
            options.ServiceBusConnection = Environment.GetEnvironmentVariable("ServiceBusConnection") ?? "";
            options.OrderPropertyName = Environment.GetEnvironmentVariable("OrderPropertyName") ?? "OrderNum";
            options.SequenceKeyPropertyName = Environment.GetEnvironmentVariable("SequenceKeyPropertyName") ?? "";
            options.OutputTopicName = Environment.GetEnvironmentVariable("OutputTopicName") ?? "";
            options.TopicName = Environment.GetEnvironmentVariable("TopicName") ?? "";
            options.SubscriptionName = Environment.GetEnvironmentVariable("SubscriptionName") ?? "";
            options.MissingOrderTimeoutSeconds = int.TryParse(Environment.GetEnvironmentVariable("MissingOrderTimeoutSeconds"), out var to) ? to : 60;
            options.MaxBatchSize = int.TryParse(Environment.GetEnvironmentVariable("MaxBatchSize"), out var batch) ? batch : 100;
        });
        services.AddSingleton<ServiceBusClient>(sp =>
        {
            var connectionString = sp.GetRequiredService<IOptions<OrderedProcessorOptions>>().Value.ServiceBusConnection;
            if (string.IsNullOrEmpty(connectionString))
                throw new InvalidOperationException("ServiceBusConnection is not set.");
            return new ServiceBusClient(connectionString);
        });
    })
    .Build();

host.Run();
