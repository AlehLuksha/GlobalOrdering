namespace GlobalOrdering.Sessions;

public class OrderedProcessorOptions
{
    public const string SectionName = "OrderedProcessor";

    public string ServiceBusConnection { get; set; } = "";

    public string TopicName { get; set; } = "";

    public string SubscriptionName { get; set; } = "";

    public string OrderPropertyName { get; set; } = "OrderNum";

    public string SequenceKeyPropertyName { get; set; } = "";

    public int MissingOrderTimeoutSeconds { get; set; } = 60;

    public int MaxBatchSize { get; set; } = 100;

    public string OutputTopicName { get; set; } = "";

    public TimeSpan SessionAcceptTimeout { get; set; } = TimeSpan.FromSeconds(3);
}
