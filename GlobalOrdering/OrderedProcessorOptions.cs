namespace GlobalOrdering;

/// <summary>
/// Настройки процессора упорядоченной обработки сообщений по свойству OrderNum.
/// </summary>
public class OrderedProcessorOptions
{
    public const string SectionName = "OrderedProcessor";

    /// <summary>Строка подключения к Azure Service Bus.</summary>
    public string ServiceBusConnection { get; set; } = "";

    /// <summary>Имя топика.</summary>
    public string TopicName { get; set; } = "";

    /// <summary>Имя подписки.</summary>
    public string SubscriptionName { get; set; } = "";

    /// <summary>Имя пользовательского свойства с порядковым номером (long).</summary>
    public string OrderPropertyName { get; set; } = "OrderNum";

    /// <summary>Имя свойства с ключом последовательности (OrderNumSequenceName). Если пусто — используется SessionId сообщения.</summary>
    public string SequenceKeyPropertyName { get; set; } = "";

    /// <summary>Секунды ожидания перед пропуском отсутствующего номера в последовательности.</summary>
    public int MissingOrderTimeoutSeconds { get; set; } = 60;

    /// <summary>Максимум сообщений в одном цикле приёма.</summary>
    public int MaxBatchSize { get; set; } = 100;

    /// <summary>Имя топика, в который пересылаются обработанные сообщения. Если пусто — пересылка не выполняется.</summary>
    public string OutputTopicName { get; set; } = "";
}
