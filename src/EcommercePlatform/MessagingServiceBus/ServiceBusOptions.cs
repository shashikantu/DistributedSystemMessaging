namespace Ecom.Messaging.ServiceBus
{
    public sealed class ServiceBusOptions
    {
        public const string SectionName = "Messaging:ServiceBus";

        public string ConnectionString { get; set; } = string.Empty;

        /// <summary>
        /// Topic every message is published to. The envelope's MessageType becomes the
        /// message Subject, which is what the emulator's correlation filters match on.
        /// </summary>
        public string Topic { get; set; } = "orders";

        /// <summary>How many messages one processor handles at once.</summary>
        public int MaxConcurrentCalls { get; set; } = 4;

        public List<ServiceBusSubscriptionOptions> Subscriptions { get; set; } = [];
    }

    public sealed class ServiceBusSubscriptionOptions
    {
        public string Name { get; set; } = string.Empty;

        /// <summary>Leave empty to use the top-level Topic.</summary>
        public string Topic { get; set; } = string.Empty;
    }
}
