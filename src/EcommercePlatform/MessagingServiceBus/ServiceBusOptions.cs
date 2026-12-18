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

        /// <summary>
        /// Stamps every published message with a SessionId taken from the envelope's
        /// CorrelationId, which is unique per business flow - so one order's messages form
        /// one session.
        ///
        /// Off by default, because a session-enabled subscription rejects sessionless
        /// messages and a sessionless subscription cannot be consumed with a session
        /// processor. Turning this on means flipping RequiresSession to true in the
        /// emulator's Config.json and restarting the container: entities are fixed at
        /// container start.
        /// </summary>
        public bool EnableSessions { get; set; }

        public List<ServiceBusSubscriptionOptions> Subscriptions { get; set; } = [];
    }

    public sealed class ServiceBusSubscriptionOptions
    {
        public string Name { get; set; } = string.Empty;

        /// <summary>Leave empty to use the top-level Topic.</summary>
        public string Topic { get; set; } = string.Empty;

        /// <summary>
        /// Must match the subscription's RequiresSession in Config.json. When true the
        /// consumer opens a session processor, which hands each session to exactly one
        /// handler at a time - concurrency across sessions, strict FIFO within one.
        /// </summary>
        public bool RequiresSession { get; set; }
    }
}
