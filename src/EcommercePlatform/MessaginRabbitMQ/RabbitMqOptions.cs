namespace Ecom.Messaging.RabbitMQ
{
    public sealed class RabbitMqOptions
    {
        public const string SectionName = "Messaging:RabbitMQ";

        public string HostName { get; set; } = "localhost";
        public int Port { get; set; } = 5672;
        public string UserName { get; set; } = "admin";
        public string Password { get; set; } = "admin";
        public string VirtualHost { get; set; } = "/";

        /// <summary>
        /// Topic exchange every message is published to. The routing key is the envelope's
        /// MessageType, so "order.placed" routes by the same string the contract declares.
        /// </summary>
        public string Exchange { get; set; } = "ecom.orders";

        /// <summary>Where a rejected message lands. Declared as a fanout.</summary>
        public string DeadLetterExchange { get; set; } = "ecom.orders.dlx";

        public string DeadLetterQueue { get; set; } = "ecom.orders.dead-letter";

        /// <summary>How many unacked messages the broker will hand one consumer at a time.</summary>
        public ushort PrefetchCount { get; set; } = 16;

        public List<RabbitMqSubscriptionOptions> Subscriptions { get; set; } = [];
    }

    public sealed class RabbitMqSubscriptionOptions
    {
        public string Queue { get; set; } = string.Empty;

        public List<string> RoutingKeys { get; set; } = [];
    }
}
