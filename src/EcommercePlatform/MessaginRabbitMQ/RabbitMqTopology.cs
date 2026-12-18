using RabbitMQ.Client;

namespace Ecom.Messaging.RabbitMQ
{
    /// <summary>
    /// Declares the exchanges, queues and bindings the platform needs. Every declaration is
    /// idempotent, so publisher and consumer can both run this and whichever starts first
    /// wins - which matters, because a message published before its queue exists is dropped
    /// by the broker with no error at all.
    /// </summary>
    public static class RabbitMqTopology
    {
        public static async Task DeclareAsync(IChannel channel, RabbitMqOptions options, CancellationToken ct)
        {
            await channel.ExchangeDeclareAsync(
                options.Exchange, ExchangeType.Topic,
                durable: true, autoDelete: false, cancellationToken: ct);

            await channel.ExchangeDeclareAsync(
                options.DeadLetterExchange, ExchangeType.Fanout,
                durable: true, autoDelete: false, cancellationToken: ct);

            // RabbitMQ 4.x rejects non-durable queues outright, so every queue here is durable.
            await channel.QueueDeclareAsync(
                options.DeadLetterQueue,
                durable: true, exclusive: false, autoDelete: false, cancellationToken: ct);

            await channel.QueueBindAsync(
                options.DeadLetterQueue, options.DeadLetterExchange,
                routingKey: string.Empty, cancellationToken: ct);

            foreach (var subscription in options.Subscriptions)
            {
                await DeclareSubscriptionAsync(channel, options, subscription, ct);
            }
        }

        public static async Task DeclareSubscriptionAsync(
            IChannel channel, RabbitMqOptions options, RabbitMqSubscriptionOptions subscription, CancellationToken ct)
        {
            var arguments = new Dictionary<string, object?>
            {
                ["x-dead-letter-exchange"] = options.DeadLetterExchange
            };

            await channel.QueueDeclareAsync(
                subscription.Queue,
                durable: true, exclusive: false, autoDelete: false,
                arguments: arguments, cancellationToken: ct);

            foreach (var routingKey in subscription.RoutingKeys)
            {
                await channel.QueueBindAsync(
                    subscription.Queue, options.Exchange, routingKey, cancellationToken: ct);
            }
        }
    }
}
