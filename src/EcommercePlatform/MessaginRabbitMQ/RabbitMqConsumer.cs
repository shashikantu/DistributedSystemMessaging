using Ecom.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Ecom.Messaging.RabbitMQ
{
    /// <summary>
    /// Subscribes a handler to one configured queue. Acknowledgement is manual: the message
    /// is only acked once the handler has returned, so a consumer that dies mid-handle lets
    /// the broker redeliver rather than losing the message.
    /// </summary>
    public sealed class RabbitMqConsumer(
        RabbitMqConnectionProvider connections,
        IOptions<RabbitMqOptions> optionsAccessor,
        ILogger<RabbitMqConsumer> logger) : IMessageConsumer, IAsyncDisposable
    {
        private readonly RabbitMqOptions options = optionsAccessor.Value;
        private readonly List<IChannel> channels = [];

        public async Task StartAsync<T>(
            string subscriptionName,
            Func<MessageEnvelope<T>, CancellationToken, Task> handler,
            CancellationToken ct) where T : class
        {
            ArgumentNullException.ThrowIfNull(handler);

            var subscription = options.Subscriptions.Find(s => s.Queue == subscriptionName)
                ?? throw new InvalidOperationException(
                    $"No subscription named '{subscriptionName}' is configured under " +
                    $"{RabbitMqOptions.SectionName}:Subscriptions.");

            var connection = await connections.GetAsync(ct);
            var channel = await connection.CreateChannelAsync(cancellationToken: ct);
            channels.Add(channel);

            await RabbitMqTopology.DeclareSubscriptionAsync(channel, options, subscription, ct);

            // Without this the broker would push the whole queue at one consumer regardless
            // of how fast it can actually handle messages.
            await channel.BasicQosAsync(
                prefetchSize: 0, prefetchCount: options.PrefetchCount, global: false, cancellationToken: ct);

            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += (_, delivery) => HandleAsync(channel, delivery, handler, ct);

            await channel.BasicConsumeAsync(
                subscription.Queue, autoAck: false, consumer: consumer, cancellationToken: ct);

            logger.LogInformation(
                "Consuming {Queue}, bound to {Exchange} on [{RoutingKeys}].",
                subscription.Queue, options.Exchange, string.Join(", ", subscription.RoutingKeys));
        }

        private async Task HandleAsync<T>(
            IChannel channel,
            BasicDeliverEventArgs delivery,
            Func<MessageEnvelope<T>, CancellationToken, Task> handler,
            CancellationToken ct) where T : class
        {
            MessageEnvelope<T> envelope;

            try
            {
                envelope = OutboxEnvelopeSerializer.FromEnvelopeBytes<T>(delivery.Body.Span);
            }
            catch (Exception ex)
            {
                // A body that will not parse now will not parse on redelivery either.
                // Requeueing it would spin forever, so it goes straight to the dead letter.
                logger.LogError(
                    ex, "Discarding unparseable message {DeliveryTag} to the dead-letter exchange.",
                    delivery.DeliveryTag);

                await channel.BasicRejectAsync(delivery.DeliveryTag, requeue: false, ct);
                return;
            }

            try
            {
                await handler(envelope, ct);
                await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, ct);
            }
            catch (Exception ex)
            {
                logger.LogError(
                    ex, "Handler failed for {MessageType} {MessageId}; dead-lettering.",
                    envelope.MessageType, envelope.MessageId);

                await channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: false, ct);
            }
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var channel in channels)
            {
                await channel.DisposeAsync();
            }

            channels.Clear();
        }
    }
}
