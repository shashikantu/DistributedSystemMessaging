using Ecom.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace Ecom.Messaging.RabbitMQ
{
    /// <summary>
    /// Publishes to the topic exchange, keyed on the envelope's MessageType.
    ///
    /// The channel runs with publisher confirms on, so BasicPublishAsync does not return
    /// until the broker has taken responsibility for the message. That is precisely what
    /// lets the relay mark a row sent on the following line without lying.
    /// </summary>
    public sealed class RabbitMqPublisher(
        RabbitMqConnectionProvider connections,
        IOptions<RabbitMqOptions> optionsAccessor,
        ILogger<RabbitMqPublisher> logger) : IMessagePublisher, IAsyncDisposable
    {
        private readonly RabbitMqOptions options = optionsAccessor.Value;
        private readonly SemaphoreSlim gate = new(1, 1);
        private IChannel? channel;

        public Task PublishAsync<T>(MessageEnvelope<T> envelope, CancellationToken ct = default)
            where T : class
        {
            ArgumentNullException.ThrowIfNull(envelope);

            return PublishAsync(
                envelope.MessageId,
                envelope.MessageType,
                envelope.CorrelationId,
                envelope.CausationId,
                envelope.OccurredAtUtc,
                OutboxEnvelopeSerializer.ToEnvelopeBytes(envelope),
                ct);
        }

        public Task PublishAsync(OutboxMessage message, CancellationToken ct = default)
        {
            ArgumentNullException.ThrowIfNull(message);

            return PublishAsync(
                message.MessageId,
                message.MessageType,
                message.CorrelationId,
                message.CausationId,
                message.OccurredAtUtc,
                OutboxEnvelopeSerializer.ToEnvelopeBytes(message),
                ct);
        }

        private async Task PublishAsync(
            Guid messageId,
            string messageType,
            Guid correlationId,
            Guid causationId,
            DateTimeOffset occurredAtUtc,
            byte[] body,
            CancellationToken ct)
        {
            var properties = new BasicProperties
            {
                MessageId = messageId.ToString(),
                CorrelationId = correlationId.ToString(),
                Type = messageType,
                ContentType = "application/json",
                DeliveryMode = DeliveryModes.Persistent,
                Timestamp = new AmqpTimestamp(occurredAtUtc.ToUnixTimeSeconds()),
                Headers = new Dictionary<string, object?>
                {
                    ["x-causation-id"] = causationId.ToString()
                }
            };

            // IChannel is not thread-safe and the relay is not necessarily the only caller,
            // so one gate covers both getting the channel and publishing on it.
            await gate.WaitAsync(ct);
            try
            {
                var target = await EnsureChannelAsync(ct);

                // mandatory: true makes an unroutable message throw rather than vanish.
                // Silently dropping a message the outbox has already committed to would be
                // far harder to notice than a relay error log and a retry.
                await target.BasicPublishAsync(
                    exchange: options.Exchange,
                    routingKey: messageType,
                    mandatory: true,
                    basicProperties: properties,
                    body: body,
                    cancellationToken: ct);
            }
            finally
            {
                gate.Release();
            }

            logger.LogDebug(
                "Published {MessageType} {MessageId} to exchange {Exchange}.",
                messageType, messageId, options.Exchange);
        }

        /// <summary>Callers must already hold the gate.</summary>
        private async Task<IChannel> EnsureChannelAsync(CancellationToken ct)
        {
            if (channel is { IsOpen: true })
            {
                return channel;
            }

            if (channel is not null)
            {
                await channel.DisposeAsync();
            }

            var connection = await connections.GetAsync(ct);

            channel = await connection.CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: true,
                    publisherConfirmationTrackingEnabled: true),
                ct);

            return channel;
        }

        public async ValueTask DisposeAsync()
        {
            if (channel is not null)
            {
                await channel.DisposeAsync();
            }

            gate.Dispose();
        }
    }
}
