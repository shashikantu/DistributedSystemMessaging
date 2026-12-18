using Azure.Messaging.ServiceBus;
using Ecom.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Ecom.Messaging.ServiceBus
{
    /// <summary>
    /// Publishes to a Service Bus topic.
    ///
    /// The envelope's MessageType is written to <see cref="ServiceBusMessage.Subject"/>,
    /// which the API used to call Label. That is deliberate and load-bearing: the
    /// subscriptions in Config.json use correlation filters on Label, so a message whose
    /// Subject is not set matches nothing and is discarded by the topic without an error.
    /// </summary>
    public sealed class ServiceBusPublisher(
        ServiceBusClient client,
        IOptions<ServiceBusOptions> optionsAccessor,
        ILogger<ServiceBusPublisher> logger) : IMessagePublisher, IAsyncDisposable
    {
        private readonly ServiceBusOptions options = optionsAccessor.Value;
        private readonly SemaphoreSlim gate = new(1, 1);
        private ServiceBusSender? sender;

        public Task PublishAsync<T>(MessageEnvelope<T> envelope, CancellationToken ct = default)
            where T : class
        {
            ArgumentNullException.ThrowIfNull(envelope);

            return PublishAsync(
                envelope.MessageId,
                envelope.MessageType,
                envelope.CorrelationId,
                envelope.CausationId,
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
                OutboxEnvelopeSerializer.ToEnvelopeBytes(message),
                ct);
        }

        private async Task PublishAsync(
            Guid messageId,
            string messageType,
            Guid correlationId,
            Guid causationId,
            byte[] body,
            CancellationToken ct)
        {
            var message = new ServiceBusMessage(body)
            {
                MessageId = messageId.ToString(),
                CorrelationId = correlationId.ToString(),
                Subject = messageType,
                ContentType = "application/json"
            };

            // CorrelationId doubles as the partition key. Root() mints a fresh one per
            // order and Derive() carries it forward, so every message in one order's flow
            // shares a session and is handled in publish order even at MaxConcurrentCalls
            // above one. Different orders still run in parallel.
            if (options.EnableSessions)
            {
                message.SessionId = correlationId.ToString();
            }

            message.ApplicationProperties["x-causation-id"] = causationId.ToString();

            var target = await GetSenderAsync(ct);
            await target.SendMessageAsync(message, ct);

            logger.LogDebug(
                "Published {MessageType} {MessageId} to topic {Topic}.",
                messageType, messageId, options.Topic);
        }

        private async ValueTask<ServiceBusSender> GetSenderAsync(CancellationToken ct)
        {
            if (sender is not null)
            {
                return sender;
            }

            await gate.WaitAsync(ct);
            try
            {
                // Senders are thread-safe and meant to be reused; creating one per publish
                // would open a new AMQP link every time.
                sender ??= client.CreateSender(options.Topic);
                return sender;
            }
            finally
            {
                gate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (sender is not null)
            {
                await sender.DisposeAsync();
            }

            gate.Dispose();
        }
    }
}
