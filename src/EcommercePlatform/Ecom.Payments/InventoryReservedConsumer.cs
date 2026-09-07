using Ecom.Contracts;
using Ecom.Messaging;

namespace Ecom.Payments
{
    /// <summary>
    /// Charges the customer once stock has been set aside.
    ///
    /// Reached over Service Bus, not RabbitMQ: it reads the "payment-charge" subscription of
    /// the "orders" topic, whose correlation filter matches Label == "inventory.reserved".
    /// The filter is why this consumer never sees order.placed even though both event types
    /// go through the same topic.
    /// </summary>
    public sealed class InventoryReservedConsumer(
        IMessageConsumer consumer,
        IIdempotencyStore idempotency,
        ILogger<InventoryReservedConsumer> logger) : BackgroundService
    {
        public const string ConsumerName = "payments";

        private const string Subscription = "payment-charge";

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await consumer.StartAsync<InventoryReserved>(Subscription, HandleAsync, stoppingToken);

            logger.LogInformation("Payments consumer listening on subscription {Subscription}.", Subscription);

            try
            {
                await Task.Delay(Timeout.Infinite, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                logger.LogInformation("Payments consumer stopping.");
            }
        }

        private async Task HandleAsync(MessageEnvelope<InventoryReserved> envelope, CancellationToken ct)
        {
            // Charging a card twice is the canonical thing a duplicate delivery must never
            // cause, so the claim comes before the work - not after it.
            var isFirstDelivery = await idempotency.TryMarkProcessedAsync(
                envelope.MessageId, ConsumerName, ct);

            if (!isFirstDelivery)
            {
                logger.LogInformation(
                    "Skipping duplicate {MessageType} {MessageId} for order {OrderId}.",
                    envelope.MessageType, envelope.MessageId, envelope.Payload.OrderId);
                return;
            }

            var reserved = envelope.Payload;

            logger.LogInformation(
                "Charged {Total} to customer {CustomerId} for order {OrderId} ({LineCount} line(s), correlation {CorrelationId}).",
                reserved.Total, reserved.CustomerId, reserved.OrderId, reserved.Lines.Count, envelope.CorrelationId);
        }
    }
}
