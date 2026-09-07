using Ecom.Contracts;
using Ecom.Messaging;
using Ecom.Messaging.SqlServer;
using Microsoft.Data.SqlClient;

namespace Ecom.Inventory
{
    /// <summary>
    /// Consumes order.placed from RabbitMQ and emits inventory.reserved to Service Bus.
    ///
    /// This is the inbox/outbox pair working together. The claim on the incoming message and
    /// the outbox row for the outgoing one commit in a single transaction, which closes both
    /// gaps a naive handler leaves: claim-then-crash would mark the order handled while never
    /// telling anyone, and write-then-crash would send the follow-on twice on redelivery.
    /// </summary>
    public sealed class OrderPlacedConsumer(
        IMessageConsumer consumer,
        IIdempotencyStore idempotency,
        IOutboxStore outbox,
        ISqlConnectionFactory connections,
        ILogger<OrderPlacedConsumer> logger) : BackgroundService
    {
        /// <summary>
        /// Identifies this consumer in dbo.ProcessedMessages. It is deliberately the logical
        /// consumer, not the instance - scaling out to three inventory workers must not let
        /// the same order be reserved three times.
        /// </summary>
        public const string ConsumerName = "inventory";

        private const string Queue = "inventory.order-placed";

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await consumer.StartAsync<OrderPlaced>(Queue, HandleAsync, stoppingToken);

            logger.LogInformation("Inventory consumer listening on {Queue}.", Queue);

            // StartAsync only registers the subscription; from here the broker pushes
            // deliveries on its own threads. Park until shutdown so the host keeps us alive.
            try
            {
                await Task.Delay(Timeout.Infinite, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                logger.LogInformation("Inventory consumer stopping.");
            }
        }

        private async Task HandleAsync(MessageEnvelope<OrderPlaced> envelope, CancellationToken ct)
        {
            var order = envelope.Payload;

            await using var connection = await connections.OpenAsync(ct);
            await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(ct);

            // Claim the message before doing the work. Delivery is at-least-once - the relay
            // republishes anything it could not confirm - so a redelivery must not reserve
            // the same stock a second time.
            var isFirstDelivery = await idempotency.TryMarkProcessedAsync(
                envelope.MessageId, ConsumerName, transaction);

            if (!isFirstDelivery)
            {
                logger.LogInformation(
                    "Skipping duplicate {MessageType} {MessageId} for order {OrderId}.",
                    envelope.MessageType, envelope.MessageId, order.OrderId);
                return;
            }

            logger.LogInformation(
                "Reserving stock for order {OrderId}, customer {CustomerId}, total {Total} (correlation {CorrelationId}).",
                order.OrderId, order.CustomerId, order.Total, envelope.CorrelationId);

            foreach (var line in order.Lines)
            {
                logger.LogInformation(
                    "Reserved {Quantity} x product {ProductId} for order {OrderId}.",
                    line.Quantity, line.ProductId, order.OrderId);
            }

            var reserved = new InventoryReserved
            {
                OrderId = order.OrderId,
                CustomerId = order.CustomerId,
                Lines = order.Lines,
                Total = order.Total
            };

            // Derive, never construct by hand: it carries the CorrelationId forward and sets
            // CausationId to the message that caused this one, so the whole flow stays
            // traceable across two different brokers.
            var next = envelope.Derive(reserved, InventoryReserved.MessageType);

            await outbox.AddAsync(next, transaction);

            await transaction.CommitAsync(ct);

            logger.LogInformation(
                "Queued {MessageType} {MessageId} for order {OrderId}.",
                next.MessageType, next.MessageId, order.OrderId);
        }
    }
}
