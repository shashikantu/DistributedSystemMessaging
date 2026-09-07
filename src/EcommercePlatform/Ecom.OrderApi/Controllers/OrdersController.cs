using System.Data;
using Ecom.Contracts;
using Ecom.Messaging;
using Ecom.Messaging.SqlServer;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.SqlClient;

namespace Ecom.OrderApi.Controllers
{
    [ApiController]
    [Route("orders")]
    public sealed class OrdersController(
        ISqlConnectionFactory connections,
        IOutboxStore outbox,
        ILogger<OrdersController> logger) : ControllerBase
    {
        private const string InsertOrderSql = """
            INSERT INTO dbo.Orders (OrderId, CustomerId, Total, PlacedAtUtc)
            VALUES (@OrderId, @CustomerId, @Total, SYSDATETIMEOFFSET());
            """;

        private const string InsertOrderLineSql = """
            INSERT INTO dbo.OrderLines (OrderId, ProductId, Quantity, UnitPrice)
            VALUES (@OrderId, @ProductId, @Quantity, @UnitPrice);
            """;

        [HttpPost]
        [ProducesResponseType(typeof(PlaceOrderResponse), StatusCodes.Status202Accepted)]
        [ProducesResponseType(StatusCodes.Status400BadRequest)]
        public async Task<IActionResult> PlaceAsync([FromBody] PlaceOrderRequest request, CancellationToken ct)
        {
            if (request.Lines.Count == 0)
            {
                return BadRequest("An order must have at least one line.");
            }

            if (request.Lines.Any(line => line.Quantity <= 0))
            {
                return BadRequest("Every line must have a quantity greater than zero.");
            }

            if (request.Lines.Any(line => line.UnitPrice < 0))
            {
                return BadRequest("A line cannot have a negative unit price.");
            }

            var orderId = Guid.NewGuid();
            var total = request.Lines.Sum(line => line.Quantity * line.UnitPrice);

            var placed = new OrderPlaced
            {
                OrderId = orderId,
                CustomerId = request.CustomerId,
                Lines = [.. request.Lines.Select(line => new OrderLine
                {
                    ProductId = line.ProductId,
                    Quantity = line.Quantity
                })],
                Total = total
            };

            var envelope = MessageEnvelope<OrderPlaced>.Root(placed, OrderPlaced.MessageType);

            await using var connection = await connections.OpenAsync(ct);
            await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(ct);

            await InsertOrderAsync(connection, transaction, orderId, request, total, ct);

            // Same transaction as the order itself, and this is the entire point of the
            // outbox. Either the customer has an order and the message is queued to go out,
            // or neither happened. There is no state where an order exists that nothing
            // downstream was ever told about.
            await outbox.AddAsync(envelope, transaction);

            await transaction.CommitAsync(ct);

            logger.LogInformation(
                "Accepted order {OrderId} for customer {CustomerId}; queued {MessageId} (correlation {CorrelationId}).",
                orderId, request.CustomerId, envelope.MessageId, envelope.CorrelationId);

            return Accepted(new PlaceOrderResponse
            {
                OrderId = orderId,
                MessageId = envelope.MessageId,
                CorrelationId = envelope.CorrelationId,
                Total = total
            });
        }

        private static async Task InsertOrderAsync(
            SqlConnection connection,
            SqlTransaction transaction,
            Guid orderId,
            PlaceOrderRequest request,
            decimal total,
            CancellationToken ct)
        {
            await using (var command = new SqlCommand(InsertOrderSql, connection, transaction))
            {
                command.Parameters.Add("@OrderId", SqlDbType.UniqueIdentifier).Value = orderId;
                command.Parameters.Add("@CustomerId", SqlDbType.UniqueIdentifier).Value = request.CustomerId;
                command.Parameters.Add("@Total", SqlDbType.Decimal).Value = total;

                await command.ExecuteNonQueryAsync(ct);
            }

            foreach (var line in request.Lines)
            {
                await using var command = new SqlCommand(InsertOrderLineSql, connection, transaction);

                command.Parameters.Add("@OrderId", SqlDbType.UniqueIdentifier).Value = orderId;
                command.Parameters.Add("@ProductId", SqlDbType.UniqueIdentifier).Value = line.ProductId;
                command.Parameters.Add("@Quantity", SqlDbType.Int).Value = line.Quantity;
                command.Parameters.Add("@UnitPrice", SqlDbType.Decimal).Value = line.UnitPrice;

                await command.ExecuteNonQueryAsync(ct);
            }
        }
    }
}
