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

        // The whole reservation is this one statement, and it has to stay one statement.
        //
        // SELECT the available count and then UPDATE it and two customers racing for the
        // last shirt both read 1, both write 0, and both get told yes. The predicate living
        // inside the UPDATE is what makes the check and the decrement atomic: SQL Server
        // takes the row lock for the duration, so the second caller evaluates
        // Available >= @Quantity against the first caller's result and matches nothing.
        //
        // Zero rows affected therefore means exactly one thing - this line cannot be
        // fulfilled - and it costs no extra round trip to find out.
        private const string ReserveStockSql = """
            UPDATE dbo.Stock
            SET Available = Available - @Quantity,
                Reserved  = Reserved  + @Quantity
            WHERE ProductId = @ProductId
              AND Available >= @Quantity;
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

            // Reserve before writing anything. This is the step that lets the customer be
            // told "out of stock" now instead of discovering it downstream, where nothing
            // is listening for a refusal.
            var unavailable = await ReserveStockAsync(connection, transaction, request.Lines, ct);

            if (unavailable.Count > 0)
            {
                logger.LogInformation(
                    "Order for customer {CustomerId} could not reserve {Count} of {Total} lines.",
                    request.CustomerId, unavailable.Count, request.Lines.Count);

                // TODO(human): decide what the customer gets back here.
                //
                // Reservations for the lines that DID succeed are already applied in this
                // transaction. Returning without reaching CommitAsync rolls them back, so
                // rejecting costs nothing extra - no compensation, no released-stock message.
                //
                // Return an IActionResult. `unavailable` holds the ProductIds that failed.
            }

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

        /// <summary>
        /// Attempts to reserve every line, returning the ProductIds it could not.
        ///
        /// An empty result means the whole order is covered. Anything in the list either had
        /// too little stock or no <c>dbo.Stock</c> row at all - the statement cannot tell
        /// those apart, and whether they deserve the same answer is a business question.
        ///
        /// Lines that did reserve have already been decremented in the caller's transaction.
        /// That is deliberate: abandoning the transaction releases them with no compensating
        /// work, which is the advantage of reserving here rather than over a broker.
        /// </summary>
        private static async Task<List<Guid>> ReserveStockAsync(
            SqlConnection connection,
            SqlTransaction transaction,
            IReadOnlyList<PlaceOrderLineRequest> lines,
            CancellationToken ct)
        {
            var unavailable = new List<Guid>();

            foreach (var line in lines)
            {
                await using var command = new SqlCommand(ReserveStockSql, connection, transaction);

                command.Parameters.Add("@ProductId", SqlDbType.UniqueIdentifier).Value = line.ProductId;
                command.Parameters.Add("@Quantity", SqlDbType.Int).Value = line.Quantity;

                var reserved = await command.ExecuteNonQueryAsync(ct);

                if (reserved == 0)
                {
                    unavailable.Add(line.ProductId);
                }
            }

            return unavailable;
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
