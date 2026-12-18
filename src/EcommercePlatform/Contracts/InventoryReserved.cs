using System;
using System.Collections.Generic;
using System.Text;

namespace Ecom.Contracts
{
    /// <summary>
    /// Stock has been set aside for an order. Carries Total so a payment consumer does not
    /// have to go back to the order service to find out what to charge.
    /// </summary>
    public sealed record InventoryReserved
    {
        public const string MessageType = "inventory.reserved";

        public required Guid OrderId { get; init; }
        public required Guid CustomerId { get; init; }
        public required IReadOnlyList<OrderLine> Lines { get; init; }
        public required decimal Total { get; init; }
    }
}
