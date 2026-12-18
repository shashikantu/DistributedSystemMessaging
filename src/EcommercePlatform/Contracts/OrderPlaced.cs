using System;
using System.Collections.Generic;
using System.Text;

namespace Ecom.Contracts
{
    public sealed record OrderPlaced
    {
        public const string MessageType = "order.placed";

        public required Guid OrderId { get; init; }
        public required Guid CustomerId { get; init; }
        public required IReadOnlyList<OrderLine> Lines { get; init; }
        public required decimal Total { get; init; }
    }
}
