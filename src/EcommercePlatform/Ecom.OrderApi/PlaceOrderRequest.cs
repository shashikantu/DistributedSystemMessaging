namespace Ecom.OrderApi
{
    public sealed record PlaceOrderRequest
    {
        public required Guid CustomerId { get; init; }

        public required IReadOnlyList<PlaceOrderLineRequest> Lines { get; init; }
    }

    /// <summary>
    /// Carries UnitPrice, which the OrderPlaced contract does not. The price is what the
    /// order total is computed from and is kept on the order line row, but downstream
    /// consumers reserve stock by product and quantity and have no business with pricing.
    /// </summary>
    public sealed record PlaceOrderLineRequest
    {
        public required Guid ProductId { get; init; }

        public required int Quantity { get; init; }

        public required decimal UnitPrice { get; init; }
    }

    public sealed record PlaceOrderResponse
    {
        public required Guid OrderId { get; init; }

        public required Guid MessageId { get; init; }

        public required Guid CorrelationId { get; init; }

        public required decimal Total { get; init; }
    }
}
