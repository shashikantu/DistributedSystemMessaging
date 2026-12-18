using System;
using System.Collections.Generic;
using System.Text;

namespace Ecom.Contracts
{
    public sealed record OrderLine
    {
        public required Guid ProductId { get; init; }
        public required int Quantity { get; init; }
    }
}
