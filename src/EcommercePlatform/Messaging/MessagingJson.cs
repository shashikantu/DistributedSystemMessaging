using System.Text.Json;
using System.Text.Json.Serialization;

namespace Ecom.Messaging
{
    /// <summary>
    /// One JSON shape for the wire, shared by every adapter and both ends of the outbox.
    ///
    /// Property names are left exactly as written - PascalCase - so a message published
    /// from C# is byte-identical to the envelope the run-ecommerce-platform driver puts on
    /// the queue over the management API. Switching to camelCase here would silently break
    /// that round trip.
    /// </summary>
    public static class MessagingJson
    {
        public static readonly JsonSerializerOptions Options = new()
        {
            PropertyNamingPolicy = null,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
        };
    }
}
