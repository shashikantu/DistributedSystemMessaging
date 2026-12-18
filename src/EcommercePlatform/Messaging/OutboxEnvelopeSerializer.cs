using System.Text.Json;
using System.Text.Json.Nodes;
using Ecom.Contracts;

namespace Ecom.Messaging
{
    /// <summary>
    /// The two halves of the outbox round trip.
    ///
    /// Writing splits an envelope into columns plus a payload string. Publishing has to put
    /// it back together without knowing T - the relay reads rows as text and has no type to
    /// name - which it manages by splicing the stored payload back in as a parsed node
    /// rather than deserializing it. Both directions emit the same envelope shape, so a
    /// consumer cannot tell whether a message came straight from a publisher or via a row.
    /// </summary>
    public static class OutboxEnvelopeSerializer
    {
        public static string SerializePayload<T>(T payload) where T : class
            => JsonSerializer.Serialize(payload, MessagingJson.Options);

        public static byte[] ToEnvelopeBytes<T>(MessageEnvelope<T> envelope) where T : class
            => JsonSerializer.SerializeToUtf8Bytes(envelope, MessagingJson.Options);

        public static byte[] ToEnvelopeBytes(OutboxMessage message)
        {
            var envelope = new JsonObject
            {
                ["MessageId"] = message.MessageId,
                ["CorrelationId"] = message.CorrelationId,
                ["CausationId"] = message.CausationId,
                ["MessageType"] = message.MessageType,
                ["OccurredAtUtc"] = message.OccurredAtUtc,
                ["Payload"] = JsonNode.Parse(message.Payload)
            };

            return JsonSerializer.SerializeToUtf8Bytes(envelope, MessagingJson.Options);
        }

        public static MessageEnvelope<T> FromEnvelopeBytes<T>(ReadOnlySpan<byte> body) where T : class
            => JsonSerializer.Deserialize<MessageEnvelope<T>>(body, MessagingJson.Options)
               ?? throw new InvalidOperationException("Message body deserialized to null.");
    }
}
