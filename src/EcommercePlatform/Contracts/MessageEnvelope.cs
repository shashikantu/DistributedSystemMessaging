using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json.Serialization;

namespace Ecom.Contracts
{
 /// <summary>
        /// Transport-neutral wrapper carrying routing and tracing metadata alongside a payload.
        ///
        /// IMPORTANT: MessageId is assigned when the message is written to the outbox,
        /// inside the business transaction — never at publish time. If the relay crashes
        /// after publishing but before marking the row sent, republishing must reuse the
        /// same MessageId so the consumer's idempotency check catches the duplicate.
        /// </summary>
        public sealed record MessageEnvelope<T> where T : class
        {
            public required Guid MessageId { get; init; }

            /// <summary>Shared by every message in one business flow.</summary>
            public required Guid CorrelationId { get; init; }

            /// <summary>MessageId of the message that caused this one. Equals MessageId at a flow root.</summary>
            public required Guid CausationId { get; init; }

            public required string MessageType { get; init; }

            /// <summary>When the business fact occurred — not when it was published.</summary>
            public required DateTimeOffset OccurredAtUtc { get; init; }

            public required T Payload { get; init; }

            [JsonIgnore]
            public bool IsRoot => MessageId == CausationId;

            /// <summary>Starts a new flow. Use only where a message has no causing message.</summary>
            public static MessageEnvelope<T> Root(T payload, string messageType)
            {
                var id = Guid.NewGuid();
                return new MessageEnvelope<T>
                {
                    MessageId = id,
                    CorrelationId = Guid.NewGuid(),
                    CausationId = id,
                    MessageType = messageType,
                    OccurredAtUtc = DateTimeOffset.UtcNow,
                    Payload = payload
                };
            }

            /// <summary>
            /// Creates a child of this envelope, carrying the correlation forward.
            /// Consumers should always use this rather than constructing an envelope by hand.
            /// </summary>
            public MessageEnvelope<TNext> Derive<TNext>(TNext payload, string messageType)
                where TNext : class
                => new()
                {
                    MessageId = Guid.NewGuid(),
                    CorrelationId = CorrelationId,
                    CausationId = MessageId,
                    MessageType = messageType,
                    OccurredAtUtc = DateTimeOffset.UtcNow,
                    Payload = payload
                };
        }
    }

