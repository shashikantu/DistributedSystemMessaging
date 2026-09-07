namespace Ecom.Messaging
{
    /// <summary>
    /// One row of the outbox table: the envelope's metadata split into columns, with the
    /// payload left as the JSON text it was serialized to.
    ///
    /// MessageId is stored rather than regenerated on the way out. That is the whole point
    /// of the table — if the relay dies after the broker accepted the message but before the
    /// row was marked sent, the retry carries the original id and the consumer's idempotency
    /// check recognises it.
    /// </summary>
    public sealed class OutboxMessage
    {
        public required Guid MessageId { get; init; }
        public required string MessageType { get; init; }
        public required string Payload { get; init; }
        public required Guid CorrelationId { get; init; }
        public required Guid CausationId { get; init; }
        public required DateTimeOffset OccurredAtUtc { get; init; }
        public DateTimeOffset? SentAtUtc { get; init; }
        public int AttemptCount { get; init; }
    }
}
