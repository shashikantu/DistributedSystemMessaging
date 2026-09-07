using System.Data;

namespace Ecom.Messaging
{
    public interface IIdempotencyStore
    {
        /// <summary>
        /// Records that <paramref name="consumerName"/> has taken this message.
        /// Returns false when the row was already there, which is the duplicate signal:
        /// the broker redelivered, and the handler must not run its side effects again.
        /// </summary>
        Task<bool> TryMarkProcessedAsync(Guid messageId, string consumerName, CancellationToken ct);

        /// <summary>
        /// The same claim, enlisted in the caller's transaction.
        ///
        /// A consumer that reacts by emitting its own message needs this: the claim and the
        /// new outbox row must commit together. Claim first and crash, and the follow-on
        /// message is never sent while the message looks handled. Write the outbox row first
        /// and crash, and a redelivery sends it twice. One transaction removes both gaps.
        /// </summary>
        Task<bool> TryMarkProcessedAsync(Guid messageId, string consumerName, IDbTransaction tx);
    }
}
