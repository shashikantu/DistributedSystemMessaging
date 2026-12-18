using System.Data;
using Ecom.Contracts;

namespace Ecom.Messaging
{
    public interface IOutboxStore
    {
        Task AddAsync<T>(MessageEnvelope<T> envelope, IDbTransaction tx) where T : class;

        /// <summary>
        /// Claims up to <paramref name="batchSize"/> unsent rows, bumping their attempt count
        /// and taking a lease on each for <paramref name="leaseDuration"/>.
        ///
        /// The lease is what stops two relay instances handing the same row to the broker.
        /// Row locks alone cannot: they are released when the claiming statement ends, and
        /// the row is still unsent for the whole publish that follows. A row whose lease
        /// expires without being marked sent is deliberately claimable again - that is how
        /// a relay that died mid-publish gets its work picked up.
        /// </summary>
        Task<IReadOnlyList<OutboxMessage>> GetUnsentAsync(
            int batchSize, TimeSpan leaseDuration, CancellationToken ct);

        /// <summary>
        /// Marks a whole batch sent in one round trip. Called once per drain rather than
        /// once per message - at a batch size of 20 that is one statement instead of twenty,
        /// each of which would otherwise rent its own pooled connection.
        /// </summary>
        Task MarkSentAsync(IReadOnlyList<Guid> messageIds, CancellationToken ct);
    }
}
