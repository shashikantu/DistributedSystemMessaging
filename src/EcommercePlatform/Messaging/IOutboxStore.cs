using System.Data;
using Ecom.Contracts;

namespace Ecom.Messaging
{
    public interface IOutboxStore
    {
        Task AddAsync<T>(MessageEnvelope<T> envelope, IDbTransaction tx) where T : class;

        /// <summary>
        /// Claims up to <paramref name="batchSize"/> unsent rows, bumping their attempt count
        /// as it goes so two relay instances never hand the same row to the broker at once.
        /// </summary>
        Task<IReadOnlyList<OutboxMessage>> GetUnsentAsync(int batchSize, CancellationToken ct);

        Task MarkSentAsync(Guid messageId, CancellationToken ct);
    }
}
