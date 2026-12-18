using System.Data;
using System.Text.Json;
using Ecom.Contracts;
using Microsoft.Data.SqlClient;

namespace Ecom.Messaging.SqlServer
{
    /// <summary>
    /// The outbox against dbo.Outbox. Schema is owned by the Ecom.Database migration
    /// project - nothing here creates or alters a table.
    /// </summary>
    public sealed class SqlOutboxStore(ISqlConnectionFactory connections) : IOutboxStore
    {
        private const string InsertSql = """
            INSERT INTO dbo.Outbox
                (MessageId, MessageType, Payload, CorrelationId, CausationId, OccurredAtUtc)
            VALUES
                (@MessageId, @MessageType, @Payload, @CorrelationId, @CausationId, @OccurredAtUtc);
            """;

        // Claiming and reading are one statement on purpose. UPDLOCK takes the write lock
        // during the read, READPAST skips rows another instance already holds rather than
        // blocking on them, and OUTPUT returns the rows this caller won.
        //
        // The lock hints only cover the instant of the claim - they are gone the moment the
        // statement commits, while the publish that follows takes far longer. ClaimedUntilUtc
        // is what carries the claim across that gap: a leased row is invisible to every other
        // relay until either it is marked sent or the lease runs out.
        private const string ClaimSql = """
            WITH claimed AS (
                SELECT TOP (@BatchSize) *
                FROM dbo.Outbox WITH (ROWLOCK, UPDLOCK, READPAST)
                WHERE SentAtUtc IS NULL
                  AND (ClaimedUntilUtc IS NULL OR ClaimedUntilUtc < SYSDATETIMEOFFSET())
                ORDER BY Sequence
            )
            UPDATE claimed
            SET AttemptCount = AttemptCount + 1,
                ClaimedUntilUtc = DATEADD(second, @LeaseSeconds, SYSDATETIMEOFFSET())
            OUTPUT inserted.MessageId,
                   inserted.MessageType,
                   inserted.Payload,
                   inserted.CorrelationId,
                   inserted.CausationId,
                   inserted.OccurredAtUtc,
                   inserted.SentAtUtc,
                   inserted.AttemptCount;
            """;

        // One statement for the whole batch. OPENJSON turns the id array into a rowset to
        // join against, which beats both a per-message round trip and a rebuilt IN list -
        // the latter would produce a differently shaped query per batch size and blow out
        // the plan cache.
        //
        // Clearing the lease on the way out keeps the column honest: a row is either unsent
        // and possibly leased, or sent and leased by nobody.
        private const string MarkSentSql = """
            UPDATE dbo.Outbox
            SET SentAtUtc = SYSDATETIMEOFFSET(),
                ClaimedUntilUtc = NULL
            WHERE SentAtUtc IS NULL
              AND MessageId IN (SELECT CAST([value] AS uniqueidentifier) FROM OPENJSON(@MessageIds));
            """;

        public Task AddAsync<T>(MessageEnvelope<T> envelope, IDbTransaction tx) where T : class
        {
            ArgumentNullException.ThrowIfNull(envelope);
            ArgumentNullException.ThrowIfNull(tx);

            if (tx is not SqlTransaction sqlTransaction)
            {
                throw new ArgumentException(
                    $"Expected a {nameof(SqlTransaction)} but got {tx.GetType().Name}.", nameof(tx));
            }

            var connection = sqlTransaction.Connection
                ?? throw new ArgumentException("The transaction has no open connection.", nameof(tx));

            return InsertAsync(envelope, connection, sqlTransaction);
        }

        private static async Task InsertAsync<T>(
            MessageEnvelope<T> envelope, SqlConnection connection, SqlTransaction tx) where T : class
        {
            await using var command = new SqlCommand(InsertSql, connection, tx);

            command.Parameters.Add("@MessageId", SqlDbType.UniqueIdentifier).Value = envelope.MessageId;
            command.Parameters.Add("@MessageType", SqlDbType.NVarChar, 200).Value = envelope.MessageType;
            command.Parameters.Add("@Payload", SqlDbType.NVarChar, -1).Value =
                OutboxEnvelopeSerializer.SerializePayload(envelope.Payload);
            command.Parameters.Add("@CorrelationId", SqlDbType.UniqueIdentifier).Value = envelope.CorrelationId;
            command.Parameters.Add("@CausationId", SqlDbType.UniqueIdentifier).Value = envelope.CausationId;
            command.Parameters.Add("@OccurredAtUtc", SqlDbType.DateTimeOffset).Value = envelope.OccurredAtUtc;

            await command.ExecuteNonQueryAsync();
        }

        public async Task<IReadOnlyList<OutboxMessage>> GetUnsentAsync(
            int batchSize, TimeSpan leaseDuration, CancellationToken ct)
        {
            await using var connection = await connections.OpenAsync(ct);
            await using var command = new SqlCommand(ClaimSql, connection);
            command.Parameters.Add("@BatchSize", SqlDbType.Int).Value = batchSize;
            command.Parameters.Add("@LeaseSeconds", SqlDbType.Int).Value =
                (int)Math.Ceiling(leaseDuration.TotalSeconds);

            var claimed = new List<OutboxMessage>();

            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                claimed.Add(new OutboxMessage
                {
                    MessageId = reader.GetGuid(0),
                    MessageType = reader.GetString(1),
                    Payload = reader.GetString(2),
                    CorrelationId = reader.GetGuid(3),
                    CausationId = reader.GetGuid(4),
                    OccurredAtUtc = reader.GetDateTimeOffset(5),
                    SentAtUtc = reader.IsDBNull(6) ? null : reader.GetDateTimeOffset(6),
                    AttemptCount = reader.GetInt32(7)
                });
            }

            return claimed;
        }

        public async Task MarkSentAsync(IReadOnlyList<Guid> messageIds, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(messageIds);

            if (messageIds.Count == 0)
            {
                return;
            }

            await using var connection = await connections.OpenAsync(ct);
            await using var command = new SqlCommand(MarkSentSql, connection);
            command.Parameters.Add("@MessageIds", SqlDbType.NVarChar, -1).Value =
                JsonSerializer.Serialize(messageIds);

            await command.ExecuteNonQueryAsync(ct);
        }
    }
}
