using System.Data;
using Microsoft.Data.SqlClient;

namespace Ecom.Messaging.SqlServer
{
    /// <summary>
    /// Consumer-side deduplication against dbo.ProcessedMessages.
    ///
    /// The primary key on (ConsumerName, MessageId) is the mechanism. Two different
    /// consumers can each process the same message independently, but neither can
    /// process it twice.
    /// </summary>
    public sealed class SqlIdempotencyStore(ISqlConnectionFactory connections) : IIdempotencyStore
    {
        private const int UniqueConstraintViolation = 2627;
        private const int DuplicateKeyInUniqueIndex = 2601;

        // HOLDLOCK makes the existence check and the insert one atomic step, so two threads
        // racing on the same message cannot both see "not there" and both insert.
        private const string InsertSql = """
            INSERT INTO dbo.ProcessedMessages (ConsumerName, MessageId)
            SELECT @ConsumerName, @MessageId
            WHERE NOT EXISTS (
                SELECT 1 FROM dbo.ProcessedMessages WITH (UPDLOCK, HOLDLOCK)
                WHERE ConsumerName = @ConsumerName AND MessageId = @MessageId);
            """;

        public async Task<bool> TryMarkProcessedAsync(Guid messageId, string consumerName, CancellationToken ct)
        {
            await using var connection = await connections.OpenAsync(ct);
            await using var command = new SqlCommand(InsertSql, connection);

            AddParameters(command, messageId, consumerName);

            return await TryInsertAsync(command, ct);
        }

        public Task<bool> TryMarkProcessedAsync(Guid messageId, string consumerName, IDbTransaction tx)
        {
            ArgumentNullException.ThrowIfNull(tx);

            if (tx is not SqlTransaction sqlTransaction)
            {
                throw new ArgumentException(
                    $"Expected a {nameof(SqlTransaction)} but got {tx.GetType().Name}.", nameof(tx));
            }

            var connection = sqlTransaction.Connection
                ?? throw new ArgumentException("The transaction has no open connection.", nameof(tx));

            return EnlistedAsync(messageId, consumerName, connection, sqlTransaction);
        }

        private static async Task<bool> EnlistedAsync(
            Guid messageId, string consumerName, SqlConnection connection, SqlTransaction tx)
        {
            await using var command = new SqlCommand(InsertSql, connection, tx);

            AddParameters(command, messageId, consumerName);

            return await TryInsertAsync(command, CancellationToken.None);
        }

        private static void AddParameters(SqlCommand command, Guid messageId, string consumerName)
        {
            command.Parameters.Add("@ConsumerName", SqlDbType.NVarChar, 200).Value = consumerName;
            command.Parameters.Add("@MessageId", SqlDbType.UniqueIdentifier).Value = messageId;
        }

        private static async Task<bool> TryInsertAsync(SqlCommand command, CancellationToken ct)
        {
            try
            {
                var inserted = await command.ExecuteNonQueryAsync(ct);
                return inserted == 1;
            }
            catch (SqlException ex) when (
                ex.Number is UniqueConstraintViolation or DuplicateKeyInUniqueIndex)
            {
                // Lost the race to another instance of the same consumer. That is the
                // duplicate answer, not an error - the message is already accounted for.
                return false;
            }
        }
    }
}
