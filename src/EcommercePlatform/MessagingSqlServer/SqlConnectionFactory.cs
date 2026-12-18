using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;

namespace Ecom.Messaging.SqlServer
{
    public sealed class SqlConnectionFactory(IOptions<SqlServerMessagingOptions> optionsAccessor)
        : ISqlConnectionFactory
    {
        private readonly string connectionString = optionsAccessor.Value.ConnectionString;

        public async Task<SqlConnection> OpenAsync(CancellationToken ct)
        {
            var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(ct);
            return connection;
        }
    }
}
