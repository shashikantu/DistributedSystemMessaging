using Microsoft.Data.SqlClient;

namespace Ecom.Messaging.SqlServer
{
    public interface ISqlConnectionFactory
    {
        Task<SqlConnection> OpenAsync(CancellationToken ct);
    }
}
