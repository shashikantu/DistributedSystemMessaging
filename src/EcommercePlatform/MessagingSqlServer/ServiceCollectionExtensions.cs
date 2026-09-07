using Microsoft.Extensions.DependencyInjection;

namespace Ecom.Messaging.SqlServer
{
    public static class ServiceCollectionExtensions
    {
        public static IServiceCollection AddSqlServerMessagingStores(
            this IServiceCollection services, string connectionString)
        {
            services.Configure<SqlServerMessagingOptions>(o => o.ConnectionString = connectionString);

            services.AddSingleton<ISqlConnectionFactory, SqlConnectionFactory>();
            services.AddSingleton<IOutboxStore, SqlOutboxStore>();
            services.AddSingleton<IIdempotencyStore, SqlIdempotencyStore>();

            return services;
        }
    }
}
