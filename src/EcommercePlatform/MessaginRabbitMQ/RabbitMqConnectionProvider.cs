using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace Ecom.Messaging.RabbitMQ
{
    /// <summary>
    /// Owns the one AMQP connection for the process. Connections are expensive to open and
    /// meant to be long-lived; channels are the cheap per-use thing built on top of them.
    /// </summary>
    public sealed class RabbitMqConnectionProvider(IOptions<RabbitMqOptions> optionsAccessor) : IAsyncDisposable
    {
        private readonly RabbitMqOptions options = optionsAccessor.Value;
        private readonly SemaphoreSlim gate = new(1, 1);
        private IConnection? connection;

        public async ValueTask<IConnection> GetAsync(CancellationToken ct)
        {
            if (connection is { IsOpen: true })
            {
                return connection;
            }

            await gate.WaitAsync(ct);
            try
            {
                if (connection is { IsOpen: true })
                {
                    return connection;
                }

                if (connection is not null)
                {
                    await connection.DisposeAsync();
                }

                var factory = new ConnectionFactory
                {
                    HostName = options.HostName,
                    Port = options.Port,
                    UserName = options.UserName,
                    Password = options.Password,
                    VirtualHost = options.VirtualHost
                };

                connection = await factory.CreateConnectionAsync(ct);
                return connection;
            }
            finally
            {
                gate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (connection is not null)
            {
                await connection.DisposeAsync();
            }

            gate.Dispose();
        }
    }
}
