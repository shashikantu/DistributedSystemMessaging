using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Ecom.Messaging.RabbitMQ
{
    /// <summary>
    /// Declares the topology once at startup, before anything publishes.
    ///
    /// Both the API and the worker run this. A topic exchange discards a message that
    /// matches no binding without raising anything, so the queues have to exist before the
    /// first publish - relying on the consumer to have started first would make delivery
    /// depend on process start order.
    /// </summary>
    public sealed class RabbitMqTopologyInitializer(
        RabbitMqConnectionProvider connections,
        IOptions<RabbitMqOptions> optionsAccessor,
        ILogger<RabbitMqTopologyInitializer> logger) : IHostedService
    {
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            var options = optionsAccessor.Value;

            var connection = await connections.GetAsync(cancellationToken);
            await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

            await RabbitMqTopology.DeclareAsync(channel, options, cancellationToken);

            logger.LogInformation(
                "RabbitMQ topology declared: exchange {Exchange}, {SubscriptionCount} subscription(s), dead letters to {DeadLetterQueue}.",
                options.Exchange, options.Subscriptions.Count, options.DeadLetterQueue);
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
