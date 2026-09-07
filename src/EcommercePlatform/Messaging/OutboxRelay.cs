using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Ecom.Messaging
{
    /// <summary>
    /// Drains the outbox to the broker, one batch at a time.
    ///
    /// Delivery is at-least-once by construction: a row is marked sent only after the broker
    /// has accepted the message, so a crash in that gap republishes the same MessageId and
    /// the consumer's idempotency check absorbs the duplicate. The other ordering - mark
    /// first, publish second - would lose messages instead, which is the worse failure.
    /// </summary>
    public sealed class OutboxRelay(
        IOutboxStore outbox,
        IMessagePublisher publisher,
        IOptions<OutboxRelayOptions> optionsAccessor,
        ILogger<OutboxRelay> logger) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var options = optionsAccessor.Value;

            logger.LogInformation(
                "Outbox relay started, polling every {PollInterval} in batches of {BatchSize}.",
                options.PollInterval, options.BatchSize);

            using var timer = new PeriodicTimer(options.PollInterval);

            while (!stoppingToken.IsCancellationRequested)
            {
                int drained;

                try
                {
                    drained = await DrainAsync(options.BatchSize, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    // A failed pass must never kill the relay. The rows are still unsent in
                    // the table, so the next tick simply picks them up again.
                    logger.LogError(ex, "Outbox relay pass failed; retrying on the next tick.");
                    drained = 0;
                }

                // A full batch means there is almost certainly more waiting, so go straight
                // round again rather than sleeping a backlog away one interval at a time.
                if (drained == options.BatchSize)
                {
                    continue;
                }

                try
                {
                    await timer.WaitForNextTickAsync(stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }

            logger.LogInformation("Outbox relay stopped.");
        }

        private async Task<int> DrainAsync(int batchSize, CancellationToken ct)
        {
            var batch = await outbox.GetUnsentAsync(batchSize, ct);

            foreach (var message in batch)
            {
                await publisher.PublishAsync(message, ct);
                await outbox.MarkSentAsync(message.MessageId, ct);

                logger.LogInformation(
                    "Relayed {MessageType} {MessageId} on attempt {AttemptCount}.",
                    message.MessageType, message.MessageId, message.AttemptCount);
            }

            return batch.Count;
        }
    }
}
