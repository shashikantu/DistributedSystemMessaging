using Azure.Messaging.ServiceBus;
using Ecom.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Ecom.Messaging.ServiceBus
{
    /// <summary>
    /// Subscribes a handler to one topic subscription.
    ///
    /// Unlike the RabbitMQ adapter, this one declares no dead-letter plumbing. Service Bus
    /// dead-letters natively once DeliveryCount passes MaxDeliveryCount (3, per Config.json),
    /// so a failed handler abandons the message and lets the broker count the attempts.
    /// Hand-rolling a DLQ here would only get in the way of that.
    /// </summary>
    public sealed class ServiceBusConsumer(
        ServiceBusClient client,
        IOptions<ServiceBusOptions> optionsAccessor,
        ILogger<ServiceBusConsumer> logger) : IMessageConsumer, IAsyncDisposable
    {
        private readonly ServiceBusOptions options = optionsAccessor.Value;
        private readonly List<ServiceBusProcessor> processors = [];

        public async Task StartAsync<T>(
            string subscriptionName,
            Func<MessageEnvelope<T>, CancellationToken, Task> handler,
            CancellationToken ct) where T : class
        {
            ArgumentNullException.ThrowIfNull(handler);

            var subscription = options.Subscriptions.Find(s => s.Name == subscriptionName)
                ?? throw new InvalidOperationException(
                    $"No subscription named '{subscriptionName}' is configured under " +
                    $"{ServiceBusOptions.SectionName}:Subscriptions.");

            var topic = string.IsNullOrWhiteSpace(subscription.Topic) ? options.Topic : subscription.Topic;

            var processor = client.CreateProcessor(topic, subscription.Name, new ServiceBusProcessorOptions
            {
                // The handler decides when a message is done. Auto-complete would settle it
                // before the handler had a chance to fail.
                AutoCompleteMessages = false,
                MaxConcurrentCalls = options.MaxConcurrentCalls
            });

            processors.Add(processor);

            processor.ProcessMessageAsync += args => HandleAsync(args, handler);

            processor.ProcessErrorAsync += args =>
            {
                logger.LogError(
                    args.Exception, "Service Bus processor error on {Entity} during {Operation}.",
                    args.EntityPath, args.ErrorSource);
                return Task.CompletedTask;
            };

            await processor.StartProcessingAsync(ct);

            logger.LogInformation(
                "Consuming subscription {Subscription} on topic {Topic}.", subscription.Name, topic);
        }

        private async Task HandleAsync<T>(
            ProcessMessageEventArgs args,
            Func<MessageEnvelope<T>, CancellationToken, Task> handler) where T : class
        {
            var ct = args.CancellationToken;
            MessageEnvelope<T> envelope;

            try
            {
                envelope = OutboxEnvelopeSerializer.FromEnvelopeBytes<T>(args.Message.Body.ToMemory().Span);
            }
            catch (Exception ex)
            {
                // A body that will not parse now will not parse on redelivery. Retrying it
                // three times before dead-lettering would just be three wasted attempts.
                logger.LogError(
                    ex, "Dead-lettering unparseable message {MessageId}.", args.Message.MessageId);

                await args.DeadLetterMessageAsync(
                    args.Message, "UnparseableBody", ex.Message, ct);
                return;
            }

            try
            {
                await handler(envelope, ct);
                await args.CompleteMessageAsync(args.Message, ct);
            }
            catch (Exception ex)
            {
                logger.LogError(
                    ex, "Handler failed for {MessageType} {MessageId} (delivery {DeliveryCount}); abandoning.",
                    envelope.MessageType, envelope.MessageId, args.Message.DeliveryCount);

                // Abandon, do not dead-letter. The broker increments DeliveryCount and
                // redelivers, and moves the message to the dead-letter queue itself once
                // MaxDeliveryCount is exhausted.
                await args.AbandonMessageAsync(args.Message, cancellationToken: ct);
            }
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var processor in processors)
            {
                await processor.DisposeAsync();
            }

            processors.Clear();
        }
    }
}
