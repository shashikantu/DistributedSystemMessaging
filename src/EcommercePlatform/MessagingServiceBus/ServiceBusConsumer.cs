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
        private readonly List<ServiceBusSessionProcessor> sessionProcessors = [];

        /// <summary>
        /// The three settlement calls, lifted off whichever event args delivered the message.
        /// ProcessMessageEventArgs and ProcessSessionMessageEventArgs expose the same
        /// operations but share no base type that declares them, so the handler body takes
        /// them as delegates rather than existing twice.
        /// </summary>
        private readonly record struct Settlement(
            Func<ServiceBusReceivedMessage, CancellationToken, Task> CompleteAsync,
            Func<ServiceBusReceivedMessage, CancellationToken, Task> AbandonAsync,
            Func<ServiceBusReceivedMessage, string, string, CancellationToken, Task> DeadLetterAsync);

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

            if (subscription.RequiresSession)
            {
                await StartSessionProcessorAsync(topic, subscription, handler, ct);
            }
            else
            {
                await StartProcessorAsync(topic, subscription, handler, ct);
            }

            logger.LogInformation(
                "Consuming subscription {Subscription} on topic {Topic} (sessions: {Sessions}).",
                subscription.Name, topic, subscription.RequiresSession);
        }

        private async Task StartProcessorAsync<T>(
            string topic,
            ServiceBusSubscriptionOptions subscription,
            Func<MessageEnvelope<T>, CancellationToken, Task> handler,
            CancellationToken ct) where T : class
        {
            var processor = client.CreateProcessor(topic, subscription.Name, new ServiceBusProcessorOptions
            {
                // The handler decides when a message is done. Auto-complete would settle it
                // before the handler had a chance to fail.
                AutoCompleteMessages = false,
                MaxConcurrentCalls = options.MaxConcurrentCalls
            });

            processors.Add(processor);

            processor.ProcessMessageAsync += args => HandleAsync(
                args.Message,
                new Settlement(
                    (m, c) => args.CompleteMessageAsync(m, c),
                    (m, c) => args.AbandonMessageAsync(m, cancellationToken: c),
                    (m, reason, description, c) => args.DeadLetterMessageAsync(m, reason, description, c)),
                handler,
                args.CancellationToken);

            processor.ProcessErrorAsync += LogProcessorErrorAsync;

            await processor.StartProcessingAsync(ct);
        }

        /// <summary>
        /// Sessions trade a little throughput for ordering. MaxConcurrentSessions is the real
        /// parallelism knob here - one handler per session at a time is the guarantee, so
        /// raising calls-per-session would give the ordering straight back.
        /// </summary>
        private async Task StartSessionProcessorAsync<T>(
            string topic,
            ServiceBusSubscriptionOptions subscription,
            Func<MessageEnvelope<T>, CancellationToken, Task> handler,
            CancellationToken ct) where T : class
        {
            var processor = client.CreateSessionProcessor(
                topic, subscription.Name, new ServiceBusSessionProcessorOptions
                {
                    AutoCompleteMessages = false,
                    MaxConcurrentSessions = options.MaxConcurrentCalls,
                    MaxConcurrentCallsPerSession = 1
                });

            sessionProcessors.Add(processor);

            processor.ProcessMessageAsync += args => HandleAsync(
                args.Message,
                new Settlement(
                    (m, c) => args.CompleteMessageAsync(m, c),
                    (m, c) => args.AbandonMessageAsync(m, cancellationToken: c),
                    (m, reason, description, c) => args.DeadLetterMessageAsync(m, reason, description, c)),
                handler,
                args.CancellationToken);

            processor.ProcessErrorAsync += LogProcessorErrorAsync;

            await processor.StartProcessingAsync(ct);
        }

        private Task LogProcessorErrorAsync(ProcessErrorEventArgs args)
        {
            logger.LogError(
                args.Exception, "Service Bus processor error on {Entity} during {Operation}.",
                args.EntityPath, args.ErrorSource);
            return Task.CompletedTask;
        }

        private async Task HandleAsync<T>(
            ServiceBusReceivedMessage message,
            Settlement settle,
            Func<MessageEnvelope<T>, CancellationToken, Task> handler,
            CancellationToken ct) where T : class
        {
            MessageEnvelope<T> envelope;

            try
            {
                envelope = OutboxEnvelopeSerializer.FromEnvelopeBytes<T>(message.Body.ToMemory().Span);
            }
            catch (Exception ex)
            {
                // A body that will not parse now will not parse on redelivery. Retrying it
                // three times before dead-lettering would just be three wasted attempts.
                logger.LogError(
                    ex, "Dead-lettering unparseable message {MessageId}.", message.MessageId);

                await settle.DeadLetterAsync(message, "UnparseableBody", ex.Message, ct);
                return;
            }

            try
            {
                await handler(envelope, ct);
                await settle.CompleteAsync(message, ct);
            }
            catch (Exception ex)
            {
                logger.LogError(
                    ex, "Handler failed for {MessageType} {MessageId} (delivery {DeliveryCount}); abandoning.",
                    envelope.MessageType, envelope.MessageId, message.DeliveryCount);

                // Abandon, do not dead-letter. The broker increments DeliveryCount and
                // redelivers, and moves the message to the dead-letter queue itself once
                // MaxDeliveryCount is exhausted.
                //
                // On a session this also releases the session lock, so the next delivery of
                // this message keeps its place at the head of its session rather than letting
                // the messages behind it overtake.
                await settle.AbandonAsync(message, ct);
            }
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var processor in processors)
            {
                await processor.DisposeAsync();
            }

            processors.Clear();

            foreach (var processor in sessionProcessors)
            {
                await processor.DisposeAsync();
            }

            sessionProcessors.Clear();
        }
    }
}
