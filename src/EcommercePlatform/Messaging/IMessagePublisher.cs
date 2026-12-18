using Ecom.Contracts;

namespace Ecom.Messaging
{
    public interface IMessagePublisher
    {
        Task PublishAsync<T>(MessageEnvelope<T> envelope, CancellationToken ct = default)
            where T : class;

        /// <summary>
        /// Publishes a row already sitting in the outbox. The relay reads rows back as text
        /// and has no way to recover T, so this is the path it uses; the generic overload
        /// flattens the envelope and hands it here.
        /// </summary>
        Task PublishAsync(OutboxMessage message, CancellationToken ct = default);
    }
}
