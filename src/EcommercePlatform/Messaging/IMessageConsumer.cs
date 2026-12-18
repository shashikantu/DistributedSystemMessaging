using Ecom.Contracts;

namespace Ecom.Messaging
{
    public interface IMessageConsumer
    {
        Task StartAsync<T>(
        string subscriptionName,
        Func<MessageEnvelope<T>, CancellationToken, Task> handler,
        CancellationToken ct) where T : class;
    }
}
