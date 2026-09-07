namespace Ecom.Messaging
{
    public sealed class OutboxRelayOptions
    {
        public const string SectionName = "Messaging:OutboxRelay";

        public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

        public int BatchSize { get; set; } = 20;
    }
}
