namespace Ecom.Messaging
{
    public sealed class OutboxRelayOptions
    {
        public const string SectionName = "Messaging:OutboxRelay";

        public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

        public int BatchSize { get; set; } = 20;

        /// <summary>
        /// How long a claimed row stays off limits to other relay instances.
        ///
        /// Must comfortably exceed the time it takes to publish a full batch, or a slow
        /// broker will let a second instance re-claim rows the first is still sending.
        /// Too long and a crashed relay's rows sit idle until the lease expires, so this
        /// is a straight trade between duplicate risk and recovery latency.
        /// </summary>
        public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromSeconds(30);
    }
}
