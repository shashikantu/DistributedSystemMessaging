namespace Ecom.Messaging.SqlServer
{
    public sealed class SqlServerMessagingOptions
    {
        /// <summary>
        /// Must point at the same database the business tables live in. The outbox only
        /// works because the order row and the outbox row commit in one transaction, and
        /// that is impossible across two databases without a distributed transaction.
        /// </summary>
        public string ConnectionString { get; set; } = string.Empty;
    }
}
