CREATE TABLE dbo.Outbox
(
    Sequence      bigint            NOT NULL IDENTITY(1, 1),
    MessageId     uniqueidentifier  NOT NULL CONSTRAINT PK_Outbox PRIMARY KEY NONCLUSTERED,
    MessageType   nvarchar(200)     NOT NULL,
    Payload       nvarchar(max)     NOT NULL,
    CorrelationId uniqueidentifier  NOT NULL,
    CausationId   uniqueidentifier  NOT NULL,
    OccurredAtUtc datetimeoffset(7) NOT NULL,
    SentAtUtc     datetimeoffset(7) NULL,
    AttemptCount  int               NOT NULL CONSTRAINT DF_Outbox_AttemptCount DEFAULT (0)
);


-- Clustered on Sequence, not MessageId: rows then land in insert order rather than
-- scattering by random GUID, and the relay gets true FIFO for free.
CREATE UNIQUE CLUSTERED INDEX IX_Outbox_Sequence ON dbo.Outbox (Sequence);

-- Filtered: the relay only ever asks for unsent rows, and this index empties itself
-- as messages are dispatched, so it stays small no matter how large the table grows.
CREATE INDEX IX_Outbox_Unsent ON dbo.Outbox (Sequence) WHERE SentAtUtc IS NULL;