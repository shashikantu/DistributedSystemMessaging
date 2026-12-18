CREATE TABLE dbo.ProcessedMessages
(
    ConsumerName   nvarchar(200)     NOT NULL,
    MessageId      uniqueidentifier  NOT NULL,
    ProcessedAtUtc datetimeoffset(7) NOT NULL
        CONSTRAINT DF_ProcessedMessages_ProcessedAtUtc DEFAULT (SYSDATETIMEOFFSET()),
    CONSTRAINT PK_ProcessedMessages PRIMARY KEY (ConsumerName, MessageId)
);