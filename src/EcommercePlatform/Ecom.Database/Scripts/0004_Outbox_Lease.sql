-- A claim that outlives the claiming statement.
--
-- Before this column the claim in SqlOutboxStore held ROWLOCK/UPDLOCK only for the
-- duration of the UPDATE, then released. SentAtUtc was still NULL, so a second relay
-- polling a millisecond later could claim the same row and publish it again while the
-- first was still in flight. READPAST only ever protected against simultaneous claims,
-- never sequential ones.
ALTER TABLE dbo.Outbox
    ADD ClaimedUntilUtc datetimeoffset(7) NULL;
GO

-- The relay now filters on the lease as well as SentAtUtc, so the lease belongs in the
-- index rather than forcing a lookup per candidate row.
DROP INDEX IX_Outbox_Unsent ON dbo.Outbox;
GO

CREATE INDEX IX_Outbox_Unsent ON dbo.Outbox (Sequence)
    INCLUDE (ClaimedUntilUtc)
    WHERE SentAtUtc IS NULL;
GO
