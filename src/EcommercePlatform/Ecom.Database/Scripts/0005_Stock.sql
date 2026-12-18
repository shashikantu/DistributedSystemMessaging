-- Stock lives in the order service's own transaction boundary on purpose.
--
-- "Is this in stock?" is a question the customer is waiting on, so it cannot be answered
-- over a broker a second later. Keeping the counter here lets the reservation commit in
-- the same transaction as the order and the outbox row, which is what turns order.placed
-- from a request Inventory might refuse into a fact it can only act on.
CREATE TABLE dbo.Stock
(
    ProductId uniqueidentifier NOT NULL CONSTRAINT PK_Stock PRIMARY KEY,

    -- On hand and not promised to anyone. The reservation decrements this.
    Available int NOT NULL CONSTRAINT CK_Stock_Available CHECK (Available >= 0),

    -- Promised to an accepted order but not yet shipped. Reservation increments this, so
    -- Available + Reserved stays constant until the warehouse actually picks the item.
    Reserved  int NOT NULL CONSTRAINT DF_Stock_Reserved DEFAULT (0)
                           CONSTRAINT CK_Stock_Reserved  CHECK (Reserved >= 0)
);
GO

-- The CHECK is redundant against the conditional UPDATE in OrdersController, which already
-- refuses to go negative. It is here for the writer that forgets - a manual correction, a
-- future admin tool - because overselling is far cheaper to prevent than to reconcile.
