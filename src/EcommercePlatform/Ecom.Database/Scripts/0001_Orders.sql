CREATE TABLE dbo.Orders
(
    OrderId     uniqueidentifier  NOT NULL CONSTRAINT PK_Orders PRIMARY KEY,
    CustomerId  uniqueidentifier  NOT NULL,
    Total       decimal(18, 2)    NOT NULL,
    PlacedAtUtc datetimeoffset(7) NOT NULL
);

CREATE TABLE dbo.OrderLines
(
    OrderLineId int               NOT NULL IDENTITY(1, 1) CONSTRAINT PK_OrderLines PRIMARY KEY,
    OrderId     uniqueidentifier  NOT NULL CONSTRAINT FK_OrderLines_Orders REFERENCES dbo.Orders (OrderId),
    ProductId   uniqueidentifier  NOT NULL,
    Quantity    int               NOT NULL CONSTRAINT CK_OrderLines_Quantity CHECK (Quantity > 0),
    UnitPrice   decimal(18, 2)    NOT NULL
);

CREATE INDEX IX_OrderLines_OrderId ON dbo.OrderLines (OrderId);