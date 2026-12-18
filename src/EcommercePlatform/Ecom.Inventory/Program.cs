using Ecom.Inventory;
using Ecom.Messaging;
using Ecom.Messaging.RabbitMQ;
using Ecom.Messaging.ServiceBus;
using Ecom.Messaging.SqlServer;

var builder = Host.CreateApplicationBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Ecom")
    ?? throw new InvalidOperationException("ConnectionStrings:Ecom is missing from appsettings.json.");

builder.Services.AddSqlServerMessagingStores(connectionString);

// Reads order.placed from RabbitMQ, emits inventory.reserved to Service Bus. Each adapter
// contributes exactly one half, so there is only ever one IMessagePublisher and one
// IMessageConsumer in the container.
builder.Services.AddRabbitMqConsumer(builder.Configuration);
builder.Services.AddServiceBusPublisher(builder.Configuration);

builder.Services.Configure<OutboxRelayOptions>(
    builder.Configuration.GetSection(OutboxRelayOptions.SectionName));

builder.Services.AddHostedService<OutboxRelay>();
builder.Services.AddHostedService<OrderPlacedConsumer>();

var host = builder.Build();
host.Run();
