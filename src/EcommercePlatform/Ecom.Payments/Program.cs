using Ecom.Messaging.ServiceBus;
using Ecom.Messaging.SqlServer;
using Ecom.Payments;

var builder = Host.CreateApplicationBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Ecom")
    ?? throw new InvalidOperationException("ConnectionStrings:Ecom is missing from appsettings.json.");

builder.Services.AddSqlServerMessagingStores(connectionString);

// Consumer only: Payments is a leaf of this flow and publishes nothing.
builder.Services.AddServiceBusConsumer(builder.Configuration);

builder.Services.AddHostedService<InventoryReservedConsumer>();

var host = builder.Build();
host.Run();
