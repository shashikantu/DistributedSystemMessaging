using Azure.Messaging.ServiceBus;
using Ecom.Inspector;
using Microsoft.Extensions.Configuration;

// Read-only viewer for the Service Bus topic. Everything here uses PeekMessagesAsync,
// which is non-destructive: it does not lock a message, does not increment DeliveryCount,
// and does not hide the message from the real consumer. Watching costs nothing.
//
//   dotnet run --project Ecom.Inspector            one snapshot
//   dotnet run --project Ecom.Inspector -- watch   refresh every 2s until Ctrl-C

var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false)
    .Build();

var section = configuration.GetSection("ServiceBus");
var connectionString = section["ConnectionString"]
    ?? throw new InvalidOperationException("ServiceBus:ConnectionString is missing.");
var topic = section["Topic"] ?? "orders";
var subscriptions = section.GetSection("Subscriptions").GetChildren()
    .Select(c => c.Value)
    .Where(v => !string.IsNullOrWhiteSpace(v))
    .Select(v => v!)
    .ToArray();

var watch = args.Contains("watch", StringComparer.OrdinalIgnoreCase);

await using var client = new ServiceBusClient(connectionString);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

try
{
    do
    {
        if (watch)
        {
            Console.Clear();
        }

        await Report.RenderAsync(client, topic, subscriptions, cts.Token);

        if (watch)
        {
            Console.WriteLine();
            Console.WriteLine("  watching - Ctrl-C to stop");
            await Task.Delay(TimeSpan.FromSeconds(2), cts.Token);
        }
    }
    while (watch && !cts.IsCancellationRequested);
}
catch (OperationCanceledException)
{
    Console.WriteLine();
    Console.WriteLine("stopped");
}
