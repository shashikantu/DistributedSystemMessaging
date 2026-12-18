using System.Text.Json;
using Azure.Messaging.ServiceBus;

namespace Ecom.Inspector
{
    internal static class Report
    {
        private const int PeekLimit = 50;

        public static async Task RenderAsync(
            ServiceBusClient client, string topic, IReadOnlyList<string> subscriptions, CancellationToken ct)
        {
            Console.WriteLine();
            Header($"TOPIC  {topic}    {DateTimeOffset.Now:HH:mm:ss}");

            foreach (var name in subscriptions)
            {
                var active = await PeekAsync(client, topic, name, SubQueue.None, ct);
                var dead = await PeekAsync(client, topic, name, SubQueue.DeadLetter, ct);

                Console.WriteLine();
                Console.Write("  ");
                Write($"{name,-20}", ConsoleColor.White);
                Write($" active {active.Count,-3}", active.Count > 0 ? ConsoleColor.Yellow : ConsoleColor.DarkGray);
                Write($" dead-letter {dead.Count}", dead.Count > 0 ? ConsoleColor.Red : ConsoleColor.DarkGray);
                Console.WriteLine();

                foreach (var message in active)
                {
                    RenderMessage(message, ConsoleColor.DarkYellow);
                }

                foreach (var message in dead)
                {
                    RenderMessage(message, ConsoleColor.DarkRed, message.DeadLetterReason);
                }
            }

            Console.WriteLine();
        }

        private static async Task<IReadOnlyList<ServiceBusReceivedMessage>> PeekAsync(
            ServiceBusClient client, string topic, string subscription, SubQueue subQueue, CancellationToken ct)
        {
            await using var receiver = client.CreateReceiver(
                topic, subscription, new ServiceBusReceiverOptions { SubQueue = subQueue });

            // fromSequenceNumber: 0 restarts from the beginning each call, so a peek never
            // advances a cursor and repeated snapshots stay comparable.
            var peeked = await receiver.PeekMessagesAsync(PeekLimit, fromSequenceNumber: 0, ct);
            return peeked;
        }

        private static void RenderMessage(
            ServiceBusReceivedMessage message, ConsoleColor colour, string? reason = null)
        {
            Console.Write("      ");
            Write($"seq {message.SequenceNumber,-4}", ConsoleColor.DarkGray);
            Write($" {message.Subject,-20}", colour);

            Write($" delivery {message.DeliveryCount}", message.DeliveryCount > 1 ? ConsoleColor.Red : ConsoleColor.DarkGray);

            var age = DateTimeOffset.UtcNow - message.EnqueuedTime;
            Write($"  age {Humanise(age)}", ConsoleColor.DarkGray);

            if (message.LockedUntil > DateTimeOffset.MinValue)
            {
                var remaining = message.LockedUntil - DateTimeOffset.UtcNow;
                if (remaining > TimeSpan.Zero)
                {
                    Write($"  LOCKED {Humanise(remaining)} left", ConsoleColor.Magenta);
                }
            }

            if (reason is not null)
            {
                Write($"  reason={reason}", ConsoleColor.Red);
            }

            Console.WriteLine();

            var orderId = TryReadOrderId(message);
            if (orderId is not null)
            {
                Write($"           order {orderId}", ConsoleColor.DarkGray);
                Console.WriteLine();
            }
        }

        private static string? TryReadOrderId(ServiceBusReceivedMessage message)
        {
            try
            {
                using var document = JsonDocument.Parse(message.Body.ToMemory());
                if (document.RootElement.TryGetProperty("Payload", out var payload)
                    && payload.TryGetProperty("OrderId", out var orderId))
                {
                    return orderId.GetString();
                }
            }
            catch
            {
                // Not our envelope shape. Nothing to show.
            }

            return null;
        }

        private static string Humanise(TimeSpan span) => span.TotalSeconds switch
        {
            < 60 => $"{span.TotalSeconds:F0}s",
            < 3600 => $"{span.TotalMinutes:F0}m",
            _ => $"{span.TotalHours:F0}h"
        };

        private static void Header(string text)
        {
            Write($"  {text}", ConsoleColor.Cyan);
            Console.WriteLine();
            Write("  " + new string('-', text.Length), ConsoleColor.DarkGray);
            Console.WriteLine();
        }

        private static void Write(string text, ConsoleColor colour)
        {
            var previous = Console.ForegroundColor;
            Console.ForegroundColor = colour;
            Console.Write(text);
            Console.ForegroundColor = previous;
        }
    }
}
