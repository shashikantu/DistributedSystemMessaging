using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Ecom.Messaging.ServiceBus
{
    public static class ServiceCollectionExtensions
    {
        /// <summary>Publisher and consumer both.</summary>
        public static IServiceCollection AddServiceBusMessaging(
            this IServiceCollection services, IConfiguration configuration)
            => services
                .AddServiceBusCore(configuration)
                .AddServiceBusPublisherInternal()
                .AddServiceBusConsumerInternal();

        /// <summary>
        /// Publisher only. For a service that consumes over one transport and emits over
        /// Service Bus - registering both adapters' publishers would leave two competing
        /// registrations of IMessagePublisher and whichever ran last would silently win.
        /// </summary>
        public static IServiceCollection AddServiceBusPublisher(
            this IServiceCollection services, IConfiguration configuration)
            => services
                .AddServiceBusCore(configuration)
                .AddServiceBusPublisherInternal();

        /// <summary>Consumer only.</summary>
        public static IServiceCollection AddServiceBusConsumer(
            this IServiceCollection services, IConfiguration configuration)
            => services
                .AddServiceBusCore(configuration)
                .AddServiceBusConsumerInternal();

        private static IServiceCollection AddServiceBusCore(
            this IServiceCollection services, IConfiguration configuration)
        {
            services.Configure<ServiceBusOptions>(configuration.GetSection(ServiceBusOptions.SectionName));

            // One client per process. It owns the AMQP connection that every sender and
            // processor multiplexes over.
            services.AddSingleton(sp =>
            {
                var options = sp.GetRequiredService<IOptions<ServiceBusOptions>>().Value;
                return new ServiceBusClient(options.ConnectionString);
            });

            return services;
        }

        private static IServiceCollection AddServiceBusPublisherInternal(this IServiceCollection services)
        {
            services.AddSingleton<ServiceBusPublisher>();
            services.AddSingleton<IMessagePublisher>(sp => sp.GetRequiredService<ServiceBusPublisher>());
            return services;
        }

        private static IServiceCollection AddServiceBusConsumerInternal(this IServiceCollection services)
        {
            services.AddSingleton<ServiceBusConsumer>();
            services.AddSingleton<IMessageConsumer>(sp => sp.GetRequiredService<ServiceBusConsumer>());
            return services;
        }
    }
}
