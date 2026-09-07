using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Ecom.Messaging.RabbitMQ
{
    public static class ServiceCollectionExtensions
    {
        /// <summary>Publisher and consumer both.</summary>
        public static IServiceCollection AddRabbitMqMessaging(
            this IServiceCollection services, IConfiguration configuration)
            => services
                .AddRabbitMqCore(configuration)
                .AddRabbitMqPublisherInternal()
                .AddRabbitMqConsumerInternal();

        /// <summary>
        /// Consumer only. For a service that reads from RabbitMQ but emits over another
        /// transport - registering both adapters' publishers would leave two competing
        /// registrations of IMessagePublisher and whichever ran last would silently win.
        /// </summary>
        public static IServiceCollection AddRabbitMqConsumer(
            this IServiceCollection services, IConfiguration configuration)
            => services
                .AddRabbitMqCore(configuration)
                .AddRabbitMqConsumerInternal();

        /// <summary>Publisher only.</summary>
        public static IServiceCollection AddRabbitMqPublisher(
            this IServiceCollection services, IConfiguration configuration)
            => services
                .AddRabbitMqCore(configuration)
                .AddRabbitMqPublisherInternal();

        private static IServiceCollection AddRabbitMqCore(
            this IServiceCollection services, IConfiguration configuration)
        {
            services.Configure<RabbitMqOptions>(configuration.GetSection(RabbitMqOptions.SectionName));

            services.AddSingleton<RabbitMqConnectionProvider>();
            services.AddHostedService<RabbitMqTopologyInitializer>();

            return services;
        }

        private static IServiceCollection AddRabbitMqPublisherInternal(this IServiceCollection services)
        {
            // Registered by concrete type as well, so disposal runs against the real
            // instance rather than a second one built for the interface.
            services.AddSingleton<RabbitMqPublisher>();
            services.AddSingleton<IMessagePublisher>(sp => sp.GetRequiredService<RabbitMqPublisher>());
            return services;
        }

        private static IServiceCollection AddRabbitMqConsumerInternal(this IServiceCollection services)
        {
            services.AddSingleton<RabbitMqConsumer>();
            services.AddSingleton<IMessageConsumer>(sp => sp.GetRequiredService<RabbitMqConsumer>());
            return services;
        }
    }
}
