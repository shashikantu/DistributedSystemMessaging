using Ecom.Messaging;
using Ecom.Messaging.RabbitMQ;
using Ecom.Messaging.SqlServer;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Ecom")
    ?? throw new InvalidOperationException("ConnectionStrings:Ecom is missing from appsettings.json.");

// Add services to the container.

builder.Services.AddControllers();
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();

builder.Services.AddSqlServerMessagingStores(connectionString);
builder.Services.AddRabbitMqMessaging(builder.Configuration);
builder.Services.Configure<OutboxRelayOptions>(
    builder.Configuration.GetSection(OutboxRelayOptions.SectionName));

// The API only ever writes to the outbox. This is what actually moves those rows to
// the broker, out of band from the request that created them.
builder.Services.AddHostedService<OutboxRelay>();

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

app.UseAuthorization();

app.MapControllers();

app.Run();
