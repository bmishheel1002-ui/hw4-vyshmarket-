using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using OrdersService;

var builder = WebApplication.CreateBuilder(args);
var connectionString = builder.Configuration.GetConnectionString("Orders")
    ?? "Host=localhost;Port=5433;Database=orders;Username=postgres;Password=postgres";
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092";
var requestTopic = builder.Configuration["Kafka:OrderPaymentTopic"] ?? "order-payment-requests";

builder.Services.AddDbContext<OrdersDbContext>(options => options.UseNpgsql(connectionString));
builder.Services.AddSingleton<IProducer<string, string>>(_ => new ProducerBuilder<string, string>(
    new ProducerConfig { BootstrapServers = bootstrapServers, Acks = Acks.All, EnableIdempotence = true })
    .SetKeySerializer(Serializers.Utf8).SetValueSerializer(Serializers.Utf8).Build());
builder.Services.AddSingleton<IConsumer<Ignore, string>>(_ => new ConsumerBuilder<Ignore, string>(new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "orders-service",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false,
    EnableAutoOffsetStore = false
}).SetValueDeserializer(Deserializers.Utf8).Build());
builder.Services.AddHostedService<DatabaseInitializer>();
builder.Services.AddHostedService<OrderOutboxPublisher>();
builder.Services.AddHostedService<PaymentResultConsumer>();

var app = builder.Build();
app.MapGet("/health", () => Results.Ok(new { status = "healthy", service = "orders" }));

app.MapPost("/orders", async (
    CreateOrderRequest request,
    OrdersDbContext db,
    CancellationToken cancellationToken) =>
{
    if (request.UserId == Guid.Empty)
        return Results.BadRequest(new { error = "user_id is required." });
    if (request.Amount <= 0)
        return Results.BadRequest(new { error = "Order amount must be greater than zero." });
    if (string.IsNullOrWhiteSpace(request.Description) || request.Description.Length > 500)
        return Results.BadRequest(new { error = "Description must contain 1 to 500 characters." });

    var order = new ShopOrder
    {
        Id = Guid.NewGuid(), UserId = request.UserId, Amount = request.Amount,
        Description = request.Description.Trim(), Status = "NEW", CreatedAt = DateTimeOffset.UtcNow
    };
    var message = new OrderPaymentRequested(Guid.NewGuid(), order.Id, order.UserId, order.Amount);

    // Saving the order and its payment request in one transaction is the Outbox pattern.
    await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
    db.Orders.Add(order);
    db.Outbox.Add(new OutboxMessage
    {
        MessageId = message.MessageId,
        AggregateId = order.Id,
        Payload = JsonSerializer.Serialize(message),
        CreatedAt = DateTimeOffset.UtcNow
    });
    await db.SaveChangesAsync(cancellationToken);
    await transaction.CommitAsync(cancellationToken);

    return Results.Accepted($"/users/{order.UserId}/orders/{order.Id}", ToResponse(order));
});

app.MapGet("/users/{userId:guid}/orders", async (
    Guid userId,
    OrdersDbContext db,
    CancellationToken cancellationToken) =>
{
    var orders = await db.Orders.Where(order => order.UserId == userId)
        .OrderByDescending(order => order.CreatedAt).ToListAsync(cancellationToken);
    return Results.Ok(orders.Select(ToResponse));
});

app.MapGet("/users/{userId:guid}/orders/{orderId:guid}", async (
    Guid userId,
    Guid orderId,
    OrdersDbContext db,
    CancellationToken cancellationToken) =>
{
    var order = await db.Orders.SingleOrDefaultAsync(
        item => item.Id == orderId && item.UserId == userId, cancellationToken);
    return order is null ? Results.NotFound(new { error = "Order was not found for this user_id." })
        : Results.Ok(ToResponse(order));
});

app.Run();

static OrderResponse ToResponse(ShopOrder order) => new(
    order.Id, order.UserId, order.Amount, order.Description, order.Status, order.FailureReason, order.CreatedAt);

public sealed class DatabaseInitializer(IServiceScopeFactory scopeFactory, ILogger<DatabaseInitializer> logger) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
        logger.LogInformation("Orders database is ready");
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

public sealed class OrderOutboxPublisher(
    IServiceScopeFactory scopeFactory,
    IProducer<string, string> producer,
    IConfiguration configuration,
    ILogger<OrderOutboxPublisher> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var topic = configuration["Kafka:OrderPaymentTopic"] ?? "order-payment-requests";
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            using var scope = scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
            var messages = await db.Outbox.Where(message => message.PublishedAt == null)
                .OrderBy(message => message.CreatedAt).Take(20).ToListAsync(stoppingToken);

            foreach (var message in messages)
            {
                try
                {
                    // The order ID is the Kafka key, so all events for one order stay ordered.
                    await producer.ProduceAsync(topic, new Message<string, string>
                    {
                        Key = message.AggregateId.ToString(), Value = message.Payload
                    }, stoppingToken);
                    message.PublishedAt = DateTimeOffset.UtcNow;
                    await db.SaveChangesAsync(stoppingToken);
                }
                catch (Exception exception) when (exception is not OperationCanceledException)
                {
                    logger.LogError(exception, "Could not publish order outbox message {MessageId}", message.MessageId);
                    break;
                }
            }
        }
    }
}

public sealed class PaymentResultConsumer(
    IConsumer<Ignore, string> consumer,
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<PaymentResultConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.Subscribe(configuration["Kafka:PaymentResultTopic"] ?? "payment-results");
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var consumed = consumer.Consume(stoppingToken);
                var result = JsonSerializer.Deserialize<PaymentFinished>(consumed.Message.Value);
                if (result is null)
                    throw new InvalidDataException("The payment result message was empty.");
                if (result.MessageId == Guid.Empty || result.OrderId == Guid.Empty || result.UserId == Guid.Empty)
                    throw new InvalidDataException("The payment result message contains invalid values.");

                using var scope = scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                await ProcessAsync(db, result, stoppingToken);
                consumer.Commit(consumed);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            logger.LogCritical(exception, "Order consumer stopped without committing the current message");
            throw;
        }
        finally
        {
            consumer.Close();
        }
    }

    private static async Task ProcessAsync(OrdersDbContext db, PaymentFinished result, CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        if (await db.Inbox.AnyAsync(message => message.MessageId == result.MessageId, cancellationToken))
        {
            await transaction.CommitAsync(cancellationToken);
            return;
        }

        var order = await db.Orders.SingleOrDefaultAsync(item => item.Id == result.OrderId, cancellationToken)
            ?? throw new InvalidOperationException($"Order {result.OrderId} was not found.");
        if (order.UserId != result.UserId)
            throw new InvalidDataException("The payment result does not belong to this order's user.");

        // Repeated payment results cannot change an order that is already final.
        if (order.Status == "NEW")
        {
            order.Status = result.Succeeded ? "FINISHED" : "CANCELLED";
            order.FailureReason = result.FailureReason;
        }

        db.Inbox.Add(new InboxMessage { MessageId = result.MessageId, ReceivedAt = DateTimeOffset.UtcNow });
        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }
}
