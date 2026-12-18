using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using PaymentsService;

var builder = WebApplication.CreateBuilder(args);
var connectionString = builder.Configuration.GetConnectionString("Payments")
    ?? "Host=localhost;Port=5432;Database=payments;Username=postgres;Password=postgres";
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

builder.Services.AddDbContext<PaymentsDbContext>(options => options.UseNpgsql(connectionString));
builder.Services.AddSingleton<IProducer<string, string>>(_ => new ProducerBuilder<string, string>(
    new ProducerConfig { BootstrapServers = bootstrapServers, Acks = Acks.All, EnableIdempotence = true })
    .SetKeySerializer(Serializers.Utf8).SetValueSerializer(Serializers.Utf8).Build());
builder.Services.AddSingleton<IConsumer<Ignore, string>>(_ => new ConsumerBuilder<Ignore, string>(new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "payments-service",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false,
    EnableAutoOffsetStore = false
}).SetValueDeserializer(Deserializers.Utf8).Build());
builder.Services.AddHostedService<DatabaseInitializer>();
builder.Services.AddHostedService<PaymentOutboxPublisher>();
builder.Services.AddHostedService<OrderPaymentConsumer>();

var app = builder.Build();
app.MapGet("/health", () => Results.Ok(new { status = "healthy", service = "payments" }));

app.MapPost("/accounts", async (CreateAccountRequest request, PaymentsDbContext db, CancellationToken cancellationToken) =>
{
    if (request.UserId == Guid.Empty)
        return Results.BadRequest(new { error = "user_id is required." });

    if (await db.Accounts.AnyAsync(account => account.UserId == request.UserId, cancellationToken))
        return Results.Conflict(new { error = "An account already exists for this user_id." });

    var account = new Account { UserId = request.UserId, Balance = 0 };
    db.Accounts.Add(account);
    try
    {
        await db.SaveChangesAsync(cancellationToken);
    }
    catch (DbUpdateException)
    {
        return Results.Conflict(new { error = "An account already exists for this user_id." });
    }

    return Results.Created($"/accounts/{account.UserId}", new AccountResponse(account.UserId, account.Balance));
});

app.MapPost("/accounts/{userId:guid}/top-ups", async (
    Guid userId,
    TopUpRequest request,
    PaymentsDbContext db,
    CancellationToken cancellationToken) =>
{
    if (userId != request.UserId)
        return Results.BadRequest(new { error = "The route user_id and request user_id must match." });
    if (request.Amount <= 0)
        return Results.BadRequest(new { error = "Top-up amount must be greater than zero." });

    // One SQL update makes concurrent top-ups safe from lost updates.
    var changed = await db.Accounts
        .Where(account => account.UserId == userId)
        .ExecuteUpdateAsync(setters => setters.SetProperty(account => account.Balance,
            account => account.Balance + request.Amount), cancellationToken);
    if (changed == 0)
        return Results.NotFound(new { error = "Account was not found. Create it first." });

    var balance = await db.Accounts.Where(account => account.UserId == userId)
        .Select(account => account.Balance).SingleAsync(cancellationToken);
    return Results.Ok(new AccountResponse(userId, balance));
});

app.MapGet("/accounts/{userId:guid}/balance", async (
    Guid userId,
    PaymentsDbContext db,
    CancellationToken cancellationToken) =>
{
    var balance = await db.Accounts.Where(account => account.UserId == userId)
        .Select(account => (decimal?)account.Balance).SingleOrDefaultAsync(cancellationToken);
    return balance is null
        ? Results.NotFound(new { error = "Account was not found." })
        : Results.Ok(new AccountResponse(userId, balance.Value));
});

app.Run();

public sealed class DatabaseInitializer(IServiceScopeFactory scopeFactory, ILogger<DatabaseInitializer> logger) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
        logger.LogInformation("Payments database is ready");
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

public sealed class PaymentOutboxPublisher(
    IServiceScopeFactory scopeFactory,
    IProducer<string, string> producer,
    ILogger<PaymentOutboxPublisher> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            using var scope = scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
            var messages = await db.Outbox.Where(message => message.PublishedAt == null)
                .OrderBy(message => message.CreatedAt).Take(20).ToListAsync(stoppingToken);

            foreach (var message in messages)
            {
                try
                {
                    await producer.ProduceAsync(message.Topic, new Message<string, string>
                    {
                        Key = message.AggregateId.ToString(),
                        Value = message.Payload
                    }, stoppingToken);
                    message.PublishedAt = DateTimeOffset.UtcNow;
                    await db.SaveChangesAsync(stoppingToken);
                }
                catch (Exception exception) when (exception is not OperationCanceledException)
                {
                    logger.LogError(exception, "Could not publish payment outbox message {MessageId}", message.MessageId);
                    break;
                }
            }
        }
    }
}

public sealed class OrderPaymentConsumer(
    IConsumer<Ignore, string> consumer,
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<OrderPaymentConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var resultTopic = configuration["Kafka:PaymentResultTopic"] ?? "payment-results";
        consumer.Subscribe(configuration["Kafka:OrderPaymentTopic"] ?? "order-payment-requests");
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var consumed = consumer.Consume(stoppingToken);
                var request = JsonSerializer.Deserialize<OrderPaymentRequested>(consumed.Message.Value);
                if (request is null)
                    throw new InvalidDataException("The order payment message was empty.");

                if (request.MessageId == Guid.Empty || request.OrderId == Guid.Empty ||
                    request.UserId == Guid.Empty || request.Amount <= 0)
                    throw new InvalidDataException("The order payment message contains invalid values.");

                using var scope = scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();
                await ProcessAsync(db, request, resultTopic, stoppingToken);

                // Commit only after inbox, debit, payment, and result outbox are committed.
                consumer.Commit(consumed);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            logger.LogCritical(exception, "Payment consumer stopped without committing the current message");
            throw;
        }
        finally
        {
            consumer.Close();
        }
    }

    private static async Task ProcessAsync(
        PaymentsDbContext db,
        OrderPaymentRequested request,
        string resultTopic,
        CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        if (await db.Inbox.AnyAsync(message => message.MessageId == request.MessageId, cancellationToken))
        {
            await transaction.CommitAsync(cancellationToken);
            return;
        }

        db.Inbox.Add(new InboxMessage { MessageId = request.MessageId, ReceivedAt = DateTimeOffset.UtcNow });
        var existingPayment = await db.Payments.SingleOrDefaultAsync(payment => payment.OrderId == request.OrderId, cancellationToken);
        var succeeded = false;
        string? failureReason = null;

        if (existingPayment is not null)
        {
            if (existingPayment.UserId != request.UserId || existingPayment.Amount != request.Amount)
                throw new InvalidDataException("The order payment message does not match the saved payment.");

            succeeded = existingPayment.Succeeded;
            failureReason = existingPayment.FailureReason;
        }
        else
        {
            // This conditional update is atomic. Competing debits cannot spend the same balance.
            var changed = await db.Accounts.Where(account =>
                    account.UserId == request.UserId && account.Balance >= request.Amount)
                .ExecuteUpdateAsync(setters => setters.SetProperty(account => account.Balance,
                    account => account.Balance - request.Amount), cancellationToken);

            succeeded = changed == 1;
            if (!succeeded)
            {
                var accountExists = await db.Accounts.AnyAsync(account => account.UserId == request.UserId, cancellationToken);
                failureReason = accountExists ? "Insufficient balance." : "User account does not exist.";
            }

            db.Payments.Add(new Payment
            {
                Id = Guid.NewGuid(), OrderId = request.OrderId, UserId = request.UserId,
                Amount = request.Amount, Succeeded = succeeded, FailureReason = failureReason,
                CreatedAt = DateTimeOffset.UtcNow
            });
        }

        var result = new PaymentFinished(Guid.NewGuid(), request.OrderId, request.UserId, succeeded, failureReason);
        db.Outbox.Add(new OutboxMessage
        {
            MessageId = result.MessageId,
            AggregateId = request.OrderId,
            Topic = resultTopic,
            Payload = JsonSerializer.Serialize(result),
            CreatedAt = DateTimeOffset.UtcNow
        });

        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }
}
