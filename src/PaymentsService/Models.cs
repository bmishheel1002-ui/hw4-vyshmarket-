using System.Text.Json.Serialization;

namespace PaymentsService;

public sealed class Account
{
    public Guid UserId { get; set; }
    public decimal Balance { get; set; }
}

public sealed class Payment
{
    public Guid Id { get; set; }
    public Guid OrderId { get; set; }
    public Guid UserId { get; set; }
    public decimal Amount { get; set; }
    public bool Succeeded { get; set; }
    public string? FailureReason { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}

public sealed class InboxMessage
{
    public Guid MessageId { get; set; }
    public DateTimeOffset ReceivedAt { get; set; }
}

public sealed class OutboxMessage
{
    public Guid MessageId { get; set; }
    public Guid AggregateId { get; set; }
    public string Topic { get; set; } = string.Empty;
    public string Payload { get; set; } = string.Empty;
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? PublishedAt { get; set; }
}

public sealed record CreateAccountRequest([property: JsonPropertyName("user_id")] Guid UserId);
public sealed record TopUpRequest([property: JsonPropertyName("user_id")] Guid UserId, decimal Amount);
public sealed record AccountResponse([property: JsonPropertyName("user_id")] Guid UserId, decimal Balance);
public sealed record OrderPaymentRequested(
    Guid MessageId, Guid OrderId, [property: JsonPropertyName("user_id")] Guid UserId, decimal Amount);
public sealed record PaymentFinished(
    Guid MessageId, Guid OrderId, [property: JsonPropertyName("user_id")] Guid UserId,
    bool Succeeded, string? FailureReason);
