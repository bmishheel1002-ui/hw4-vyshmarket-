using System.Text.Json.Serialization;

namespace OrdersService;

public sealed class ShopOrder
{
    public Guid Id { get; set; }
    public Guid UserId { get; set; }
    public decimal Amount { get; set; }
    public string Description { get; set; } = string.Empty;
    public string Status { get; set; } = "NEW";
    public string? FailureReason { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}

public sealed class OutboxMessage
{
    public Guid MessageId { get; set; }
    public Guid AggregateId { get; set; }
    public string Payload { get; set; } = string.Empty;
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? PublishedAt { get; set; }
}

public sealed class InboxMessage
{
    public Guid MessageId { get; set; }
    public DateTimeOffset ReceivedAt { get; set; }
}

public sealed record CreateOrderRequest(
    [property: JsonPropertyName("user_id")] Guid UserId, decimal Amount, string Description);
public sealed record OrderPaymentRequested(
    Guid MessageId, Guid OrderId, [property: JsonPropertyName("user_id")] Guid UserId, decimal Amount);
public sealed record PaymentFinished(
    Guid MessageId, Guid OrderId, [property: JsonPropertyName("user_id")] Guid UserId,
    bool Succeeded, string? FailureReason);
public sealed record OrderResponse(
    Guid Id, [property: JsonPropertyName("user_id")] Guid UserId, decimal Amount, string Description,
    string Status, string? FailureReason, DateTimeOffset CreatedAt);
