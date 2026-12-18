using System.Net.Http.Headers;

var builder = WebApplication.CreateBuilder(args);
var ordersUrl = builder.Configuration["Services:OrdersUrl"] ?? "http://localhost:8081";
var paymentsUrl = builder.Configuration["Services:PaymentsUrl"] ?? "http://localhost:8082";
builder.Services.AddHttpClient("orders", client =>
{
    client.BaseAddress = new Uri(ordersUrl);
    client.Timeout = TimeSpan.FromSeconds(5);
});
builder.Services.AddHttpClient("payments", client =>
{
    client.BaseAddress = new Uri(paymentsUrl);
    client.Timeout = TimeSpan.FromSeconds(5);
});

var app = builder.Build();
app.MapGet("/health", () => Results.Ok(new { status = "healthy", service = "api-gateway" }));

app.MapPost("/api/accounts", (HttpRequest request, IHttpClientFactory clients, CancellationToken token) =>
    ForwardAsync(request, clients.CreateClient("payments"), HttpMethod.Post, "/accounts", token));
app.MapPost("/api/accounts/{userId:guid}/top-ups", (HttpRequest request, Guid userId, IHttpClientFactory clients, CancellationToken token) =>
    ForwardAsync(request, clients.CreateClient("payments"), HttpMethod.Post, $"/accounts/{userId}/top-ups", token));
app.MapGet("/api/accounts/{userId:guid}/balance", (HttpRequest request, Guid userId, IHttpClientFactory clients, CancellationToken token) =>
    ForwardAsync(request, clients.CreateClient("payments"), HttpMethod.Get, $"/accounts/{userId}/balance", token));

app.MapPost("/api/orders", (HttpRequest request, IHttpClientFactory clients, CancellationToken token) =>
    ForwardAsync(request, clients.CreateClient("orders"), HttpMethod.Post, "/orders", token));
app.MapGet("/api/users/{userId:guid}/orders", (HttpRequest request, Guid userId, IHttpClientFactory clients, CancellationToken token) =>
    ForwardAsync(request, clients.CreateClient("orders"), HttpMethod.Get, $"/users/{userId}/orders", token));
app.MapGet("/api/users/{userId:guid}/orders/{orderId:guid}",
    (HttpRequest request, Guid userId, Guid orderId, IHttpClientFactory clients, CancellationToken token) =>
        ForwardAsync(request, clients.CreateClient("orders"), HttpMethod.Get, $"/users/{userId}/orders/{orderId}", token));

app.Run();

static async Task<IResult> ForwardAsync(
    HttpRequest incoming,
    HttpClient client,
    HttpMethod method,
    string path,
    CancellationToken cancellationToken)
{
    using var outgoing = new HttpRequestMessage(method, path);
    if (method != HttpMethod.Get && incoming.ContentLength is > 0)
    {
        var body = await new StreamReader(incoming.Body).ReadToEndAsync(cancellationToken);
        outgoing.Content = new StringContent(body);
        if (MediaTypeHeaderValue.TryParse(incoming.ContentType, out var contentType))
            outgoing.Content.Headers.ContentType = contentType;
    }

    try
    {
        using var response = await client.SendAsync(outgoing, cancellationToken);
        var responseBody = await response.Content.ReadAsStringAsync(cancellationToken);
        var responseType = response.Content.Headers.ContentType?.ToString() ?? "application/json";
        return Results.Content(responseBody, responseType, statusCode: (int)response.StatusCode);
    }
    catch (HttpRequestException)
    {
        return Results.Problem(
            title: "A backend service is unavailable.",
            detail: "The Gateway could not reach the requested service. Try again later.",
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    catch (TaskCanceledException) when (!cancellationToken.IsCancellationRequested)
    {
        return Results.Problem(
            title: "A backend service timed out.",
            detail: "The Gateway stopped waiting after five seconds.",
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
}
