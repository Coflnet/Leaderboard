using Coflnet.Core;
using Coflnet.Leaderboard.Services;
using Coflnet.Leaderboard.Infrastructure;
using Cassandra;
using ISession = Cassandra.ISession;
using Coflnet.Security.OpenBao;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// Add OpenBao configuration (must be called before AddCoflnetCore which builds the service provider)
builder.Configuration.AddOpenBaoFromEnvironment();

// Shared OTel logging configuration from Coflnet.Core.
// Bridges ILogger -> OTLP (HttpProtobuf) so logs land in Loki, correlated with traces in Jaeger.
builder.Logging.AddOpenTelemetryLogging(builder.Configuration, builder.Configuration["OTEL_SERVICE_NAME"] ?? "leaderboard");

// Add services to the container.

builder.Services.AddControllers();
// Learn more about configuring Swagger/OpenAPI at https://aka.ms/aspnetcore/swashbuckle
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddCoflnetCore();
builder.Services.AddSingleton<LeaderboardService>();
builder.AddTransportSecurity();
if(builder.Configuration["OLD_CASSANDRA:HOSTS"] != null)
{
    Console.WriteLine("Migrating from old cassandra");
    builder.Services.AddHostedService<MigrationService>();
}

var app = builder.Build();


app.UseCoflnetCore();

app.UseAuthorization();

app.MapControllers();
app.MapGet("/health/ready", async (IServiceProvider services, CancellationToken cancellationToken) =>
{
    try
    {
        var session = services.GetRequiredService<ISession>();
        var redis = services.GetRequiredService<ConnectionMultiplexer>();
        await Task.WhenAll(
            session.ExecuteAsync(new SimpleStatement("SELECT key FROM system.local").SetReadTimeoutMillis(2000)),
            redis.GetDatabase().PingAsync()).WaitAsync(TimeSpan.FromSeconds(3), cancellationToken);
        return Results.Ok();
    }
    catch (Exception)
    {
        return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
    }
});

app.UseSwagger(a =>
{
    a.RouteTemplate = "api/swagger/{documentName}/swagger.json";
});
app.UseSwaggerUI(c =>
{
    c.SwaggerEndpoint("/api/swagger/v1/swagger.json", "SkyApi v1");
    c.RoutePrefix = "api";
});

app.Run();
