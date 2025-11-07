using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using Microsoft.Data.SqlClient;
using System.Text;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);

// Add services
builder.Services.AddControllers();
builder.Services.AddRazorPages();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

// Add SQL Connection
builder.Services.AddScoped(provider =>
{
    var connectionString = Environment.GetEnvironmentVariable("SqlConnectionString") ??
                          builder.Configuration.GetConnectionString("SqlConnectionString");
    return new SqlConnection(connectionString);
});

// Add Event Hub Service that handles both real and simulated scenarios
builder.Services.AddSingleton<IEventHubService, EventHubService>();

var app = builder.Build();

// Configure the HTTP request pipeline.
if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error");
    app.UseHsts();
}

app.UseHttpsRedirection();
app.UseStaticFiles();
app.UseRouting();
app.UseAuthorization();

// Serve the main page
app.MapGet("/", async (HttpContext context) =>
{
    context.Response.ContentType = "text/html";
    await context.Response.SendFileAsync("wwwroot/index.html");
});

// API Endpoints - FIXED VERSION
app.MapPost("/api/event", async (EcommerceEventData eventData, IEventHubService eventHubService, SqlConnection sqlConnection) =>
{
    try
    {
        // Process through Event Hub (real or simulated)
        var eventHubResult = await eventHubService.SendEventAsync(eventData);

        // Always process to database
        await ProcessEventDirectly(eventData, sqlConnection);

        return Results.Ok(new
        {
            message = "Event processed successfully",
            eventId = eventData.EventId,
            eventHubType = eventHubResult.Type,
            eventHubSuccess = eventHubResult.Success,
            databaseProcessed = true,
            timestamp = DateTime.UtcNow
        });
    }
    catch (Exception ex)
    {
        return Results.Problem($"Error processing event: {ex.Message}");
    }
});

app.MapGet("/api/events", async (SqlConnection sqlConnection) =>
{
    var events = new List<ProcessedEvent>();

    try
    {
        await sqlConnection.OpenAsync();

        var query = @"
            SELECT TOP 50 EventId, UserId, ProductId, ProductName, Action, Price, 
                   ProcessingTime, ProcessedBy, Status
            FROM ProcessedEvents 
            ORDER BY ProcessingTime DESC";

        using var command = new SqlCommand(query, sqlConnection);
        using var reader = await command.ExecuteReaderAsync();

        while (await reader.ReadAsync())
        {
            events.Add(new ProcessedEvent
            {
                EventId = reader.GetString(0),
                UserId = reader.GetString(1),
                ProductId = reader.GetString(2),
                ProductName = reader.GetString(3),
                Action = reader.GetString(4),
                Price = reader.IsDBNull(5) ? null : reader.GetDecimal(5),
                ProcessingTime = reader.GetDateTime(6),
                ProcessedBy = reader.IsDBNull(7) ? null : reader.GetString(7),
                Status = reader.GetString(8)
            });
        }

        return Results.Ok(events);
    }
    catch (Exception ex)
    {
        return Results.Problem($"Error retrieving events: {ex.Message}");
    }
});

// Architecture info endpoint
app.MapGet("/api/architecture", (IEventHubService eventHubService) =>
{
    var eventHubInfo = eventHubService.GetEventHubInfo();

    return Results.Ok(new
    {
        EventHubType = eventHubInfo.Type,
        EventHubStatus = eventHubInfo.Status,
        Architecture = "Real-time Processing System with Event Hubs + SQL Database",
        Components = new[] {
            "ASP.NET Core Web App (Frontend + API)",
            "Azure Event Hubs (Real-time ingestion)",
            "Azure SQL Database (Permanent storage)",
            "Auto-scaling configured",
            "Real-time dashboard"
        },
        Status = "Operational"
    });
});

// Test database connection
app.MapGet("/api/test-db", async (SqlConnection sqlConnection) =>
{
    try
    {
        await sqlConnection.OpenAsync();
        using var command = new SqlCommand("SELECT COUNT(*) FROM ProcessedEvents", sqlConnection);
        var count = await command.ExecuteScalarAsync();
        return Results.Ok(new
        {
            message = "Database connection successful",
            totalEvents = count,
            database = "ecommerce-db"
        });
    }
    catch (Exception ex)
    {
        return Results.Problem($"Database connection failed: {ex.Message}");
    }
});

app.Run();

// Process event directly to database
async Task ProcessEventDirectly(EcommerceEventData eventData, SqlConnection connection)
{
    if (connection.State != System.Data.ConnectionState.Open)
    {
        await connection.OpenAsync();
    }

    var query = @"
        INSERT INTO ProcessedEvents 
        (EventId, SessionId, UserId, ProductId, ProductName, Category, Action, Price, Quantity, Timestamp, UserAgent, IPAddress, ProcessedBy, Status)
        VALUES 
        (@EventId, @SessionId, @UserId, @ProductId, @ProductName, @Category, @Action, @Price, @Quantity, @Timestamp, @UserAgent, @IPAddress, @ProcessedBy, @Status)";

    using var command = new SqlCommand(query, connection);

    command.Parameters.AddWithValue("@EventId", eventData.EventId ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@SessionId", eventData.SessionId ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@UserId", eventData.UserId ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@ProductId", eventData.ProductId ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@ProductName", eventData.ProductName ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@Category", eventData.Category ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@Action", eventData.Action ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@Price", eventData.Price ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@Quantity", eventData.Quantity ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@Timestamp", DateTime.Parse(eventData.Timestamp ?? DateTime.UtcNow.ToString()));
    command.Parameters.AddWithValue("@UserAgent", eventData.UserAgent ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@IPAddress", eventData.IPAddress ?? (object)DBNull.Value);
    command.Parameters.AddWithValue("@ProcessedBy", "WebApp-Direct");
    command.Parameters.AddWithValue("@Status", "Processed");

    await command.ExecuteNonQueryAsync();
}

// Interface for Event Hub service
public interface IEventHubService
{
    Task<EventHubResult> SendEventAsync(EcommerceEventData eventData);
    EventHubInfo GetEventHubInfo();
}

// Event Hub service implementation
public class EventHubService : IEventHubService
{
    private readonly EventHubProducerClient? _realEventHubClient;
    private readonly SimulatedEventHub _simulatedEventHub;
    private bool _useRealEventHub = false;

    public EventHubService()
    {
        // Try to create real Event Hub client
        try
        {
            var connectionString = Environment.GetEnvironmentVariable("EventHubConnectionString") ??
                                  "Endpoint=sb://evhns-ecommerce-[YOUR-STUDENT-NUMBER].servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=[YOUR-KEY]";
            var eventHubName = "ecommerce-events";

            if (!connectionString.Contains("[YOUR-") && connectionString.Contains("Endpoint=sb://"))
            {
                _realEventHubClient = new EventHubProducerClient(connectionString, eventHubName);
                _useRealEventHub = true;
                Console.WriteLine("✅ Real Event Hub client created successfully");
            }
            else
            {
                Console.WriteLine("🔧 Using simulated Event Hub (connection string not configured)");
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"🔧 Using simulated Event Hub (real hub failed: {ex.Message})");
        }

        _simulatedEventHub = new SimulatedEventHub();
    }

    public async Task<EventHubResult> SendEventAsync(EcommerceEventData eventData)
    {
        if (_useRealEventHub && _realEventHubClient != null)
        {
            try
            {
                using var eventBatch = await _realEventHubClient.CreateBatchAsync();
                var eventJson = JsonSerializer.Serialize(eventData);
                var eventBody = Encoding.UTF8.GetBytes(eventJson);

                var azureEventData = new EventData(eventBody);
                azureEventData.Properties.Add("EventType", eventData.Action);

                if (eventBatch.TryAdd(azureEventData))
                {
                    await _realEventHubClient.SendAsync(eventBatch);
                    Console.WriteLine($"✅ Event sent to REAL Event Hub: {eventData.EventId}");
                    return new EventHubResult { Success = true, Type = "real" };
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"❌ Real Event Hub failed: {ex.Message}");
            }
        }

        // Fall back to simulated Event Hub
        await _simulatedEventHub.SendEventAsync(eventData);
        return new EventHubResult { Success = true, Type = "simulated" };
    }

    public EventHubInfo GetEventHubInfo()
    {
        return new EventHubInfo
        {
            Type = _useRealEventHub ? "real" : "simulated",
            Status = "operational"
        };
    }
}

// Simulated Event Hub
public class SimulatedEventHub
{
    private int _eventCount = 0;

    public async Task SendEventAsync(EcommerceEventData eventData)
    {
        _eventCount++;
        await Task.Delay(50); // Simulate processing
        Console.WriteLine($"🔧 SIMULATED Event Hub: Processed event #{_eventCount} - {eventData.Action} for {eventData.ProductName}");
    }
}

// Result models
public class EventHubResult
{
    public bool Success { get; set; }
    public string Type { get; set; } = "simulated";
}

public class EventHubInfo
{
    public string Type { get; set; } = "simulated";
    public string Status { get; set; } = "operational";
}

// Data Models
public class EcommerceEventData
{
    public string EventId { get; set; } = string.Empty;
    public string SessionId { get; set; } = string.Empty;
    public string UserId { get; set; } = string.Empty;
    public string ProductId { get; set; } = string.Empty;
    public string ProductName { get; set; } = string.Empty;
    public string Category { get; set; } = string.Empty;
    public string Action { get; set; } = string.Empty;
    public decimal? Price { get; set; }
    public int? Quantity { get; set; }
    public string Timestamp { get; set; } = string.Empty;
    public string? UserAgent { get; set; }
    public string? IPAddress { get; set; }
}

public class ProcessedEvent
{
    public string EventId { get; set; } = string.Empty;
    public string UserId { get; set; } = string.Empty;
    public string ProductId { get; set; } = string.Empty;
    public string ProductName { get; set; } = string.Empty;
    public string Action { get; set; } = string.Empty;
    public decimal? Price { get; set; }
    public DateTime ProcessingTime { get; set; }
    public string? ProcessedBy { get; set; }
    public string Status { get; set; } = string.Empty;
}