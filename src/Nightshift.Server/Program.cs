using System.Text.Json;
using System.Text.Json.Serialization;
using Nightshift;
using Nightshift.Scheduling;
using Nightshift.Storage;
using Nightshift.Workers;

var builder = WebApplication.CreateBuilder(args);
// Works from any folder: the address has a default, and the page is built into the program.
if (string.IsNullOrEmpty(builder.Configuration["urls"])) builder.WebHost.UseUrls("http://localhost:5080");
var settings = builder.Configuration.GetSection("Nightshift");
var connection = settings["ConnectionString"];
if (string.IsNullOrWhiteSpace(connection))
{
    Console.Error.WriteLine("Set Nightshift__ConnectionString to a PostgreSQL connection string.");
    return 1;
}

builder.Services.AddNightshift(options =>
{
    options.ConnectionString = connection;
    options.Schema = settings["Schema"] ?? options.Schema;
    options.Queues = settings.GetSection("Queues").Get<string[]>() ?? options.Queues;
    options.Concurrency = settings.GetValue("Concurrency", options.Concurrency);
    options.Lease = TimeSpan.FromSeconds(settings.GetValue("LeaseSeconds", options.Lease.TotalSeconds));
    options.PollInterval = TimeSpan.FromSeconds(settings.GetValue("PollSeconds", options.PollInterval.TotalSeconds));
    options.FirstRetryDelay = TimeSpan.FromSeconds(settings.GetValue("FirstRetrySeconds", options.FirstRetryDelay.TotalSeconds));
}).AddHttpJobs(http => http.AllowedHosts = settings.GetSection("AllowedHosts").Get<string[]>() ?? []);

builder.Services.ConfigureHttpJsonOptions(json =>
{
    json.SerializerOptions.Converters.Add(new JsonStringEnumConverter(JsonNamingPolicy.CamelCase));
    json.SerializerOptions.DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull;
});

var app = builder.Build();

// A mistake in a request is answered with what was wrong, in one sentence.
app.Use(async (context, next) =>
{
    try
    {
        await next(context);
    }
    catch (Exception exception) when (exception is ArgumentException or InvalidOperationException or JsonException or BadHttpRequestException or FormatException)
    {
        context.Response.StatusCode = exception is InvalidOperationException ? StatusCodes.Status409Conflict : StatusCodes.Status400BadRequest;
        await context.Response.WriteAsJsonAsync(new { error = exception.Message });
    }
});

var apiKey = settings["ApiKey"];
if (!string.IsNullOrEmpty(apiKey))
{
    app.Use(async (context, next) =>
    {
        if (context.Request.Path.StartsWithSegments("/api") && context.Request.Headers.Authorization != $"Bearer {apiKey}")
        {
            context.Response.StatusCode = StatusCodes.Status401Unauthorized;
            await context.Response.WriteAsJsonAsync(new { error = "Send the API key as 'Authorization: Bearer <key>'." });
            return;
        }
        await next(context);
    });
}

app.MapGet("/", () => Results.Content(Page.Html, "text/html; charset=utf-8"));

var api = app.MapGroup("/api");

api.MapPost("/jobs", async (NewJob request, JobStore store, CancellationToken cancellation) =>
{
    if (string.IsNullOrWhiteSpace(request.Type)) throw new ArgumentException("A job needs a type.");
    var result = await store.EnqueueAsync(request.Type, request.Payload ?? JsonSerializer.SerializeToElement(new { }), new EnqueueOptions
    {
        Queue = request.Queue ?? "default",
        Priority = request.Priority ?? 0,
        RunAt = request.RunAt,
        Delay = request.DelaySeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null,
        MaxAttempts = request.MaxAttempts ?? 5,
        UniqueKey = request.UniqueKey,
    }, cancellation);
    // 201 for a new job. 200 when an unfinished one with the same key was already there.
    return result.Created ? Results.Created($"/api/jobs/{result.Id}", result) : Results.Ok(result);
});

api.MapGet("/jobs", async (JobStore store, string? status, string? queue, string? type, long? before, int? limit, CancellationToken cancellation) =>
{
    JobStatus? wanted = null;
    if (status is not null) wanted = Enum.TryParse<JobStatus>(status, ignoreCase: true, out var parsed) ? parsed : throw new ArgumentException("status is one of pending, blocked, running, succeeded, dead, cancelled.");
    return await store.ListAsync(wanted, queue, type, before, limit ?? 50, cancellation);
});

api.MapGet("/jobs/{id:long}", async (long id, JobStore store, CancellationToken cancellation) =>
    await store.GetAsync(id, cancellation) is { } job ? Results.Ok(job) : NoJob(id));

api.MapPost("/jobs/{id:long}/retry", async (long id, JobStore store, CancellationToken cancellation) =>
    await store.RetryAsync(id, cancellation) ? Results.Ok(await store.GetAsync(id, cancellation)) : await Refuse(store, id, "Only a dead or cancelled job can be retried.", "retry", cancellation));

api.MapPost("/jobs/{id:long}/cancel", async (long id, JobStore store, CancellationToken cancellation) =>
    await store.CancelAsync(id, cancellation) ? Results.Ok(await store.GetAsync(id, cancellation)) : await Refuse(store, id, "Only a job that has not started can be cancelled.", "cancel", cancellation));

api.MapDelete("/jobs/{id:long}", async (long id, JobStore store, CancellationToken cancellation) =>
    await store.DeleteAsync(id, cancellation) ? Results.NoContent() : await Refuse(store, id, "A running job cannot be deleted.", "delete", cancellation));

api.MapPost("/workflows", async (NewWorkflow request, WorkflowStore workflows, CancellationToken cancellation) =>
{
    var definition = new WorkflowDefinition(request.Name ?? "", [.. (request.Steps ?? []).Select(step => new WorkflowStep(
        step.Name ?? "", step.Type ?? "", step.Payload ?? JsonSerializer.SerializeToElement(new { }), step.After ?? [],
        step.Queue ?? "default", step.MaxAttempts ?? 5, step.Priority ?? 0))]);
    var started = await workflows.StartAsync(definition, cancellation);
    return Results.Created($"/api/workflows/{started.Id}", await workflows.GetAsync(started.Id, cancellation));
});

// With ?steps=true each workflow comes with its steps, which is what the dashboard draws.
api.MapGet("/workflows", async (WorkflowStore workflows, long? before, int? limit, bool? steps, CancellationToken cancellation) =>
    steps == true ? Results.Ok(await workflows.ListWithStepsAsync(limit ?? 20, cancellation)) : Results.Ok(await workflows.ListAsync(before, limit ?? 50, cancellation)));

api.MapGet("/workflows/{id:long}", async (long id, WorkflowStore workflows, CancellationToken cancellation) =>
    await workflows.GetAsync(id, cancellation) is { } workflow ? Results.Ok(workflow) : NoWorkflow(id));

api.MapPost("/workflows/{id:long}/{action:regex(^(cancel|retry)$)}", async (long id, string action, WorkflowStore workflows, CancellationToken cancellation) =>
{
    if (!await workflows.ExistsAsync(id, cancellation)) return NoWorkflow(id);
    var changed = action == "cancel" ? await workflows.CancelAsync(id, cancellation) : await workflows.RetryAsync(id, cancellation);
    return changed > 0
        ? Results.Ok(await workflows.GetAsync(id, cancellation))
        : Results.Conflict(new { error = action == "cancel" ? "No step of this workflow is still waiting to start." : "No step of this workflow has failed or been cancelled." });
});

api.MapDelete("/workflows/{id:long}", async (long id, WorkflowStore workflows, CancellationToken cancellation) =>
{
    if (await workflows.DeleteAsync(id, cancellation)) return Results.NoContent();
    return await workflows.ExistsAsync(id, cancellation) ? Results.Conflict(new { error = "A workflow cannot be deleted while one of its steps is running." }) : NoWorkflow(id);
});

api.MapGet("/stats", async (JobStore store, Worker worker, HandlerRegistry handlers, CancellationToken cancellation) => new
{
    queues = await store.StatsAsync(cancellation),
    donePerMinute = await store.ThroughputAsync(30, cancellation),
    worker = new { name = worker.Name, running = worker.RunningCount, concurrency = store.Options.Concurrency, queues = store.Options.Queues, types = handlers.Types.Order() },
});

api.MapGet("/schedules", (ScheduleStore schedules, CancellationToken cancellation) => schedules.ListAsync(cancellation));

api.MapPut("/schedules/{name}", async (string name, NewSchedule request, ScheduleStore schedules, CancellationToken cancellation) =>
    await schedules.SaveAsync(new ScheduleDefinition(
        name, request.Cron ?? throw new ArgumentException("A schedule needs a cron expression."),
        request.Type ?? throw new ArgumentException("A schedule needs a job type."),
        request.Payload ?? JsonSerializer.SerializeToElement(new { }),
        request.Queue ?? "default", request.TimeZone ?? "UTC", request.MaxAttempts ?? 5, request.Enabled ?? true), cancellation));

api.MapPost("/schedules/{name}/run", async (string name, ScheduleStore schedules, CancellationToken cancellation) =>
    await schedules.RunNowAsync(name, cancellation) is { } result ? Results.Ok(result) : NoSchedule(name));

api.MapPost("/schedules/{name}/{action:regex(^(pause|resume)$)}", async (string name, string action, ScheduleStore schedules, CancellationToken cancellation) =>
    await schedules.SetEnabledAsync(name, action == "resume", cancellation) ? Results.NoContent() : NoSchedule(name));

api.MapDelete("/schedules/{name}", async (string name, ScheduleStore schedules, CancellationToken cancellation) =>
    await schedules.DeleteAsync(name, cancellation) ? Results.NoContent() : NoSchedule(name));

app.Run();
return 0;

static IResult NoJob(long id) => Results.NotFound(new { error = $"There is no job {id}." });
static IResult NoSchedule(string name) => Results.NotFound(new { error = $"There is no schedule '{name}'." });

static IResult NoWorkflow(long id) => Results.NotFound(new { error = $"There is no workflow {id}." });

static async Task<IResult> Refuse(JobStore store, long id, string reason, string action, CancellationToken cancellation)
{
    if (await store.GetAsync(id, cancellation) is not { } job) return NoJob(id);
    // One step cannot be taken out of a workflow: the steps after it would wait for ever.
    if (job.WorkflowId is { } workflow && (action != "retry" || job.Status == JobStatus.Cancelled))
        return Results.Conflict(new { error = $"This job is a step in workflow {workflow}. {char.ToUpperInvariant(action[0])}{action[1..]} the workflow instead." });
    return Results.Conflict(new { error = reason });
}

public sealed record NewJob(string? Type, JsonElement? Payload, string? Queue, int? Priority, DateTimeOffset? RunAt, double? DelaySeconds, int? MaxAttempts, string? UniqueKey);

public sealed record NewWorkflow(string? Name, List<NewStep>? Steps);

public sealed record NewStep(string? Name, string? Type, JsonElement? Payload, string[]? After, string? Queue, int? MaxAttempts, int? Priority);

public sealed record NewSchedule(string? Cron, string? Type, JsonElement? Payload, string? Queue, string? TimeZone, int? MaxAttempts, bool? Enabled);

public partial class Program;

internal static class Page
{
    /// <summary>Where the page says the shared look goes. The look itself is one file, house.css.</summary>
    private const string HouseStyleMarker = "/*! house.css */";

    public static readonly string Html = Read("index.html").Replace(HouseStyleMarker, Read("house.css"), StringComparison.Ordinal);

    private static string Read(string file)
    {
        using var stream = typeof(Page).Assembly.GetManifestResourceStream("Nightshift.Server." + file)
            ?? throw new InvalidOperationException($"The dashboard page is missing {file} from this build.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
