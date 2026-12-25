using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Nightshift.Scheduling;
using Nightshift.Storage;
using Nightshift.Workers;

namespace Nightshift.Tests;

/// <summary>A real PostgreSQL database, with a schema of its own for each test so they cannot see each other's jobs.</summary>
public sealed class Db : IAsyncLifetime
{
    public static string ConnectionString =>
        Environment.GetEnvironmentVariable("NIGHTSHIFT_TEST_POSTGRES") ?? "Host=localhost;Port=5432;Database=nightshift;Username=nightshift;Password=local-dev";

    public string Schema { get; } = "t_" + Guid.NewGuid().ToString("N")[..16];
    public JobStore Store { get; private set; } = null!;
    public ScheduleStore Schedules { get; private set; } = null!;
    public WorkflowStore Workflows { get; private set; } = null!;

    public NightshiftOptions Options(Action<NightshiftOptions>? change = null)
    {
        var options = new NightshiftOptions
        {
            ConnectionString = ConnectionString,
            Schema = Schema,
            FirstRetryDelay = TimeSpan.FromMilliseconds(40),
            PollInterval = TimeSpan.FromMilliseconds(100),
            ShutdownTimeout = TimeSpan.FromSeconds(2),
        };
        change?.Invoke(options);
        return options;
    }

    public async Task InitializeAsync()
    {
        Store = new JobStore(Options());
        Schedules = new ScheduleStore(Store);
        Workflows = new WorkflowStore(Store);
        await Store.MigrateAsync();
    }

    public async Task DisposeAsync()
    {
        await Store.Execute($"drop schema if exists {Schema} cascade", default);
        await Store.DisposeAsync();
    }

    public Task<EnqueueResult> Add(string type = "work", object? payload = null, EnqueueOptions? options = null) =>
        Store.EnqueueAsync(type, JsonSerializer.SerializeToElement(payload ?? new { }), options);

    public Task Sql(string sql) => Store.Execute(sql.Replace("{jobs}", $"{Schema}.jobs").Replace("{schedules}", $"{Schema}.schedules"), default);

    /// <summary>Waits for something that happens on another thread, failing with a clear message if it never does.</summary>
    public static async Task<T> Eventually<T>(Func<Task<T>> read, Func<T, bool> done, string what, double seconds = 10)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        while (true)
        {
            var value = await read();
            if (done(value)) return value;
            if (DateTime.UtcNow > deadline) throw new Xunit.Sdk.XunitException($"Gave up waiting for {what}.");
            await Task.Delay(20);
        }
    }

    public Task<Job> WaitFor(long id, JobStatus status, double seconds = 10) =>
        Eventually(async () => (await Store.GetAsync(id))!, job => job.Status == status, $"job {id} to be {status}", seconds);

    /// <summary>A worker wired up the way an application would do it, with whatever handlers the test needs.</summary>
    public async Task<RunningWorker> StartWorker(Action<NightshiftBuilder> handlers, Action<NightshiftOptions>? change = null, Action<IServiceCollection>? services = null)
    {
        var collection = new ServiceCollection();
        collection.AddLogging(logging => logging.SetMinimumLevel(LogLevel.Warning));
        var options = Options(change);
        var builder = collection.AddNightshift(copy =>
        {
            copy.ConnectionString = options.ConnectionString;
            copy.Schema = options.Schema;
            copy.Queues = options.Queues;
            copy.Concurrency = options.Concurrency;
            copy.Lease = options.Lease;
            copy.PollInterval = options.PollInterval;
            copy.JobTimeout = options.JobTimeout;
            copy.ShutdownTimeout = options.ShutdownTimeout;
            copy.FirstRetryDelay = options.FirstRetryDelay;
        });
        handlers(builder);
        services?.Invoke(collection);
        var provider = collection.BuildServiceProvider();
        var worker = provider.GetRequiredService<Worker>();
        await worker.StartAsync(default);
        return new RunningWorker(worker, provider);
    }
}

public sealed class RunningWorker(Worker worker, ServiceProvider provider) : IAsyncDisposable
{
    private bool _stopped;

    public Worker Worker => worker;
    public IServiceProvider Services => provider;

    public async Task Stop()
    {
        if (_stopped) return;
        _stopped = true;
        await worker.StopAsync(default);
    }

    public async ValueTask DisposeAsync()
    {
        await Stop();
        await provider.DisposeAsync();
    }
}
