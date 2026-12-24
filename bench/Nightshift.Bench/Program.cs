using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Nightshift;
using Nightshift.Storage;
using Nightshift.Workers;

// Measures how many jobs a second Nightshift can add and run, and checks that each ran exactly once.
//
//   dotnet run -c Release --project bench/Nightshift.Bench -- "<connection string>" [jobs=20000] [workers=4] [concurrency=16]

if (args.Length == 0)
{
    Console.Error.WriteLine("Usage: Nightshift.Bench \"<connection string>\" [jobs] [workers] [concurrency]");
    return 1;
}
var connection = args[0];
var jobs = args.Length > 1 ? int.Parse(args[1]) : 20_000;
var workers = args.Length > 2 ? int.Parse(args[2]) : 4;
var concurrency = args.Length > 3 ? int.Parse(args[3]) : 16;
var schema = "bench_" + Guid.NewGuid().ToString("N")[..8];

void Configure(NightshiftOptions options)
{
    options.ConnectionString = connection;
    options.Schema = schema;
    options.Concurrency = concurrency;
}

var setup = new NightshiftOptions();
Configure(setup);
await using var store = new JobStore(setup);
await store.MigrateAsync();

try
{
    // Add the jobs first, from several tasks at once, as a busy application would.
    var clock = Stopwatch.StartNew();
    var client = new JobClient(store);
    await Parallel.ForEachAsync(Enumerable.Range(0, jobs), new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (number, cancellation) =>
        await client.EnqueueAsync("count", new Counted(number), cancellation: cancellation));
    var addSeconds = clock.Elapsed.TotalSeconds;
    Console.WriteLine($"Added {jobs:N0} jobs in {addSeconds:F1} s ({jobs / addSeconds:N0} a second)");

    // Then start the workers, each a separate set of services as if it were its own process.
    var runs = new ConcurrentDictionary<int, int>();
    var done = 0;
    var finished = new TaskCompletionSource();
    var started = new List<(Worker Worker, ServiceProvider Services)>();
    for (var index = 0; index < workers; index++)
    {
        var services = new ServiceCollection();
        services.AddLogging(logging => logging.SetMinimumLevel(LogLevel.Warning));
        services.AddNightshift(Configure).AddHandler<Counted>("count", (job, _, _) =>
        {
            runs.AddOrUpdate(job.Number, 1, (_, count) => count + 1);
            if (Interlocked.Increment(ref done) == jobs) finished.TrySetResult();
            return Task.CompletedTask;
        });
        var provider = services.BuildServiceProvider();
        started.Add((provider.GetRequiredService<Worker>(), provider));
    }

    clock.Restart();
    foreach (var (worker, _) in started) await worker.StartAsync(default);
    await finished.Task.WaitAsync(TimeSpan.FromMinutes(10));
    var runSeconds = clock.Elapsed.TotalSeconds;
    foreach (var (worker, services) in started)
    {
        await worker.StopAsync(default);
        await services.DisposeAsync();
    }

    var twice = runs.Count(pair => pair.Value > 1);
    var succeeded = (await store.StatsAsync()).Sum(queue => queue.DoneLastHour);
    Console.WriteLine($"Ran them with {workers} workers × {concurrency} at once in {runSeconds:F1} s ({jobs / runSeconds:N0} a second)");
    Console.WriteLine($"{runs.Count:N0} different jobs ran, {twice:N0} ran more than once, {succeeded:N0} marked done");
    return runs.Count == jobs && twice == 0 && succeeded == jobs ? 0 : 2;
}
finally
{
    await store.Execute($"drop schema if exists {schema} cascade", default);
}

internal sealed record Counted(int Number);
