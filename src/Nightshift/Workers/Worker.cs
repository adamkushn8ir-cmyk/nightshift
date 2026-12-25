using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Nightshift.Scheduling;
using Nightshift.Storage;
using Npgsql;

namespace Nightshift.Workers;

/// <summary>
/// Takes jobs and runs them. Three loops share the work:
///
///   the main loop    claims jobs whenever it has room, and starts them
///   the listener     hears the database announce a new job and wakes the main loop at once
///   the housekeeper  renews this worker's hold on its jobs, rescues jobs from workers that died,
///                    adds jobs for schedules that are due, and clears out old finished ones
/// </summary>
public sealed class Worker(JobStore store, ScheduleStore schedules, HandlerRegistry handlers, IServiceScopeFactory scopes, ILogger<Worker> log) : BackgroundService
{
    private readonly NightshiftOptions _options = store.Options;
    private readonly ConcurrentDictionary<long, Running> _running = new();
    private readonly SemaphoreSlim _wake = new(0, 1);

    /// <summary>This worker's name in the jobs table: the machine, the process, and something unique to this start.</summary>
    public string Name { get; } = $"{Environment.MachineName}:{Environment.ProcessId}:{Guid.NewGuid().ToString("N")[..12]}";

    public int RunningCount => _running.Count;

    protected override async Task ExecuteAsync(CancellationToken stopping)
    {
        await store.MigrateAsync(stopping);
        if (_options.Queues.Length == 0) return;

        var listener = ListenAsync(stopping);
        var housekeeper = HousekeepAsync(stopping);
        try
        {
            while (!stopping.IsCancellationRequested)
            {
                var room = _options.Concurrency - _running.Count;
                IReadOnlyList<Job> claimed = [];
                if (room > 0)
                {
                    try
                    {
                        claimed = await store.ClaimAsync(Name, _options.Queues, room, stopping);
                    }
                    catch (Exception exception) when (exception is NpgsqlException or TimeoutException)
                    {
                        // The database being briefly away should not bring the worker down with it.
                        log.LogWarning(exception, "Could not ask for jobs; trying again shortly.");
                    }
                }
                foreach (var job in claimed) Start(job, stopping);

                // If that filled every slot there may be more waiting: go straight round again once one frees up.
                // Otherwise sleep until a job is announced, a running one finishes, or the poll interval passes.
                if (claimed.Count < room || claimed.Count == 0) await WaitAsync(_options.PollInterval, stopping);
                else await WaitAsync(TimeSpan.FromMilliseconds(50), stopping);
            }
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
        }

        await ShutDownAsync();
        await Task.WhenAll(Quietly(listener), Quietly(housekeeper));
    }

    private void Start(Job job, CancellationToken stopping)
    {
        var running = new Running(job, CancellationTokenSource.CreateLinkedTokenSource(stopping), stopping);
        _running[job.Id] = running;
        running.Task = Task.Run(() => RunAsync(running), CancellationToken.None);
    }

    private async Task RunAsync(Running running)
    {
        var job = running.Job;
        try
        {
            var handler = handlers.Find(job.Type) ?? throw new JobFailedForGoodException($"No handler is registered for job type '{job.Type}'.");
            running.Cancellation.CancelAfter(_options.JobTimeout);
            await using var scope = scopes.CreateAsyncScope();
            await handler(scope.ServiceProvider, job, running.Cancellation.Token);

            if (!await store.CompleteAsync(job, Name)) log.LogWarning("Job {Id} finished, but another worker had already taken it over.", job.Id);
        }
        catch (OperationCanceledException) when (running.LeaseLost)
        {
            // Another worker has the job now. Its outcome is theirs to record.
        }
        catch (OperationCanceledException) when (running.Stopping.IsCancellationRequested)
        {
            // The app is shutting down, which is no fault of the job's: hand it back without using up a try.
            await Quietly(store.ReleaseAsync(job.Id, Name));
        }
        catch (OperationCanceledException) when (running.Cancellation.IsCancellationRequested)
        {
            await RecordFailureAsync(job, $"Timed out after {_options.JobTimeout.TotalSeconds:N0} seconds.", forGood: false);
        }
        catch (JobFailedForGoodException exception)
        {
            await RecordFailureAsync(job, exception.Message, forGood: true);
        }
        catch (JobFailedException exception)
        {
            await RecordFailureAsync(job, exception.Message, forGood: false);
        }
        catch (Exception exception)
        {
            await RecordFailureAsync(job, $"{exception.GetType().Name}: {exception.Message}", forGood: false);
        }
        finally
        {
            _running.TryRemove(job.Id, out _);
            running.Cancellation.Dispose();
            Wake();
        }
    }

    private async Task RecordFailureAsync(Job job, string error, bool forGood)
    {
        try
        {
            await store.FailAsync(job.Id, Name, error, forGood);
            log.LogInformation("Job {Id} ({Type}) failed on try {Attempt} of {Max}: {Error}", job.Id, job.Type, job.Attempts, job.MaxAttempts, error);
        }
        catch (Exception exception) when (exception is NpgsqlException or TimeoutException)
        {
            // Not recorded. The lease will run out and the job will be picked up again, which is the right outcome anyway.
            log.LogWarning(exception, "Could not record that job {Id} failed.", job.Id);
        }
    }

    /// <summary>Stops taking jobs, lets the running ones finish if they are quick about it, and hands the rest back.</summary>
    private async Task ShutDownAsync()
    {
        var unfinished = _running.Values.ToArray();
        if (unfinished.Length == 0) return;
        log.LogInformation("Stopping: waiting up to {Seconds:N0} seconds for {Count} running jobs.", _options.ShutdownTimeout.TotalSeconds, unfinished.Length);

        // The jobs' tokens are linked to the host's stop signal, which has already fired. Handlers
        // that respect cancellation are winding down now; the wait is for those that are nearly done.
        await Task.WhenAny(Task.WhenAll(unfinished.Select(running => running.Task)), Task.Delay(_options.ShutdownTimeout));

        foreach (var running in _running.Values) await Quietly(store.ReleaseAsync(running.Job.Id, Name));
    }

    private async Task HousekeepAsync(CancellationToken stopping)
    {
        // Renew at a third of the lease, so two renewals can be missed before a job is thought abandoned.
        var interval = TimeSpan.FromTicks(_options.Lease.Ticks / 3);
        var lastPurge = DateTimeOffset.MinValue;
        using var timer = new PeriodicTimer(interval < TimeSpan.FromSeconds(1) ? interval : TimeSpan.FromSeconds(Math.Min(interval.TotalSeconds, 5)));
        var sinceRenewal = TimeSpan.Zero;

        while (await timer.WaitForNextTickAsync(stopping))
        {
            try
            {
                sinceRenewal += timer.Period;
                if (sinceRenewal >= interval)
                {
                    sinceRenewal = TimeSpan.Zero;
                    var mine = _running.Keys.ToArray();
                    var held = await store.RenewAsync(Name, mine, stopping);
                    foreach (var id in mine.Where(id => !held.Contains(id)))
                    {
                        if (!_running.TryGetValue(id, out var lost)) continue;
                        lost.LeaseLost = true;
                        await lost.Cancellation.CancelAsync();
                    }
                }

                if (await store.RecoverAbandonedAsync(stopping) > 0) Wake();
                if (await store.ReleaseReadyStepsAsync(stopping) > 0) Wake();
                if (await schedules.EnqueueDueAsync(stopping) > 0) Wake();

                if (DateTimeOffset.UtcNow - lastPurge > TimeSpan.FromMinutes(10))
                {
                    lastPurge = DateTimeOffset.UtcNow;
                    await store.PurgeFinishedAsync(stopping);
                }
            }
            catch (Exception exception) when (exception is NpgsqlException or TimeoutException or ObjectDisposedException)
            {
                log.LogWarning(exception, "Housekeeping could not reach the database; trying again shortly.");
            }
        }
    }

    /// <summary>Holds one connection open that does nothing but wait to be told a job was added.</summary>
    private async Task ListenAsync(CancellationToken stopping)
    {
        while (!stopping.IsCancellationRequested)
        {
            try
            {
                await using var connection = await store.Database.OpenConnectionAsync(stopping);
                connection.Notification += (_, announced) =>
                {
                    if (_options.Queues.Contains(announced.Payload)) Wake();
                };
                await using (var listen = new NpgsqlCommand($"listen {JobStore.Channel}", connection)) await listen.ExecuteNonQueryAsync(stopping);
                Wake();
                while (!stopping.IsCancellationRequested) await connection.WaitAsync(stopping);
            }
            catch (Exception exception) when (exception is NpgsqlException or TimeoutException or IOException)
            {
                // Without the listener the worker still polls, only less promptly. Reconnect and carry on.
                log.LogWarning(exception, "Lost the connection that listens for new jobs; reconnecting.");
                await Task.Delay(TimeSpan.FromSeconds(2), stopping);
            }
        }
    }

    private void Wake()
    {
        try
        {
            _wake.Release();
        }
        catch (SemaphoreFullException)
        {
            // Already due to wake.
        }
    }

    private async Task WaitAsync(TimeSpan longest, CancellationToken stopping) => await _wake.WaitAsync(longest, stopping);

    private static async Task Quietly(Task task)
    {
        try
        {
            await task;
        }
        catch (Exception exception) when (exception is OperationCanceledException or NpgsqlException or TimeoutException or ObjectDisposedException)
        {
        }
    }

    private sealed class Running(Job job, CancellationTokenSource cancellation, CancellationToken stopping)
    {
        public Job Job { get; } = job;
        public CancellationTokenSource Cancellation { get; } = cancellation;
        public CancellationToken Stopping { get; } = stopping;
        public Task Task { get; set; } = Task.CompletedTask;
        public volatile bool LeaseLost;
    }
}
