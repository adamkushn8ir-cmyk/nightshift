using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Nightshift.Scheduling;
using Nightshift.Workers;

namespace Nightshift.Tests;

public sealed class WorkerTests : IAsyncLifetime
{
    private readonly Db _db = new();

    public Task InitializeAsync() => _db.InitializeAsync();
    public Task DisposeAsync() => _db.DisposeAsync();

    private sealed record Email(string To, int Lines);

    /// <summary>Somewhere for handlers to leave what they saw, so a test can look afterwards.</summary>
    private sealed class Outbox
    {
        public ConcurrentQueue<(string To, int Attempt)> Sent { get; } = new();
    }

    private sealed class EmailHandler(Outbox outbox) : IJobHandler<Email>
    {
        public Task HandleAsync(Email payload, JobContext context, CancellationToken cancellation)
        {
            outbox.Sent.Enqueue((payload.To, context.Attempt));
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task AJob_IsRunByItsHandler_WithItsPayloadAndTheAppsServices()
    {
        await using var running = await _db.StartWorker(
            nightshift => nightshift.AddHandler<Email, EmailHandler>("send-email"),
            services: services => services.AddSingleton<Outbox>());

        var added = await _db.Add("send-email", new Email("sam@example.com", 3));
        var done = await _db.WaitFor(added.Id, JobStatus.Succeeded);

        Assert.Equal(("sam@example.com", 1), Assert.Single(running.Services.GetRequiredService<Outbox>().Sent));
        Assert.Equal(1, done.Attempts);
    }

    [Fact]
    public async Task ANewJob_StartsStraightAway_WithoutWaitingForTheNextPoll()
    {
        // The worker would only look for work once a minute. It is told about the job instead.
        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("work", (_, _, _) => Task.CompletedTask), options => options.PollInterval = TimeSpan.FromMinutes(1));
        await Task.Delay(300);

        var clock = Stopwatch.StartNew();
        var added = await _db.Add("work", new Email("a", 1));
        await _db.WaitFor(added.Id, JobStatus.Succeeded, seconds: 5);

        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(3), $"It took {clock.Elapsed.TotalSeconds:F1} s.");
    }

    [Fact]
    public async Task AHandlerThatFails_IsTriedAgain_UntilItWorks()
    {
        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("flaky", (_, context, _) =>
            context.Attempt < 3 ? throw new InvalidOperationException($"Not yet ({context.Attempt})") : Task.CompletedTask));

        var added = await _db.Add("flaky", new Email("a", 1));
        var done = await _db.WaitFor(added.Id, JobStatus.Succeeded);

        Assert.Equal(3, done.Attempts);
        Assert.Null(done.LastError);
    }

    [Fact]
    public async Task AJobThatKeepsFailing_EndsUpFailed_WithTheReasonKept()
    {
        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("broken", (_, _, _) => throw new InvalidOperationException("The mail server said no.")));

        var added = await _db.Add("broken", new Email("a", 1), new EnqueueOptions { MaxAttempts = 2 });
        var dead = await _db.WaitFor(added.Id, JobStatus.Dead);

        Assert.Equal((2, "InvalidOperationException: The mail server said no."), (dead.Attempts, dead.LastError));
    }

    [Fact]
    public async Task AFailureWithItsOwnMessage_IsRecordedAsWritten()
    {
        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("busy", (_, _, _) => throw new JobFailedException("The mail server is busy.")));

        var added = await _db.Add("busy", new Email("a", 1), new EnqueueOptions { MaxAttempts = 2 });
        var dead = await _db.WaitFor(added.Id, JobStatus.Dead);

        Assert.Equal((2, "The mail server is busy."), (dead.Attempts, dead.LastError));
    }

    [Fact]
    public async Task SomeFailures_AreNotWorthRetrying_AndAreNot()
    {
        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("bad-address", (email, _, _) => throw new JobFailedForGoodException($"'{email.To}' is not an address.")));

        var refused = await _db.Add("bad-address", new Email("nobody", 1));
        var unknown = await _db.Add("no-such-type");

        Assert.Equal((1, "'nobody' is not an address."), ((await _db.WaitFor(refused.Id, JobStatus.Dead)).Attempts, (await _db.Store.GetAsync(refused.Id))!.LastError));
        Assert.Equal("No handler is registered for job type 'no-such-type'.", (await _db.WaitFor(unknown.Id, JobStatus.Dead)).LastError);
    }

    [Fact]
    public async Task AJobThatRunsTooLong_IsStopped_AndCountedAsAFailedTry()
    {
        await using var running = await _db.StartWorker(
            nightshift => nightshift.AddHandler<Email>("slow", (_, _, cancellation) => Task.Delay(TimeSpan.FromMinutes(1), cancellation)),
            options => options.JobTimeout = TimeSpan.FromMilliseconds(150));

        var added = await _db.Add("slow", new Email("a", 1), new EnqueueOptions { MaxAttempts = 1 });
        var dead = await _db.WaitFor(added.Id, JobStatus.Dead);

        Assert.Equal("Timed out after 0 seconds.", dead.LastError);
    }

    [Fact]
    public async Task NoMoreJobsRunAtOnce_ThanTheWorkerIsSetTo()
    {
        var now = 0;
        var most = 0;
        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("work", async (_, _, cancellation) =>
        {
            var mine = Interlocked.Increment(ref now);
            InterlockedMax(ref most, mine);
            await Task.Delay(60, cancellation);
            Interlocked.Decrement(ref now);
        }), options => options.Concurrency = 3);

        var ids = new List<long>();
        for (var number = 0; number < 15; number++) ids.Add((await _db.Add("work", new Email("a", number))).Id);
        foreach (var id in ids) await _db.WaitFor(id, JobStatus.Succeeded);

        Assert.Equal(3, most);
    }

    [Fact]
    public async Task AJobLeftByADeadWorker_IsFinishedByALiveOne()
    {
        var added = await _db.Add("work", new Email("a", 1));
        // A worker takes the job and is then never heard from again.
        await _db.Store.ClaimAsync("worker-that-died", ["default"], 1);
        await _db.Sql("update {jobs} set locked_until = now() + interval '700 milliseconds'");

        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("work", (_, _, _) => Task.CompletedTask), options => options.Lease = TimeSpan.FromSeconds(1.5));
        var done = await _db.WaitFor(added.Id, JobStatus.Succeeded);

        Assert.Equal(2, done.Attempts);
    }

    [Fact]
    public async Task ALongJob_IsNotTakenAway_WhileItsWorkerIsStillAlive()
    {
        var runs = 0;
        var stolen = 0;
        // The job outlasts the lease more than twice over. Renewals are what keep it this worker's.
        await using var owner = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("long", async (_, _, cancellation) =>
        {
            Interlocked.Increment(ref runs);
            await Task.Delay(TimeSpan.FromSeconds(5), cancellation);
        }), options => options.Lease = TimeSpan.FromSeconds(2));
        var added = await _db.Add("long", new Email("a", 1));
        await _db.WaitFor(added.Id, JobStatus.Running);

        // A second worker is waiting for any job whose hold runs out.
        await using var rival = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("long", (_, _, _) =>
        {
            Interlocked.Increment(ref stolen);
            return Task.CompletedTask;
        }), options => options.Lease = TimeSpan.FromSeconds(2));
        var done = await _db.WaitFor(added.Id, JobStatus.Succeeded, seconds: 30);

        Assert.Equal((1, 1, 0), (done.Attempts, runs, stolen));
    }

    [Fact]
    public async Task AWorkerThatLosesAJob_StopsWorkingOnIt()
    {
        var cancelled = new TaskCompletionSource();
        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("work", async (_, _, cancellation) =>
        {
            try
            {
                await Task.Delay(TimeSpan.FromMinutes(1), cancellation);
            }
            catch (OperationCanceledException)
            {
                cancelled.TrySetResult();
                throw;
            }
        }), options => options.Lease = TimeSpan.FromSeconds(1));

        var added = await _db.Add("work", new Email("a", 1));
        await _db.WaitFor(added.Id, JobStatus.Running);
        // Something else now owns the job, as happens when this worker was cut off for a while.
        await _db.Sql("update {jobs} set locked_by = 'another-worker', locked_until = now() + interval '1 hour'");

        await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Task.Delay(100);
        var job = (await _db.Store.GetAsync(added.Id))!;
        // It left the job exactly as the new owner has it.
        Assert.Equal((JobStatus.Running, "another-worker", 1), (job.Status, job.LockedBy, job.Attempts));
    }

    [Fact]
    public async Task ShuttingDown_LetsAQuickJobFinish_AndHandsALongOneBackUntouched()
    {
        var started = new CountdownEvent(2);
        var running = await _db.StartWorker(nightshift => nightshift
            .AddHandler<Email>("nearly-done", async (_, _, _) =>
            {
                started.Signal();
                // Finishes what it is doing even though it has been asked to stop.
                await Task.Delay(300, CancellationToken.None);
            })
            .AddHandler<Email>("hours-left", async (_, _, cancellation) =>
            {
                started.Signal();
                await Task.Delay(TimeSpan.FromHours(1), cancellation);
            }));
        var quick = await _db.Add("nearly-done", new Email("a", 1));
        var slow = await _db.Add("hours-left", new Email("b", 1));
        Assert.True(started.Wait(TimeSpan.FromSeconds(10)));

        await running.DisposeAsync();

        Assert.Equal(JobStatus.Succeeded, (await _db.Store.GetAsync(quick.Id))!.Status);
        var handedBack = (await _db.Store.GetAsync(slow.Id))!;
        Assert.Equal((JobStatus.Pending, 0, null), (handedBack.Status, handedBack.Attempts, handedBack.LockedBy));
    }

    [Fact]
    public async Task ADueSchedule_HasItsJobAddedAndRun_ByTheWorker()
    {
        await _db.Schedules.SaveAsync(new ScheduleDefinition("nightly", "*/5 * * * *", "work", JsonSerializer.SerializeToElement(new Email("nightly", 1))));
        await _db.Sql("update {schedules} set next_run_at = now() - interval '1 second'");

        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("work", (_, _, _) => Task.CompletedTask), options => options.Lease = TimeSpan.FromSeconds(1));

        var jobs = await Db.Eventually(() => _db.Store.ListAsync(JobStatus.Succeeded), list => list.Count == 1, "the scheduled job to run");
        Assert.Equal("nightly", jobs[0].Payload.GetProperty("To").GetString());
    }

    [Fact]
    public async Task AProcessWithNoQueues_OnlyAddsJobs_AndRunsNone()
    {
        await using var producer = await _db.StartWorker(nightshift => nightshift.AddHandler<Email>("work", (_, _, _) => Task.CompletedTask), options => options.Queues = []);

        var added = await producer.Services.GetRequiredService<JobClient>().EnqueueAsync("work", new Email("a", 1));
        await Task.Delay(400);

        Assert.Equal(JobStatus.Pending, (await _db.Store.GetAsync(added.Id))!.Status);
    }

    [Fact]
    public void TwoHandlersForOneType_IsAMistakeCaughtAtStartUp()
    {
        var registry = new HandlerRegistry();
        registry.Add<Email>("work", (_, _, _) => Task.CompletedTask);

        Assert.Throws<InvalidOperationException>(() => registry.Add<Email>("work", (_, _, _) => Task.CompletedTask));
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int seen;
        do
        {
            seen = Volatile.Read(ref target);
        }
        while (value > seen && Interlocked.CompareExchange(ref target, value, seen) != seen);
    }
}
