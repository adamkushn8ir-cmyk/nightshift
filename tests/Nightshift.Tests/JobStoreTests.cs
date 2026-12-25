using System.Text.Json;

namespace Nightshift.Tests;

public sealed class JobStoreTests(Db db) : IClassFixture<Db>, IAsyncLifetime
{
    private static readonly string[] Default = ["default"];

    // Each test starts with empty tables; the schema itself is shared across the class to keep the suite quick.
    public Task InitializeAsync() => db.Sql("truncate {jobs} cascade");
    public Task DisposeAsync() => Task.CompletedTask;

    [Fact]
    public async Task AJob_GoesFromWaitingToRunningToDone()
    {
        var added = await db.Add("send-email", new { to = "sam@example.com", lines = 3 });

        var waiting = await db.Store.GetAsync(added.Id);
        var claimed = Assert.Single(await db.Store.ClaimAsync("worker-a", Default, 10));
        var completed = await db.Store.CompleteAsync(added.Id, "worker-a");
        var done = await db.Store.GetAsync(added.Id);

        Assert.True(added.Created);
        Assert.Equal((JobStatus.Pending, 0, null), (waiting!.Status, waiting.Attempts, waiting.LockedBy));
        Assert.Equal((added.Id, "send-email", JobStatus.Running, 1, "worker-a"), (claimed.Id, claimed.Type, claimed.Status, claimed.Attempts, claimed.LockedBy));
        Assert.Equal("sam@example.com", claimed.Payload.GetProperty("to").GetString());
        Assert.True(claimed.LockedUntil > claimed.StartedAt);
        Assert.True(completed);
        Assert.Equal((JobStatus.Succeeded, null), (done!.Status, done.LockedBy));
        Assert.NotNull(done.FinishedAt);
        Assert.Empty(await db.Store.ClaimAsync("worker-b", Default, 10));
    }

    [Fact]
    public async Task ManyWorkersAskingAtOnce_NeverGetTheSameJob()
    {
        const int jobs = 400;
        for (var number = 0; number < jobs; number++) await db.Add();

        // Eight workers grab five at a time, as fast as they can, until nothing is left.
        var taken = await Task.WhenAll(Enumerable.Range(0, 8).Select(worker => Task.Run(async () =>
        {
            var mine = new List<long>();
            while (true)
            {
                var claimed = await db.Store.ClaimAsync($"worker-{worker}", Default, 5);
                if (claimed.Count == 0) return mine;
                mine.AddRange(claimed.Select(job => job.Id));
            }
        })));

        var all = taken.SelectMany(ids => ids).ToArray();
        Assert.Equal(jobs, all.Length);
        Assert.Equal(jobs, all.Distinct().Count());
        Assert.True(taken.Count(ids => ids.Count > 0) > 1, "Only one worker got any work, so the test proved nothing.");
    }

    [Fact]
    public async Task Jobs_RunHighestPriorityFirst_ThenOldestFirst_AndNotBeforeTheirTime()
    {
        var first = await db.Add("a");
        var urgent = await db.Add("b", options: new EnqueueOptions { Priority = 10 });
        var later = await db.Add("c", options: new EnqueueOptions { Delay = TimeSpan.FromHours(1) });
        var overdue = await db.Add("d", options: new EnqueueOptions { RunAt = DateTimeOffset.UtcNow.AddMinutes(-5) });
        await db.Add("e", options: new EnqueueOptions { Queue = "reports" });

        var claimed = await db.Store.ClaimAsync("worker", Default, 10);

        Assert.Equal([urgent.Id, overdue.Id, first.Id], claimed.Select(job => job.Id));
        Assert.Equal(JobStatus.Pending, (await db.Store.GetAsync(later.Id))!.Status);
        Assert.Equal("e", Assert.Single(await db.Store.ClaimAsync("worker", ["reports", "default"], 10)).Type);
    }

    [Fact]
    public async Task AFailedJob_WaitsLongerBeforeEachRetry_AndIsGivenUpOnAfterItsLastTry()
    {
        var added = await db.Add(options: new EnqueueOptions { MaxAttempts = 3 });
        var waits = new List<double>();

        for (var attempt = 1; attempt <= 3; attempt++)
        {
            await db.Sql("update {jobs} set run_at = now()");
            var job = Assert.Single(await db.Store.ClaimAsync("worker", Default, 1));
            Assert.Equal(attempt, job.Attempts);
            Assert.True(await db.Store.FailAsync(job.Id, "worker", $"boom {attempt}"));
            var after = (await db.Store.GetAsync(added.Id))!;
            if (after.Status == JobStatus.Pending) waits.Add((after.RunAt - DateTimeOffset.UtcNow).TotalMilliseconds);
        }

        var dead = (await db.Store.GetAsync(added.Id))!;
        // 40 ms, then 80 ms, each give or take 15%.
        Assert.Equal(2, waits.Count);
        Assert.InRange(waits[0], 0, 60);
        Assert.InRange(waits[1], 40, 110);
        Assert.Equal((JobStatus.Dead, 3, "boom 3"), (dead.Status, dead.Attempts, dead.LastError));
        Assert.NotNull(dead.FinishedAt);
    }

    [Fact]
    public async Task AFailureThatRetryingCannotFix_EndsTheJobAtOnce()
    {
        var added = await db.Add();
        await db.Store.ClaimAsync("worker", Default, 1);

        await db.Store.FailAsync(added.Id, "worker", "The address is not valid.", forGood: true);

        var job = (await db.Store.GetAsync(added.Id))!;
        Assert.Equal((JobStatus.Dead, 1, 5), (job.Status, job.Attempts, job.MaxAttempts));
    }

    [Fact]
    public async Task AUniqueKey_KeepsTheSameWorkFromBeingQueuedTwice_UntilItIsDone()
    {
        var key = new EnqueueOptions { UniqueKey = "invoice-42" };
        var first = await db.Add(options: key);
        var again = await db.Add(options: key);
        await db.Store.ClaimAsync("worker", Default, 1);
        var whileRunning = await db.Add(options: key);
        await db.Store.CompleteAsync(first.Id, "worker");

        var afterDone = await db.Add(options: key);

        Assert.Equal((first.Id, false), (again.Id, again.Created));
        Assert.Equal((first.Id, false), (whileRunning.Id, whileRunning.Created));
        Assert.True(afterDone.Created);
        Assert.NotEqual(first.Id, afterDone.Id);
    }

    [Fact]
    public async Task TwentyRequestsAtOnceWithTheSameKey_MakeOneJob()
    {
        var results = await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => Task.Run(() => db.Add(options: new EnqueueOptions { UniqueKey = "double-click" }))));

        Assert.Single(results, result => result.Created);
        Assert.Single(results.Select(result => result.Id).Distinct());
    }

    [Fact]
    public async Task AJobWhoseWorkerDied_IsPickedUpByAnother_AndTheDeadWorkerCannotFinishIt()
    {
        var added = await db.Add();
        await db.Store.ClaimAsync("worker-that-dies", Default, 1);
        Assert.Equal(0, await db.Store.RecoverAbandonedAsync());

        // The worker stops renewing, and its hold runs out.
        await db.Sql("update {jobs} set locked_until = now() - interval '1 second'");
        var recovered = await db.Store.RecoverAbandonedAsync();
        var taken = Assert.Single(await db.Store.ClaimAsync("worker-b", Default, 1));

        Assert.Equal(1, recovered);
        Assert.Equal((added.Id, 2, "worker-b"), (taken.Id, taken.Attempts, taken.LockedBy));
        Assert.Equal("The worker running this job stopped responding.", taken.LastError);
        // The first worker turns out to be alive after all, and late. Its result is not accepted.
        Assert.False(await db.Store.CompleteAsync(added.Id, "worker-that-dies"));
        Assert.False(await db.Store.FailAsync(added.Id, "worker-that-dies", "late"));
        Assert.True(await db.Store.CompleteAsync(added.Id, "worker-b"));
    }

    [Fact]
    public async Task AJobAbandonedOnItsLastTry_IsGivenUpOn_NotRunForever()
    {
        var added = await db.Add(options: new EnqueueOptions { MaxAttempts = 1 });
        await db.Store.ClaimAsync("worker", Default, 1);
        await db.Sql("update {jobs} set locked_until = now() - interval '1 second'");

        await db.Store.RecoverAbandonedAsync();

        Assert.Equal(JobStatus.Dead, (await db.Store.GetAsync(added.Id))!.Status);
    }

    [Fact]
    public async Task Renewing_KeepsAWorkersJobs_AndTellsItWhichItHasLost()
    {
        var kept = await db.Add();
        var lost = await db.Add();
        await db.Store.ClaimAsync("worker", Default, 2);
        var before = (await db.Store.GetAsync(kept.Id))!.LockedUntil;
        await db.Sql($"update {{jobs}} set locked_by = 'someone-else' where id = {lost.Id}");
        await Task.Delay(30);

        var held = await db.Store.RenewAsync("worker", [kept.Id, lost.Id]);

        Assert.Equal([kept.Id], held);
        Assert.True((await db.Store.GetAsync(kept.Id))!.LockedUntil > before);
    }

    [Fact]
    public async Task AJobHandedBack_IsAsIfItHadNeverBeenTaken()
    {
        var added = await db.Add();
        await db.Store.ClaimAsync("worker", Default, 1);

        Assert.True(await db.Store.ReleaseAsync(added.Id, "worker"));

        var job = (await db.Store.GetAsync(added.Id))!;
        Assert.Equal((JobStatus.Pending, 0, null), (job.Status, job.Attempts, job.LockedBy));
        Assert.Single(await db.Store.ClaimAsync("worker-b", Default, 1));
    }

    [Fact]
    public async Task Jobs_CanBeCancelledRetriedAndDeleted_OnlyWhenThatMakesSense()
    {
        var waiting = await db.Add("waiting", options: new EnqueueOptions { Delay = TimeSpan.FromHours(1) });
        var running = await db.Add("running");
        await db.Store.ClaimAsync("worker", Default, 1);

        Assert.False(await db.Store.CancelAsync(running.Id));
        Assert.False(await db.Store.DeleteAsync(running.Id));
        Assert.False(await db.Store.RetryAsync(waiting.Id));
        Assert.True(await db.Store.CancelAsync(waiting.Id));
        Assert.Equal(JobStatus.Cancelled, (await db.Store.GetAsync(waiting.Id))!.Status);

        Assert.True(await db.Store.RetryAsync(waiting.Id));
        var revived = (await db.Store.GetAsync(waiting.Id))!;
        Assert.Equal((JobStatus.Pending, 0), (revived.Status, revived.Attempts));
        Assert.True(revived.RunAt <= DateTimeOffset.UtcNow.AddSeconds(1));

        Assert.True(await db.Store.DeleteAsync(waiting.Id));
        Assert.Null(await db.Store.GetAsync(waiting.Id));
    }

    [Fact]
    public async Task TheNumbers_AddUp()
    {
        await db.Add("a");
        await db.Add("b");
        await db.Add("c", options: new EnqueueOptions { Delay = TimeSpan.FromHours(1) });
        await db.Add("d", options: new EnqueueOptions { Queue = "reports" });
        var failing = await db.Add("e", options: new EnqueueOptions { Priority = 9 });
        var finishing = await db.Add("f", options: new EnqueueOptions { Priority = 8 });
        var dying = await db.Add("g", options: new EnqueueOptions { Priority = 7, MaxAttempts = 1 });
        await db.Store.ClaimAsync("worker", Default, 3);
        await db.Store.FailAsync(failing.Id, "worker", "try again");
        await db.Store.CompleteAsync(finishing.Id, "worker");
        await db.Store.FailAsync(dying.Id, "worker", "no more tries");
        await db.Store.ClaimAsync("worker", Default, 1);
        await db.Sql("update {jobs} set run_at = now() - interval '90 seconds' where type = 'b'");

        var stats = await db.Store.StatsAsync();
        var perMinute = await db.Store.ThroughputAsync(30);

        var main = stats.Single(queue => queue.Queue == "default");
        Assert.Equal((1L, 1L, 1L, 1L, 1L, 1L), (main.Ready, main.Scheduled, main.Retrying, main.Running, main.Dead, main.DoneLastHour));
        Assert.InRange(main.OldestWaitSeconds, 89, 95);
        Assert.Equal(1, stats.Single(queue => queue.Queue == "reports").Ready);
        Assert.Equal(30, perMinute.Count);
        Assert.Equal(1, perMinute.Sum());
    }

    [Fact]
    public async Task Listing_FiltersAndPages_NewestFirst()
    {
        var ids = new List<long>();
        for (var number = 0; number < 7; number++) ids.Add((await db.Add(number % 2 == 0 ? "even" : "odd")).Id);
        await db.Store.CancelAsync(ids[0]);

        var firstPage = await db.Store.ListAsync(limit: 3);
        var secondPage = await db.Store.ListAsync(before: firstPage[^1].Id, limit: 3);

        Assert.Equal([ids[6], ids[5], ids[4]], firstPage.Select(job => job.Id));
        Assert.Equal([ids[3], ids[2], ids[1]], secondPage.Select(job => job.Id));
        Assert.Equal(3, (await db.Store.ListAsync(type: "odd")).Count);
        Assert.Equal(ids[0], Assert.Single(await db.Store.ListAsync(JobStatus.Cancelled)).Id);
        Assert.Empty(await db.Store.ListAsync(queue: "nowhere"));
    }

    [Fact]
    public async Task OldFinishedJobs_AreClearedOut_ButFailedOnesStayUntilDealtWith()
    {
        var done = await db.Add("done");
        var recent = await db.Add("recent");
        var dead = await db.Add("dead", options: new EnqueueOptions { MaxAttempts = 1 });
        await db.Store.ClaimAsync("worker", Default, 3);
        await db.Store.CompleteAsync(done.Id, "worker");
        await db.Store.CompleteAsync(recent.Id, "worker");
        await db.Store.FailAsync(dead.Id, "worker", "boom");
        await db.Sql($"update {{jobs}} set finished_at = now() - interval '8 days' where id in ({done.Id}, {dead.Id})");

        var purged = await db.Store.PurgeFinishedAsync();

        Assert.Equal(1, purged);
        Assert.Null(await db.Store.GetAsync(done.Id));
        Assert.NotNull(await db.Store.GetAsync(recent.Id));
        Assert.NotNull(await db.Store.GetAsync(dead.Id));
    }

    [Fact]
    public async Task SettingUpTheTables_IsSafeToDoTwiceAtOnce()
    {
        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(() => db.Store.MigrateAsync())));

        Assert.True((await db.Add()).Created);
    }

    [Theory]
    [InlineData("", "default", 5)]
    [InlineData("work", " ", 5)]
    [InlineData("work", "default", 0)]
    public async Task AJobThatMakesNoSense_IsRefused(string type, string queue, int attempts)
    {
        await Assert.ThrowsAsync<ArgumentException>(() => db.Store.EnqueueAsync(type, JsonSerializer.SerializeToElement(new { }), new EnqueueOptions { Queue = queue, MaxAttempts = attempts }));
    }

    [Theory]
    [InlineData("drop table x; --")]
    [InlineData("Nightshift")]
    [InlineData("")]
    public void ASchemaNameThatIsNotAPlainName_IsRefused(string schema)
    {
        Assert.Throws<InvalidOperationException>(() => new NightshiftOptions { ConnectionString = "Host=x", Schema = schema }.Validate());
    }
}
