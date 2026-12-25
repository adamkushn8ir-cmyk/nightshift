using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Nightshift.Storage;

namespace Nightshift.Tests;

public sealed class WorkflowTests : IAsyncLifetime
{
    private static readonly string[] Default = ["default"];
    private static readonly JsonElement Nothing = JsonSerializer.SerializeToElement(new { });
    private readonly Db _db = new();

    public Task InitializeAsync() => _db.InitializeAsync();
    public Task DisposeAsync() => _db.DisposeAsync();

    private static WorkflowStep Step(string name, params string[] after) => new(name, "work", Nothing, after);

    private Task<StartedWorkflow> Start(params WorkflowStep[] steps) => _db.Workflows.StartAsync(new WorkflowDefinition("order-7", steps));

    /// <summary>Takes whatever can run right now and finishes it, as a worker would. Returns the steps that ran, in name order.</summary>
    private async Task<string[]> RunWhatIsReady(string worker = "worker-a")
    {
        var claimed = await _db.Store.ClaimAsync(worker, Default, 100);
        foreach (var job in claimed) Assert.True(await _db.Store.CompleteAsync(job.Id, worker));
        return [.. claimed.Select(job => job.Step!).Order(StringComparer.Ordinal)];
    }

    private async Task<Dictionary<string, JobStatus>> Statuses(long workflow) =>
        (await _db.Workflows.GetAsync(workflow))!.Steps.ToDictionary(step => step.Name, step => step.Status);

    [Fact]
    public async Task AStep_DoesNotStart_UntilTheStepBeforeItHasSucceeded()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"), Step("email", "pack"));

        var before = await _db.Workflows.GetAsync(started.Id);
        var first = await RunWhatIsReady();
        var second = await RunWhatIsReady();
        var third = await RunWhatIsReady();
        var after = await _db.Workflows.GetAsync(started.Id);

        Assert.Equal(3, started.Jobs.Count);
        Assert.Equal((WorkflowStatus.Waiting, "order-7"), (before!.Status, before.Name));
        Assert.Equal([JobStatus.Pending, JobStatus.Blocked, JobStatus.Blocked], before.Steps.Select(step => step.Status));
        Assert.Equal(["charge"], before.Steps[1].After);
        Assert.Equal(["charge"], first);
        Assert.Equal(["pack"], second);
        Assert.Equal(["email"], third);
        Assert.Equal(WorkflowStatus.Succeeded, after!.Status);
        Assert.Empty(await RunWhatIsReady());
    }

    [Fact]
    public async Task StepsThatDoNotDependOnEachOther_RunSideBySide_AndTheLastWaitsForAllOfThem()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"), Step("label", "charge"), Step("ship", "pack", "label"));

        var first = await RunWhatIsReady();
        var claimed = await _db.Store.ClaimAsync("worker-a", Default, 100);
        await _db.Store.CompleteAsync(claimed[0].Id, "worker-a");
        var withOneOfTwoDone = (await Statuses(started.Id))["ship"];
        await _db.Store.CompleteAsync(claimed[1].Id, "worker-a");

        Assert.Equal(["charge"], first);
        Assert.Equal(["label", "pack"], claimed.Select(job => job.Step).Order());
        Assert.Equal(JobStatus.Blocked, withOneOfTwoDone);
        Assert.Equal(["ship"], await RunWhatIsReady());
    }

    [Fact]
    public async Task TwoStepsFinishingAtTheSameMoment_LetTheNextOneGoExactlyOnce()
    {
        // The dangerous case: both look, both see the other still running, and neither lets go.
        for (var round = 0; round < 40; round++)
        {
            var started = await Start(Step("left"), Step("right"), Step("join", "left", "right"));
            var claimed = await _db.Store.ClaimAsync("worker-a", Default, 10);
            Assert.Equal(2, claimed.Count);

            using var together = new Barrier(2);
            await Task.WhenAll(claimed.Select(job => Task.Run(async () =>
            {
                together.SignalAndWait();
                await _db.Store.CompleteAsync(job.Id, "worker-a");
            })));

            var join = await _db.Store.GetAsync(started.Jobs["join"]);
            Assert.Equal((JobStatus.Pending, 0), (join!.Status, join.WaitingOn));
            Assert.Equal(["join"], await RunWhatIsReady());
        }
    }

    [Fact]
    public async Task EightWorkersOnATangledWorkflow_RunEveryStepOnce_AndNeverBeforeWhatItWaitsFor()
    {
        // Sixty steps, each waiting on up to three earlier ones picked at random.
        var random = new Random(11);
        var steps = Enumerable.Range(0, 60).Select(number =>
            Step($"s{number:00}", [.. Enumerable.Range(0, number).OrderBy(_ => random.Next()).Take(random.Next(0, Math.Min(3, number) + 1)).Select(earlier => $"s{earlier:00}")])).ToArray();
        var started = await Start(steps);

        var finished = new ConcurrentDictionary<string, long>();
        var order = 0L;
        var ran = new ConcurrentBag<string>();
        await Task.WhenAll(Enumerable.Range(0, 8).Select(worker => Task.Run(async () =>
        {
            var idle = 0;
            while (idle < 40)
            {
                var claimed = await _db.Store.ClaimAsync($"worker-{worker}", Default, 3);
                if (claimed.Count == 0) { idle++; await Task.Delay(5); continue; }
                idle = 0;
                foreach (var job in claimed)
                {
                    ran.Add(job.Step!);
                    // Everything this step waits for must already be finished.
                    foreach (var earlier in steps.Single(step => step.Name == job.Step).After) Assert.True(finished.ContainsKey(earlier), $"{job.Step} started before {earlier} finished.");
                    finished[job.Step!] = Interlocked.Increment(ref order);
                    Assert.True(await _db.Store.CompleteAsync(job.Id, $"worker-{worker}"));
                }
            }
        })));

        Assert.Equal(steps.Select(step => step.Name), ran.Order(StringComparer.Ordinal));
        Assert.Equal(WorkflowStatus.Succeeded, (await _db.Workflows.GetAsync(started.Id))!.Status);
    }

    [Fact]
    public async Task WhenAStepFailsForGood_TheStepsAfterItWait_AndRetryingItCarriesOn()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"), Step("email", "pack"));
        var charge = Assert.Single(await _db.Store.ClaimAsync("worker-a", Default, 10));

        await _db.Store.FailAsync(charge.Id, "worker-a", "Card declined.", forGood: true);
        var failed = await _db.Workflows.GetAsync(started.Id);
        var nothingRuns = await RunWhatIsReady();
        var retried = await _db.Store.RetryAsync(charge.Id);
        var ran = new[] { await RunWhatIsReady(), await RunWhatIsReady(), await RunWhatIsReady() };

        Assert.Equal(WorkflowStatus.Failed, failed!.Status);
        Assert.Equal((JobStatus.Dead, "Card declined."), (failed.Steps[0].Status, failed.Steps[0].LastError));
        Assert.Equal([JobStatus.Blocked, JobStatus.Blocked], failed.Steps.Skip(1).Select(step => step.Status));
        Assert.Empty(nothingRuns);
        Assert.True(retried);
        Assert.Equal([["charge"], ["pack"], ["email"]], ran);
        Assert.Equal(WorkflowStatus.Succeeded, (await _db.Workflows.GetAsync(started.Id))!.Status);
    }

    [Fact]
    public async Task CancellingAWorkflow_StopsEverythingThatHasNotStarted_AndARunningStepFinishingLetsNothingGo()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"), Step("email", "pack"), Step("stock"));
        var charge = (await _db.Store.ClaimAsync("worker-a", Default, 1)).Single(job => job.Step == "charge");

        var cancelled = await _db.Workflows.CancelAsync(started.Id);
        var completed = await _db.Store.CompleteAsync(charge.Id, "worker-a");
        var statuses = await Statuses(started.Id);

        Assert.Equal(3, cancelled);
        Assert.True(completed);
        Assert.Equal(JobStatus.Succeeded, statuses["charge"]);
        Assert.Equal([JobStatus.Cancelled, JobStatus.Cancelled, JobStatus.Cancelled], [statuses["pack"], statuses["email"], statuses["stock"]]);
        Assert.Equal(WorkflowStatus.Cancelled, (await _db.Workflows.GetAsync(started.Id))!.Status);
        Assert.Empty(await RunWhatIsReady());
    }

    [Fact]
    public async Task RetryingAWorkflow_PicksItUpWhereItStopped_WithoutRedoingWhatSucceeded()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"), Step("label", "charge"), Step("ship", "pack", "label"));
        await RunWhatIsReady();
        await _db.Workflows.CancelAsync(started.Id);

        var revived = await _db.Workflows.RetryAsync(started.Id);
        var statuses = await Statuses(started.Id);
        var ship = await _db.Store.GetAsync(started.Jobs["ship"]);
        var ran = new[] { await RunWhatIsReady(), await RunWhatIsReady() };

        Assert.Equal(3, revived);
        Assert.Equal((JobStatus.Succeeded, JobStatus.Pending, JobStatus.Pending, JobStatus.Blocked), (statuses["charge"], statuses["pack"], statuses["label"], statuses["ship"]));
        Assert.Equal(2, ship!.WaitingOn);
        Assert.Equal([["label", "pack"], ["ship"]], ran);
        Assert.Equal(0, await _db.Workflows.RetryAsync(started.Id));
    }

    [Fact]
    public async Task AStepLeftMarkedAsWaiting_AfterEverythingBeforeItSucceeded_IsLetGoByTheSafetyNet()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"));
        await RunWhatIsReady();
        // Put the count back up, as if the moment it was counted down had been missed.
        await _db.Sql($"update {{jobs}} set status = 'blocked', waiting_on = 1 where id = {started.Jobs["pack"]}");

        var released = await _db.Store.ReleaseReadyStepsAsync();
        var again = await _db.Store.ReleaseReadyStepsAsync();

        Assert.Equal((1, 0), (released, again));
        Assert.Equal(["pack"], await RunWhatIsReady());
    }

    [Fact]
    public async Task TheSafetyNet_LeavesAloneAStepWhoseEarlierStepHasNotSucceeded()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"), Step("email", "pack"));
        var charge = Assert.Single(await _db.Store.ClaimAsync("worker-a", Default, 10));
        await _db.Store.FailAsync(charge.Id, "worker-a", "Card declined.", forGood: true);

        Assert.Equal(0, await _db.Store.ReleaseReadyStepsAsync());
        Assert.Equal(JobStatus.Blocked, (await Statuses(started.Id))["pack"]);
    }

    [Fact]
    public async Task OneStep_CannotBeCancelledOrDeletedOnItsOwn()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"));

        Assert.False(await _db.Store.CancelAsync(started.Jobs["charge"]));
        Assert.False(await _db.Store.DeleteAsync(started.Jobs["pack"]));
        Assert.Equal([JobStatus.Pending, JobStatus.Blocked], (await _db.Workflows.GetAsync(started.Id))!.Steps.Select(step => step.Status));
    }

    [Fact]
    public async Task DeletingAWorkflow_TakesItsStepsWithIt_ButNotWhileOneIsRunning()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"));
        var charge = Assert.Single(await _db.Store.ClaimAsync("worker-a", Default, 10));

        var whileRunning = await _db.Workflows.DeleteAsync(started.Id);
        await _db.Store.CompleteAsync(charge.Id, "worker-a");
        var afterwards = await _db.Workflows.DeleteAsync(started.Id);

        Assert.False(whileRunning);
        Assert.True(afterwards);
        Assert.Null(await _db.Workflows.GetAsync(started.Id));
        Assert.Null(await _db.Store.GetAsync(started.Jobs["pack"]));
    }

    [Fact]
    public async Task OldWorkflows_AreClearedOutWhole_AndOnlyOnceEveryStepIsFinished()
    {
        var finished = await Start(Step("charge"), Step("pack", "charge"));
        await RunWhatIsReady();
        await RunWhatIsReady();
        var loose = await _db.Add();
        await RunWhatIsReady();
        var halfDone = await Start(Step("charge"), Step("pack", "charge"));
        await RunWhatIsReady();
        // Make everything look a month old.
        await _db.Sql("update {jobs} set finished_at = finished_at - interval '30 days', created_at = created_at - interval '30 days'");
        await _db.Sql($"update {_db.Schema}.workflows set created_at = created_at - interval '30 days'");

        await _db.Store.PurgeFinishedAsync();

        Assert.Null(await _db.Workflows.GetAsync(finished.Id));
        Assert.Null(await _db.Store.GetAsync(loose.Id));
        var kept = await _db.Workflows.GetAsync(halfDone.Id);
        Assert.Equal([JobStatus.Succeeded, JobStatus.Pending], kept!.Steps.Select(step => step.Status));
    }

    [Fact]
    public async Task TheList_ShowsEachWorkflowWithHowFarItHasGot_NewestFirst()
    {
        var first = await Start(Step("charge"), Step("pack", "charge"));
        await RunWhatIsReady();
        var second = await Start(Step("only"));

        var listed = await _db.Workflows.ListAsync();
        var older = await _db.Workflows.ListAsync(before: second.Id);

        Assert.Equal([second.Id, first.Id], listed.Select(workflow => workflow.Id));
        Assert.Equal((WorkflowStatus.Running, 2, 1), (listed[1].Status, listed[1].Steps, listed[1].Done));
        Assert.Equal((WorkflowStatus.Waiting, 1, 0), (listed[0].Status, listed[0].Steps, listed[0].Done));
        Assert.Equal([first.Id], older.Select(workflow => workflow.Id));
    }

    [Theory]
    [InlineData("loop")]
    [InlineData("unknown")]
    [InlineData("twice")]
    [InlineData("itself")]
    [InlineData("empty")]
    [InlineData("listed-twice")]
    public async Task AWorkflowThatCouldNeverFinish_IsRefused_AndNothingIsAdded(string mistake)
    {
        var (steps, expected) = mistake switch
        {
            "loop" => (new[] { Step("a", "c"), Step("b", "a"), Step("c", "b"), Step("d") }, "These steps wait on each other in a loop, so none could ever start: a, b, c."),
            "unknown" => ([Step("a"), Step("b", "z")], "Step 'b' comes after 'z', and there is no step called that."),
            "twice" => ([Step("a"), Step("a")], "Two steps are called 'a'."),
            "itself" => ([Step("a", "a")], "Step 'a' cannot come after itself."),
            "listed-twice" => ([Step("a"), Step("b", "a", "a")], "Step 'b' lists 'a' twice."),
            _ => (Array.Empty<WorkflowStep>(), "A workflow needs at least one step."),
        };

        var refused = await Assert.ThrowsAsync<ArgumentException>(() => Start(steps));

        Assert.Equal(expected, refused.Message);
        Assert.Empty(await _db.Workflows.ListAsync());
        Assert.Empty(await _db.Store.ListAsync());
    }

    [Fact]
    public async Task ADatabaseFromBeforeWorkflows_IsBroughtUpToDate_WithItsJobsIntact()
    {
        // The jobs table exactly as the previous version made it.
        var old = "old_" + Guid.NewGuid().ToString("N")[..12];
        await _db.Store.Execute($"""
            create schema {old};
            create table {old}.jobs (
                id bigint generated always as identity primary key, queue text not null, type text not null, payload jsonb not null,
                status text not null default 'pending', priority integer not null default 0, run_at timestamptz not null default now(),
                attempts integer not null default 0, max_attempts integer not null default 5, unique_key text, locked_by text,
                locked_until timestamptz, last_error text, created_at timestamptz not null default now(), started_at timestamptz, finished_at timestamptz,
                constraint jobs_status check (status in ('pending', 'running', 'succeeded', 'dead', 'cancelled')));
            insert into {old}.jobs (queue, type, payload) values ('default', 'from-before', '{"{}"}');
            """, default);
        try
        {
            await using var store = new JobStore(_db.Options(options => options.Schema = old));
            await store.MigrateAsync();
            await store.MigrateAsync();
            var workflows = new WorkflowStore(store);

            var started = await workflows.StartAsync(new WorkflowDefinition("after-upgrade", [Step("one"), Step("two", "one")]));
            var claimed = await store.ClaimAsync("worker-a", Default, 10);

            Assert.Equal(["from-before", "work"], claimed.Select(job => job.Type).Order());
            Assert.Equal(JobStatus.Blocked, (await store.GetAsync(started.Jobs["two"]))!.Status);
        }
        finally
        {
            await _db.Store.Execute($"drop schema {old} cascade", default);
        }
    }

    private sealed record Order(int Number);

    [Fact]
    public async Task AWorker_RunsAWholeWorkflowInOrder_FromTheCallAnAppWouldMake()
    {
        var ran = new ConcurrentQueue<string>();
        Func<Order, Workers.JobContext, CancellationToken, Task> note = (order, context, _) =>
        {
            ran.Enqueue($"{context.Job.Step} {order.Number}");
            return Task.CompletedTask;
        };
        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler("charge-card", note).AddHandler("pack-order", note).AddHandler("send-receipt", note));
        var jobs = running.Services.GetRequiredService<JobClient>();

        var started = await jobs.StartWorkflowAsync("order-7", flow =>
        {
            var charge = flow.Step("charge", "charge-card", new Order(7));
            var pack = flow.Step("pack", "pack-order", new Order(7)).After(charge);
            flow.Step("receipt", "send-receipt", new Order(7)).After(charge, pack);
        });

        await Db.Eventually(async () => await _db.Workflows.GetAsync(started.Id), workflow => workflow!.Status == WorkflowStatus.Succeeded, "the workflow to finish");
        Assert.Equal(["charge 7", "pack 7", "receipt 7"], ran);
    }

    [Fact]
    public async Task AStepWhoseWorkerDied_IsFinishedByAnother_AndTheWorkflowCarriesOn()
    {
        var started = await Start(Step("charge"), Step("pack", "charge"));
        await _db.Store.ClaimAsync("worker-that-dies", Default, 10);
        // Its hold runs out, as it would half a minute after the worker stopped renewing it.
        await _db.Sql("update {jobs} set locked_until = now() - interval '1 second' where status = 'running'");

        await using var running = await _db.StartWorker(nightshift => nightshift.AddHandler<JsonElement>("work", (_, _, _) => Task.CompletedTask));

        var finished = await Db.Eventually(async () => await _db.Workflows.GetAsync(started.Id), workflow => workflow!.Status == WorkflowStatus.Succeeded, "the workflow to finish");
        Assert.Equal(2, finished!.Steps[0].Attempts);
    }
}
