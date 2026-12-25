using System.Text.Json;
using Nightshift.Scheduling;

namespace Nightshift.Tests;

public sealed class ScheduleTests(Db db) : IClassFixture<Db>, IAsyncLifetime
{
    private static readonly JsonElement Payload = JsonSerializer.SerializeToElement(new { report = "weekly" });

    public async Task InitializeAsync()
    {
        await db.Sql("truncate {jobs} cascade");
        await db.Sql("truncate {schedules}");
    }

    public Task DisposeAsync() => Task.CompletedTask;

    private Task<Schedule> Save(string name = "weekly-report", string cron = "0 9 * * 1", string zone = "UTC", bool enabled = true) =>
        db.Schedules.SaveAsync(new ScheduleDefinition(name, cron, "send-report", Payload, "reports", zone, MaxAttempts: 3, Enabled: enabled));

    private Task MakeDue() => db.Sql("update {schedules} set next_run_at = now() - interval '10 seconds'");

    [Fact]
    public async Task ASchedule_IsSavedWithItsNextTimeWorkedOut_AndCanBeChanged()
    {
        var saved = await Save();
        var changed = await Save(cron: "*/5 * * * *");

        Assert.Equal(DayOfWeek.Monday, saved.NextRunAt.UtcDateTime.DayOfWeek);
        Assert.Equal((9, 0), (saved.NextRunAt.UtcDateTime.Hour, saved.NextRunAt.UtcDateTime.Minute));
        Assert.True(saved.NextRunAt > DateTimeOffset.UtcNow);
        Assert.InRange((changed.NextRunAt - DateTimeOffset.UtcNow).TotalMinutes, 0, 5.1);
        Assert.Equal("*/5 * * * *", Assert.Single(await db.Schedules.ListAsync()).Cron);
    }

    [Fact]
    public async Task WhenAScheduleComesDue_ItsJobIsAdded_AndItMovesOnToItsNextTime()
    {
        await Save(cron: "*/5 * * * *");
        Assert.Equal(0, await db.Schedules.EnqueueDueAsync());
        await MakeDue();

        var enqueued = await db.Schedules.EnqueueDueAsync();
        var again = await db.Schedules.EnqueueDueAsync();

        var job = Assert.Single(await db.Store.ListAsync());
        var schedule = Assert.Single(await db.Schedules.ListAsync());
        Assert.Equal((1, 0), (enqueued, again));
        Assert.Equal(("send-report", "reports", 3, "weekly"), (job.Type, job.Queue, job.MaxAttempts, job.Payload.GetProperty("report").GetString()));
        Assert.True(schedule.NextRunAt > DateTimeOffset.UtcNow);
        Assert.NotNull(schedule.LastEnqueuedAt);
    }

    [Fact]
    public async Task SeveralProcessesNoticingTheSameDueSchedule_AddItsJobOnce()
    {
        await Save(cron: "*/5 * * * *");
        await MakeDue();

        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(() => db.Schedules.EnqueueDueAsync())));

        Assert.Single(await db.Store.ListAsync());
    }

    [Fact]
    public async Task AfterALongOutage_AScheduleRunsOnce_NotOnceForEveryTimeItMissed()
    {
        await Save(cron: "* * * * *");
        await db.Sql("update {schedules} set next_run_at = now() - interval '3 hours'");

        await db.Schedules.EnqueueDueAsync();
        await db.Schedules.EnqueueDueAsync();

        Assert.Single(await db.Store.ListAsync());
        Assert.InRange((Assert.Single(await db.Schedules.ListAsync()).NextRunAt - DateTimeOffset.UtcNow).TotalSeconds, 0, 61);
    }

    [Fact]
    public async Task APausedSchedule_AddsNothing_UntilItIsResumed()
    {
        await Save(cron: "*/5 * * * *");
        await db.Schedules.SetEnabledAsync("weekly-report", false);
        await MakeDue();

        var whilePaused = await db.Schedules.EnqueueDueAsync();
        await db.Schedules.SetEnabledAsync("weekly-report", true);
        var afterResume = await db.Schedules.EnqueueDueAsync();

        Assert.Equal((0, 1), (whilePaused, afterResume));
    }

    [Fact]
    public async Task RunNow_AddsTheJobAtOnce_WithoutMovingTheSchedule()
    {
        var saved = await Save();

        var result = await db.Schedules.RunNowAsync("weekly-report");

        Assert.True(result!.Created);
        Assert.Equal("send-report", Assert.Single(await db.Store.ListAsync()).Type);
        Assert.Equal(saved.NextRunAt, Assert.Single(await db.Schedules.ListAsync()).NextRunAt);
        Assert.Null(await db.Schedules.RunNowAsync("missing"));
        Assert.True(await db.Schedules.DeleteAsync("weekly-report"));
        Assert.False(await db.Schedules.DeleteAsync("weekly-report"));
    }

    [Theory]
    [InlineData("every monday", "UTC", "should have five parts")]
    [InlineData("0 9 * * 1", "Mars/Olympus", "is not a known time zone")]
    [InlineData("0 0 30 2 *", "UTC", "never comes round")]
    public async Task AScheduleThatCouldNeverRun_IsRefused(string cron, string zone, string expected)
    {
        var error = await Assert.ThrowsAsync<ArgumentException>(() => Save(cron: cron, zone: zone));

        Assert.Contains(expected, error.Message);
    }
}
