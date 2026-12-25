using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;

namespace Nightshift.Tests;

public sealed class ApiTests : IAsyncLifetime
{
    private readonly Db _db = new();
    private readonly List<IAsyncDisposable> _started = [];

    public Task InitializeAsync() => _db.InitializeAsync();

    public async Task DisposeAsync()
    {
        foreach (var started in _started) await started.DisposeAsync();
        await _db.DisposeAsync();
    }

    /// <summary>The real server, pointed at this test's schema. It works a queue nothing is put on, so jobs stay where the test leaves them.</summary>
    private HttpClient Start(string? apiKey = null)
    {
        var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(host =>
        {
            host.UseSetting("Nightshift:ConnectionString", Db.ConnectionString);
            host.UseSetting("Nightshift:Schema", _db.Schema);
            host.UseSetting("Nightshift:Queues:0", "nothing-is-put-here");
            host.UseSetting("Nightshift:ApiKey", apiKey ?? "");
        });
        _started.Add(factory);
        return factory.CreateClient();
    }

    private static async Task<JsonElement> Json(HttpResponseMessage response) => await response.Content.ReadFromJsonAsync<JsonElement>();

    [Fact]
    public async Task AJobAddedOverHttp_CanBeReadListedCancelledRetriedAndDeleted()
    {
        var client = Start();

        var created = await client.PostAsJsonAsync("/api/jobs", new { type = "http", payload = new { url = "https://shop.example/hook" }, delaySeconds = 3600, priority = 5, maxAttempts = 3 });
        var id = (await Json(created)).GetProperty("id").GetInt64();
        var read = await Json(await client.GetAsync($"/api/jobs/{id}"));
        var listed = await Json(await client.GetAsync("/api/jobs?status=pending&type=http"));
        var cancelled = await Json(await client.PostAsync($"/api/jobs/{id}/cancel", null));
        var cancelAgain = await client.PostAsync($"/api/jobs/{id}/cancel", null);
        var retried = await Json(await client.PostAsync($"/api/jobs/{id}/retry", null));
        var deleted = await client.DeleteAsync($"/api/jobs/{id}");
        var gone = await client.GetAsync($"/api/jobs/{id}");

        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        Assert.Equal(("pending", 5, 3, "https://shop.example/hook"), (read.GetProperty("status").GetString(), read.GetProperty("priority").GetInt32(), read.GetProperty("maxAttempts").GetInt32(), read.GetProperty("payload").GetProperty("url").GetString()));
        Assert.Equal(id, listed[0].GetProperty("id").GetInt64());
        Assert.Equal("cancelled", cancelled.GetProperty("status").GetString());
        Assert.Equal(HttpStatusCode.Conflict, cancelAgain.StatusCode);
        Assert.Equal("Only a job that has not started can be cancelled.", (await Json(cancelAgain)).GetProperty("error").GetString());
        Assert.Equal("pending", retried.GetProperty("status").GetString());
        Assert.Equal(HttpStatusCode.NoContent, deleted.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, gone.StatusCode);
    }

    [Fact]
    public async Task TheSameUniqueKey_GivesBackTheSameJob()
    {
        var client = Start();
        var job = new { type = "http", payload = new { url = "https://shop.example/hook" }, uniqueKey = "order-7" };

        var first = await client.PostAsJsonAsync("/api/jobs", job);
        var second = await client.PostAsJsonAsync("/api/jobs", job);

        var repeat = await Json(second);
        Assert.Equal((HttpStatusCode.Created, HttpStatusCode.OK), (first.StatusCode, second.StatusCode));
        Assert.Equal((await Json(first)).GetProperty("id").GetInt64(), repeat.GetProperty("id").GetInt64());
        Assert.False(repeat.GetProperty("created").GetBoolean());
    }

    [Fact]
    public async Task Stats_ShowWhatIsWaiting_AndWhatTheWorkerCanRun()
    {
        var client = Start();
        await client.PostAsJsonAsync("/api/jobs", new { type = "http", payload = new { url = "https://shop.example/a" } });
        await client.PostAsJsonAsync("/api/jobs", new { type = "http", payload = new { url = "https://shop.example/b" }, queue = "reports" });

        var stats = await Json(await client.GetAsync("/api/stats"));

        Assert.Equal(["default", "reports"], stats.GetProperty("queues").EnumerateArray().Select(queue => queue.GetProperty("queue").GetString()));
        Assert.Equal(1, stats.GetProperty("queues")[0].GetProperty("ready").GetInt64());
        Assert.Equal(30, stats.GetProperty("donePerMinute").GetArrayLength());
        Assert.Equal(["http"], stats.GetProperty("worker").GetProperty("types").EnumerateArray().Select(type => type.GetString()));
    }

    [Fact]
    public async Task Schedules_CanBeSavedRunPausedAndDeleted()
    {
        var client = Start();

        var saved = await Json(await client.PutAsJsonAsync("/api/schedules/nightly-backup", new { cron = "0 2 * * *", type = "http", timeZone = "Europe/London", payload = new { url = "https://shop.example/backup" } }));
        var ran = await Json(await client.PostAsync("/api/schedules/nightly-backup/run", null));
        var paused = await client.PostAsync("/api/schedules/nightly-backup/pause", null);
        var listed = await Json(await client.GetAsync("/api/schedules"));
        var deleted = await client.DeleteAsync("/api/schedules/nightly-backup");
        var missing = await client.PostAsync("/api/schedules/nightly-backup/run", null);

        Assert.Equal(("0 2 * * *", "Europe/London", true), (saved.GetProperty("cron").GetString(), saved.GetProperty("timeZone").GetString(), saved.GetProperty("enabled").GetBoolean()));
        Assert.True(ran.GetProperty("created").GetBoolean());
        Assert.Equal(HttpStatusCode.NoContent, paused.StatusCode);
        Assert.False(listed[0].GetProperty("enabled").GetBoolean());
        Assert.Equal(HttpStatusCode.NoContent, deleted.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
    }

    [Theory]
    [InlineData("POST", "/api/jobs", """{ "payload": {} }""", HttpStatusCode.BadRequest, "A job needs a type.")]
    [InlineData("POST", "/api/jobs", """{ "type": "http", "maxAttempts": 0 }""", HttpStatusCode.BadRequest, "at least one attempt")]
    [InlineData("GET", "/api/jobs?status=sleeping", null, HttpStatusCode.BadRequest, "status is one of")]
    [InlineData("GET", "/api/jobs/999999", null, HttpStatusCode.NotFound, "There is no job 999999.")]
    [InlineData("POST", "/api/jobs/999999/retry", null, HttpStatusCode.NotFound, "There is no job 999999.")]
    [InlineData("PUT", "/api/schedules/x", """{ "cron": "every day", "type": "http" }""", HttpStatusCode.BadRequest, "five parts")]
    [InlineData("PUT", "/api/schedules/x", """{ "type": "http" }""", HttpStatusCode.BadRequest, "needs a cron expression")]
    [InlineData("PUT", "/api/schedules/x", """{ "cron": "0 2 * * *", "type": "http", "timeZone": "Mars/Olympus" }""", HttpStatusCode.BadRequest, "not a known time zone")]
    public async Task AMistake_GetsAPlainReason(string method, string path, string? json, HttpStatusCode status, string reason)
    {
        var client = Start();
        var request = new HttpRequestMessage(new HttpMethod(method), path);
        if (json is not null) request.Content = new StringContent(json, System.Text.Encoding.UTF8, "application/json");

        var response = await client.SendAsync(request);

        Assert.Equal(status, response.StatusCode);
        Assert.Contains(reason, (await Json(response)).GetProperty("error").GetString());
    }

    [Fact]
    public async Task WithAnApiKeySet_TheApiNeedsIt_AndTheDashboardPageDoesNot()
    {
        var client = Start(apiKey: "let-me-in");

        var refused = await client.GetAsync("/api/stats");
        var page = await client.GetAsync("/");
        client.DefaultRequestHeaders.Authorization = new("Bearer", "let-me-in");
        var allowed = await client.GetAsync("/api/stats");

        Assert.Equal(HttpStatusCode.Unauthorized, refused.StatusCode);
        Assert.Contains("<title>Nightshift</title>", await page.Content.ReadAsStringAsync());
        Assert.Equal(HttpStatusCode.OK, allowed.StatusCode);
    }

    [Fact]
    public async Task ThePage_CarriesTheSharedLook()
    {
        var page = await Start().GetStringAsync("/");

        Assert.Contains("--surface-1:#071d16", page);
        Assert.Contains("class=\"hs-bar\"", page);
        Assert.DoesNotContain("/*! house.css */", page);
    }

    private static object OrderWorkflow() => new
    {
        name = "order-7",
        steps = new object[]
        {
            new { name = "charge", type = "http", payload = new { url = "https://shop.example/charge" } },
            new { name = "pack", type = "http", payload = new { url = "https://shop.example/pack" }, after = new[] { "charge" } },
            new { name = "receipt", type = "http", payload = new { url = "https://shop.example/receipt" }, after = new[] { "charge", "pack" }, maxAttempts = 2 },
        },
    };

    [Fact]
    public async Task AWorkflowAddedOverHttp_CanBeReadListedCancelledRetriedAndDeleted()
    {
        var client = Start();

        var created = await client.PostAsJsonAsync("/api/workflows", OrderWorkflow());
        var workflow = await Json(created);
        var id = workflow.GetProperty("id").GetInt64();
        var listed = await Json(await client.GetAsync("/api/workflows"));
        var blockedJobs = await Json(await client.GetAsync("/api/jobs?status=blocked"));
        var cancelled = await Json(await client.PostAsync($"/api/workflows/{id}/cancel", null));
        var cancelAgain = await client.PostAsync($"/api/workflows/{id}/cancel", null);
        var retried = await Json(await client.PostAsync($"/api/workflows/{id}/retry", null));
        var deleted = await client.DeleteAsync($"/api/workflows/{id}");
        var gone = await client.GetAsync($"/api/workflows/{id}");

        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        Assert.Equal(("order-7", "waiting"), (workflow.GetProperty("name").GetString(), workflow.GetProperty("status").GetString()));
        Assert.Equal(["pending", "blocked", "blocked"], workflow.GetProperty("steps").EnumerateArray().Select(step => step.GetProperty("status").GetString()));
        Assert.Equal(["charge", "pack"], workflow.GetProperty("steps")[2].GetProperty("after").EnumerateArray().Select(name => name.GetString()));
        Assert.Equal(2, workflow.GetProperty("steps")[2].GetProperty("maxAttempts").GetInt32());
        Assert.Equal((id, 3, 0), (listed[0].GetProperty("id").GetInt64(), listed[0].GetProperty("steps").GetInt32(), listed[0].GetProperty("done").GetInt32()));
        Assert.Equal(2, blockedJobs.GetArrayLength());
        Assert.Equal(id, blockedJobs[0].GetProperty("workflowId").GetInt64());
        Assert.Equal("cancelled", cancelled.GetProperty("status").GetString());
        Assert.Equal(HttpStatusCode.Conflict, cancelAgain.StatusCode);
        Assert.Equal(["pending", "blocked", "blocked"], retried.GetProperty("steps").EnumerateArray().Select(step => step.GetProperty("status").GetString()));
        Assert.Equal(HttpStatusCode.NoContent, deleted.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, gone.StatusCode);
    }

    [Fact]
    public async Task AMistakeInAWorkflow_IsAnsweredInTermsOfItsOwnSteps()
    {
        var client = Start();

        var loop = await client.PostAsJsonAsync("/api/workflows", new { name = "round", steps = new[] { new { name = "a", type = "http", after = new[] { "b" } }, new { name = "b", type = "http", after = new[] { "a" } } } });
        var nameless = await client.PostAsJsonAsync("/api/workflows", new { steps = new[] { new { name = "a", type = "http" } } });
        var missing = await client.GetAsync("/api/workflows/999999");

        Assert.Equal(HttpStatusCode.BadRequest, loop.StatusCode);
        Assert.Equal("These steps wait on each other in a loop, so none could ever start: a, b.", (await Json(loop)).GetProperty("error").GetString());
        Assert.Equal("A workflow needs a name.", (await Json(nameless)).GetProperty("error").GetString());
        Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        Assert.Equal(0, (await Json(await client.GetAsync("/api/workflows"))).GetArrayLength());
    }

    [Fact]
    public async Task CancellingOrDeletingOneStep_IsRefused_AndSaysToActOnTheWorkflow()
    {
        var client = Start();
        var workflow = await Json(await client.PostAsJsonAsync("/api/workflows", OrderWorkflow()));
        var id = workflow.GetProperty("id").GetInt64();
        var charge = workflow.GetProperty("steps")[0].GetProperty("jobId").GetInt64();

        var cancel = await client.PostAsync($"/api/jobs/{charge}/cancel", null);
        var delete = await client.DeleteAsync($"/api/jobs/{charge}");

        Assert.Equal(HttpStatusCode.Conflict, cancel.StatusCode);
        Assert.Equal($"This job is a step in workflow {id}. Cancel the workflow instead.", (await Json(cancel)).GetProperty("error").GetString());
        Assert.Equal($"This job is a step in workflow {id}. Delete the workflow instead.", (await Json(delete)).GetProperty("error").GetString());
    }
}
