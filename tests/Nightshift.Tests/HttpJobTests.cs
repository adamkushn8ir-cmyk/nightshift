using System.Net;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Nightshift.Workers;

namespace Nightshift.Tests;

public sealed class HttpJobTests
{
    private sealed class Receiver(HttpStatusCode status) : HttpMessageHandler
    {
        public HttpRequestMessage? Request { get; private set; }
        public string? Body { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellation)
        {
            Request = request;
            Body = request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellation);
            return new HttpResponseMessage(status);
        }
    }

    private static readonly Job Job = new(42, "default", HttpJob.Type, default, JobStatus.Running, 0, default, 2, 5, null, "w", null, null, default, null, null);

    private static async Task<Receiver> Call(HttpJob job, HttpStatusCode answer = HttpStatusCode.OK, string[]? allowedHosts = null)
    {
        var receiver = new Receiver(answer);
        var services = new ServiceCollection();
        services.AddHttpClient(HttpJob.ClientName).ConfigurePrimaryHttpMessageHandler(() => receiver);
        var handler = new HttpJobHandler(services.BuildServiceProvider().GetRequiredService<IHttpClientFactory>(), new HttpJobOptions { AllowedHosts = allowedHosts ?? [] });
        await handler.HandleAsync(job, new JobContext(Job), default);
        return receiver;
    }

    [Fact]
    public async Task TheCall_IsMadeAsAsked_AndSaysWhichJobAndWhichTryItIs()
    {
        var job = new HttpJob("https://shop.example/hooks/order", "post", new Dictionary<string, string> { ["X-Signature"] = "abc" }, JsonSerializer.SerializeToElement(new { order = 7 }));

        var receiver = await Call(job);

        Assert.Equal((HttpMethod.Post, "https://shop.example/hooks/order"), (receiver.Request!.Method, receiver.Request.RequestUri!.ToString()));
        Assert.Equal("""{"order":7}""", receiver.Body);
        Assert.Equal("application/json", receiver.Request.Content!.Headers.ContentType!.MediaType);
        Assert.Equal("abc", receiver.Request.Headers.GetValues("X-Signature").Single());
        Assert.Equal("42", receiver.Request.Headers.GetValues("Nightshift-Job-Id").Single());
        Assert.Equal("2", receiver.Request.Headers.GetValues("Nightshift-Attempt").Single());
    }

    [Theory]
    [InlineData(HttpStatusCode.InternalServerError, false)]
    [InlineData(HttpStatusCode.BadGateway, false)]
    [InlineData(HttpStatusCode.TooManyRequests, false)]
    [InlineData(HttpStatusCode.RequestTimeout, false)]
    [InlineData(HttpStatusCode.BadRequest, true)]
    [InlineData(HttpStatusCode.NotFound, true)]
    [InlineData(HttpStatusCode.Unauthorized, true)]
    public async Task ARefusal_IsRetried_OnlyWhenTryingAgainCouldHelp(HttpStatusCode answer, bool forGood)
    {
        var error = await Record.ExceptionAsync(() => Call(new HttpJob("https://shop.example/hook"), answer));

        Assert.Equal(forGood, error is JobFailedForGoodException);
        Assert.Equal(!forGood, error is JobFailedException);
        Assert.Contains($"shop.example answered {(int)answer}", error!.Message);
    }

    [Theory]
    [InlineData("not a url", null, "is not a web address")]
    [InlineData("ftp://files.example/x", null, "is not a web address")]
    [InlineData("http://169.254.169.254/latest/meta-data", new[] { "shop.example" }, "Calls to 169.254.169.254 are not allowed.")]
    public async Task ACallThatShouldNotBeMade_IsNeverMade(string url, string[]? allowed, string expected)
    {
        var error = await Assert.ThrowsAsync<JobFailedForGoodException>(() => Call(new HttpJob(url), allowedHosts: allowed));

        Assert.Contains(expected, error.Message);
    }

    [Fact]
    public async Task AnAllowedHost_IsCalled()
    {
        var receiver = await Call(new HttpJob("https://SHOP.example/hook", "GET"), allowedHosts: ["shop.example"]);

        Assert.Equal(HttpMethod.Get, receiver.Request!.Method);
        Assert.Null(receiver.Body);
    }
}
