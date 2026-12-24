using System.Net;
using System.Text;
using System.Text.Json;

namespace Nightshift.Workers;

/// <summary>
/// A job that calls a web address. It lets a program in any language use Nightshift: add a job
/// saying where to call, and the call is made in the background and retried until it works.
/// </summary>
/// <param name="Body">Sent as JSON. Left out for a request with no body.</param>
public sealed record HttpJob(string Url, string Method = "POST", Dictionary<string, string>? Headers = null, JsonElement? Body = null)
{
    public const string Type = "http";
    public const string ClientName = "nightshift-http-jobs";
}

public sealed class HttpJobOptions
{
    /// <summary>
    /// The hosts jobs may call. Empty allows any. Set it whenever people you do not fully trust can
    /// add jobs, or they could make this server call addresses inside your network.
    /// </summary>
    public string[] AllowedHosts { get; set; } = [];
}

public sealed class HttpJobHandler(IHttpClientFactory clients, HttpJobOptions options) : IJobHandler<HttpJob>
{
    public async Task HandleAsync(HttpJob job, JobContext context, CancellationToken cancellation)
    {
        if (!Uri.TryCreate(job.Url, UriKind.Absolute, out var address) || address.Scheme is not ("http" or "https"))
            throw new JobFailedForGoodException($"'{job.Url}' is not a web address.");
        if (options.AllowedHosts.Length > 0 && !options.AllowedHosts.Contains(address.Host, StringComparer.OrdinalIgnoreCase))
            throw new JobFailedForGoodException($"Calls to {address.Host} are not allowed.");

        using var request = new HttpRequestMessage(new HttpMethod(job.Method.ToUpperInvariant()), address);
        if (job.Body is { } body) request.Content = new StringContent(body.GetRawText(), Encoding.UTF8, "application/json");
        foreach (var (name, value) in job.Headers ?? [])
        {
            if (!request.Headers.TryAddWithoutValidation(name, value)) request.Content?.Headers.TryAddWithoutValidation(name, value);
        }
        // The receiver can use these to tell a repeat of a call it has already handled.
        request.Headers.TryAddWithoutValidation("Nightshift-Job-Id", context.Job.Id.ToString());
        request.Headers.TryAddWithoutValidation("Nightshift-Attempt", context.Attempt.ToString());

        HttpResponseMessage response;
        try
        {
            response = await clients.CreateClient(HttpJob.ClientName).SendAsync(request, cancellation);
        }
        catch (HttpRequestException exception)
        {
            throw new JobFailedException($"Could not reach {address.Host}: {exception.Message}", exception);
        }
        using var answered = response;
        if (response.IsSuccessStatusCode) return;

        var status = (int)response.StatusCode;
        var message = $"{address.Host} answered {status} {response.ReasonPhrase}".TrimEnd();
        // "You asked wrongly" will be just as wrong next time. "Too busy" and server faults may pass.
        if (status is >= 400 and < 500 && response.StatusCode is not (HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests or HttpStatusCode.Conflict or HttpStatusCode.Locked))
            throw new JobFailedForGoodException(message);
        throw new JobFailedException(message);
    }
}
