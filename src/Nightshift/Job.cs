using System.Text.Json;

namespace Nightshift;

public enum JobStatus
{
    /// <summary>Waiting to run: either new, scheduled for later, or waiting out a delay before another try.</summary>
    Pending,
    Running,
    Succeeded,

    /// <summary>Failed on every try it was allowed. Stays put until someone retries or deletes it.</summary>
    Dead,
    Cancelled,
}

public sealed record Job(
    long Id,
    string Queue,
    string Type,
    JsonElement Payload,
    JobStatus Status,
    int Priority,
    DateTimeOffset RunAt,
    int Attempts,
    int MaxAttempts,
    string? UniqueKey,
    string? LockedBy,
    DateTimeOffset? LockedUntil,
    string? LastError,
    DateTimeOffset CreatedAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? FinishedAt)
{
    public T PayloadAs<T>() => Payload.Deserialize<T>(JobJson.Options) ?? throw new JobFailedForGoodException($"Job {Id} has an empty payload.");
}

public sealed record EnqueueOptions
{
    public string Queue { get; init; } = "default";

    /// <summary>Higher runs first.</summary>
    public int Priority { get; init; }

    /// <summary>Do not run before this long has passed.</summary>
    public TimeSpan? Delay { get; init; }

    /// <summary>Do not run before this moment. Wins over <see cref="Delay"/>.</summary>
    public DateTimeOffset? RunAt { get; init; }

    /// <summary>How many tries the job gets before it is given up on.</summary>
    public int MaxAttempts { get; init; } = 5;

    /// <summary>
    /// While a job with this key is waiting or running, enqueueing another with the same key does
    /// nothing. Use it so that a double click, or a retried request, cannot queue the same work twice.
    /// </summary>
    public string? UniqueKey { get; init; }
}

/// <param name="Created">False when an unfinished job with the same unique key already existed, and that one was returned.</param>
public sealed record EnqueueResult(long Id, bool Created);

/// <summary>
/// Throw this from a handler for a failure worth trying again, when the message says it all.
/// It is recorded as written, without the name of an exception type in front.
/// </summary>
public sealed class JobFailedException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>Throw this from a handler when trying again could never help, such as a request that is simply wrong.</summary>
public sealed class JobFailedForGoodException(string message, Exception? inner = null) : Exception(message, inner);

public static class JobJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);
}
