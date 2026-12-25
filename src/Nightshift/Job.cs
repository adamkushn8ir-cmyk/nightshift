using System.Text.Json;

namespace Nightshift;

public enum JobStatus
{
    /// <summary>Waiting to run: either new, scheduled for later, or waiting out a delay before another try.</summary>
    Pending,

    /// <summary>A step in a workflow that cannot start until the steps it comes after have succeeded.</summary>
    Blocked,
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
    DateTimeOffset? FinishedAt,
    long? WorkflowId = null,
    string? Step = null,
    int WaitingOn = 0)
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

/// <summary>One job in a workflow, and the steps that must succeed before it can start.</summary>
/// <param name="Name">What the step is called within its workflow. Other steps name it in <paramref name="After"/>.</param>
public sealed record WorkflowStep(string Name, string Type, JsonElement Payload, IReadOnlyList<string> After, string Queue = "default", int MaxAttempts = 5, int Priority = 0);

/// <summary>
/// A set of jobs with an order to them: "do these three, then that one". A step starts once every
/// step it comes after has succeeded. Steps that do not depend on each other run side by side.
/// </summary>
public sealed record WorkflowDefinition(string Name, IReadOnlyList<WorkflowStep> Steps)
{
    public const int MostSteps = 500;

    /// <summary>Refuses a workflow that could never finish, saying what is wrong with it in terms of its own step names.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(Name)) throw new ArgumentException("A workflow needs a name.");
        if (Steps.Count == 0) throw new ArgumentException("A workflow needs at least one step.");
        if (Steps.Count > MostSteps) throw new ArgumentException($"A workflow can have at most {MostSteps} steps.");

        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var step in Steps)
        {
            if (string.IsNullOrWhiteSpace(step.Name)) throw new ArgumentException("Every step needs a name.");
            if (string.IsNullOrWhiteSpace(step.Type)) throw new ArgumentException($"Step '{step.Name}' needs a job type.");
            if (string.IsNullOrWhiteSpace(step.Queue)) throw new ArgumentException($"Step '{step.Name}' needs a queue.");
            if (step.MaxAttempts < 1) throw new ArgumentException($"Step '{step.Name}' needs at least one attempt.");
            if (!names.Add(step.Name)) throw new ArgumentException($"Two steps are called '{step.Name}'.");
        }

        var waiting = new Dictionary<string, int>(StringComparer.Ordinal);
        var followers = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        foreach (var step in Steps)
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var earlier in step.After)
            {
                if (earlier == step.Name) throw new ArgumentException($"Step '{step.Name}' cannot come after itself.");
                if (!names.Contains(earlier)) throw new ArgumentException($"Step '{step.Name}' comes after '{earlier}', and there is no step called that.");
                if (!seen.Add(earlier)) throw new ArgumentException($"Step '{step.Name}' lists '{earlier}' twice.");
                if (!followers.TryGetValue(earlier, out var list)) followers[earlier] = list = [];
                list.Add(step.Name);
            }
            waiting[step.Name] = step.After.Count;
        }

        // Take away every step that waits for nothing, then every step that only waited for those,
        // and so on. Whatever is left is waiting on itself, round a loop.
        var ready = new Queue<string>(waiting.Where(entry => entry.Value == 0).Select(entry => entry.Key));
        while (ready.TryDequeue(out var done))
        {
            waiting.Remove(done);
            foreach (var follower in followers.GetValueOrDefault(done, []))
            {
                if (--waiting[follower] == 0) ready.Enqueue(follower);
            }
        }
        if (waiting.Count > 0)
            throw new ArgumentException($"These steps wait on each other in a loop, so none could ever start: {string.Join(", ", waiting.Keys.Order(StringComparer.Ordinal))}.");
    }
}

public enum WorkflowStatus
{
    /// <summary>Nothing has started yet.</summary>
    Waiting,
    Running,
    Succeeded,

    /// <summary>A step ran out of tries. Later steps wait until it is retried.</summary>
    Failed,
    Cancelled,
}

/// <param name="Steps">Every step, in the order it was given.</param>
public sealed record Workflow(long Id, string Name, WorkflowStatus Status, DateTimeOffset CreatedAt, IReadOnlyList<WorkflowStepState> Steps);

public sealed record WorkflowStepState(string Name, long JobId, string Type, string Queue, JobStatus Status, IReadOnlyList<string> After, int Attempts, int MaxAttempts, string? LastError, DateTimeOffset? StartedAt, DateTimeOffset? FinishedAt);

/// <summary>A workflow without its steps, for lists.</summary>
public sealed record WorkflowSummary(long Id, string Name, WorkflowStatus Status, DateTimeOffset CreatedAt, int Steps, int Done);

/// <param name="Jobs">The job made for each step, by the step's name.</param>
public sealed record StartedWorkflow(long Id, IReadOnlyDictionary<string, long> Jobs);
